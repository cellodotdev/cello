package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"time"
)

const pollInterval = 200 * time.Millisecond

// wait polls cond every pollInterval until it reports nothing pending, returns its error at once, or
// fails after timeout. cond returns what it is still waiting for, "" when done.
func wait(ctx context.Context, timeout time.Duration, what string, cond func() (pending string, err error)) error {
	deadline := time.Now().Add(timeout)
	for {
		pending, err := cond()
		if err != nil {
			return err
		}
		if pending == "" {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("timeout after %s waiting for %s (%s)", timeout, what, pending)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(pollInterval):
		}
	}
}

// scenario is one named protocol check. run returns nil when the worker under test behaves.
type scenario struct {
	name string
	run  func(ctx context.Context, e *env) error
}

// spec describes a scenario in terms of the common steps: arm faults, start the worker, wait for its
// registration, run body, clean up.
type spec struct {
	arm    func(p *proxy)                              // arms faults before the worker starts
	noWait bool                                        // the body waits for the worker itself
	body   func(ctx context.Context, s *session) error // the checks
}

func managed(name string, sp spec) scenario {
	return scenario{name: name, run: func(ctx context.Context, e *env) error { return e.runManaged(ctx, sp) }}
}

// session is the state of one running scenario.
type session struct {
	e        *env
	workerID string // the worker the scenario found registered, "A" in the scenario table
	runs     []string
}

// runManaged runs sp against a fresh worker container and always cleans up after it.
func (e *env) runManaged(ctx context.Context, sp spec) (err error) {
	s := &session{e: e}
	defer func() {
		if err != nil {
			e.workerLogs = e.docker.logs(context.WithoutCancel(ctx), e.workerName, 40)
		}
		s.cleanup(context.WithoutCancel(ctx))
	}()

	e.proxy.Reset()
	if sp.arm != nil {
		sp.arm(e.proxy)
	}
	if err := s.startWorker(ctx); err != nil {
		return err
	}
	if !sp.noWait {
		if err := s.waitForWorker(ctx); err != nil {
			return err
		}
	}
	return sp.body(ctx, s)
}

func (s *session) startWorker(ctx context.Context) error {
	args := []string{"run", "-d", "--name", s.e.workerName, "--network", s.e.network, "-e", "CELLO_ORCHESTRATOR_URL=http://conformance:8080"}
	// Before workerEnv, so that --worker-env can override it.
	args = append(args, "-e", "CELLO_TOKEN="+s.e.workerToken)
	for _, kv := range s.e.workerEnv {
		args = append(args, "-e", kv)
	}
	args = append(args, s.e.workerImage)
	if _, err := s.e.docker.run(ctx, args...); err != nil {
		return fmt.Errorf("start the worker: %w", err)
	}
	return nil
}

// cleanup cancels the scenario's runs, removes the worker container and deregisters every worker left.
func (s *session) cleanup(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	for _, id := range s.runs {
		_ = s.e.orch.cancelRun(ctx, id)
	}
	_, _ = s.e.docker.run(ctx, "rm", "-f", s.e.workerName)
	if ws, err := s.e.orch.workers(ctx, ""); err == nil {
		for _, w := range ws {
			_ = s.e.orch.deleteWorker(ctx, w.ID)
		}
	}
}

// waitForWorker waits until exactly one worker handles echo and remembers its id.
func (s *session) waitForWorker(ctx context.Context) error {
	return wait(ctx, 30*time.Second, "the worker to register", func() (string, error) {
		ws, err := s.e.orch.workers(ctx, "echo")
		if err != nil {
			return "", err
		}
		if len(ws) != 1 {
			return fmt.Sprintf("%d workers handle echo", len(ws)), nil
		}
		s.workerID = ws[0].ID
		return "", nil
	})
}

func (s *session) trigger(ctx context.Context, pipeline string, input any) (string, error) {
	id, err := s.e.orch.trigger(ctx, pipeline, input)
	if err != nil {
		return "", err
	}
	s.runs = append(s.runs, id)
	return id, nil
}

// waitRun waits for the run to end. early may end the wait before that with a failure: it receives the
// run's task and returns a non-empty message to fail with.
func (s *session) waitRun(ctx context.Context, runID string, timeout time.Duration, early func(taskInfo) string) (runInfo, taskInfo, error) {
	var run runInfo
	var task taskInfo
	err := wait(ctx, timeout, "run "+runID+" to end", func() (string, error) {
		var err error
		if run, err = s.e.orch.run(ctx, runID); err != nil {
			return "", err
		}
		var ok bool
		if task, ok, err = s.e.orch.runTask(ctx, runID); err != nil {
			return "", err
		}
		if ok && early != nil {
			if msg := early(task); msg != "" {
				return "", errors.New(msg)
			}
		}
		if !terminal(run.State) {
			return "run is " + run.State, nil
		}
		return "", nil
	})
	return run, task, err
}

// waitRunTask waits for the run's task to have one of states.
func (s *session) waitRunTask(ctx context.Context, runID string, timeout time.Duration, states ...string) error {
	return wait(ctx, timeout, "the task of run "+runID+" to be "+fmt.Sprint(states), func() (string, error) {
		task, ok, err := s.e.orch.runTask(ctx, runID)
		if err != nil {
			return "", err
		}
		if !ok {
			return "the run has no task", nil
		}
		if !slices.Contains(states, task.State) {
			return "task is " + task.State, nil
		}
		return "", nil
	})
}

// waitTask waits for a bare task to be terminal and returns it.
func (s *session) waitTask(ctx context.Context, id string, timeout time.Duration) (taskInfo, error) {
	var task taskInfo
	err := wait(ctx, timeout, "task "+id+" to end", func() (string, error) {
		var err error
		if task, err = s.e.orch.task(ctx, id); err != nil {
			return "", err
		}
		if !terminal(task.State) {
			return "task is " + task.State, nil
		}
		return "", nil
	})
	return task, err
}

// echoSucceeds queues a bare echo task and requires it to succeed within timeout with its input as output.
func (s *session) echoSucceeds(ctx context.Context, input any, timeout time.Duration) (taskInfo, error) {
	id, err := s.e.orch.enqueue(ctx, "echo", input)
	if err != nil {
		return taskInfo{}, err
	}
	task, err := s.waitTask(ctx, id, timeout)
	if err != nil {
		return task, fmt.Errorf("echo: %w", err)
	}
	if task.State != "succeeded" {
		return task, fmt.Errorf("echo task ended %s (error %q), want succeeded", task.State, task.errorMessage())
	}
	return task, nil
}

func (s *session) requireWorkerListed(ctx context.Context, id string) error {
	ws, err := s.e.orch.workers(ctx, "")
	if err != nil {
		return err
	}
	for _, w := range ws {
		if w.ID == id {
			return nil
		}
	}
	return fmt.Errorf("worker %s is no longer registered", id)
}

func (s *session) requireContainerRunning(ctx context.Context) error {
	running, code, err := s.e.docker.state(ctx, s.e.workerName)
	if err != nil {
		return err
	}
	if !running {
		return fmt.Errorf("the worker container exited with code %d", code)
	}
	return nil
}

func sameJSON(got json.RawMessage, want any) error {
	var g any
	if err := json.Unmarshal(got, &g); err != nil {
		return fmt.Errorf("output %s is not JSON: %w", got, err)
	}
	// want goes through JSON too, so that numbers compare as float64 on both sides.
	raw, err := json.Marshal(want)
	if err != nil {
		return err
	}
	var w any
	if err := json.Unmarshal(raw, &w); err != nil {
		return err
	}
	if !reflect.DeepEqual(g, w) {
		return fmt.Errorf("output = %s, want %s", got, raw)
	}
	return nil
}

func sleepFor(ctx context.Context, d time.Duration) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(d):
		return nil
	}
}

// scenarios lists the protocol checks in the order they run.
func scenarios() []scenario {
	return []scenario{
		managed("register", spec{
			arm:    func(p *proxy) { p.FailNext("POST", "/v1/workers", 2, 503) },
			noWait: true,
			body:   checkRegister,
		}),
		managed("heartbeat", spec{body: checkHeartbeat}),
		managed("long-poll", spec{body: checkLongPoll}),
		managed("result", spec{body: checkResult}),
		managed("retry", spec{body: checkRetry}),
		managed("non-retryable", spec{body: checkNonRetryable}),
		managed("lost-session", spec{body: checkLostSession}),
		managed("drain", spec{body: checkDrain}),
		managed("cancel", spec{body: checkCancel}),
		managed("timeout", spec{body: checkTimeout}),
		managed("lost-delivery", spec{
			arm:  func(p *proxy) { p.DropNextDelivery() },
			body: checkLostDelivery,
		}),
	}
}

func checkRegister(ctx context.Context, s *session) error {
	var got workerInfo
	err := wait(ctx, 30*time.Second, "one registered worker", func() (string, error) {
		ws, err := s.e.orch.workers(ctx, "")
		if err != nil {
			return "", err
		}
		if len(ws) != 1 {
			return fmt.Sprintf("%d workers registered", len(ws)), nil
		}
		got = ws[0]
		return "", nil
	})
	if err != nil {
		return err
	}
	s.workerID = got.ID
	if got.Lifecycle != "long-running" || got.Capacity != 1 {
		return fmt.Errorf("registered as lifecycle %q capacity %d, want long-running and 1", got.Lifecycle, got.Capacity)
	}
	for _, name := range []string{"echo", "fail", "fatal", "flaky", "sleep"} {
		if !slices.Contains(got.Tasks, name) {
			return fmt.Errorf("registered tasks %v lack %q", got.Tasks, name)
		}
	}
	if got.ProtocolVersion != "1.1" {
		return fmt.Errorf("registered with protocol version %q, want 1.1", got.ProtocolVersion)
	}
	return s.requireContainerRunning(ctx)
}

func checkHeartbeat(ctx context.Context, s *session) error {
	id, err := s.trigger(ctx, "conformance-sleep", map[string]any{"seconds": 10})
	if err != nil {
		return err
	}
	run, task, err := s.waitRun(ctx, id, 30*time.Second, func(t taskInfo) string {
		if t.Attempt > 1 {
			return fmt.Sprintf("the task was delivered again (attempt %d): the worker did not heartbeat in time", t.Attempt)
		}
		return ""
	})
	if err != nil {
		return err
	}
	if run.State != "succeeded" || task.Attempt != 1 {
		return fmt.Errorf("run %s, task attempt %d, want succeeded and 1", run.State, task.Attempt)
	}
	return s.requireWorkerListed(ctx, s.workerID)
}

func checkLongPoll(ctx context.Context, s *session) error {
	if err := sleepFor(ctx, 6*time.Second); err != nil {
		return err
	}
	if err := s.requireWorkerListed(ctx, s.workerID); err != nil {
		return err
	}
	input := map[string]any{"n": 1}
	task, err := s.echoSucceeds(ctx, input, 5*time.Second)
	if err != nil {
		return err
	}
	return sameJSON(task.Output, input)
}

func checkResult(ctx context.Context, s *session) error {
	input := map[string]any{"text": "héllo", "list": []int{1, 2, 3}, "nested": map[string]any{"ok": true}}
	task, err := s.echoSucceeds(ctx, input, 10*time.Second)
	if err != nil {
		return err
	}
	if err := sameJSON(task.Output, input); err != nil {
		return err
	}
	if task.Attempt != 1 {
		return fmt.Errorf("echo task attempt = %d, want 1", task.Attempt)
	}

	failID, err := s.e.orch.enqueue(ctx, "fail", nil)
	if err != nil {
		return err
	}
	failed, err := s.waitTask(ctx, failID, 10*time.Second)
	if err != nil {
		return err
	}
	if failed.State != "failed" || failed.errorMessage() != "boom" {
		return fmt.Errorf("fail task ended %s with error %q, want failed with \"boom\"", failed.State, failed.errorMessage())
	}

	s.e.proxy.FailNext("POST", "/result", 1, 500)
	_, err = s.echoSucceeds(ctx, map[string]any{"after": "result failure"}, 15*time.Second)
	return err
}

func checkRetry(ctx context.Context, s *session) error {
	id, err := s.trigger(ctx, "conformance-flaky", nil)
	if err != nil {
		return err
	}
	run, task, err := s.waitRun(ctx, id, 20*time.Second, nil)
	if err != nil {
		return err
	}
	if run.State != "succeeded" || task.Attempt != 2 {
		return fmt.Errorf("run %s, task attempt %d, want succeeded and 2", run.State, task.Attempt)
	}
	full, err := s.e.orch.task(ctx, task.ID)
	if err != nil {
		return err
	}
	return sameJSON(full.Output, map[string]any{"attempt": 2})
}

func checkNonRetryable(ctx context.Context, s *session) error {
	id, err := s.trigger(ctx, "conformance-fatal", nil)
	if err != nil {
		return err
	}
	run, task, err := s.waitRun(ctx, id, 20*time.Second, nil)
	if err != nil {
		return err
	}
	if run.State != "failed" || task.State != "failed" || task.Attempt != 1 || task.errorMessage() != "fatal" {
		return fmt.Errorf("run %s, task %s attempt %d error %q, want failed, failed, 1 and \"fatal\" (a non-retryable failure must not be retried)",
			run.State, task.State, task.Attempt, task.errorMessage())
	}
	return nil
}

func checkLostSession(ctx context.Context, s *session) error {
	if err := s.e.orch.deleteWorker(ctx, s.workerID); err != nil {
		return err
	}
	old := s.workerID
	err := wait(ctx, 15*time.Second, "the worker to register again", func() (string, error) {
		ws, err := s.e.orch.workers(ctx, "")
		if err != nil {
			return "", err
		}
		if len(ws) != 1 || ws[0].ID == old {
			return fmt.Sprintf("%d workers registered, none new", len(ws)), nil
		}
		return "", nil
	})
	if err != nil {
		return err
	}
	if _, err := s.echoSucceeds(ctx, map[string]any{"after": "session loss"}, 10*time.Second); err != nil {
		return err
	}
	return s.requireContainerRunning(ctx)
}

func checkDrain(ctx context.Context, s *session) error {
	id, err := s.trigger(ctx, "conformance-sleep", map[string]any{"seconds": 2})
	if err != nil {
		return err
	}
	if err := s.waitRunTask(ctx, id, 10*time.Second, "assigned"); err != nil {
		return err
	}
	if _, err := s.e.docker.run(ctx, "kill", "-s", "TERM", s.e.workerName); err != nil {
		return err
	}
	var code int
	err = wait(ctx, 20*time.Second, "the worker to exit", func() (string, error) {
		running, exit, err := s.e.docker.state(ctx, s.e.workerName)
		if err != nil {
			return "", err
		}
		code = exit
		if running {
			return "still running", nil
		}
		return "", nil
	})
	if err != nil {
		return err
	}
	if code != 0 {
		return fmt.Errorf("the worker exited with code %d after SIGTERM, want 0", code)
	}
	run, task, err := s.waitRun(ctx, id, 10*time.Second, nil)
	if err != nil {
		return fmt.Errorf("the task was not finished before the worker left: %w", err)
	}
	if run.State != "succeeded" || task.Attempt != 1 {
		return fmt.Errorf("run %s, task attempt %d, want succeeded and 1", run.State, task.Attempt)
	}
	ws, err := s.e.orch.workers(ctx, "echo")
	if err != nil {
		return err
	}
	if len(ws) != 0 {
		return fmt.Errorf("%d workers are still registered after the drain, want the worker to deregister", len(ws))
	}
	return nil
}

func checkCancel(ctx context.Context, s *session) error {
	id, err := s.trigger(ctx, "conformance-sleep", map[string]any{"seconds": 120})
	if err != nil {
		return err
	}
	if err := s.waitRunTask(ctx, id, 10*time.Second, "assigned"); err != nil {
		return err
	}
	if err := s.e.orch.cancelRun(ctx, id); err != nil {
		return err
	}
	if err := s.waitRunTask(ctx, id, 5*time.Second, "cancelled"); err != nil {
		return err
	}
	if _, err := s.echoSucceeds(ctx, map[string]any{"after": "cancel"}, 30*time.Second); err != nil {
		return fmt.Errorf("the worker kept running the cancelled task: %w", err)
	}
	return s.requireContainerRunning(ctx)
}

func checkTimeout(ctx context.Context, s *session) error {
	id, err := s.trigger(ctx, "conformance-timeout", map[string]any{"seconds": 6})
	if err != nil {
		return err
	}
	echoID, err := s.e.orch.enqueue(ctx, "echo", map[string]any{"after": "timeout"})
	if err != nil {
		return err
	}
	run, task, err := s.waitRun(ctx, id, 15*time.Second, nil)
	if err != nil {
		return err
	}
	if run.State != "failed" || task.State != "failed" || task.errorMessage() != "timeout" || task.Attempt != 1 {
		return fmt.Errorf("run %s, task %s error %q attempt %d, want failed, failed, \"timeout\" and 1", run.State, task.State, task.errorMessage(), task.Attempt)
	}
	echo, err := s.waitTask(ctx, echoID, 20*time.Second)
	if err != nil {
		return err
	}
	if echo.State != "succeeded" {
		return fmt.Errorf("echo task ended %s, want succeeded", echo.State)
	}
	return s.requireContainerRunning(ctx)
}

func checkLostDelivery(ctx context.Context, s *session) error {
	task, err := s.echoSucceeds(ctx, map[string]any{"n": 2}, 30*time.Second)
	if err != nil {
		return err
	}
	if task.Attempt != 2 {
		return fmt.Errorf("echo task attempt = %d, want 2 (the delivery the worker never saw must be given again)", task.Attempt)
	}
	return s.requireWorkerListed(ctx, s.workerID)
}
