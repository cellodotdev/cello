package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// client talks to the orchestrator API over plain HTTP and JSON.
type client struct {
	base  string
	token string // bearer token of the ServiceAccount the requests act as; none when empty
	http  *http.Client
}

func newClient(base string) *client {
	return &client{base: base, http: &http.Client{Timeout: 15 * time.Second}}
}

type workerInfo struct {
	ID              string   `json:"id"`
	Tasks           []string `json:"tasks"`
	Capacity        int      `json:"capacity"`
	Lifecycle       string   `json:"lifecycle"`
	ProtocolVersion string   `json:"protocolVersion"`
}

type runInfo struct {
	ID    string `json:"id"`
	State string `json:"state"`
}

type taskInfo struct {
	ID      string          `json:"id"`
	State   string          `json:"state"`
	Attempt int             `json:"attempt"`
	Output  json.RawMessage `json:"output"`
	Error   *struct {
		Message string `json:"message"`
	} `json:"error"`
}

// errorMessage is the task's error message, empty when it has none.
func (t taskInfo) errorMessage() string {
	if t.Error == nil {
		return ""
	}
	return t.Error.Message
}

func terminal(state string) bool {
	return state == "succeeded" || state == "failed" || state == "cancelled"
}

// do sends the request and decodes a 2xx answer into out (when non-nil). Any other status is an error
// that carries the response body.
func (c *client) do(ctx context.Context, method, path string, in, out any) error {
	var body io.Reader
	if in != nil {
		raw, err := json.Marshal(in)
		if err != nil {
			return fmt.Errorf("encode %s %s: %w", method, path, err)
		}
		body = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, body)
	if err != nil {
		return fmt.Errorf("%s %s: %w", method, path, err)
	}
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("%s %s: %w", method, path, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("%s %s: read body: %w", method, path, err)
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return fmt.Errorf("%s %s: status %d: %s", method, path, resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	if out == nil {
		return nil
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return fmt.Errorf("%s %s: decode: %w", method, path, err)
	}
	return nil
}

// workers lists the registered workers; a non-empty taskName keeps those that handle it.
func (c *client) workers(ctx context.Context, taskName string) ([]workerInfo, error) {
	path := "/v1/workers"
	if taskName != "" {
		path += "?taskName=" + url.QueryEscape(taskName)
	}
	var out struct {
		Workers []workerInfo `json:"workers"`
	}
	if err := c.do(ctx, http.MethodGet, path, nil, &out); err != nil {
		return nil, err
	}
	return out.Workers, nil
}

func (c *client) deleteWorker(ctx context.Context, id string) error {
	return c.do(ctx, http.MethodDelete, "/v1/workers/"+id, nil, nil)
}

// trigger starts a run of a pipeline of the conformance namespace.
func (c *client) trigger(ctx context.Context, pipeline string, input any) (string, error) {
	var run runInfo
	if err := c.do(ctx, http.MethodPost, "/v1/pipelines/"+conformanceNamespace+"/"+pipeline+"/runs", map[string]any{"input": input}, &run); err != nil {
		return "", err
	}
	return run.ID, nil
}

func (c *client) run(ctx context.Context, id string) (runInfo, error) {
	var run runInfo
	err := c.do(ctx, http.MethodGet, "/v1/runs/"+id, nil, &run)
	return run, err
}

func (c *client) cancelRun(ctx context.Context, id string) error {
	return c.do(ctx, http.MethodPost, "/v1/runs/"+id+"/cancel", nil, nil)
}

// runTask returns the first task of the run; ok is false while the run has none.
func (c *client) runTask(ctx context.Context, runID string) (task taskInfo, ok bool, err error) {
	var out struct {
		Tasks []taskInfo `json:"tasks"`
	}
	if err := c.do(ctx, http.MethodGet, "/v1/runs/"+runID+"/tasks", nil, &out); err != nil {
		return taskInfo{}, false, err
	}
	if len(out.Tasks) == 0 {
		return taskInfo{}, false, nil
	}
	return out.Tasks[0], true, nil
}

// enqueue queues a bare task (the orchestrator runs with DEV_BARE_TASKS).
func (c *client) enqueue(ctx context.Context, name string, input any) (string, error) {
	var task taskInfo
	if err := c.do(ctx, http.MethodPost, "/v1/tasks", map[string]any{"name": name, "input": input}, &task); err != nil {
		return "", err
	}
	return task.ID, nil
}

func (c *client) task(ctx context.Context, id string) (taskInfo, error) {
	var task taskInfo
	err := c.do(ctx, http.MethodGet, "/v1/tasks/"+id, nil, &task)
	return task, err
}

// ready reports whether GET path answers 200.
func (c *client) ready(ctx context.Context, path string) bool {
	return c.do(ctx, http.MethodGet, path, nil, nil) == nil
}
