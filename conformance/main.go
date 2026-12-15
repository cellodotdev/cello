// Command conformance checks that a worker implementation speaks the Cello worker protocol
// (docs/protocol/worker-v1.md). It is black-box: it starts an orchestrator image, a control plane and
// Postgres on a Docker network, runs the worker image against them and drives the scenarios through the
// orchestrator API. See docs/adr/0011-protocol-conformance-suite.md.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"slices"
	"strings"
	"syscall"
	"time"
)

const defaultPostgresImage = "postgres:18.7-alpine"

const usage = `usage: conformance --orchestrator-image <ref> --worker-image <ref> [--worker-env KEY=VALUE]... [--scenario <name>]... [--postgres-image <ref>]`

type config struct {
	orchestratorImage string
	workerImage       string
	postgresImage     string
	workerEnv         []string
	scenarios         []string
}

// bootFunc starts the stack for cfg. The returned close function must always be called, also after an error.
type bootFunc func(ctx context.Context, cfg config, progress io.Writer) (*env, func(), error)

func main() {
	os.Exit(interruptibleRun())
}

// interruptibleRun runs the suite until SIGINT or SIGTERM, which cancel it so that the stack is torn down.
func interruptibleRun() int {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return run(ctx, os.Args[1:], os.Stdout, os.Stderr, bootStack, scenarios())
}

// run parses args, boots the stack and runs the selected scenarios in table order. It returns the process
// exit code: 0 when every scenario passed, 1 when one failed or the stack did not boot, 2 for bad usage.
func run(ctx context.Context, args []string, stdout, stderr io.Writer, boot bootFunc, all []scenario) int {
	cfg, err := parseArgs(args, all)
	if err != nil {
		if !errors.Is(err, flag.ErrHelp) {
			fmt.Fprintf(stderr, "conformance: %v\n", err)
		}
		fmt.Fprintln(stderr, usage)
		return 2
	}
	selected := selectScenarios(all, cfg.scenarios)

	e, closeStack, err := boot(ctx, cfg, stderr)
	defer closeStack()
	if err != nil {
		fmt.Fprintf(stderr, "conformance: %v\n", err)
		return 1
	}

	failed := 0
	for _, sc := range selected {
		start := time.Now()
		if err := sc.run(ctx, e); err != nil {
			failed++
			fmt.Fprintf(stdout, "FAIL %s: %v\n", sc.name, err)
			e.printLogs(context.WithoutCancel(ctx), stderr)
			continue
		}
		fmt.Fprintf(stdout, "PASS %s (%.1fs)\n", sc.name, time.Since(start).Seconds())
	}
	if failed > 0 {
		fmt.Fprintf(stdout, "failed: %d of %d\n", failed, len(selected))
		return 1
	}
	fmt.Fprintf(stdout, "ok: %d passed\n", len(selected))
	return 0
}

// printLogs writes the last log lines of the worker (of the failed scenario) and of the orchestrator.
func (e *env) printLogs(ctx context.Context, w io.Writer) {
	if e.workerLogs != "" {
		fmt.Fprintf(w, "--- worker log (last 40 lines)\n%s\n", e.workerLogs)
		e.workerLogs = ""
	}
	if e.orchestrator != "" {
		fmt.Fprintf(w, "--- orchestrator log (last 40 lines)\n%s\n", e.docker.logs(ctx, e.orchestrator, 40))
	}
}

func parseArgs(args []string, all []scenario) (config, error) {
	var cfg config
	var workerEnv, names repeated
	fs := flag.NewFlagSet("conformance", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.StringVar(&cfg.orchestratorImage, "orchestrator-image", "", "orchestrator image to test against")
	fs.StringVar(&cfg.workerImage, "worker-image", "", "worker image under test")
	fs.StringVar(&cfg.postgresImage, "postgres-image", defaultPostgresImage, "Postgres image")
	fs.Var(&workerEnv, "worker-env", "KEY=VALUE for the worker container; repeatable")
	fs.Var(&names, "scenario", "scenario to run; repeatable; default all")
	if err := fs.Parse(args); err != nil {
		return config{}, err
	}
	if fs.NArg() > 0 {
		return config{}, fmt.Errorf("unexpected argument %q", fs.Arg(0))
	}
	if cfg.orchestratorImage == "" || cfg.workerImage == "" {
		return config{}, errors.New("--orchestrator-image and --worker-image are required")
	}
	for _, kv := range workerEnv {
		if key, _, ok := strings.Cut(kv, "="); !ok || key == "" {
			return config{}, fmt.Errorf("--worker-env %q is not KEY=VALUE", kv)
		}
	}
	known := make([]string, 0, len(all))
	for _, sc := range all {
		known = append(known, sc.name)
	}
	for _, name := range names {
		if !slices.Contains(known, name) {
			return config{}, fmt.Errorf("unknown scenario %q (known: %s)", name, strings.Join(known, ", "))
		}
	}
	cfg.workerEnv, cfg.scenarios = workerEnv, names
	return cfg, nil
}

// selectScenarios returns the scenarios named in names (all when empty), in the order of all.
func selectScenarios(all []scenario, names []string) []scenario {
	if len(names) == 0 {
		return all
	}
	var out []scenario
	for _, sc := range all {
		if slices.Contains(names, sc.name) {
			out = append(out, sc)
		}
	}
	return out
}

// repeated is a flag that collects every occurrence.
type repeated []string

func (r *repeated) String() string { return strings.Join(*r, ",") }

func (r *repeated) Set(v string) error {
	*r = append(*r, v)
	return nil
}
