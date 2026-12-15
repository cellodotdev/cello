package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"testing"
)

func stubScenario(name string, err error) scenario {
	return scenario{name: name, run: func(context.Context, *env) error { return err }}
}

func failingBoot(t *testing.T) bootFunc {
	return func(context.Context, config, io.Writer) (*env, func(), error) {
		t.Fatal("the stack booted for invalid arguments")
		return nil, func() {}, nil
	}
}

func TestRunRejectsBadUsage(t *testing.T) {
	valid := []string{"--orchestrator-image", "o", "--worker-image", "w"}
	tests := map[string][]string{
		"missing orchestrator image": {"--worker-image", "w"},
		"missing worker image":       {"--orchestrator-image", "o"},
		"unknown scenario":           append([]string{"--scenario", "nope"}, valid...),
		"worker env without equals":  append([]string{"--worker-env", "FAULT"}, valid...),
		"worker env without key":     append([]string{"--worker-env", "=x"}, valid...),
		"unknown flag":               append([]string{"--bogus"}, valid...),
		"positional argument":        append([]string{"extra"}, valid...),
	}
	for name, args := range tests {
		t.Run(name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			code := run(t.Context(), args, &stdout, &stderr, failingBoot(t), []scenario{stubScenario("a", nil)})
			if code != 2 {
				t.Fatalf("exit code = %d, want 2", code)
			}
			if !strings.Contains(stderr.String(), "usage: conformance") || stdout.Len() != 0 {
				t.Fatalf("stdout %q, stderr %q", stdout.String(), stderr.String())
			}
		})
	}
}

func TestRunReportsScenarios(t *testing.T) {
	boom := errors.New("worker never registered")
	tests := []struct {
		name      string
		scenarios []scenario
		args      []string
		wantLines []string
		wantCode  int
	}{
		{"all pass", []scenario{stubScenario("a", nil), stubScenario("b", nil)}, nil,
			[]string{"PASS a (", "PASS b (", "ok: 2 passed"}, 0},
		{"one fails", []scenario{stubScenario("a", nil), stubScenario("b", boom)}, nil,
			[]string{"PASS a (", "FAIL b: worker never registered", "failed: 1 of 2"}, 1},
		{"selection runs in table order", []scenario{stubScenario("a", nil), stubScenario("b", nil), stubScenario("c", nil)},
			[]string{"--scenario", "c", "--scenario", "a"},
			[]string{"PASS a (", "PASS c (", "ok: 2 passed"}, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			boot := func(context.Context, config, io.Writer) (*env, func(), error) { return &env{}, func() {}, nil }
			args := append([]string{"--orchestrator-image", "o", "--worker-image", "w"}, tt.args...)
			code := run(t.Context(), args, &stdout, &stderr, boot, tt.scenarios)
			if code != tt.wantCode {
				t.Fatalf("exit code = %d, want %d\nstdout %s", code, tt.wantCode, stdout.String())
			}
			lines := strings.Split(strings.TrimSpace(stdout.String()), "\n")
			if len(lines) != len(tt.wantLines) {
				t.Fatalf("stdout = %q, want %d lines", stdout.String(), len(tt.wantLines))
			}
			for i, want := range tt.wantLines {
				if !strings.HasPrefix(lines[i], want) {
					t.Fatalf("line %d = %q, want prefix %q", i, lines[i], want)
				}
			}
		})
	}
}

func TestRunReportsBootFailure(t *testing.T) {
	var stdout, stderr bytes.Buffer
	closed := false
	boot := func(context.Context, config, io.Writer) (*env, func(), error) {
		return nil, func() { closed = true }, errors.New("postgres did not start")
	}
	code := run(t.Context(), []string{"--orchestrator-image", "o", "--worker-image", "w"}, &stdout, &stderr, boot, []scenario{stubScenario("a", nil)})
	if code != 1 || !strings.Contains(stderr.String(), "conformance: postgres did not start") || stdout.Len() != 0 {
		t.Fatalf("code %d, stdout %q, stderr %q", code, stdout.String(), stderr.String())
	}
	if !closed {
		t.Fatal("a stack that failed to boot was not torn down")
	}
}
