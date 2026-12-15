package main

import (
	"bytes"
	"context"
	"fmt"
	"os/exec"
	"strings"
)

// docker runs the docker CLI against the daemon the runner container reaches through the mounted socket.
type docker struct{}

// run executes `docker args...` and returns its trimmed standard output. A failure reports standard error.
func (docker) run(ctx context.Context, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, "docker", args...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("docker %s: %w: %s", strings.Join(args[:min(len(args), 2)], " "), err, strings.TrimSpace(stderr.String()))
	}
	return strings.TrimSpace(stdout.String()), nil
}

// logs returns the last n lines of the container's output (standard output and error together).
func (d docker) logs(ctx context.Context, container string, n int) string {
	cmd := exec.CommandContext(ctx, "docker", "logs", "--tail", fmt.Sprint(n), container) //nolint:gosec // docker arguments are built by the runner
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Sprintf("(cannot read logs of %s: %v)", container, err)
	}
	return strings.TrimSpace(string(out))
}

// state returns whether the container is running and, when it has exited, its exit code.
func (d docker) state(ctx context.Context, container string) (running bool, exitCode int, err error) {
	out, err := d.run(ctx, "inspect", "-f", "{{.State.Running}} {{.State.ExitCode}}", container)
	if err != nil {
		return false, 0, err
	}
	if _, err := fmt.Sscanf(out, "%t %d", &running, &exitCode); err != nil {
		return false, 0, fmt.Errorf("docker inspect %s: unexpected output %q", container, out)
	}
	return running, exitCode, nil
}
