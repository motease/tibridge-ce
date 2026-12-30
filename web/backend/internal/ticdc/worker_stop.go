// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/google/uuid"
)

const workerStopEnv = "TIBRIDGE_WORKER_STOP_FILE"

// On Windows os.Process.Signal does not support interrupt or SIGTERM.
// A fresh path per launch avoids cancelling the next run or another task.
func attachWorkerStop(cmd *exec.Cmd, dir string) {
	if runtime.GOOS == "windows" {
		path := filepath.Join(dir, ".worker-stop-"+uuid.NewString())
		cmd.Env = append(cmd.Environ(), workerStopEnv+"="+path)
	}
}

func workerStopPath(cmd *exec.Cmd) string {
	if runtime.GOOS == "windows" && len(cmd.Env) > 0 {
		if path, ok := strings.CutPrefix(cmd.Env[len(cmd.Env)-1], workerStopEnv+"="); ok &&
			strings.HasPrefix(filepath.Base(path), ".worker-stop-") {
			return path
		}
	}
	return ""
}

func clearWorkerStop(cmd *exec.Cmd) {
	if path := workerStopPath(cmd); path != "" {
		_ = os.Remove(path)
	}
}

func interruptWorker(cmd *exec.Cmd) error {
	if path := workerStopPath(cmd); path != "" {
		return os.WriteFile(path, nil, 0600)
	}
	return cmd.Process.Signal(os.Interrupt)
}

func workerStopTimeouts(term, kill time.Duration) (time.Duration, time.Duration) {
	if runtime.GOOS == "windows" {
		// The cross-target worker can take 8s to reap a bootstrap child.
		return min(term, 10*time.Second), 0
	}
	return term, kill
}

func watchWorkerStop(ctx context.Context, cancel context.CancelFunc) {
	path := os.Getenv(workerStopEnv)
	if path == "" {
		return
	}
	go func() {
		tick := time.NewTicker(250 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
				if _, err := os.Stat(path); err == nil {
					cancel()
					return
				}
			}
		}
	}()
}
