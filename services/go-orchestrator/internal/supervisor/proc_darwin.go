//go:build darwin

package supervisor

import (
	"os/exec"
	"syscall"
)

func configureProcessGroup(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Setpgid: true,
	}
}

func terminateProcessGroup(cmd *exec.Cmd) {
	if cmd == nil || cmd.Process == nil {
		return
	}
	pid := cmd.Process.Pid
	_ = syscall.Kill(-pid, syscall.SIGTERM)
}

func forceKillProcessGroup(cmd *exec.Cmd) {
	if cmd == nil || cmd.Process == nil {
		return
	}
	pid := cmd.Process.Pid
	_ = syscall.Kill(-pid, syscall.SIGKILL)
}

type jobHandle struct{}

func initJobObject() (*jobHandle, error)               { return &jobHandle{}, nil }
func assignToJobObject(_ *jobHandle, _ *exec.Cmd) error { return nil }
func closeJobObject(_ *jobHandle)                       {}
