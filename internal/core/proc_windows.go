//go:build windows

package core

import (
	"os"
	"os/exec"
	"strconv"
	"syscall"
)

const (
	createNoWindow        = 0x08000000
	createNewProcessGroup = 0x00000200
)

func setProcessGroup(cmd *exec.Cmd) {
	// CREATE_NO_WINDOW prevents flashing a console window on every on-demand MCP launch.
	cmd.SysProcAttr = &syscall.SysProcAttr{
		HideWindow:    true,
		CreationFlags: createNoWindow | createNewProcessGroup,
	}
}

func runHiddenTaskkill(args ...string) error {
	cmd := exec.Command("taskkill", args...)
	cmd.SysProcAttr = &syscall.SysProcAttr{
		HideWindow:    true,
		CreationFlags: createNoWindow,
	}
	return cmd.Run()
}

func signalTerminateProcessGroup(pid int) {
	if pid <= 0 {
		return
	}
	_ = runHiddenTaskkill("/T", "/PID", strconv.Itoa(pid))
}

func signalKillProcessGroup(pid int) {
	if pid <= 0 {
		return
	}
	if err := runHiddenTaskkill("/T", "/F", "/PID", strconv.Itoa(pid)); err != nil {
		if p, perr := os.FindProcess(pid); perr == nil {
			_ = p.Kill()
		}
	}
}
