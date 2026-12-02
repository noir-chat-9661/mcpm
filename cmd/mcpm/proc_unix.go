//go:build !windows

package main

import (
	"os"
	"os/exec"
	"syscall"
)

func detachDaemonProcess(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
}

func tailLogFile(file, lines string, follow bool) error {
	tailArgs := []string{"-n", lines}
	if follow {
		tailArgs = append(tailArgs, "-f")
	}
	tail, err := exec.LookPath("tail")
	if err != nil {
		return err
	}
	return syscall.Exec(tail, append([]string{"tail"}, append(tailArgs, file)...), os.Environ())
}
