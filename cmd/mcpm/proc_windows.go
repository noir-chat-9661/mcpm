//go:build windows

package main

import (
	"bufio"
	"io"
	"os"
	"os/exec"
	"strconv"
	"syscall"
	"time"
)

func detachDaemonProcess(cmd *exec.Cmd) {
	// CREATE_NO_WINDOW (0x08000000) | CREATE_NEW_PROCESS_GROUP (0x00000200)
	cmd.SysProcAttr = &syscall.SysProcAttr{
		HideWindow:    true,
		CreationFlags: 0x08000000 | 0x00000200,
	}
}

func tailLogFile(file, lines string, follow bool) error {
	n, err := strconv.Atoi(lines)
	if err != nil || n <= 0 {
		n = 100
	}

	f, err := os.Open(file)
	if err != nil {
		return err
	}
	defer f.Close()

	var allLines []string
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for sc.Scan() {
		allLines = append(allLines, sc.Text())
	}
	if err := sc.Err(); err != nil {
		return err
	}

	start := len(allLines) - n
	if start < 0 {
		start = 0
	}
	for _, line := range allLines[start:] {
		_, _ = os.Stdout.WriteString(line + "\n")
	}

	if !follow {
		return nil
	}

	offset, err := f.Seek(0, io.SeekCurrent)
	if err != nil {
		return err
	}
	buf := make([]byte, 4096)
	for {
		time.Sleep(250 * time.Millisecond)
		if _, err := f.Seek(offset, io.SeekStart); err != nil {
			return err
		}
		for {
			nr, rerr := f.Read(buf)
			if nr > 0 {
				_, _ = os.Stdout.Write(buf[:nr])
				offset += int64(nr)
			}
			if rerr != nil {
				break
			}
		}
	}
}
