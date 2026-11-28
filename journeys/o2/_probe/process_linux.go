package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"sync"
	"syscall"
	"time"
	"unsafe"
)

const (
	launchLimit = 10 * time.Second
	stepLimit   = 5 * time.Second
	actionLimit = 100 * time.Second
	logLimit    = 24 << 10
)

type child struct {
	process *os.Process
	done    chan struct{}

	// The wait goroutine publishes these before closing done.
	err        error
	cleanupErr error

	groupOnce sync.Once
	groupErr  error
}

func startChild(cmd *exec.Cmd, path string) (*child, error) {
	log, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return nil, err
	}
	cmd.Stderr = log
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	startErr := cmd.Start()
	closeErr := log.Close()
	if startErr != nil {
		return nil, errors.Join(startErr, closeErr)
	}
	p := &child{process: cmd.Process, done: make(chan struct{})}
	go func() {
		p.cleanupErr = p.waitForExit()
		p.err = cmd.Wait()
		close(p.done)
	}()
	return p, closeErr
}

func (p *child) waitForExit() error {
	// Keep the leader unreaped until its group is cleaned up so the PID
	// cannot be reused for a different group. Chromium can have subprocesses
	// still running after a startup crash or a forced shutdown.
	const pPID = 1
	var info [16]uint64 // Linux siginfo_t is 128 bytes.
	for {
		_, _, err := syscall.Syscall6(syscall.SYS_WAITID, pPID, uintptr(p.process.Pid),
			uintptr(unsafe.Pointer(&info)), syscall.WEXITED|syscall.WNOWAIT, 0, 0)
		switch err {
		case syscall.EINTR:
			continue
		case 0:
			return p.killGroup()
		default:
			// Without an exit observation, fall back to the process handle.
			// Once this runs, a racing timeout also avoids the numeric PGID.
			p.groupOnce.Do(func() {
				if err := p.process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
					p.groupErr = err
				}
			})
			return errors.Join(fmt.Errorf("observe PID %d exit without reaping: %w", p.process.Pid, err), p.groupErr)
		}
	}
}

func (p *child) killGroup() error {
	p.groupOnce.Do(func() {
		if err := syscall.Kill(-p.process.Pid, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
			p.groupErr = fmt.Errorf("kill process group %d: %w", p.process.Pid, err)
		}
	})
	return p.groupErr
}

func (p *child) exited() bool {
	select {
	case <-p.done:
		return true
	default:
		return false
	}
}

// Bog must be alive when SIGTERM is requested and exit zero in the grace period.
// Browser cleanup can follow a successful Browser.close or a failed launch.
func (p *child) stop(grace time.Duration, requireClean bool) error {
	if p.exited() {
		if requireClean {
			return errors.Join(fmt.Errorf("process exited before SIGTERM (wait result %v)", p.err), p.cleanupErr)
		}
		return p.cleanupErr
	}
	signalErr := p.process.Signal(syscall.SIGTERM)
	if errors.Is(signalErr, os.ErrProcessDone) && !requireClean {
		signalErr = nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), grace)
	defer cancel()
	select {
	case <-p.done:
		if requireClean {
			return errors.Join(signalErr, p.err, p.cleanupErr)
		}
		// SIGTERM is the fallback for Chromium when the pipe is closed.
		return errors.Join(signalErr, p.cleanupErr)
	case <-ctx.Done():
		killErr := p.killGroup()
		timer := time.NewTimer(stepLimit)
		defer timer.Stop()
		timeoutErr := fmt.Errorf("PID %d did not exit within the SIGTERM grace period", p.process.Pid)
		select {
		case <-p.done:
			return errors.Join(signalErr, timeoutErr, killErr, p.cleanupErr)
		case <-timer.C:
			return errors.Join(signalErr, timeoutErr, killErr, fmt.Errorf("PID %d was not reaped after SIGKILL", p.process.Pid))
		}
	}
}

func logTail(path string) ([]byte, error) {
	log, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	info, err := log.Stat()
	if err != nil {
		return nil, errors.Join(err, log.Close())
	}
	if info.Size() > logLimit {
		_, err = log.Seek(-logLimit, io.SeekEnd)
		if err != nil {
			return nil, errors.Join(err, log.Close())
		}
	}
	data, err := io.ReadAll(io.LimitReader(log, logLimit))
	return data, errors.Join(err, log.Close())
}
