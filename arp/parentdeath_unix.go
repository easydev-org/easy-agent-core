//go:build !windows

package arp

import (
	"os"
	"strconv"
	"syscall"
)

// WatchParentDeath ties this process's lifetime to the launcher that started
// it. When the launcher sets EASY_AGENT_DEATH_FD (an inherited pipe read end
// whose write end only the launcher holds), EOF means the launcher exited —
// even if it was SIGKILLed — and the whole process group is killed
// (SIGKILL to -pgid), taking child processes such as the browser with it.
//
// This is the portable fallback for platforms without a kernel parent-death
// primitive (macOS, and Linux without bwrap/PDEATHSIG). On Windows the
// launcher uses a Job Object (KILL_ON_JOB_CLOSE) instead and this is a no-op.
func WatchParentDeath() {
	fdStr := os.Getenv("EASY_AGENT_DEATH_FD")
	if fdStr == "" {
		return
	}
	fd, err := strconv.Atoi(fdStr)
	if err != nil || fd < 3 {
		return
	}
	f := os.NewFile(uintptr(fd), "easy-agent-death")
	if f == nil {
		return
	}
	go func() {
		buf := make([]byte, 1)
		for {
			n, err := f.Read(buf)
			if n > 0 {
				// the launcher sends a byte only on graceful shutdown; wait for
				// EOF (or a second read failure) before tearing down
				continue
			}
			if err != nil {
				break
			}
		}
		// Launcher is gone: kill our whole process group (ourselves + any
		// children like Firefox) so nothing is left behind.
		pid := os.Getpid()
		_ = syscall.Kill(-pid, syscall.SIGKILL)
		os.Exit(1)
	}()
}
