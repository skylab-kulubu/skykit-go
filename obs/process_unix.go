//go:build unix && !linux

package obs

import "syscall"

// readProcess is what the system gives portably: the CPU time, and the
// file descriptor limit; the start time is the package's initialization.
func readProcess() process {
	p := process{startTime: float64(processStart.UnixNano()) / 1e9}
	var usage syscall.Rusage
	if syscall.Getrusage(syscall.RUSAGE_SELF, &usage) == nil {
		p.cpuSeconds = float64(usage.Utime.Sec) + float64(usage.Utime.Usec)/1e6 +
			float64(usage.Stime.Sec) + float64(usage.Stime.Usec)/1e6
		p.cpuOK = true
	}
	var limit syscall.Rlimit
	if syscall.Getrlimit(syscall.RLIMIT_NOFILE, &limit) == nil {
		p.maxFDs, p.maxFDsOK = float64(limit.Cur), true
	}
	return p
}
