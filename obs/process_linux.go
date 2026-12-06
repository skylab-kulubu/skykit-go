package obs

import (
	"bytes"
	"os"
	"strconv"
	"strings"
	"syscall"
)

// userHZ is the kernel's clock tick for /proc's times: 100 on every Linux
// a service runs on (sysconf(_SC_CLK_TCK); client_golang's procfs assumes
// it too).
const userHZ = 100

// readProcess reads /proc/self/stat (CPU time, start time, memory),
// /proc/stat (boot time), /proc/self/fd and the file descriptor limit.
func readProcess() process {
	p := process{startTime: float64(processStart.UnixNano()) / 1e9}
	if raw, err := os.ReadFile("/proc/self/stat"); err == nil {
		// The command (field 2) is in parentheses and may hold spaces:
		// the fields after it start past the last ')'.
		if i := bytes.LastIndexByte(raw, ')'); i > 0 && i+2 < len(raw) {
			fields := strings.Fields(string(raw[i+2:]))
			// fields[0] is field 3 (state): utime is field 14, stime 15,
			// starttime 22, vsize 23, rss 24.
			if len(fields) > 21 {
				utime, err1 := strconv.ParseFloat(fields[11], 64)
				stime, err2 := strconv.ParseFloat(fields[12], 64)
				if err1 == nil && err2 == nil {
					p.cpuSeconds, p.cpuOK = (utime+stime)/userHZ, true
				}
				vsize, err1 := strconv.ParseFloat(fields[20], 64)
				rss, err2 := strconv.ParseFloat(fields[21], 64)
				if err1 == nil && err2 == nil {
					p.virtualBytes, p.residentBytes, p.memoryOK = vsize, rss*float64(os.Getpagesize()), true
				}
				if start, err := strconv.ParseFloat(fields[19], 64); err == nil {
					if boot, ok := bootTime(); ok {
						p.startTime = boot + start/userHZ
					}
				}
			}
		}
	}
	if entries, err := os.ReadDir("/proc/self/fd"); err == nil {
		p.openFDs, p.fdsOK = float64(len(entries)), true
	}
	var limit syscall.Rlimit
	if syscall.Getrlimit(syscall.RLIMIT_NOFILE, &limit) == nil {
		p.maxFDs, p.maxFDsOK = float64(limit.Cur), true
	}
	return p
}

// bootTime is /proc/stat's btime, the boot's Unix time in seconds.
func bootTime() (float64, bool) {
	raw, err := os.ReadFile("/proc/stat")
	if err != nil {
		return 0, false
	}
	for line := range strings.SplitSeq(string(raw), "\n") {
		if rest, ok := strings.CutPrefix(line, "btime "); ok {
			boot, err := strconv.ParseFloat(strings.TrimSpace(rest), 64)
			return boot, err == nil
		}
	}
	return 0, false
}
