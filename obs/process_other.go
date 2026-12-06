//go:build !unix

package obs

// readProcess is the start time alone: the package's initialization.
func readProcess() process {
	return process{startTime: float64(processStart.UnixNano()) / 1e9}
}
