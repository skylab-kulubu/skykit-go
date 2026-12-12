package obs

import (
	"fmt"
	"math"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"
)

// runtimeSamples reads the runtime's unlabelled, finite samples.
func runtimeSamples(out string) (map[string]float64, error) {
	got := map[string]float64{}
	for line := range strings.SplitSeq(out, "\n") {
		if line == "" || strings.HasPrefix(line, "#") || strings.Contains(line, "{") {
			continue
		}
		name, value, _ := strings.Cut(line, " ")
		n, err := strconv.ParseFloat(value, 64)
		if err != nil || math.IsNaN(n) || math.IsInf(n, 0) {
			return nil, fmt.Errorf("invalid sample %q", line)
		}
		got[name] = n
	}
	// A new process may not have consumed a full CPU tick yet.
	if cpu, present := got["process_cpu_seconds_total"]; !present || cpu < 0 {
		return nil, fmt.Errorf("process_cpu_seconds_total = %v (present %t)", cpu, present)
	}
	return got, nil
}

func TestRuntimeSamplesCPU(t *testing.T) {
	for _, tc := range []struct {
		line  string
		valid bool
	}{
		{"process_cpu_seconds_total 0", true},
		{"process_cpu_seconds_total 0.01", true},
		{"process_start_time_seconds 1", false},
		{"process_cpu_seconds_total bad", false},
		{"process_cpu_seconds_total -1", false},
		{"process_cpu_seconds_total NaN", false},
		{"process_cpu_seconds_total +Inf", false},
		{"process_cpu_seconds_total -Inf", false},
	} {
		if _, err := runtimeSamples(tc.line); (err == nil) != tc.valid {
			t.Errorf("%q returned %v, want valid %t", tc.line, err, tc.valid)
		}
	}
}

func TestRuntimePrometheus(t *testing.T) {
	out := RuntimePrometheus()
	got, err := runtimeSamples(out)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{
		"go_goroutines", "go_threads", "go_sched_gomaxprocs_threads", "go_memstats_alloc_bytes", "go_memstats_sys_bytes",
		"go_memstats_heap_inuse_bytes", "go_memstats_heap_objects", "go_memstats_mallocs_total", "go_memstats_next_gc_bytes",
		"process_start_time_seconds", "process_max_fds",
	} {
		if got[name] <= 0 {
			t.Errorf("%s = %v", name, got[name])
		}
	}
	if !strings.Contains(out, `go_info{version="`+runtime.Version()+`"} 1`) || !strings.Contains(out, "# TYPE go_gc_duration_seconds summary\n") {
		t.Fatalf("go_info or the GC summary is missing:\n%s", out)
	}
	if start := got["process_start_time_seconds"]; start > float64(time.Now().Unix())+1 || start < float64(time.Now().Add(-24*time.Hour).Unix()) {
		t.Fatalf("process_start_time_seconds = %v", start)
	}
	// Linux (the services, CI) reads the memory and the descriptors from
	// /proc; elsewhere they are left out rather than guessed.
	linux := runtime.GOOS == "linux"
	for _, name := range []string{"process_resident_memory_bytes", "process_virtual_memory_bytes", "process_open_fds"} {
		_, present := got[name]
		if present != linux || (linux && got[name] <= 0) {
			t.Errorf("%s = %v (present %v) on %s", name, got[name], present, runtime.GOOS)
		}
	}
	// Every family has its TYPE line.
	for name := range got {
		family := strings.TrimSuffix(strings.TrimSuffix(name, "_sum"), "_count")
		if !strings.Contains(out, "# TYPE "+family+" ") {
			t.Errorf("%s has no TYPE line", name)
		}
	}
}
