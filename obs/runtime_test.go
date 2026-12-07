package obs

import (
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"
)

// samples reads a text exposition's sample lines without labels.
func samples(out string) map[string]float64 {
	got := map[string]float64{}
	for line := range strings.SplitSeq(out, "\n") {
		if line == "" || strings.HasPrefix(line, "#") || strings.Contains(line, "{") {
			continue
		}
		name, value, _ := strings.Cut(line, " ")
		got[name], _ = strconv.ParseFloat(value, 64)
	}
	return got
}

func TestRuntimePrometheus(t *testing.T) {
	out := RuntimePrometheus()
	got := samples(out)
	for _, name := range []string{
		"go_goroutines", "go_threads", "go_sched_gomaxprocs_threads", "go_memstats_alloc_bytes", "go_memstats_sys_bytes",
		"go_memstats_heap_inuse_bytes", "go_memstats_heap_objects", "go_memstats_mallocs_total", "go_memstats_next_gc_bytes",
		"process_cpu_seconds_total", "process_start_time_seconds", "process_max_fds",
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
