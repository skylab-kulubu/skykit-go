package obs

import (
	"runtime"
	"strings"
	"time"

	"github.com/skylab-kulubu/skykit-go/internal/prom"
)

// processStart is when the package was initialized: the process's start
// time where the system does not say it (Linux does, processStartTime).
var processStart = time.Now()

// RuntimePrometheus is the Go runtime's and the process's families in
// Prometheus' text format, under the names client_golang's Go and process
// collectors use (so dashboards made for them work), without the library:
//
//	go_info{version}, go_goroutines, go_threads, go_sched_gomaxprocs_threads,
//	go_gc_duration_seconds (summary: count and sum, no quantiles),
//	go_memstats_* (alloc, heap, stack, sys, mallocs, frees, next GC, last GC),
//	process_cpu_seconds_total, process_start_time_seconds,
//	process_resident_memory_bytes, process_virtual_memory_bytes,
//	process_open_fds, process_max_fds.
//
// The memory, file descriptor and start time families are read from /proc
// on Linux; elsewhere (a developer's Mac) only those the system gives
// portably are written. It reads runtime.ReadMemStats, which stops the
// world for a few microseconds: once per scrape is nothing.
func RuntimePrometheus() string {
	var b strings.Builder
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	threads, _ := runtime.ThreadCreateProfile(nil)

	prom.Family(&b, "go_info", "gauge", "Information about the Go environment.")
	prom.Sample(&b, "go_info", 1, "version", runtime.Version())
	gauge(&b, "go_goroutines", "Number of goroutines that currently exist.", float64(runtime.NumGoroutine()))
	gauge(&b, "go_threads", "Number of OS threads created.", float64(threads))
	gauge(&b, "go_sched_gomaxprocs_threads", "The current runtime.GOMAXPROCS setting.", float64(runtime.GOMAXPROCS(0)))

	prom.Family(&b, "go_gc_duration_seconds", "summary", "A summary of the wall-time pause (stop-the-world) duration in garbage collection cycles.")
	prom.Float(&b, "go_gc_duration_seconds_sum", float64(m.PauseTotalNs)/1e9)
	prom.Sample(&b, "go_gc_duration_seconds_count", int64(m.NumGC))

	gauge(&b, "go_memstats_alloc_bytes", "Number of bytes allocated in heap and currently in use.", float64(m.Alloc))
	counter(&b, "go_memstats_alloc_bytes_total", "Total number of bytes allocated in heap until now, even if released already.", float64(m.TotalAlloc))
	gauge(&b, "go_memstats_sys_bytes", "Number of bytes obtained from system.", float64(m.Sys))
	counter(&b, "go_memstats_mallocs_total", "Total number of heap objects allocated.", float64(m.Mallocs))
	counter(&b, "go_memstats_frees_total", "Total number of heap objects frees.", float64(m.Frees))
	gauge(&b, "go_memstats_heap_alloc_bytes", "Number of heap bytes allocated and currently in use.", float64(m.HeapAlloc))
	gauge(&b, "go_memstats_heap_sys_bytes", "Number of heap bytes obtained from system.", float64(m.HeapSys))
	gauge(&b, "go_memstats_heap_idle_bytes", "Number of heap bytes waiting to be used.", float64(m.HeapIdle))
	gauge(&b, "go_memstats_heap_inuse_bytes", "Number of heap bytes that are in use.", float64(m.HeapInuse))
	gauge(&b, "go_memstats_heap_released_bytes", "Number of heap bytes released to OS.", float64(m.HeapReleased))
	gauge(&b, "go_memstats_heap_objects", "Number of currently allocated objects.", float64(m.HeapObjects))
	gauge(&b, "go_memstats_stack_inuse_bytes", "Number of bytes obtained from system for stack allocator in non-CGO environments.", float64(m.StackInuse))
	gauge(&b, "go_memstats_stack_sys_bytes", "Number of bytes obtained from system for stack allocator.", float64(m.StackSys))
	gauge(&b, "go_memstats_gc_sys_bytes", "Number of bytes used for garbage collection system metadata.", float64(m.GCSys))
	gauge(&b, "go_memstats_next_gc_bytes", "Number of heap bytes when next garbage collection will take place.", float64(m.NextGC))
	gauge(&b, "go_memstats_last_gc_time_seconds", "Number of seconds since 1970 of last garbage collection.", float64(m.LastGC)/1e9)

	p := readProcess()
	if p.cpuOK {
		counter(&b, "process_cpu_seconds_total", "Total user and system CPU time spent in seconds.", p.cpuSeconds)
	}
	gauge(&b, "process_start_time_seconds", "Start time of the process since unix epoch in seconds.", p.startTime)
	if p.memoryOK {
		gauge(&b, "process_resident_memory_bytes", "Resident memory size in bytes.", p.residentBytes)
		gauge(&b, "process_virtual_memory_bytes", "Virtual memory size in bytes.", p.virtualBytes)
	}
	if p.fdsOK {
		gauge(&b, "process_open_fds", "Number of open file descriptors.", p.openFDs)
	}
	if p.maxFDsOK {
		gauge(&b, "process_max_fds", "Maximum number of open file descriptors.", p.maxFDs)
	}
	return b.String()
}

// process is what the system tells of the process; a family whose OK is
// false is not written.
type process struct {
	cpuSeconds                  float64
	cpuOK                       bool
	startTime                   float64
	residentBytes, virtualBytes float64
	memoryOK                    bool
	openFDs                     float64
	fdsOK                       bool
	maxFDs                      float64
	maxFDsOK                    bool
}

func gauge(b *strings.Builder, name, help string, value float64) {
	prom.Family(b, name, "gauge", help)
	prom.Float(b, name, value)
}

func counter(b *strings.Builder, name, help string, value float64) {
	prom.Family(b, name, "counter", help)
	prom.Float(b, name, value)
}
