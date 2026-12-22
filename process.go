package metrik

import "time"

// processStart is stamped at program startup (a package-level var
// initializer runs before main), and stands in for the process's actual
// exec(2) time for ProcessMetrics.startTimeSeconds -- the gap between the OS
// starting the process and the Go runtime reaching this line is not worth
// the /proc/stat parsing (boot time) plus /proc/self/stat parsing (start
// ticks since boot) it would take to read the OS's own answer.
var processStart = time.Now()

// ProcessMetrics reports metrics about this OS process -- CPU time, memory,
// I/O, page faults, file descriptors -- modeled on github.com/VictoriaMetrics/metrics's
// WriteProcessMetrics (MIT licensed:
// https://github.com/VictoriaMetrics/metrics/blob/master/LICENSE), read the
// same way: getrusage(2) and getrlimit(2) plus /proc/self/status,
// /proc/self/io and /proc/self/fd. Ported
// rather than imported for the same reason as Counter/Gauge -- see the
// package doc comment.
//
// Every metric lives on its own Set (ProcessMetrics.Set), separate from
// whatever Set the caller's own metrics live on: export it like any other,
// e.g. a second metrik/remotewrite.Pusher for pm.Set pushed to the
// same pushURL as the caller's own -- a Pusher only ever adds to its own
// pushURL's queue, so pushing two Sets to one URL merges them on the wire.
//
// PollValues refreshes Set with this process's current values; a fresh
// ProcessMetrics reports zero for everything else until the first call.
//
// Linux only -- see process_linux.go/process_other.go. The six
// process_pressure_* metrics VictoriaMetrics/metrics also exposes (cgroup v2
// PSI, from /sys/fs/cgroup/.../*.pressure) are deliberately not included:
// finding this process's own cgroup path (/proc/self/cgroup) and reading
// pressure files that may not exist at all outside a cgroup v2 host adds a
// second, more fragile OS surface for metrics of dubious value on a single
// embedded controller that isn't itself under a cgroup memory/cpu/io limit.
type ProcessMetrics struct {
	Set *Set

	cpuSecondsUser   *FloatCounter
	cpuSecondsSystem *FloatCounter
	cpuSecondsTotal  *FloatCounter
	majorPagefaults  *Counter
	minorPagefaults  *Counter

	residentMemory       *Gauge
	residentMemoryPeak   *Gauge
	residentMemoryAnon   *Gauge
	residentMemoryFile   *Gauge
	residentMemoryShared *Gauge
	virtualMemory        *Gauge
	virtualMemoryPeak    *Gauge
	numThreads           *Gauge
	startTimeSeconds     *Gauge
	openFDs              *Gauge
	maxFDs               *Gauge

	ioReadBytes           *Counter
	ioWrittenBytes        *Counter
	ioReadSyscalls        *Counter
	ioWriteSyscalls       *Counter
	ioStorageReadBytes    *Counter
	ioStorageWrittenBytes *Counter
}

// NewProcessMetrics creates a ProcessMetrics with its own Set and every
// series registered (at zero, except startTimeSeconds). Call PollValues to
// fill them in before the first push.
func NewProcessMetrics() *ProcessMetrics {
	s := NewSet()
	pm := &ProcessMetrics{
		Set: s,

		cpuSecondsUser:   s.NewFloatCounter("process_cpu_seconds_user_total"),
		cpuSecondsSystem: s.NewFloatCounter("process_cpu_seconds_system_total"),
		cpuSecondsTotal:  s.NewFloatCounter("process_cpu_seconds_total"),
		majorPagefaults:  s.NewCounter("process_major_pagefaults_total"),
		minorPagefaults:  s.NewCounter("process_minor_pagefaults_total"),

		residentMemory:       s.NewGauge("process_resident_memory_bytes"),
		residentMemoryPeak:   s.NewGauge("process_resident_memory_peak_bytes"),
		residentMemoryAnon:   s.NewGauge("process_resident_memory_anon_bytes"),
		residentMemoryFile:   s.NewGauge("process_resident_memory_file_bytes"),
		residentMemoryShared: s.NewGauge("process_resident_memory_shared_bytes"),
		virtualMemory:        s.NewGauge("process_virtual_memory_bytes"),
		virtualMemoryPeak:    s.NewGauge("process_virtual_memory_peak_bytes"),
		numThreads:           s.NewGauge("process_num_threads"),
		startTimeSeconds:     s.NewGauge("process_start_time_seconds"),
		openFDs:              s.NewGauge("process_open_fds"),
		maxFDs:               s.NewGauge("process_max_fds"),

		ioReadBytes:           s.NewCounter("process_io_read_bytes_total"),
		ioWrittenBytes:        s.NewCounter("process_io_written_bytes_total"),
		ioReadSyscalls:        s.NewCounter("process_io_read_syscalls_total"),
		ioWriteSyscalls:       s.NewCounter("process_io_write_syscalls_total"),
		ioStorageReadBytes:    s.NewCounter("process_io_storage_read_bytes_total"),
		ioStorageWrittenBytes: s.NewCounter("process_io_storage_written_bytes_total"),
	}
	// Fixed for the life of the process -- set once here rather than on
	// every PollValues call.
	pm.startTimeSeconds.Set(float64(processStart.Unix()))
	return pm
}
