package metrik

import (
	"runtime"
	"runtime/metrics"
)

// GoMetrics reports metrics about the Go runtime itself -- heap, GC,
// scheduler -- modeled on github.com/VictoriaMetrics/metrics's
// WriteGoMetrics (MIT licensed:
// https://github.com/VictoriaMetrics/metrics/blob/master/LICENSE). Ported
// rather than imported for the same reason as Counter/Gauge -- see the
// package doc comment (set.go). Portable: everything here comes from
// runtime.ReadMemStats and the stdlib runtime/metrics package, no OS-specific
// reads.
//
// Every metric lives on its own Set (GoMetrics.Set), separate from whatever
// Set the caller's own metrics live on -- see ProcessMetrics for how to
// export it alongside them.
//
// PollValues refreshes Set with the runtime's current values; a fresh
// GoMetrics reports zero for everything until the first call.
//
// Two metrics VictoriaMetrics/metrics exposes here, go_sched_latencies_seconds
// and go_gc_pauses_seconds, are deliberately not included: runtime/metrics
// reports both as a Float64Histogram, cumulative since process start, on
// bucket boundaries the runtime itself picks and can change between Go
// versions, while this package's Histogram counts observations one by one
// into bounds the caller picks -- re-bucketing a cumulative snapshot into
// per-poll deltas smeared across an assumed distribution is real
// engineering, not a two-line addition. Left out until something actually
// needs the distribution rather than just its two current uses --
// scheduling and GC pause latency -- for which go_gc_cpu_seconds_total (GC
// pause time is part of GC CPU time) already gives a cumulative signal.
type GoMetrics struct {
	Set *Set

	// go_memstats_* -- see runtime.MemStats for what each field means; the
	// names below are the exact field this series mirrors.
	memstatsAllocBytes       *Gauge   // HeapAlloc
	memstatsAllocBytesTotal  *Counter // TotalAlloc
	memstatsBuckHashSysBytes *Gauge   // BuckHashSys
	memstatsFreesTotal       *Counter // Frees
	memstatsGCCPUFraction    *Gauge   // GCCPUFraction
	memstatsGCSysBytes       *Gauge   // GCSys
	memstatsHeapIdleBytes    *Gauge   // HeapIdle
	memstatsHeapInuseBytes   *Gauge   // HeapInuse
	memstatsHeapObjects      *Gauge   // HeapObjects
	memstatsHeapReleased     *Gauge   // HeapReleased
	memstatsHeapSysBytes     *Gauge   // HeapSys
	memstatsLastGCTime       *Gauge   // LastGC, converted to seconds
	memstatsLookupsTotal     *Counter // Lookups
	memstatsMallocsTotal     *Counter // Mallocs
	memstatsMCacheInuse      *Gauge   // MCacheInuse
	memstatsMCacheSys        *Gauge   // MCacheSys
	memstatsMSpanInuse       *Gauge   // MSpanInuse
	memstatsMSpanSys         *Gauge   // MSpanSys
	memstatsNextGCBytes      *Gauge   // NextGC
	memstatsOtherSysBytes    *Gauge   // OtherSys
	memstatsStackInuse       *Gauge   // StackInuse
	memstatsStackSys         *Gauge   // StackSys
	memstatsSysBytes         *Gauge   // Sys

	cgoCallsCount *Counter
	cpuCount      *Gauge
	goroutines    *Gauge

	gcCPUSecondsTotal       *FloatCounter
	gcMarkAssistCPUSeconds  *FloatCounter
	scavengeCPUSecondsTotal *FloatCounter
	mutexWaitSecondsTotal   *FloatCounter
	memLimitBytes           *Gauge
}

// goRuntimeMetrics is read fresh on every PollValues call -- the
// runtime/metrics names must line up 1:1 with the switch in PollValues.
var goRuntimeMetrics = []string{
	"/cpu/classes/gc/total:cpu-seconds",
	"/cpu/classes/gc/mark/assist:cpu-seconds",
	"/cpu/classes/scavenge/total:cpu-seconds",
	"/sync/mutex/wait/total:seconds",
	"/gc/gomemlimit:bytes",
}

// NewGoMetrics creates a GoMetrics with its own Set and every series
// registered at zero. Call PollValues to fill them in before the first push.
func NewGoMetrics() *GoMetrics {
	s := NewSet()
	return &GoMetrics{
		Set: s,

		memstatsAllocBytes:       s.NewGauge("go_memstats_alloc_bytes"),
		memstatsAllocBytesTotal:  s.NewCounter("go_memstats_alloc_bytes_total"),
		memstatsBuckHashSysBytes: s.NewGauge("go_memstats_buck_hash_sys_bytes"),
		memstatsFreesTotal:       s.NewCounter("go_memstats_frees_total"),
		memstatsGCCPUFraction:    s.NewGauge("go_memstats_gc_cpu_fraction"),
		memstatsGCSysBytes:       s.NewGauge("go_memstats_gc_sys_bytes"),
		memstatsHeapIdleBytes:    s.NewGauge("go_memstats_heap_idle_bytes"),
		memstatsHeapInuseBytes:   s.NewGauge("go_memstats_heap_inuse_bytes"),
		memstatsHeapObjects:      s.NewGauge("go_memstats_heap_objects"),
		memstatsHeapReleased:     s.NewGauge("go_memstats_heap_released_bytes"),
		memstatsHeapSysBytes:     s.NewGauge("go_memstats_heap_sys_bytes"),
		memstatsLastGCTime:       s.NewGauge("go_memstats_last_gc_time_seconds"),
		memstatsLookupsTotal:     s.NewCounter("go_memstats_lookups_total"),
		memstatsMallocsTotal:     s.NewCounter("go_memstats_mallocs_total"),
		memstatsMCacheInuse:      s.NewGauge("go_memstats_mcache_inuse_bytes"),
		memstatsMCacheSys:        s.NewGauge("go_memstats_mcache_sys_bytes"),
		memstatsMSpanInuse:       s.NewGauge("go_memstats_mspan_inuse_bytes"),
		memstatsMSpanSys:         s.NewGauge("go_memstats_mspan_sys_bytes"),
		memstatsNextGCBytes:      s.NewGauge("go_memstats_next_gc_bytes"),
		memstatsOtherSysBytes:    s.NewGauge("go_memstats_other_sys_bytes"),
		memstatsStackInuse:       s.NewGauge("go_memstats_stack_inuse_bytes"),
		memstatsStackSys:         s.NewGauge("go_memstats_stack_sys_bytes"),
		memstatsSysBytes:         s.NewGauge("go_memstats_sys_bytes"),

		cgoCallsCount: s.NewCounter("go_cgo_calls_count"),
		cpuCount:      s.NewGauge("go_cpu_count"),
		goroutines:    s.NewGauge("go_goroutines"),

		gcCPUSecondsTotal:       s.NewFloatCounter("go_gc_cpu_seconds_total"),
		gcMarkAssistCPUSeconds:  s.NewFloatCounter("go_gc_mark_assist_cpu_seconds_total"),
		scavengeCPUSecondsTotal: s.NewFloatCounter("go_scavenge_cpu_seconds_total"),
		mutexWaitSecondsTotal:   s.NewFloatCounter("go_mutex_wait_seconds_total"),
		memLimitBytes:           s.NewGauge("go_memlimit_bytes"),
	}
}

// PollValues refreshes g.Set with the Go runtime's current values.
func (g *GoMetrics) PollValues() {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)

	g.memstatsAllocBytes.Set(float64(ms.HeapAlloc))
	g.memstatsAllocBytesTotal.Set(ms.TotalAlloc)
	g.memstatsBuckHashSysBytes.Set(float64(ms.BuckHashSys))
	g.memstatsFreesTotal.Set(ms.Frees)
	g.memstatsGCCPUFraction.Set(ms.GCCPUFraction)
	g.memstatsGCSysBytes.Set(float64(ms.GCSys))
	g.memstatsHeapIdleBytes.Set(float64(ms.HeapIdle))
	g.memstatsHeapInuseBytes.Set(float64(ms.HeapInuse))
	g.memstatsHeapObjects.Set(float64(ms.HeapObjects))
	g.memstatsHeapReleased.Set(float64(ms.HeapReleased))
	g.memstatsHeapSysBytes.Set(float64(ms.HeapSys))
	g.memstatsLastGCTime.Set(float64(ms.LastGC) / 1e9)
	g.memstatsLookupsTotal.Set(ms.Lookups)
	g.memstatsMallocsTotal.Set(ms.Mallocs)
	g.memstatsMCacheInuse.Set(float64(ms.MCacheInuse))
	g.memstatsMCacheSys.Set(float64(ms.MCacheSys))
	g.memstatsMSpanInuse.Set(float64(ms.MSpanInuse))
	g.memstatsMSpanSys.Set(float64(ms.MSpanSys))
	g.memstatsNextGCBytes.Set(float64(ms.NextGC))
	g.memstatsOtherSysBytes.Set(float64(ms.OtherSys))
	g.memstatsStackInuse.Set(float64(ms.StackInuse))
	g.memstatsStackSys.Set(float64(ms.StackSys))
	g.memstatsSysBytes.Set(float64(ms.Sys))

	g.cgoCallsCount.Set(uint64(runtime.NumCgoCall()))
	g.cpuCount.Set(float64(runtime.NumCPU()))
	g.goroutines.Set(float64(runtime.NumGoroutine()))

	samples := make([]metrics.Sample, len(goRuntimeMetrics))
	for i, name := range goRuntimeMetrics {
		samples[i].Name = name
	}
	metrics.Read(samples)
	for _, s := range samples {
		switch s.Name {
		case "/cpu/classes/gc/total:cpu-seconds":
			g.gcCPUSecondsTotal.Set(floatValue(s.Value))
		case "/cpu/classes/gc/mark/assist:cpu-seconds":
			g.gcMarkAssistCPUSeconds.Set(floatValue(s.Value))
		case "/cpu/classes/scavenge/total:cpu-seconds":
			g.scavengeCPUSecondsTotal.Set(floatValue(s.Value))
		case "/sync/mutex/wait/total:seconds":
			g.mutexWaitSecondsTotal.Set(floatValue(s.Value))
		case "/gc/gomemlimit:bytes":
			g.memLimitBytes.Set(floatValue(s.Value))
		}
	}
}

// floatValue reads v as a float64 regardless of whether the runtime reported
// it as KindFloat64 or KindUint64 -- go_memlimit_bytes is a uint64 sample,
// the four *_seconds ones are float64, and this package reports both as a
// Gauge/FloatCounter. Kinds runtime/metrics didn't recognize (KindBad, e.g.
// a name retired by a future Go release) read back as 0 rather than
// panicking -- Value.Float64()/Uint64() panic on the wrong kind.
func floatValue(v metrics.Value) float64 {
	switch v.Kind() {
	case metrics.KindUint64:
		return float64(v.Uint64())
	case metrics.KindFloat64:
		return v.Float64()
	default:
		return 0
	}
}
