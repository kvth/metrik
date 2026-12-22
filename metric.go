// Counter, FloatCounter and Gauge are ports of the identically-named types
// from github.com/VictoriaMetrics/metrics (Copyright (c) 2019 VictoriaMetrics,
// MIT licensed; its copyright and permission notice is in NOTICE).
//
// They're vendored here rather than imported so this module can export
// samples of its own shape (see Set.Snapshot) instead of VictoriaMetrics's
// own push path or Prometheus text -- see the package doc comment.
package metrik

import (
	"fmt"
	"math"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
)

// metric is anything a Set can hold: Counter, FloatCounter, Gauge or
// Histogram, each appending its samples under the name and labels it was
// registered with for Set.Snapshot.
type metric interface {
	appendSamples(out []Sample, nm *namedMetric, millis int64) []Sample
}

// scalar is a metric of a single value -- Counter, FloatCounter or Gauge --
// which is what Set.Value reads.
type scalar interface {
	value() float64
}

func appendScalar(out []Sample, nm *namedMetric, millis int64, v float64) []Sample {
	return append(out, Sample{Name: nm.name, Labels: nm.flatLabels, Value: v, Millis: millis})
}

// Counter is a cumulative counter. It may be used as a gauge if Dec and Set
// are called.
type Counter struct {
	n uint64
}

func (c *Counter) Inc()             { atomic.AddUint64(&c.n, 1) }
func (c *Counter) Dec()             { atomic.AddUint64(&c.n, ^uint64(0)) }
func (c *Counter) Add(n int)        { atomic.AddUint64(&c.n, uint64(n)) }
func (c *Counter) AddInt64(n int64) { atomic.AddUint64(&c.n, uint64(n)) }
func (c *Counter) Get() uint64      { return atomic.LoadUint64(&c.n) }
func (c *Counter) Set(n uint64)     { atomic.StoreUint64(&c.n, n) }

func (c *Counter) value() float64 { return float64(c.Get()) }

func (c *Counter) appendSamples(out []Sample, nm *namedMetric, millis int64) []Sample {
	return appendScalar(out, nm, millis, c.value())
}

// FloatCounter is a float64 counter guarded by a mutex. It may be used as a
// gauge if Add and Sub are called with negative/positive values.
type FloatCounter struct {
	mu sync.Mutex
	n  float64
}

func (fc *FloatCounter) Add(n float64) {
	fc.mu.Lock()
	fc.n += n
	fc.mu.Unlock()
}

func (fc *FloatCounter) Sub(n float64) {
	fc.mu.Lock()
	fc.n -= n
	fc.mu.Unlock()
}

func (fc *FloatCounter) Get() float64 {
	fc.mu.Lock()
	n := fc.n
	fc.mu.Unlock()
	return n
}

func (fc *FloatCounter) Set(n float64) {
	fc.mu.Lock()
	fc.n = n
	fc.mu.Unlock()
}

func (fc *FloatCounter) value() float64 { return fc.Get() }

func (fc *FloatCounter) appendSamples(out []Sample, nm *namedMetric, millis int64) []Sample {
	return appendScalar(out, nm, millis, fc.value())
}

// Gauge is a float64 gauge, manually driven by Set/Inc/Dec/Add. Zero value
// is usable.
type Gauge struct {
	valueBits uint64
}

func (g *Gauge) Get() float64 { return math.Float64frombits(atomic.LoadUint64(&g.valueBits)) }

func (g *Gauge) Set(v float64) { atomic.StoreUint64(&g.valueBits, math.Float64bits(v)) }

func (g *Gauge) Inc() { g.Add(1) }
func (g *Gauge) Dec() { g.Add(-1) }

func (g *Gauge) Add(fAdd float64) {
	for {
		n := atomic.LoadUint64(&g.valueBits)
		fNew := math.Float64frombits(n) + fAdd
		if atomic.CompareAndSwapUint64(&g.valueBits, n, math.Float64bits(fNew)) {
			return
		}
	}
}

func (g *Gauge) value() float64 { return g.Get() }

func (g *Gauge) appendSamples(out []Sample, nm *namedMetric, millis int64) []Sample {
	return appendScalar(out, nm, millis, g.value())
}

// Histogram counts observations into buckets of fixed upper bounds,
// Prometheus-style, the bounds the caller's: Snapshot reports it as
// name_bucket{le="<bound>"} per bound and le="+Inf", cumulative, then
// name_sum and name_count -- what histogram_quantile reads. Not a port of
// VictoriaMetrics/metrics's Histogram, whose buckets are its own log-scale
// vmrange ones rather than bounds the caller picks. A mutex rather than
// atomics, so a snapshot's buckets, sum and count always agree.
type Histogram struct {
	upperBounds []float64
	les         []string // upperBounds as le values, then "+Inf"

	mu     sync.Mutex
	counts []uint64 // per bucket of les, not cumulative
	sum    float64
}

// newHistogram panics unless upperBounds is strictly increasing, the same
// programmer error as an invalid name.
func newHistogram(upperBounds []float64) *Histogram {
	les := make([]string, 0, len(upperBounds)+1)
	for i, b := range upperBounds {
		if i > 0 && !(b > upperBounds[i-1]) {
			panic(fmt.Errorf("metrik: histogram bounds must be strictly increasing: %v", upperBounds))
		}
		les = append(les, strconv.FormatFloat(b, 'g', -1, 64))
	}
	return &Histogram{
		upperBounds: append([]float64(nil), upperBounds...),
		les:         append(les, "+Inf"),
		counts:      make([]uint64, len(upperBounds)+1),
	}
}

// Observe counts v in the bucket of the lowest bound it does not exceed.
func (h *Histogram) Observe(v float64) {
	i := sort.SearchFloat64s(h.upperBounds, v)
	h.mu.Lock()
	defer h.mu.Unlock()
	h.counts[i]++
	h.sum += v
}

func (h *Histogram) appendSamples(out []Sample, nm *namedMetric, millis int64) []Sample {
	h.mu.Lock()
	counts := append([]uint64(nil), h.counts...)
	sum := h.sum
	h.mu.Unlock()

	var cumulative uint64
	for i, n := range counts {
		cumulative += n
		out = append(out, Sample{Name: nm.name + "_bucket", Labels: withLe(nm.labels, h.les[i]), Value: float64(cumulative), Millis: millis})
	}
	return append(out,
		Sample{Name: nm.name + "_sum", Labels: nm.flatLabels, Value: sum, Millis: millis},
		Sample{Name: nm.name + "_count", Labels: nm.flatLabels, Value: float64(cumulative), Millis: millis})
}

// withLe is labels, sorted by name, flattened with le inserted where it
// sorts, so a bucket's labels are as sorted as every other Sample's.
func withLe(labels []label, le string) []string {
	out := make([]string, 0, 2*len(labels)+2)
	for _, l := range labels {
		if le != "" && l.name > "le" {
			out = append(out, "le", le)
			le = ""
		}
		out = append(out, l.name, l.value)
	}
	if le != "" {
		out = append(out, "le", le)
	}
	return out
}
