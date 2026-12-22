// Package metrik is a small, self-contained Prometheus-style metrics
// registry (Set, Counter, FloatCounter, Gauge -- modeled on
// github.com/VictoriaMetrics/metrics, see metric.go/set.go -- and Histogram,
// fixed buckets for histogram_quantile; no Summary, since nothing needs
// client-side quantiles) that only ever holds and reports values -- it has
// no opinion on how they leave the process.
//
// Set.Snapshot is the whole export surface: it returns every metric
// currently registered in a Set as a []Sample, stamped with the given
// millis. What happens to a Sample from there -- a Prometheus remote-write
// POST, the Prometheus text exposition format, anything else -- lives
// outside this package; see metrik/remotewrite, which this package
// never imports.
//
// Unlike VictoriaMetrics/metrics's single Prometheus-style name string
// (`foo{bar="baz"}`), every constructor here takes the bare name and its
// labels as separate arguments (`Set.NewCounter(name string, labels
// ...string)`, alternating name, value, name, value, ... slog-style): a
// label value never needs escaping or parsing back out of a combined
// string, since it is never embedded in one.
package metrik

import (
	"fmt"
	"sort"
	"strings"
	"sync"
)

// metric is anything a Set can hold -- see metric.go.

// namedMetric is one entry in a Set: its bare name, its labels sorted by
// name (canonical, so the same set of labels always looks the same
// regardless of the order New*/GetOrCreate* received them in) plus the same
// labels flattened for Snapshot/ListSeries (flatLabels, computed once here
// rather than on every call), the registry key derived from name and
// labels, and the metric itself.
type namedMetric struct {
	name       string
	labels     []label
	flatLabels []string
	key        string
	metric
}

func newNamedMetric(name string, labels []label, key string, m metric) *namedMetric {
	return &namedMetric{name: name, labels: labels, flatLabels: unpairLabels(labels), key: key, metric: m}
}

// Set is a registry of metrics, modeled on github.com/VictoriaMetrics/metrics's
// Set -- see the package doc comment for why it's a port rather than an
// import. Unlike that library there is no default/global Set: every metric
// is reached through one explicitly created with NewSet, and the only way to
// read them back out is Snapshot.
type Set struct {
	mu sync.Mutex
	m  map[string]*namedMetric
	a  []*namedMetric
}

// NewSet creates an empty registry.
func NewSet() *Set {
	return &Set{m: make(map[string]*namedMetric)}
}

// NewCounter registers and returns a new counter with the given name and
// labels -- name, value, name, value, ... alternating, slog-style. Panics if
// labels has an odd length, if name or a label name is empty, or if this
// exact (name, labels) is already registered in s.
func (s *Set) NewCounter(name string, labels ...string) *Counter {
	c := &Counter{}
	s.registerMetric(name, pairLabels(labels), c)
	return c
}

// GetOrCreateCounter returns the counter registered in s under (name,
// labels), creating it if s doesn't have one yet. Performance tip: prefer
// NewCounter where the (name, labels) pair is only ever created once.
func (s *Set) GetOrCreateCounter(name string, labels ...string) *Counter {
	pairs := pairLabels(labels)
	m := s.getOrCreate(name, pairs, func() metric { return &Counter{} })
	c, ok := m.(*Counter)
	if !ok {
		panic(fmt.Errorf("metrik: metric %s isn't a Counter, it is %T", describe(name, pairs), m))
	}
	return c
}

// NewFloatCounter is NewCounter for FloatCounter.
func (s *Set) NewFloatCounter(name string, labels ...string) *FloatCounter {
	c := &FloatCounter{}
	s.registerMetric(name, pairLabels(labels), c)
	return c
}

// GetOrCreateFloatCounter is GetOrCreateCounter for FloatCounter.
func (s *Set) GetOrCreateFloatCounter(name string, labels ...string) *FloatCounter {
	pairs := pairLabels(labels)
	m := s.getOrCreate(name, pairs, func() metric { return &FloatCounter{} })
	c, ok := m.(*FloatCounter)
	if !ok {
		panic(fmt.Errorf("metrik: metric %s isn't a FloatCounter, it is %T", describe(name, pairs), m))
	}
	return c
}

// NewGauge registers and returns a new gauge with the given name and labels
// -- name, value, name, value, ... alternating, slog-style.
func (s *Set) NewGauge(name string, labels ...string) *Gauge {
	g := &Gauge{}
	s.registerMetric(name, pairLabels(labels), g)
	return g
}

// NewHistogram registers and returns a new histogram with the given name,
// bucket upper bounds (strictly increasing; +Inf is implied) and labels --
// name, value, name, value, ... alternating, slog-style. Its series are
// name_bucket, name_sum and name_count; see Histogram.
func (s *Set) NewHistogram(name string, upperBounds []float64, labels ...string) *Histogram {
	h := newHistogram(upperBounds)
	s.registerMetric(name, pairLabels(labels), h)
	return h
}

// GetOrCreateGauge is GetOrCreateCounter for Gauge.
func (s *Set) GetOrCreateGauge(name string, labels ...string) *Gauge {
	pairs := pairLabels(labels)
	m := s.getOrCreate(name, pairs, func() metric { return &Gauge{} })
	g, ok := m.(*Gauge)
	if !ok {
		panic(fmt.Errorf("metrik: metric %s isn't a Gauge, it is %T", describe(name, pairs), m))
	}
	return g
}

// registerMetric registers m under (name, labels), panicking if either is
// malformed or this exact series is already taken -- mirrors
// VictoriaMetrics/metrics's NewCounter/NewGauge/..., which are for the
// (common) case where the caller knows the series is new.
func (s *Set) registerMetric(name string, labels []label, m metric) {
	sorted := normalizeLabels(name, labels)
	key := canonicalKey(name, sorted)
	nm := newNamedMetric(name, sorted, key, m)

	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.m[key]; ok {
		panic(fmt.Errorf("metrik: metric %s is already registered", describe(name, labels)))
	}
	s.m[key] = nm
	s.a = append(s.a, nm)
}

// getOrCreate returns the metric registered under (name, labels), creating
// it with newMetric if s doesn't have one yet. Double-checked: newMetric may
// run without the lock held, but only the winner of the second check is
// ever stored.
func (s *Set) getOrCreate(name string, labels []label, newMetric func() metric) metric {
	sorted := normalizeLabels(name, labels)
	key := canonicalKey(name, sorted)

	s.mu.Lock()
	nm := s.m[key]
	s.mu.Unlock()
	if nm != nil {
		return nm.metric
	}

	nmNew := newNamedMetric(name, sorted, key, newMetric())
	s.mu.Lock()
	nm = s.m[key]
	if nm == nil {
		nm = nmNew
		s.m[key] = nm
		s.a = append(s.a, nm)
	}
	s.mu.Unlock()
	return nm.metric
}

// normalizeLabels validates name and labels -- name and every label's name
// must be non-empty, which is the one thing metrik's own hand-rolled wire
// encoding cannot represent -- and returns labels copied and sorted by name,
// so the same set of labels given in a different order is still the same
// series. These are always literal strings or config-derived names built by
// our own code, never runtime user input, so a panic here is a programmer
// error the same way VictoriaMetrics/metrics treats an invalid metric name.
func normalizeLabels(name string, labels []label) []label {
	if name == "" {
		panic("metrik: metric name must not be empty")
	}
	if len(labels) == 0 {
		return nil
	}
	sorted := append([]label(nil), labels...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].name < sorted[j].name })
	for _, l := range sorted {
		if l.name == "" {
			panic(fmt.Errorf("metrik: metric %q: a label's name must not be empty", name))
		}
	}
	return sorted
}

// canonicalKey is the Set's registry key for (name, sorted) -- sorted must
// already be sorted by name, as normalizeLabels leaves it.
func canonicalKey(name string, sorted []label) string {
	if len(sorted) == 0 {
		return name
	}
	var b strings.Builder
	b.WriteString(name)
	for _, l := range sorted {
		b.WriteByte(0)
		b.WriteString(l.name)
		b.WriteByte(0)
		b.WriteString(l.value)
	}
	return b.String()
}

// describe formats (name, labels) for an error message, Prometheus-style --
// purely cosmetic, this package never parses this shape back out.
func describe(name string, labels []label) string {
	if len(labels) == 0 {
		return fmt.Sprintf("%q", name)
	}
	var b strings.Builder
	fmt.Fprintf(&b, "%q{", name)
	for i, l := range labels {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, "%s=%q", l.name, l.value)
	}
	b.WriteByte('}')
	return b.String()
}

// UnregisterMetric removes the metric registered under (name, labels) from
// s, reporting whether it was present. labels is name, value, name, value,
// ... alternating, slog-style.
func (s *Set) UnregisterMetric(name string, labels ...string) bool {
	key := canonicalKey(name, normalizeLabels(name, pairLabels(labels)))
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.m[key]; !ok {
		return false
	}
	delete(s.m, key)
	for i, nm := range s.a {
		if nm.key == key {
			s.a = append(s.a[:i], s.a[i+1:]...)
			break
		}
	}
	return true
}

// Value returns the current numeric value of the metric registered under
// (name, labels), for whichever of Counter, FloatCounter or Gauge it is.
// labels is name, value, name, value, ... alternating, slog-style. A series
// that isn't registered at all, or is a Histogram, reports false -- unlike
// GetOrCreateCounter/GetOrCreateGauge/..., this never creates or panics on
// an unregistered series, it only ever reads (an odd-length labels still
// panics, same as everywhere else).
func (s *Set) Value(name string, labels ...string) (float64, bool) {
	key := canonicalKey(name, normalizeLabels(name, pairLabels(labels)))
	s.mu.Lock()
	nm := s.m[key]
	s.mu.Unlock()
	if nm == nil {
		return 0, false
	}
	sc, ok := nm.metric.(scalar)
	if !ok {
		return 0, false
	}
	return sc.value(), true
}

// UnregisterAllMetrics removes every metric registered in s.
func (s *Set) UnregisterAllMetrics() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.m = make(map[string]*namedMetric)
	s.a = nil
}

// ListMetricNames returns the sorted list of every distinct bare name
// currently registered in s -- one entry per metric family, however many
// label combinations it has. See ListSeries for the fully-labeled list.
func (s *Set) ListMetricNames() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	seen := map[string]bool{}
	names := make([]string, 0, len(s.m))
	for _, nm := range s.a {
		if !seen[nm.name] {
			seen[nm.name] = true
			names = append(names, nm.name)
		}
	}
	sort.Strings(names)
	return names
}

// A Series identifies one registered metric: its bare name and its labels,
// sorted by name, as a flat name, value, name, value, ... sequence -- the
// same convention New*/GetOrCreate*/Value take.
type Series struct {
	Name   string
	Labels []string
}

// ListSeries returns every series currently registered in s, sorted by name
// and then by labels, for introspection (e.g. tests) without having to
// parse anything back out of a combined string. Unlike Snapshot this needs a
// copy of s.a regardless of locking strategy: it reorders by key, which must
// never disturb s.a's own registration order.
func (s *Set) ListSeries() []Series {
	s.mu.Lock()
	defer s.mu.Unlock()
	metrics := append([]*namedMetric(nil), s.a...)
	sort.Slice(metrics, func(i, j int) bool { return metrics[i].key < metrics[j].key })

	out := make([]Series, len(metrics))
	for i, nm := range metrics {
		out[i] = Series{Name: nm.name, Labels: nm.flatLabels}
	}
	return out
}

// Snapshot returns the Samples of every currently-registered metric -- one
// per scalar, a series per bucket plus sum and count per Histogram -- all
// stamped with millis, in registration order -- the only way to read a Set's values
// back out, e.g. for a remote-write push or a Prometheus-text dump (see
// metrik/remotewrite). Held under mu for its whole duration rather
// than copying s.a first: every metric is registered once, up front, and
// read every cycle after that, so a Snapshot never contends with a
// registration in practice, and avoiding the copy is worth more than
// shortening a lock nothing else is waiting on.
func (s *Set) Snapshot(millis int64) []Sample {
	s.mu.Lock()
	defer s.mu.Unlock()

	out := make([]Sample, 0, len(s.a))
	for _, nm := range s.a {
		out = nm.metric.appendSamples(out, nm, millis)
	}
	return out
}
