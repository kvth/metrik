package metrik

import "fmt"

// A label is one label of a series: name is its key, value its value.
//
// Metric names and labels are passed as separate, typed arguments rather
// than a single Prometheus-style string (`foo{bar="baz"}`, the convention
// VictoriaMetrics/metrics itself uses) so a label value never has to be
// escaped or parsed back out of one: it can hold any string at all, not
// just one free of `"`, `{`, `}` and `,`.
//
// label is unexported and never leaves this package: the
// New*/GetOrCreate*/Value/UnregisterMetric constructors take labels as a
// flat name, value, name, value, ... string sequence, slog-style, and
// ListSeries/Snapshot hand the same flat shape back out (see Series,
// Sample) -- nothing outside this package ever needs to hold one by itself.
type label struct {
	name  string
	value string
}

// A Sample is one value of one series at one point in time, as Set.Snapshot
// hands it to an exporter: Name is the bare series name, and Labels is its
// labels as a flat name, value, name, value, ... sequence sorted by name --
// the same convention New*/GetOrCreate* take, so an exporter never needs a
// public label type of its own.
type Sample struct {
	Name   string
	Labels []string
	Value  float64
	Millis int64
}

// pairLabels pairs up a flat name, value, name, value, ... sequence into
// labels, the same convention log/slog uses for its variadic args. Panics on
// an odd length, same as an invalid name is a programmer error -- see
// normalizeLabels.
func pairLabels(pairs []string) []label {
	if len(pairs)%2 != 0 {
		panic(fmt.Errorf("metrik: odd number of label arguments: %d", len(pairs)))
	}
	if len(pairs) == 0 {
		return nil
	}
	labels := make([]label, len(pairs)/2)
	for i := range labels {
		labels[i] = label{name: pairs[2*i], value: pairs[2*i+1]}
	}
	return labels
}

// unpairLabels is the inverse of pairLabels, flattening labels back into a
// name, value, name, value, ... sequence for ListSeries/Snapshot.
func unpairLabels(labels []label) []string {
	if len(labels) == 0 {
		return nil
	}
	pairs := make([]string, 0, len(labels)*2)
	for _, l := range labels {
		pairs = append(pairs, l.name, l.value)
	}
	return pairs
}
