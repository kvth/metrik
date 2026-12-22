package remotewrite

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/golang/snappy"

	"github.com/kvth/metrik"
)

func quietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// testPusher creates a Pusher with sensible test defaults (a quiet logger
// unless the caller set one) and closes it when the test ends.
func testPusher(t *testing.T, source Metrics, url string, opts Options) *Pusher {
	t.Helper()
	if opts.Logger == nil {
		opts.Logger = quietLogger()
	}
	p, err := NewPusher(source, url, opts)
	if err != nil {
		t.Fatalf("NewPusher: %v", err)
	}
	t.Cleanup(p.Close)
	return p
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// ---------------------------------------------------------------
// an independent protobuf decoder
//
// Written from the wire format rather than from the encoder above, so the two
// only agree if both match the spec. The golden-bytes test below pins that
// reading of the spec down to the byte.
// ---------------------------------------------------------------

type decodedSeries struct {
	labels  map[string]string
	names   []string // label names in wire order, to check the required sorting
	samples []decodedSample
}

type decodedSample struct {
	value  float64
	millis int64
}

func decodeWriteRequest(t *testing.T, data []byte) []decodedSeries {
	t.Helper()

	var series []decodedSeries
	for len(data) > 0 {
		field, wire, rest := decodeTag(t, data)
		if field != fieldWriteRequestTimeseries || wire != wireBytes {
			t.Fatalf("WriteRequest: unexpected field %d wire %d", field, wire)
		}
		var body []byte
		body, data = decodeBytes(t, rest)
		series = append(series, decodeSeries(t, body))
	}
	return series
}

func decodeSeries(t *testing.T, data []byte) decodedSeries {
	t.Helper()

	out := decodedSeries{labels: map[string]string{}}
	for len(data) > 0 {
		field, wire, rest := decodeTag(t, data)
		if wire != wireBytes {
			t.Fatalf("TimeSeries: field %d has wire type %d", field, wire)
		}
		var body []byte
		body, data = decodeBytes(t, rest)

		switch field {
		case fieldTimeSeriesLabels:
			name, value := decodeLabel(t, body)
			out.labels[name] = value
			out.names = append(out.names, name)
		case fieldTimeSeriesSamples:
			out.samples = append(out.samples, decodeSample(t, body))
		default:
			t.Fatalf("TimeSeries: unexpected field %d", field)
		}
	}
	return out
}

func decodeLabel(t *testing.T, data []byte) (name, value string) {
	t.Helper()
	for len(data) > 0 {
		field, wire, rest := decodeTag(t, data)
		if wire != wireBytes {
			t.Fatalf("Label: field %d has wire type %d", field, wire)
		}
		var body []byte
		body, data = decodeBytes(t, rest)
		switch field {
		case fieldLabelName:
			name = string(body)
		case fieldLabelValue:
			value = string(body)
		default:
			t.Fatalf("Label: unexpected field %d", field)
		}
	}
	return name, value
}

func decodeSample(t *testing.T, data []byte) decodedSample {
	t.Helper()
	var out decodedSample
	for len(data) > 0 {
		field, wire, rest := decodeTag(t, data)
		switch {
		case field == fieldSampleValue && wire == wireFixed64:
			if len(rest) < 8 {
				t.Fatal("Sample: truncated double")
			}
			out.value = math.Float64frombits(binary.LittleEndian.Uint64(rest[:8]))
			data = rest[8:]
		case field == fieldSampleTimestamp && wire == wireVarint:
			var v uint64
			v, data = decodeVarint(t, rest)
			out.millis = int64(v)
		default:
			t.Fatalf("Sample: unexpected field %d wire %d", field, wire)
		}
	}
	return out
}

func decodeTag(t *testing.T, data []byte) (field, wire int, rest []byte) {
	t.Helper()
	v, rest := decodeVarint(t, data)
	return int(v >> 3), int(v & 0x7), rest
}

func decodeBytes(t *testing.T, data []byte) (body, rest []byte) {
	t.Helper()
	size, rest := decodeVarint(t, data)
	if uint64(len(rest)) < size {
		t.Fatalf("length-delimited field claims %d bytes, %d left", size, len(rest))
	}
	return rest[:size], rest[size:]
}

func decodeVarint(t *testing.T, data []byte) (uint64, []byte) {
	t.Helper()
	var value uint64
	for shift := 0; ; shift += 7 {
		if len(data) == 0 {
			t.Fatal("truncated varint")
		}
		if shift >= 64 {
			t.Fatal("varint overflows 64 bits")
		}
		b := data[0]
		data = data[1:]
		value |= uint64(b&0x7F) << shift
		if b < 0x80 {
			return value, data
		}
	}
}

// ---------------------------------------------------------------
// encoding
// ---------------------------------------------------------------

// TestGoldenBytes pins the wire format: a WriteRequest with one series, one
// label and one sample, byte for byte as the schema dictates.
func TestGoldenBytes(t *testing.T) {
	series := []timeSeries{{
		labels:  []wireLabel{{name: "__name__", value: "up"}},
		samples: []sample{{value: 1, millis: 2}},
	}}

	// Label{name:"__name__", value:"up"}
	//   0x0A len=8 "__name__"   field 1, wire 2       -> 1+1+8
	//   0x12 len=2 "up"         field 2, wire 2       -> 1+1+2   = 14 bytes
	// Sample{value:1, timestamp:2}
	//   0x09 <float64 1.0 LE>   field 1, wire 1       -> 1+8
	//   0x10 0x02               field 2, wire 0       -> 1+1     = 11 bytes
	// TimeSeries{labels, samples}
	//   0x0A len=14 <label>     field 1, wire 2       -> 1+1+14
	//   0x12 len=11 <sample>    field 2, wire 2       -> 1+1+11  = 29 bytes
	// WriteRequest{timeseries}
	//   0x0A len=29 <series>
	want := []byte{
		0x0A, 29,
		0x0A, 14,
		0x0A, 8, '_', '_', 'n', 'a', 'm', 'e', '_', '_',
		0x12, 2, 'u', 'p',
		0x12, 11,
		0x09, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xF0, 0x3F, // 1.0
		0x10, 0x02,
	}

	got := marshalWriteRequest(series)
	if fmt.Sprintf("%x", got) != fmt.Sprintf("%x", want) {
		t.Fatalf("encoding drifted from the schema:\n got %x\nwant %x", got, want)
	}
}

func TestEncodingRoundTrip(t *testing.T) {
	batch := []metrik.Sample{
		{Name: "klima_pump_pressure_bar", Labels: []string{"port", "inlet", "pump", "p04"}, Value: 2.5, Millis: 1000},
		{Name: "klima_pump_pressure_bar", Labels: []string{"port", "inlet", "pump", "p04"}, Value: 2.6, Millis: 2000},
		{Name: "klima_scan_cycles_total", Value: 412, Millis: 2000},
		{Name: "klima_valve_state", Labels: []string{"state", "open", "valve", "rv14"}, Value: 1, Millis: 2000},
	}

	series := decodeWriteRequest(t, marshalWriteRequest(groupSeries(batch)))
	if len(series) != 3 {
		t.Fatalf("got %d series, want 3 (the two pressure samples share one)", len(series))
	}

	// The repeated series carries both samples, in order, and its labels once.
	pressure := series[0]
	if pressure.labels["__name__"] != "klima_pump_pressure_bar" || pressure.labels["pump"] != "p04" {
		t.Errorf("labels: %v", pressure.labels)
	}
	if len(pressure.samples) != 2 {
		t.Fatalf("got %d samples, want 2", len(pressure.samples))
	}
	if pressure.samples[0] != (decodedSample{2.5, 1000}) || pressure.samples[1] != (decodedSample{2.6, 2000}) {
		t.Errorf("samples: %+v", pressure.samples)
	}

	// Every series' labels must be sorted by name on the wire.
	for _, s := range series {
		if !sort.StringsAreSorted(s.names) {
			t.Errorf("labels are not sorted: %v", s.names)
		}
		if _, ok := s.labels["__name__"]; !ok {
			t.Errorf("series without __name__: %v", s.labels)
		}
	}
}

// TestEncodingEdgeValues covers the numbers most likely to be mangled.
func TestEncodingEdgeValues(t *testing.T) {
	values := []float64{
		0, 1, -1, 0.1, -273.15, 1e-9, 1e18,
		math.MaxFloat64, math.SmallestNonzeroFloat64,
		math.Inf(1), math.Inf(-1),
	}
	millis := []int64{0, 1, 127, 128, 16383, 16384, time.Now().UnixMilli(), 1 << 40}

	var batch []metrik.Sample
	for i, value := range values {
		batch = append(batch, metrik.Sample{
			Name:   fmt.Sprintf("m%d", i),
			Value:  value,
			Millis: millis[i%len(millis)],
		})
	}

	series := decodeWriteRequest(t, marshalWriteRequest(groupSeries(batch)))
	if len(series) != len(values) {
		t.Fatalf("got %d series, want %d", len(series), len(values))
	}
	for i, s := range series {
		got := s.samples[0]
		if got.value != values[i] && !(math.IsNaN(values[i]) && math.IsNaN(got.value)) {
			t.Errorf("value %v came back as %v", values[i], got.value)
		}
		if want := millis[i%len(millis)]; got.millis != want {
			t.Errorf("timestamp %d came back as %d", want, got.millis)
		}
	}

	// NaN survives too, which matters because a faulted analog read can produce it.
	nan := decodeWriteRequest(t, marshalWriteRequest([]timeSeries{{
		labels:  []wireLabel{{name: "__name__", value: "m"}},
		samples: []sample{{value: math.NaN(), millis: 1}},
	}}))
	if !math.IsNaN(nan[0].samples[0].value) {
		t.Errorf("NaN came back as %v", nan[0].samples[0].value)
	}
}

// ---------------------------------------------------------------
// pushing a Set
// ---------------------------------------------------------------

// a receiver stands in for VictoriaMetrics: it decodes what arrives and can be
// told to fail.
type receiver struct {
	mu       sync.Mutex
	requests int
	series   []decodedSeries
	headers  []http.Header
	status   int
	hang     chan struct{}
	t        *testing.T
}

func newReceiver(t *testing.T) (*receiver, *httptest.Server) {
	r := &receiver{status: http.StatusNoContent, t: t}
	server := httptest.NewServer(http.HandlerFunc(r.handle))
	t.Cleanup(server.Close)
	return r, server
}

func (r *receiver) handle(w http.ResponseWriter, req *http.Request) {
	r.mu.Lock()
	hang, status := r.hang, r.status
	r.mu.Unlock()

	if hang != nil {
		<-hang
	}

	body, err := io.ReadAll(req.Body)
	if err != nil {
		r.t.Errorf("reading the body: %v", err)
		return
	}
	raw, err := snappy.Decode(nil, body)
	if err != nil {
		r.t.Errorf("body is not snappy block format: %v", err)
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	r.mu.Lock()
	r.requests++
	r.headers = append(r.headers, req.Header.Clone())
	if status/100 == 2 {
		r.series = append(r.series, decodeWriteRequest(r.t, raw)...)
	}
	r.mu.Unlock()

	w.WriteHeader(status)
}

func (r *receiver) setStatus(status int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.status = status
}

func (r *receiver) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.requests
}

// find returns the samples of the named series across every request received.
func (r *receiver) find(name string) []decodedSample {
	r.mu.Lock()
	defer r.mu.Unlock()

	var out []decodedSample
	for _, s := range r.series {
		if s.labels["__name__"] == name {
			out = append(out, s.samples...)
		}
	}
	return out
}

func (r *receiver) seriesNames() []string {
	r.mu.Lock()
	defer r.mu.Unlock()

	seen := map[string]bool{}
	var names []string
	for _, s := range r.series {
		if name := s.labels["__name__"]; !seen[name] {
			seen[name] = true
			names = append(names, name)
		}
	}
	sort.Strings(names)
	return names
}

func TestPushSendsSeriesAndHeaders(t *testing.T) {
	receiver, server := newReceiver(t)
	set := metrik.NewSet()
	set.NewGauge("klima_pump_pressure_bar", "pump", "p04").Set(2.5)
	set.NewFloatCounter("klima_build_info", "version", "1.2.3").Add(1)

	p := testPusher(t, set, server.URL, Options{
		Prefix:      "klima_",
		ExtraLabels: map[string]string{"instance": "home-ctr"},
	})
	ts := time.UnixMilli(1769858400000)
	if err := p.Push(context.Background(), ts); err != nil {
		t.Fatalf("Push: %v", err)
	}

	waitFor(t, "the batch", func() bool { return len(receiver.find("klima_pump_pressure_bar")) > 0 })

	pressure := receiver.find("klima_pump_pressure_bar")
	if pressure[0].value != 2.5 || pressure[0].millis != ts.UnixMilli() {
		t.Errorf("pressure sample: %+v", pressure[0])
	}

	// Tags and the extra labels are on the series.
	receiver.mu.Lock()
	labels := receiver.series[0].labels
	headers := receiver.headers[0]
	receiver.mu.Unlock()
	if labels["pump"] != "p04" || labels["instance"] != "home-ctr" {
		t.Errorf("labels: %v", labels)
	}

	for name, want := range map[string]string{
		"Content-Type":                      "application/x-protobuf",
		"Content-Encoding":                  "snappy",
		"X-Prometheus-Remote-Write-Version": remoteWriteVersion,
	} {
		if got := headers.Get(name); got != want {
			t.Errorf("header %s is %q, want %q", name, got, want)
		}
	}

	// The Pusher reports on itself, in the same batch -- registered at
	// NewPusher, so it rides along immediately.
	waitFor(t, "the diagnostics", func() bool { return len(receiver.find("klima_push_batches_total")) > 0 })
	for _, name := range []string{
		"klima_push_samples_total", "klima_push_batches_total", "klima_push_failures_total",
		"klima_push_dropped_samples_total", "klima_push_queued_samples",
		"klima_push_duration_seconds", "klima_push_backoff_seconds",
		"klima_push_last_success_age_seconds", "klima_build_info",
	} {
		if len(receiver.find(name)) == 0 {
			t.Errorf("%s was never sent, got %v", name, receiver.seriesNames())
		}
	}
}

func TestBearerToken(t *testing.T) {
	receiver, server := newReceiver(t)
	set := metrik.NewSet()
	set.NewCounter("scan_cycles_total").Inc()

	p := testPusher(t, set, server.URL, Options{Token: "s3cret"})
	if err := p.Push(context.Background(), time.Now()); err != nil {
		t.Fatalf("Push: %v", err)
	}
	waitFor(t, "the batch", func() bool { return receiver.count() > 0 })

	receiver.mu.Lock()
	defer receiver.mu.Unlock()
	if got := receiver.headers[0].Get("Authorization"); got != "Bearer s3cret" {
		t.Errorf("Authorization is %q", got)
	}
}

func TestUserAgent(t *testing.T) {
	for _, tc := range []struct{ set, want string }{
		{"", DefaultUserAgent},
		{"megklima", "megklima"},
	} {
		receiver, server := newReceiver(t)
		set := metrik.NewSet()
		set.NewCounter("scan_cycles_total").Inc()

		p := testPusher(t, set, server.URL, Options{UserAgent: tc.set})
		if err := p.Push(context.Background(), time.Now()); err != nil {
			t.Fatalf("Push: %v", err)
		}
		waitFor(t, "the batch", func() bool { return receiver.count() > 0 })

		receiver.mu.Lock()
		got := receiver.headers[0].Get("User-Agent")
		receiver.mu.Unlock()
		if got != tc.want {
			t.Errorf("UserAgent %q: User-Agent is %q, want %q", tc.set, got, tc.want)
		}
	}
}

// TestRetryAfterServerError: a 5xx or a network failure must not lose the
// cycle it covered -- it goes out with the next push, alongside whatever
// that one reports, once the sink recovers.
func TestRetryAfterServerError(t *testing.T) {
	receiver, server := newReceiver(t)
	receiver.setStatus(http.StatusServiceUnavailable)
	set := metrik.NewSet()
	gauge := set.NewGauge("klima_pump_pressure_bar")

	p := testPusher(t, set, server.URL, Options{Prefix: "klima_"})
	ts := time.UnixMilli(1769858400000)
	gauge.Set(2.5)
	if err := p.Push(context.Background(), ts); err != nil {
		t.Fatalf("Push: %v", err)
	}
	waitFor(t, "a failed attempt", func() bool { return receiver.count() >= 1 })
	if got := receiver.find("klima_pump_pressure_bar"); len(got) != 0 {
		t.Fatalf("the receiver recorded a rejected batch: %v", got)
	}

	// The attempt's own failure must be counted before the next push's
	// snapshot, or that snapshot's push_failures_total sample can still read
	// the pre-failure value -- receiver.count() only proves the request
	// arrived at the server, not that the client has finished processing its
	// response.
	waitFor(t, "the failure to be counted", func() bool { return p.failures.Get() >= 1 })

	receiver.setStatus(http.StatusNoContent)
	gauge.Set(2.6)
	nextTS := ts.Add(time.Second)
	if err := p.Push(context.Background(), nextTS); err != nil {
		t.Fatalf("Push: %v", err)
	}
	waitFor(t, "the retry", func() bool { return len(receiver.find("klima_pump_pressure_bar")) >= 2 })

	got := receiver.find("klima_pump_pressure_bar")
	if got[0].value != 2.5 || got[0].millis != ts.UnixMilli() {
		t.Errorf("retried sample is %+v, want 2.5 at %d", got[0], ts.UnixMilli())
	}
	if got[1].value != 2.6 || got[1].millis != nextTS.UnixMilli() {
		t.Errorf("new sample is %+v, want 2.6 at %d", got[1], nextTS.UnixMilli())
	}
	if failures := receiver.find("klima_push_failures_total"); len(failures) == 0 || failures[len(failures)-1].value < 1 {
		t.Errorf("failures were not counted: %v", failures)
	}
}

// TestBackoffThrottlesRetries: a sink that is down must not be hammered --
// that would be one POST and one log line a second, for hours, against
// something that is not listening. The sender's own timer, not just the
// caller's next push, is what keeps retrying once the backoff clears.
func TestBackoffThrottlesRetries(t *testing.T) {
	receiver, server := newReceiver(t)
	receiver.setStatus(http.StatusServiceUnavailable)
	set := metrik.NewSet()
	set.NewGauge("klima_pump_pressure_bar").Set(2.5)
	p := testPusher(t, set, server.URL, Options{})
	if err := p.Push(context.Background(), time.UnixMilli(1769858400000)); err != nil {
		t.Fatalf("Push: %v", err)
	}

	waitFor(t, "the first attempt", func() bool { return receiver.count() >= 1 })

	// Half a second against a one-second minimum backoff, doubling from
	// there, is at most a couple of attempts.
	time.Sleep(500 * time.Millisecond)
	if got := receiver.count(); got > 3 {
		t.Errorf("%d attempts in 500ms, want the backoff to hold it under 3", got)
	}

	p.mu.Lock()
	backoff, queued := p.backoff, len(p.pending)
	p.mu.Unlock()
	if backoff <= 0 {
		t.Errorf("the backoff is still %v, it should have grown", backoff)
	}
	if queued == 0 {
		t.Error("the samples were dropped instead of held through the backoff")
	}

	// And the wait is given up the moment the sink answers again.
	receiver.setStatus(http.StatusNoContent)
	waitFor(t, "the backoff to be cleared", func() bool {
		p.mu.Lock()
		defer p.mu.Unlock()
		return p.backoff == 0 && p.retryAt.IsZero() && p.failStreak == 0
	})
	if got := receiver.find("klima_pump_pressure_bar"); len(got) != 1 || got[0].value != 2.5 {
		t.Errorf("the held sample did not arrive: %v", got)
	}
}

// TestBackoffSchedule pins the wait between attempts without waiting any of it
// out. Jitter only ever shortens the wait, so the ceiling is a real ceiling.
func TestBackoffSchedule(t *testing.T) {
	const base = time.Second // == minBackoff
	for name, tc := range map[string]struct {
		current    time.Duration
		retryAfter time.Duration
		low, high  time.Duration
	}{
		"first failure waits the minimum": {current: 0, low: 750 * time.Millisecond, high: base},
		"then doubles":                    {current: base, low: 1500 * time.Millisecond, high: 2 * base},
		"and doubles again":               {current: 2 * base, low: 3 * base, high: 4 * base},
		"capped at the ceiling":           {current: maxBackoff, low: maxBackoff * 3 / 4, high: maxBackoff},
		"a sink asking to wait wins":      {current: base, retryAfter: 90 * time.Second, low: 90 * time.Second, high: 90 * time.Second},
		"but not for ever":                {current: base, retryAfter: time.Hour, low: maxRetryAfter, high: maxRetryAfter},
	} {
		t.Run(name, func(t *testing.T) {
			// Repeated, since the jitter is random: every draw must be in range.
			for i := 0; i < 100; i++ {
				got := nextBackoff(tc.current, tc.retryAfter)
				if got < tc.low || got > tc.high {
					t.Fatalf("nextBackoff(%v, %v) = %v, want within [%v, %v]", tc.current, tc.retryAfter, got, tc.low, tc.high)
				}
			}
		})
	}
}

func TestParseRetryAfter(t *testing.T) {
	now := time.Date(2026, 2, 1, 12, 0, 0, 0, time.UTC)
	for value, want := range map[string]time.Duration{
		"":                              0,
		"30":                            30 * time.Second,
		" 30 ":                          30 * time.Second,
		"0":                             0,
		"-5":                            0,
		"soon":                          0,
		"Sun, 01 Feb 2026 12:00:45 GMT": 45 * time.Second,
		"Sun, 01 Feb 2026 11:59:00 GMT": 0, // already past
		"Sun, 01 Feb 2027 12:00:00 GMT": maxRetryAfter,
	} {
		if got := parseRetryAfter(value, now); got != want {
			t.Errorf("parseRetryAfter(%q) = %v, want %v", value, got, want)
		}
	}
}

// TestBacklogGoesOutInBatches: what a sink outage leaves queued must not
// become one POST too big to finish inside the timeout, which would then be
// retried for ever without the queue draining. Seeded directly into the
// Pusher's queue: Push only ever contributes one sample per registered
// metric per call, so building a backlog this size through it would take
// 5100 calls racing the very sender being tested.
func TestBacklogGoesOutInBatches(t *testing.T) {
	receiver, server := newReceiver(t)
	set := metrik.NewSet()
	p, err := newPusher(set, server.URL, Options{Logger: quietLogger()})
	if err != nil {
		t.Fatalf("newPusher: %v", err)
	}

	const queued = maxBatchSamples + 100
	base := time.UnixMilli(1769858400000)
	p.mu.Lock()
	for i := 0; i < queued; i++ {
		p.pending = append(p.pending, metrik.Sample{
			Name:   "klima_pump_pressure_bar",
			Value:  float64(i),
			Millis: base.Add(time.Duration(i) * time.Millisecond).UnixMilli(),
		})
	}
	p.mu.Unlock()
	go p.run()
	defer p.Close()

	p.Flush()

	if got := receiver.count(); got != 2 {
		t.Errorf("the backlog went out in %d requests, want 2", got)
	}
	got := receiver.find("klima_pump_pressure_bar")
	if len(got) != queued {
		t.Fatalf("%d samples arrived, want all %d", len(got), queued)
	}
	// Split across requests, but still every cycle once and in order.
	for i, s := range got {
		if s.value != float64(i) {
			t.Fatalf("sample %d is %v", i, s.value)
		}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.pending) != 0 || p.droppedSamples.Get() != 0 {
		t.Errorf("%d left queued, %d dropped", len(p.pending), p.droppedSamples.Get())
	}
}

// TestRejectedBatchIsDropped: a 4xx means this payload will never be
// accepted, so keeping it would wedge the queue forever.
func TestRejectedBatchIsDropped(t *testing.T) {
	receiver, server := newReceiver(t)
	receiver.setStatus(http.StatusBadRequest)
	set := metrik.NewSet()
	set.NewGauge("klima_pump_pressure_bar").Set(2.5)

	p := testPusher(t, set, server.URL, Options{})
	if err := p.Push(context.Background(), time.Now()); err != nil {
		t.Fatalf("Push: %v", err)
	}
	waitFor(t, "the rejection", func() bool { return receiver.count() >= 1 })

	waitFor(t, "the batch to be dropped, not requeued", func() bool {
		return p.droppedSamples.Get() > 0
	})
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.pending) != 0 {
		t.Error("a rejected batch was left queued instead of dropped")
	}
}

// TestQueueIsBounded: an unreachable sink must not exhaust memory.
func TestQueueIsBounded(t *testing.T) {
	set := metrik.NewSet()
	p, err := newPusher(set, "http://127.0.0.1:1", Options{MaxSamples: 50, Logger: quietLogger()})
	if err != nil {
		t.Fatalf("newPusher: %v", err)
	}

	p.mu.Lock()
	for i := 0; i < 200; i++ {
		p.pending = append(p.pending, metrik.Sample{Name: "klima_pump_pressure_bar", Value: float64(i), Millis: int64(i)})
		p.trimLocked()
	}
	pending, dropped := p.pending, p.droppedSamples.Get()
	p.mu.Unlock()

	if len(pending) != 50 {
		t.Errorf("%d samples queued, want the cap of 50", len(pending))
	}
	if dropped != 150 {
		t.Errorf("dropped %d, want 150", dropped)
	}
	// The oldest went, the newest stayed.
	if got := pending[len(pending)-1].Value; got != 199 {
		t.Errorf("the newest sample is %v, want 199", got)
	}
}

// TestPushNeverBlocks is the property that protects a caller's own cycle:
// Push is meant to be called from a hot loop, so it must not wait on the
// network.
func TestPushNeverBlocks(t *testing.T) {
	receiver, server := newReceiver(t)
	hang := make(chan struct{})
	receiver.mu.Lock()
	receiver.hang = hang
	receiver.mu.Unlock()
	defer close(hang)

	set := metrik.NewSet()
	cycles := set.NewGauge("klima_scan_cycles_total")
	pressure := set.NewGauge("klima_pump_pressure_bar", "pump", "p04")
	p := testPusher(t, set, server.URL, Options{})

	// Get a flush in flight against the hanging receiver.
	if err := p.Push(context.Background(), time.Now()); err != nil {
		t.Fatalf("Push: %v", err)
	}
	time.Sleep(30 * time.Millisecond)

	start := time.Now()
	for i := 0; i < 1000; i++ {
		cycles.Set(float64(i))
		pressure.Set(float64(i))
		if err := p.Push(context.Background(), time.Now()); err != nil {
			t.Fatalf("Push: %v", err)
		}
	}
	if elapsed := time.Since(start); elapsed > 200*time.Millisecond {
		t.Errorf("1000 pushes took %v while a POST was stuck", elapsed)
	}
}

func TestCloseFlushesWhatIsQueued(t *testing.T) {
	receiver, server := newReceiver(t)
	set := metrik.NewSet()
	gauge := set.NewGauge("klima_pump_pressure_bar")

	p := testPusher(t, set, server.URL, Options{})
	ts := time.UnixMilli(1769858400000)
	gauge.Set(2.5)
	if err := p.Push(context.Background(), ts); err != nil {
		t.Fatalf("Push: %v", err)
	}
	p.Close()

	if got := receiver.find("klima_pump_pressure_bar"); len(got) != 1 || got[0].millis != ts.UnixMilli() {
		t.Errorf("Close did not flush: %v", got)
	}
	p.Close() // idempotent
}

func TestNewPusherRequiresAURL(t *testing.T) {
	set := metrik.NewSet()
	if _, err := NewPusher(set, "", Options{}); err == nil {
		t.Fatal("NewPusher accepted an empty pushURL")
	}
}

func TestPushOptionDefaults(t *testing.T) {
	set := metrik.NewSet()
	p := testPusher(t, set, "http://127.0.0.1:1/api/v1/write", Options{})
	if p.opts.Timeout != DefaultTimeout || p.opts.MaxSamples != DefaultMaxSamples {
		t.Errorf("defaults: %+v", p.opts)
	}
}

// TestErrorsAreClassified pins which HTTP responses are worth retrying.
func TestErrorsAreClassified(t *testing.T) {
	cases := map[int]bool{
		http.StatusNoContent:           false, // success
		http.StatusOK:                  false,
		http.StatusBadRequest:          false, // never going to be accepted
		http.StatusUnauthorized:        false,
		http.StatusNotFound:            false,
		http.StatusTooManyRequests:     true, // back off and retry
		http.StatusInternalServerError: true,
		http.StatusServiceUnavailable:  true,
	}
	for status, wantRetry := range cases {
		receiver, server := newReceiver(t)
		receiver.setStatus(status)
		set := metrik.NewSet()
		p, err := newPusher(set, server.URL, Options{Logger: quietLogger()})
		if err != nil {
			t.Fatalf("newPusher: %v", err)
		}

		retryable, _, err := p.post(context.Background(), []metrik.Sample{{
			Name: "m", Value: 1, Millis: 1,
		}})
		if status/100 == 2 {
			if err != nil {
				t.Errorf("status %d: %v", status, err)
			}
			continue
		}
		if err == nil {
			t.Errorf("status %d reported success", status)
		}
		if retryable != wantRetry {
			t.Errorf("status %d: retryable=%v, want %v", status, retryable, wantRetry)
		}
	}

	// A connection error is always worth retrying.
	set := metrik.NewSet()
	p, err := newPusher(set, "http://127.0.0.1:1/api/v1/write", Options{Logger: quietLogger()})
	if err != nil {
		t.Fatalf("newPusher: %v", err)
	}
	retryable, _, err := p.post(context.Background(), []metrik.Sample{{Name: "m", Millis: 1}})
	if err == nil {
		t.Fatal("a connection to a closed port reported success")
	}
	if !retryable {
		t.Error("a connection error should be retryable")
	}
}
