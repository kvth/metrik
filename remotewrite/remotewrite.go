// Package remotewrite exports a metrik.Set over a hand-rolled Prometheus
// remote-write 1.0 POST -- a snappy-compressed WriteRequest protobuf, each
// sample with its timestamp, no metadata -- which any remote-write endpoint
// accepts: VictoriaMetrics's /api/v1/write, Prometheus, Mimir, Thanos and
// Grafana Cloud alike.
//
// Not tied to any program's metric shapes, and independent of metrik's own
// registry logic: all a Pusher needs from a source is Snapshot (to read) and
// NewCounter/NewGauge (to report its own delivery diagnostics into the same
// registry it is pushing) -- see Metrics. WritePrometheus needs even less:
// just Snapshot.
//
// Push is called manually, once per cycle by a caller with a natural cadence
// of its own (a control loop's scan cycle, say) -- there is no ticker inside
// this package, so every pushed sample still carries an exact, caller-chosen
// timestamp rather than whatever moment a periodic timer happened to fire.
// Push itself never blocks on the network: it snapshots the source and hands
// the samples to a background sender the Pusher started at NewPusher, which
// owns the actual POST, batching, backoff and retry -- a call to Push
// enqueues and returns.
//
// The one thing push costs is that a broken pusher cannot report itself.
// Every diagnostic counter here is therefore cumulative and re-sent with
// every batch, so a dropped batch loses no history, and a pusher that has
// stopped entirely has to be caught by its absence, e.g. alerting on a
// scan_cycles_total-style counter not increasing.
package remotewrite

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"math"
	"math/rand/v2"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/golang/snappy"

	"github.com/kvth/metrik"
)

// Defaults for a Pusher.
const (
	DefaultTimeout = 10 * time.Second
	// DefaultUserAgent is sent when Options.UserAgent is empty.
	DefaultUserAgent = "metrik"
	// DefaultMaxSamples is roughly a minute of a one-second cycle with ~300
	// series, so a sink restart is ridden out.
	DefaultMaxSamples = 20000
)

const (
	// maxBatchSamples bounds one POST. A backlog goes out as several batches
	// back to back rather than as one request that has to complete within
	// Timeout as a whole -- a batch too big to send in time would otherwise be
	// retried forever without the queue ever draining.
	maxBatchSamples = 5000
	// minBackoff is the floor of the backoff, and its starting value: retrying
	// faster than this is never worth it against a sink that just said no.
	minBackoff = time.Second
	// maxBackoff is the longest wait between attempts at a sink that is down.
	maxBackoff = 30 * time.Second
	// maxRetryAfter caps what a sink can ask for in a Retry-After header, so a
	// stray value cannot park the sender for hours.
	maxRetryAfter = 5 * time.Minute
)

// remoteWriteVersion is the protocol version header every receiver expects.
const remoteWriteVersion = "0.1.0"

// Source is the read half of the thin interface remotewrite needs from a
// metrics registry: whatever can snapshot its current values, stamped with
// millis. *metrik.Set satisfies it, and it is all WritePrometheus needs.
type Source interface {
	Snapshot(millis int64) []metrik.Sample
}

// Metrics is what NewPusher needs: Source, plus enough to register a
// Pusher's own delivery diagnostics (push_* below) into the same registry it
// is pushing, so they ride along in whatever batch comes after they're
// created. *metrik.Set satisfies it too.
type Metrics interface {
	Source
	NewCounter(name string, labels ...string) *metrik.Counter
	NewGauge(name string, labels ...string) *metrik.Gauge
}

// Options configures one Pusher's delivery. Passed to NewPusher and captured
// for the life of the Pusher.
type Options struct {
	// Token, if set, is sent as a bearer token.
	Token string
	// UserAgent names the caller in every POST's User-Agent header, so the
	// sink's logs say which program pushed, e.g. "megklima". Default
	// DefaultUserAgent.
	UserAgent string
	// Prefix names this Pusher's own self-diagnostics (push_total and the
	// rest, below) -- e.g. "klima_" to match the caller's own series. It has
	// no effect on any other metric: a Pusher never prefixes what its source
	// registers itself.
	Prefix string
	// MaxSamples bounds the queue. Beyond it the oldest samples are dropped
	// and counted, so an unreachable sink cannot exhaust memory. Default
	// DefaultMaxSamples.
	MaxSamples int
	// Timeout bounds one POST and is also the http.Client's own timeout.
	// Default DefaultTimeout.
	Timeout time.Duration
	// ExtraLabels are added to every series pushed, e.g.
	// {"instance": "home-ctr"}.
	ExtraLabels map[string]string
	Logger      *slog.Logger
}

// NewPusher creates a Pusher that delivers source's snapshots to pushURL,
// registers its own diagnostics onto source, and starts its background
// sender. Call Close when done with it.
//
// The returned error is non-nil only for an immediately-detectable problem
// (a malformed pushURL) -- a network failure is handled by the sender's own
// retry/backoff and surfaces through logs and the push_* diagnostics, never
// through Push's return value.
func NewPusher(source Metrics, pushURL string, opts Options) (*Pusher, error) {
	p, err := newPusher(source, pushURL, opts)
	if err != nil {
		return nil, err
	}
	go p.run()
	return p, nil
}

// newPusher is NewPusher without starting the background sender, for a test
// that wants to seed or drain the queue itself before anything runs.
func newPusher(source Metrics, pushURL string, opts Options) (*Pusher, error) {
	pu, err := url.Parse(pushURL)
	if err != nil {
		return nil, fmt.Errorf("remotewrite: cannot parse pushURL %q: %w", pushURL, err)
	}
	if (pu.Scheme != "http" && pu.Scheme != "https") || pu.Host == "" {
		return nil, fmt.Errorf("remotewrite: pushURL %q: want http(s)://host/path", pushURL)
	}
	if opts.Timeout <= 0 {
		opts.Timeout = DefaultTimeout
	}
	if opts.MaxSamples <= 0 {
		opts.MaxSamples = DefaultMaxSamples
	}
	if opts.UserAgent == "" {
		opts.UserAgent = DefaultUserAgent
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}

	extraLabels := make([]string, 0, len(opts.ExtraLabels)*2)
	for k, v := range opts.ExtraLabels {
		extraLabels = append(extraLabels, k, v)
	}

	urlLabel := []string{"url", pushURL}
	diagName := func(name string) string { return opts.Prefix + name }
	p := &Pusher{
		source:         source,
		url:            pushURL,
		opts:           opts,
		extraLabels:    extraLabels,
		client:         &http.Client{Timeout: opts.Timeout},
		signal:         make(chan struct{}, 1),
		stop:           make(chan struct{}),
		done:           make(chan struct{}),
		samplesSent:    source.NewCounter(diagName("push_samples_total"), urlLabel...),
		batchesSent:    source.NewCounter(diagName("push_batches_total"), urlLabel...),
		failures:       source.NewCounter(diagName("push_failures_total"), urlLabel...),
		droppedSamples: source.NewCounter(diagName("push_dropped_samples_total"), urlLabel...),
		queuedSamples:  source.NewGauge(diagName("push_queued_samples"), urlLabel...),
		pushDuration:   source.NewGauge(diagName("push_duration_seconds"), urlLabel...),
		backoffSeconds: source.NewGauge(diagName("push_backoff_seconds"), urlLabel...),
		lastSuccessAge: source.NewGauge(diagName("push_last_success_age_seconds"), urlLabel...),
	}
	return p, nil
}

// Pusher delivers one source's snapshots to one pushURL: its queue, backoff
// and diagnostics. Everything here runs on the background goroutine started
// by run(), except Push's own enqueue (mu-guarded) and Close.
type Pusher struct {
	source Metrics
	url    string
	opts   Options
	client *http.Client

	// extraLabels is opts.ExtraLabels flattened once here rather than on
	// every Push call -- see mergeExtraLabels. Not sorted: wireLabelsFor
	// sorts the whole label set per sample anyway, once __name__ is folded
	// in, so there is nothing to gain by pre-sorting these too.
	extraLabels []string

	// sending serialises the POSTs. Two in flight could arrive out of order,
	// and a receiver rejects samples older than the ones it already holds for
	// a series.
	sending sync.Mutex

	mu      sync.Mutex
	pending []metrik.Sample
	// backoff state of the current outage, all zero while the sink is
	// healthy.
	backoff      time.Duration
	retryAt      time.Time
	failStreak   uint64
	downSince    time.Time
	lastDuration time.Duration
	lastSuccess  time.Time

	// signal wakes the sender the moment Push enqueues something, rather
	// than waiting out a fixed interval.
	signal chan struct{}
	stop   chan struct{}
	done   chan struct{}

	// diagnostics, registered on source under opts.Prefix at NewPusher so
	// they ride along in whatever the next Push call snapshots --
	// cumulative for the life of the Pusher, same as every other counter
	// here.
	samplesSent    *metrik.Counter
	batchesSent    *metrik.Counter
	failures       *metrik.Counter
	droppedSamples *metrik.Counter
	queuedSamples  *metrik.Gauge
	pushDuration   *metrik.Gauge
	backoffSeconds *metrik.Gauge
	lastSuccessAge *metrik.Gauge
}

// Push snapshots p's source, stamps the snapshot with ts, and queues it for
// delivery -- the samples of one call to Push always share one timestamp. It
// never blocks on the network: delivery, batching, backoff and retry happen
// on the background sender started by NewPusher.
func (p *Pusher) Push(ctx context.Context, ts time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	p.updateLastSuccessAge()

	millis := ts.UnixMilli()
	if ts.IsZero() {
		millis = time.Now().UnixMilli()
	}
	samples := mergeExtraLabels(p.source.Snapshot(millis), p.extraLabels)

	p.mu.Lock()
	p.pending = append(p.pending, samples...)
	p.trimLocked()
	p.mu.Unlock()

	// Non-blocking: the sender drains everything queued regardless of how
	// many signals fired, so one is always enough.
	select {
	case p.signal <- struct{}{}:
	default:
	}
	return nil
}

// Flush forces whatever is queued out right now, ignoring backoff, and waits
// for that attempt (or several, if the backlog needs more than one batch)
// to finish. For tests and a caller that wants to guarantee delivery before
// doing something else -- ordinary operation never needs it, Push already
// drains on its own.
func (p *Pusher) Flush() {
	for p.flush(context.Background()) {
	}
}

// Close stops p's background sender after one final best-effort flush,
// bounded by Timeout.
func (p *Pusher) Close() {
	select {
	case <-p.stop:
		return // already closed
	default:
	}
	close(p.stop)
	<-p.done
}

// mergeExtraLabels returns samples with extra appended to every one's flat
// Labels. Order doesn't need to come out sorted here: wireLabelsFor sorts
// the whole label set, __name__ included, once per sample at marshal time
// regardless. A no-op, returning samples unchanged, when extra is empty.
func mergeExtraLabels(samples []metrik.Sample, extra []string) []metrik.Sample {
	if len(extra) == 0 {
		return samples
	}
	out := make([]metrik.Sample, len(samples))
	for i, sm := range samples {
		merged := make([]string, 0, len(sm.Labels)+len(extra))
		merged = append(merged, sm.Labels...)
		merged = append(merged, extra...)
		sm.Labels = merged
		out[i] = sm
	}
	return out
}

// updateLastSuccessAge refreshes p.lastSuccessAge to reflect "now" -- unlike
// a cumulative counter this value drifts with the clock even between
// pushes, so Push recomputes it right before every snapshot rather than
// only where lastSuccess itself changes.
func (p *Pusher) updateLastSuccessAge() {
	p.mu.Lock()
	lastSuccess := p.lastSuccess
	p.mu.Unlock()
	if lastSuccess.IsZero() {
		return
	}
	p.lastSuccessAge.Set(time.Since(lastSuccess).Seconds())
}

// trimLocked drops the oldest samples once the queue is over its cap, and
// counts them. Called with mu held.
func (p *Pusher) trimLocked() {
	if excess := len(p.pending) - p.opts.MaxSamples; excess > 0 {
		p.pending = p.pending[excess:]
		p.droppedSamples.Add(excess)
	}
}

// requeue puts a failed batch back at the front, so a brief sink outage is
// ridden out rather than losing the cycles it covered. The queue is rebuilt
// rather than prepended in place: the batch may still share its backing array
// with what is queued behind it.
func (p *Pusher) requeue(samples []metrik.Sample) {
	p.mu.Lock()
	defer p.mu.Unlock()

	pending := make([]metrik.Sample, 0, len(samples)+len(p.pending))
	pending = append(pending, samples...)
	p.pending = append(pending, p.pending...)
	p.trimLocked()
}

// run drains p every time Push signals new data, and also retries on its own
// once a backoff expires -- a signal that arrives while backing off must not
// be the last chance a held batch gets, since nothing guarantees the caller
// will ever call Push again exactly when the backoff clears.
func (p *Pusher) run() {
	defer close(p.done)
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	defer timer.Stop()
	for {
		select {
		case <-p.signal:
			p.drain(timer)
		case <-timer.C:
			p.drain(timer)
		case <-p.stop:
			// Best effort: get the last batches out before shutting down,
			// bounded by one Timeout however many batches that takes.
			ctx, cancel := context.WithTimeout(context.Background(), p.opts.Timeout)
			for p.flush(ctx) {
			}
			cancel()
			return
		}
	}
}

// drain is one wake-up's work: nothing at all while the sink is being backed
// off -- besides arming timer for when that backoff expires, so a signal
// that arrives mid-outage is not the last chance a held batch gets -- and
// otherwise the whole queue, in batches back to back, which is what lets a
// backlog held during an outage go out in the moment right after the sink
// comes back rather than trickling out one batch per future wake-up.
func (p *Pusher) drain(timer *time.Timer) {
	if wait := p.backoffRemaining(); wait > 0 {
		timer.Reset(wait)
		return
	}
	for p.flush(context.Background()) {
		select {
		case <-p.stop:
			return // Close does the last flush
		default:
		}
	}
	// A failure inside the loop above may have set a fresh backoff; arm the
	// timer for it now rather than waiting on another signal that might not
	// arrive until long after the backoff clears.
	if wait := p.backoffRemaining(); wait > 0 {
		timer.Reset(wait)
	}
}

// backoffRemaining is how much longer the next attempt at the sink must
// wait, zero once it is due.
func (p *Pusher) backoffRemaining() time.Duration {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.retryAt.IsZero() {
		return 0
	}
	return time.Until(p.retryAt)
}

// flush posts one batch, and reports whether there is more queued behind it.
func (p *Pusher) flush(ctx context.Context) (more bool) {
	p.sending.Lock()
	defer p.sending.Unlock()

	p.mu.Lock()
	batch := p.pending
	if len(batch) > maxBatchSamples {
		// A three-index slice, so the tail that stays queued is never
		// touched by anything appended to batch later.
		batch, p.pending = batch[:maxBatchSamples:maxBatchSamples], batch[maxBatchSamples:]
	} else {
		p.pending = nil
	}
	queued, backlog := len(batch), len(batch)+len(p.pending)
	p.mu.Unlock()

	if queued == 0 {
		return false
	}
	p.queuedSamples.Set(float64(backlog))

	started := time.Now()
	retryable, retryAfter, err := p.post(ctx, batch)
	duration := time.Since(started)
	p.pushDuration.Set(duration.Seconds())

	var (
		streak    uint64
		wait      time.Duration
		downFor   time.Duration
		remaining int
	)
	p.mu.Lock()
	p.lastDuration = duration
	if err == nil {
		p.samplesSent.Add(len(batch))
		p.lastSuccess = started
		streak, downFor = p.failStreak, started.Sub(p.downSince)
		p.failStreak, p.backoff, p.retryAt = 0, 0, time.Time{}
	} else {
		if p.failStreak == 0 {
			p.downSince = started
		}
		p.failStreak++
		streak = p.failStreak
		p.backoff = nextBackoff(p.backoff, retryAfter)
		p.retryAt = time.Now().Add(p.backoff)
		wait = p.backoff
	}
	remaining = len(p.pending)
	p.mu.Unlock()
	p.backoffSeconds.Set(p.backoffOrZero())

	if err == nil {
		p.batchesSent.Inc()
		if streak > 0 {
			p.opts.Logger.Info("remotewrite: push recovered",
				"url", p.url, "failed_attempts", streak, "down_for", downFor.Round(time.Millisecond))
		}
		return remaining > 0
	}

	// One error line per outage; the rest are debug. An outage that lasts is
	// what push_last_success_age_seconds is for, and a line per attempt for
	// hours would bury everything else in the log.
	logAt := p.opts.Logger.Debug
	if streak == 1 {
		logAt = p.opts.Logger.Error
	}
	if retryable {
		logAt("remotewrite: push failed, keeping the batch",
			"url", p.url, "samples", len(batch), "attempt", streak, "retry_in", wait, "error", err)
		p.requeue(batch[:queued])
		return false
	}
	// A rejected batch would block the queue forever if it were kept.
	logAt("remotewrite: push rejected, dropping the batch",
		"url", p.url, "samples", len(batch), "attempt", streak, "retry_in", wait, "error", err)
	p.droppedSamples.Add(queued)
	return false
}

// backoffOrZero is the current backoff, zero while the sink is healthy -- so
// a dashboard can show an outage backing off rather than only that samples
// are piling up.
func (p *Pusher) backoffOrZero() float64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.backoff.Seconds()
}

// nextBackoff doubles the wait after each failed attempt, from minBackoff up
// to maxBackoff, minus up to a quarter of jitter -- several pushers pointed
// at the same sink must not come back in lockstep the moment it restarts. A
// Retry-After from the sink wins: it knows when it will be ready.
func nextBackoff(current, retryAfter time.Duration) time.Duration {
	if retryAfter > 0 {
		return min(retryAfter, maxRetryAfter)
	}
	next := min(max(2*current, minBackoff), maxBackoff)
	if jitter := next / 4; jitter > 0 {
		next -= rand.N(jitter)
	}
	return next
}

// post sends one batch. It reports whether the failure is worth retrying -- a
// network error or a 5xx is, a rejected payload is not -- and how long the sink
// asked to be left alone for, if it said.
func (p *Pusher) post(ctx context.Context, batch []metrik.Sample) (retryable bool, retryAfter time.Duration, err error) {
	body := snappy.Encode(nil, marshalWriteRequest(groupSeries(batch)))

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.url, bytes.NewReader(body))
	if err != nil {
		return false, 0, err
	}
	req.Header.Set("Content-Type", "application/x-protobuf")
	req.Header.Set("Content-Encoding", "snappy")
	req.Header.Set("X-Prometheus-Remote-Write-Version", remoteWriteVersion)
	req.Header.Set("User-Agent", p.opts.UserAgent)
	if p.opts.Token != "" {
		req.Header.Set("Authorization", "Bearer "+p.opts.Token)
	}

	resp, err := p.client.Do(req)
	if err != nil {
		p.failures.Inc()
		return true, 0, err
	}
	// Drained either way, so the connection can be reused: a sink that is
	// rejecting every batch must not also cost a new TCP connection each time.
	defer func() {
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
	}()

	if resp.StatusCode/100 == 2 {
		return false, 0, nil
	}

	detail, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
	err = fmt.Errorf("%s: %s", resp.Status, strings.TrimSpace(string(detail)))
	p.failures.Inc()
	// 429 and 5xx are worth retrying; anything else means this payload will
	// never be accepted.
	retryable = resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode/100 == 5
	if !retryable {
		return false, 0, err
	}
	return true, parseRetryAfter(resp.Header.Get("Retry-After"), time.Now()), err
}

// parseRetryAfter reads the Retry-After header a rate-limiting sink sends,
// in either of its two forms. Anything unparseable, past or absurd is ignored
// in favour of the sender's own backoff.
func parseRetryAfter(value string, now time.Time) time.Duration {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0
	}
	var delay time.Duration
	if seconds, err := strconv.Atoi(value); err == nil {
		delay = time.Duration(seconds) * time.Second
	} else if at, err := http.ParseTime(value); err == nil {
		delay = at.Sub(now)
	}
	if delay <= 0 {
		return 0
	}
	return min(delay, maxRetryAfter)
}

// a wireLabel is remotewrite's own label pair for the wire encoding below --
// kept separate from metrik.Sample's flat Labels, since a series' wire
// representation needs its bare Name folded in as a __name__ label and the
// whole set sorted together, which metrik deliberately leaves to
// whoever exports it (see wireLabelsFor).
type wireLabel struct{ name, value string }

// wireLabelsFor returns s's wire label set: its own Labels (already sorted
// by name, from metrik) plus {"__name__", s.Name}, the whole thing
// sorted by name -- what a remote-write receiver requires.
func wireLabelsFor(s metrik.Sample) []wireLabel {
	out := make([]wireLabel, 0, len(s.Labels)/2+1)
	for i := 0; i < len(s.Labels); i += 2 {
		out = append(out, wireLabel{name: s.Labels[i], value: s.Labels[i+1]})
	}
	out = append(out, wireLabel{name: "__name__", value: s.Name})
	sort.Slice(out, func(i, j int) bool { return out[i].name < out[j].name })
	return out
}

// a sample is one value of one series in a batch, without its labels: once
// grouped into a timeSeries the label set is already on the series, not
// repeated per value.
type sample struct {
	value  float64
	millis int64
}

// a timeSeries is one label set with all the samples of this batch that belong
// to it, in timestamp order.
type timeSeries struct {
	labels  []wireLabel
	samples []sample
}

// groupSeries collects the samples of a batch per series, which is what makes
// batching worthwhile: the label set is sent once instead of per sample.
func groupSeries(batch []metrik.Sample) []timeSeries {
	index := map[string]int{}
	var series []timeSeries

	var key strings.Builder
	for _, s := range batch {
		labels := wireLabelsFor(s)
		key.Reset()
		for _, l := range labels {
			key.WriteString(l.name)
			key.WriteByte(0)
			key.WriteString(l.value)
			key.WriteByte(0)
		}
		k := key.String()
		at, ok := index[k]
		if !ok {
			series = append(series, timeSeries{labels: labels})
			at = len(series) - 1
			index[k] = at
		}
		series[at].samples = append(series[at].samples, sample{value: s.Value, millis: s.Millis})
	}
	return series
}

// ---------------------------------------------------------------
// prometheus remote-write protobuf
//
// Hand-encoded so prometheus/prometheus and its dependency tree stay out of
// this binary. The schema is small and frozen (prompb/remote.proto,
// prompb/types.proto):
//
//	WriteRequest { repeated TimeSeries timeseries = 1; }
//	TimeSeries   { repeated Label labels = 1; repeated Sample samples = 2; }
//	Label        { string name = 1; string value = 2; }
//	Sample       { double value = 1; int64 timestamp = 2; }
//
// Receivers require the labels of a series to be sorted by name and its samples
// to be in timestamp order; groupSeries and Push keep both.
// ---------------------------------------------------------------

// Protobuf wire types.
const (
	wireVarint  = 0
	wireFixed64 = 1
	wireBytes   = 2
)

// Field numbers of the messages above.
const (
	fieldWriteRequestTimeseries = 1
	fieldTimeSeriesLabels       = 1
	fieldTimeSeriesSamples      = 2
	fieldLabelName              = 1
	fieldLabelValue             = 2
	fieldSampleValue            = 1
	fieldSampleTimestamp        = 2
)

func marshalWriteRequest(series []timeSeries) []byte {
	size := 0
	for i := range series {
		size += embeddedSize(seriesSize(series[i]))
	}

	out := make([]byte, 0, size)
	for i := range series {
		out = appendTag(out, fieldWriteRequestTimeseries, wireBytes)
		out = appendVarint(out, uint64(seriesSize(series[i])))
		out = appendSeries(out, series[i])
	}
	return out
}

func appendSeries(out []byte, series timeSeries) []byte {
	for _, l := range series.labels {
		out = appendTag(out, fieldTimeSeriesLabels, wireBytes)
		out = appendVarint(out, uint64(labelSize(l)))
		if l.name != "" {
			out = appendString(out, fieldLabelName, l.name)
		}
		if l.value != "" {
			out = appendString(out, fieldLabelValue, l.value)
		}
	}
	for _, s := range series.samples {
		out = appendTag(out, fieldTimeSeriesSamples, wireBytes)
		out = appendVarint(out, uint64(sampleSize(s)))
		if s.value != 0 {
			out = appendTag(out, fieldSampleValue, wireFixed64)
			out = appendFixed64(out, math.Float64bits(s.value))
		}
		if s.millis != 0 {
			out = appendTag(out, fieldSampleTimestamp, wireVarint)
			out = appendVarint(out, uint64(s.millis))
		}
	}
	return out
}

func seriesSize(series timeSeries) int {
	size := 0
	for _, l := range series.labels {
		size += embeddedSize(labelSize(l))
	}
	for _, s := range series.samples {
		size += embeddedSize(sampleSize(s))
	}
	return size
}

// labelSize and sampleSize follow proto3 field presence: a scalar holding its
// zero value is omitted entirely, which is what the generated prompb types do.
// Matching that keeps the output byte-identical to the reference implementation,
// and the zeros are not rare here -- every digital contact reading "off" is one.
func labelSize(l wireLabel) int {
	size := 0
	if l.name != "" {
		size += 1 + varintSize(uint64(len(l.name))) + len(l.name)
	}
	if l.value != "" {
		size += 1 + varintSize(uint64(len(l.value))) + len(l.value)
	}
	return size
}

func sampleSize(s sample) int {
	size := 0
	if s.value != 0 {
		size += 1 + 8
	}
	if s.millis != 0 {
		size += 1 + varintSize(uint64(s.millis))
	}
	return size
}

// embeddedSize is the size of a length-delimited sub-message including its tag.
func embeddedSize(size int) int { return 1 + varintSize(uint64(size)) + size }

func appendTag(out []byte, field, wire int) []byte {
	return appendVarint(out, uint64(field)<<3|uint64(wire))
}

func appendString(out []byte, field int, value string) []byte {
	out = appendTag(out, field, wireBytes)
	out = appendVarint(out, uint64(len(value)))
	return append(out, value...)
}

func appendFixed64(out []byte, bits uint64) []byte {
	return append(out,
		byte(bits), byte(bits>>8), byte(bits>>16), byte(bits>>24),
		byte(bits>>32), byte(bits>>40), byte(bits>>48), byte(bits>>56))
}

func appendVarint(out []byte, v uint64) []byte {
	for v >= 0x80 {
		out = append(out, byte(v)|0x80)
		v >>= 7
	}
	return append(out, byte(v))
}

func varintSize(v uint64) int {
	size := 1
	for v >= 0x80 {
		v >>= 7
		size++
	}
	return size
}
