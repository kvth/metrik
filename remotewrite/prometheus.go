package remotewrite

import (
	"compress/gzip"
	"fmt"
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/kvth/metrik"
)

// prometheusContentType is what every WritePrometheus caller serving HTTP
// wants on the response -- see WriteHTTP.
const prometheusContentType = "text/plain; version=0.0.4; charset=utf-8"

// WriteHTTP sets w's Content-Type for the Prometheus text exposition format
// and runs write, transparently gzip-compressing the body when r's
// Accept-Encoding says the scraper accepts it -- Prometheus and
// VictoriaMetrics both advertise this on every scrape, and the exposition
// format's repeated label text compresses well. write is typically
// WritePrometheus bound to a Source, but any function writing that format to
// an io.Writer works, e.g. one dumping several sources in sequence.
func WriteHTTP(w http.ResponseWriter, r *http.Request, write func(io.Writer) error) error {
	w.Header().Set("Content-Type", prometheusContentType)
	if !acceptsGzip(r) {
		return write(w)
	}
	w.Header().Set("Content-Encoding", "gzip")
	gz := gzip.NewWriter(w)
	err := write(gz)
	if closeErr := gz.Close(); err == nil {
		err = closeErr
	}
	return err
}

// acceptsGzip reports whether r's Accept-Encoding lists gzip among the
// comma-separated codings the client accepts, ignoring any q-value -- no
// scraper here has ever sent q=0 to explicitly reject it.
func acceptsGzip(r *http.Request) bool {
	for _, coding := range strings.Split(r.Header.Get("Accept-Encoding"), ",") {
		coding, _, _ = strings.Cut(strings.TrimSpace(coding), ";")
		if strings.EqualFold(coding, "gzip") {
			return true
		}
	}
	return false
}

// WritePrometheus writes source's current snapshot, stamped with ts, to w in
// the Prometheus text exposition format -- metric{label="value",...} value
// timestamp, one line per series. Unlike Push it is synchronous and returns
// as soon as w has everything, with no batching, backoff or retry: for a
// caller that wants the samples in the moment -- a debug dump, a file, a
// test -- rather than delivered to a remote-write sink.
func WritePrometheus(w io.Writer, source Source, ts time.Time) error {
	millis := ts.UnixMilli()
	if ts.IsZero() {
		millis = 0
	}
	for _, sample := range source.Snapshot(millis) {
		if err := writeSample(w, sample); err != nil {
			return fmt.Errorf("remotewrite: write sample: %w", err)
		}
	}
	return nil
}

func writeSample(w io.Writer, s metrik.Sample) error {
	var b strings.Builder
	b.WriteString(s.Name)
	if len(s.Labels) > 0 {
		b.WriteByte('{')
		for i := 0; i < len(s.Labels); i += 2 {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteString(s.Labels[i])
			b.WriteString(`="`)
			b.WriteString(escapeLabelValue(s.Labels[i+1]))
			b.WriteByte('"')
		}
		b.WriteByte('}')
	}
	b.WriteByte(' ')
	b.WriteString(formatValue(s.Value))
	if s.Millis != 0 {
		b.WriteByte(' ')
		b.WriteString(strconv.FormatInt(s.Millis, 10))
	}
	b.WriteByte('\n')
	_, err := io.WriteString(w, b.String())
	return err
}

// escapeLabelValue escapes what the exposition format's quoted label value
// cannot hold literally.
func escapeLabelValue(v string) string {
	v = strings.ReplaceAll(v, `\`, `\\`)
	v = strings.ReplaceAll(v, "\n", `\n`)
	v = strings.ReplaceAll(v, `"`, `\"`)
	return v
}

// formatValue is a sample's value in the exposition format, which spells the
// two infinities and NaN out explicitly -- Go's own "+Inf"/"NaN" tokens
// happen to already match, but strconv gives no guarantee they always will.
func formatValue(v float64) string {
	switch {
	case math.IsNaN(v):
		return "NaN"
	case math.IsInf(v, 1):
		return "+Inf"
	case math.IsInf(v, -1):
		return "-Inf"
	default:
		return strconv.FormatFloat(v, 'g', -1, 64)
	}
}
