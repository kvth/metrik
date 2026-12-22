package remotewrite

import (
	"compress/gzip"
	"io"
	"math"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/kvth/metrik"
)

// TestWritePrometheus checks the exposition format for a plain series, one
// needing its label value escaped, and the timestamp.
func TestWritePrometheus(t *testing.T) {
	set := metrik.NewSet()
	set.NewGauge("klima_pump_pressure_bar", "pump", "p04").Set(2.5)
	set.NewCounter("klima_scan_cycles_total").Add(4096)
	set.NewGauge("klima_quoted", "msg", `say "hi"\n`)

	var b strings.Builder
	ts := time.UnixMilli(1769858400000)
	if err := WritePrometheus(&b, set, ts); err != nil {
		t.Fatalf("WritePrometheus: %v", err)
	}
	got := b.String()

	for _, want := range []string{
		`klima_pump_pressure_bar{pump="p04"} 2.5 1769858400000` + "\n",
		`klima_scan_cycles_total 4096 1769858400000` + "\n",
		`klima_quoted{msg="say \"hi\"\\n"} 0 1769858400000` + "\n",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("missing line %q in:\n%s", want, got)
		}
	}
}

// TestWriteHTTP checks that a scraper's Accept-Encoding decides whether the
// body comes back gzipped, and that either way it round-trips to the same
// exposition text.
func TestWriteHTTP(t *testing.T) {
	set := metrik.NewSet()
	set.NewGauge("klima_pump_pressure_bar", "pump", "p04").Set(2.5)
	want := "klima_pump_pressure_bar{pump=\"p04\"} 2.5\n"
	write := func(w io.Writer) error { return WritePrometheus(w, set, time.Time{}) }

	for name, acceptEncoding := range map[string]string{
		"no header":         "",
		"gzip":              "gzip",
		"gzip with q-value": "deflate;q=0.5, gzip;q=0.8",
		"identity only":     "identity",
	} {
		t.Run(name, func(t *testing.T) {
			req := httptest.NewRequest("GET", "/metrics", nil)
			if acceptEncoding != "" {
				req.Header.Set("Accept-Encoding", acceptEncoding)
			}
			rec := httptest.NewRecorder()

			if err := WriteHTTP(rec, req, write); err != nil {
				t.Fatalf("WriteHTTP: %v", err)
			}

			if ct := rec.Header().Get("Content-Type"); ct != prometheusContentType {
				t.Errorf("Content-Type = %q, want %q", ct, prometheusContentType)
			}

			gzipped := strings.Contains(strings.ToLower(acceptEncoding), "gzip")
			if got := rec.Header().Get("Content-Encoding"); gzipped && got != "gzip" {
				t.Errorf("Content-Encoding = %q, want %q", got, "gzip")
			} else if !gzipped && got != "" {
				t.Errorf("Content-Encoding = %q, want none", got)
			}

			body := rec.Body.Bytes()
			if gzipped {
				zr, err := gzip.NewReader(rec.Body)
				if err != nil {
					t.Fatalf("gzip.NewReader: %v", err)
				}
				body, err = io.ReadAll(zr)
				if err != nil {
					t.Fatalf("read gzip body: %v", err)
				}
			}
			if string(body) != want {
				t.Errorf("body = %q, want %q", body, want)
			}
		})
	}
}

// TestWritePrometheusHistogram pins a histogram's exposition, which is what
// histogram_quantile reads: cumulative buckets with le sorted in among the
// other labels, +Inf last, then sum and count; an observation on a bound
// counts in that bound's bucket.
func TestWritePrometheusHistogram(t *testing.T) {
	set := metrik.NewSet()
	h := set.NewHistogram("gw_wait_seconds", []float64{0.01, 0.1, 1}, "unit", "3", "bus", "a")
	for _, v := range []float64{0.005, 0.1, 0.5, 7} {
		h.Observe(v)
	}

	var b strings.Builder
	if err := WritePrometheus(&b, set, time.Time{}); err != nil {
		t.Fatalf("WritePrometheus: %v", err)
	}
	want := `gw_wait_seconds_bucket{bus="a",le="0.01",unit="3"} 1
gw_wait_seconds_bucket{bus="a",le="0.1",unit="3"} 2
gw_wait_seconds_bucket{bus="a",le="1",unit="3"} 3
gw_wait_seconds_bucket{bus="a",le="+Inf",unit="3"} 4
gw_wait_seconds_sum{bus="a",unit="3"} 7.605
gw_wait_seconds_count{bus="a",unit="3"} 4
`
	if got := b.String(); got != want {
		t.Errorf("got:\n%s\nwant:\n%s", got, want)
	}
}

// TestFormatValue pins how the two infinities and NaN are spelled, since a
// faulted analog read can produce either.
func TestFormatValue(t *testing.T) {
	for name, v := range map[string]float64{
		"+Inf": math.Inf(1),
		"-Inf": math.Inf(-1),
		"NaN":  math.NaN(),
	} {
		if got := formatValue(v); got != name {
			t.Errorf("formatValue(%s) = %q, want %q", name, got, name)
		}
	}
	if got := formatValue(2.5); got != "2.5" {
		t.Errorf("formatValue(2.5) = %q, want %q", got, "2.5")
	}
}
