package metrics

import (
	"io"
	"math"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

func render(t *testing.T, r *Registry) string {
	t.Helper()
	var sb strings.Builder
	if _, err := r.WriteTo(&sb); err != nil {
		t.Fatal(err)
	}
	return sb.String()
}

func TestExpositionFormat(t *testing.T) {
	r := NewRegistry()
	c := r.NewCounterVec("http_requests_total", "Requests.\nSecond line.", "method", "code")
	c.Inc("GET", "200")
	c.Add(2, "GET", "200")
	c.Inc("POST", "500")
	c.Inc("GET", `quote" back\slash`+"\n")

	h := r.NewHistogramVec("latency_seconds", "Latency.", []float64{0.1, 0.5, 1})
	for _, v := range []float64{0.05, 0.1, 0.3, 2} {
		h.Observe(v)
	}

	r.NewGaugeFunc("up", "Up.", []string{"backend"}, func(emit func(float64, ...string)) {
		emit(0, "b")
		emit(1, "a")
	})

	want := `# HELP http_requests_total Requests.\nSecond line.
# TYPE http_requests_total counter
http_requests_total{method="GET",code="200"} 3
http_requests_total{method="GET",code="quote\" back\\slash\n"} 1
http_requests_total{method="POST",code="500"} 1
# HELP latency_seconds Latency.
# TYPE latency_seconds histogram
latency_seconds_bucket{le="0.1"} 2
latency_seconds_bucket{le="0.5"} 3
latency_seconds_bucket{le="1"} 3
latency_seconds_bucket{le="+Inf"} 4
latency_seconds_sum 2.45
latency_seconds_count 4
# HELP up Up.
# TYPE up gauge
up{backend="a"} 1
up{backend="b"} 0
`
	if got := render(t, r); got != want {
		t.Fatalf("unexpected output:\n--- got ---\n%s\n--- want ---\n%s", got, want)
	}
}

func TestHistogramWithLabels(t *testing.T) {
	r := NewRegistry()
	h := r.NewHistogramVec("d", "D.", []float64{1}, "backend")
	h.Observe(0.5, "x")
	h.Observe(3, "x")
	out := render(t, r)
	for _, line := range []string{
		`d_bucket{backend="x",le="1"} 1`,
		`d_bucket{backend="x",le="+Inf"} 2`,
		`d_sum{backend="x"} 3.5`,
		`d_count{backend="x"} 2`,
	} {
		if !strings.Contains(out, line+"\n") {
			t.Errorf("missing %q in\n%s", line, out)
		}
	}
	if h.Count("x") != 2 || h.Count("y") != 0 {
		t.Errorf("Count: %d %d", h.Count("x"), h.Count("y"))
	}
}

func TestEmptyCounterHasHeaderOnly(t *testing.T) {
	r := NewRegistry()
	r.NewCounterVec("retries_total", "Retries.")
	if got := render(t, r); got != "# HELP retries_total Retries.\n# TYPE retries_total counter\n" {
		t.Fatalf("got %q", got)
	}
}

func TestFormatFloat(t *testing.T) {
	cases := map[float64]string{1: "1", 0.25: "0.25", 1e21: "1e+21", math.Inf(1): "+Inf", math.Inf(-1): "-Inf", math.NaN(): "NaN"}
	for v, want := range cases {
		if got := formatFloat(v); got != want {
			t.Errorf("formatFloat(%v) = %q, want %q", v, got, want)
		}
	}
}

func TestMisusePanics(t *testing.T) {
	expectPanic := func(name string, f func()) {
		t.Helper()
		defer func() {
			if recover() == nil {
				t.Errorf("%s: expected panic", name)
			}
		}()
		f()
	}
	r := NewRegistry()
	c := r.NewCounterVec("c", "C.", "a")
	expectPanic("wrong label count", func() { c.Inc() })
	expectPanic("negative add", func() { c.Add(-1, "x") })
	expectPanic("duplicate name", func() { r.NewCounterVec("c", "again") })
	expectPanic("unsorted buckets", func() { r.NewHistogramVec("h", "H.", []float64{2, 1}) })
}

func TestConcurrentUpdates(t *testing.T) {
	r := NewRegistry()
	c := r.NewCounterVec("c", "C.", "worker")
	h := r.NewHistogramVec("h", "H.", DefaultBuckets)
	var wg sync.WaitGroup
	for w := range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			label := string(rune('a' + w%4))
			for range 1000 {
				c.Inc(label)
				h.Observe(0.01)
			}
			_, _ = r.WriteTo(io.Discard) // scrapes race with updates
		}()
	}
	wg.Wait()
	total := 0.0
	for _, l := range []string{"a", "b", "c", "d"} {
		total += c.Value(l)
	}
	if total != 16000 || h.Count() != 16000 {
		t.Fatalf("lost updates: counter %v, histogram %d", total, h.Count())
	}
}

func TestHandler(t *testing.T) {
	r := NewRegistry()
	r.NewCounterVec("x_total", "X.").Inc()
	rec := httptest.NewRecorder()
	r.Handler().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/plain; version=0.0.4") {
		t.Errorf("content type %q", ct)
	}
	if !strings.Contains(rec.Body.String(), "x_total 1\n") {
		t.Errorf("body %q", rec.Body.String())
	}
}
