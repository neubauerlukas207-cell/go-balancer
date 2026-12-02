// Package metrics is a minimal Prometheus client: counters, histograms and
// gauges computed at scrape time, exposed in the text exposition format 0.0.4.
package metrics

import (
	"bytes"
	"fmt"
	"io"
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
)

// DefaultBuckets are latency buckets in seconds (same as the official client).
var DefaultBuckets = []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10}

type collector interface {
	metricName() string
	write(buf *bytes.Buffer)
}

// Registry holds metrics and renders them in registration order.
type Registry struct {
	mu         sync.Mutex
	collectors []collector
	names      map[string]bool
}

// NewRegistry returns an empty registry.
func NewRegistry() *Registry {
	return &Registry{names: make(map[string]bool)}
}

func (r *Registry) register(c collector) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.names[c.metricName()] {
		panic("metrics: duplicate metric " + c.metricName())
	}
	r.names[c.metricName()] = true
	r.collectors = append(r.collectors, c)
}

// WriteTo renders all metrics.
func (r *Registry) WriteTo(w io.Writer) (int64, error) {
	r.mu.Lock()
	cs := append([]collector(nil), r.collectors...)
	r.mu.Unlock()

	var buf bytes.Buffer
	for _, c := range cs {
		c.write(&buf)
	}
	return buf.WriteTo(w)
}

// Handler serves the metrics over HTTP.
func (r *Registry) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		_, _ = r.WriteTo(w)
	})
}

// ---------------------------------------------------------------- counter

// CounterVec is a monotonically increasing counter partitioned by labels.
type CounterVec struct {
	name, help string
	labels     []string
	mu         sync.Mutex
	series     map[string]*counterSeries
}

type counterSeries struct {
	values []string
	value  float64
}

// NewCounterVec registers a counter with the given label names.
func (r *Registry) NewCounterVec(name, help string, labels ...string) *CounterVec {
	c := &CounterVec{name: name, help: help, labels: labels, series: make(map[string]*counterSeries)}
	r.register(c)
	return c
}

// Add increases the counter. Negative deltas panic, as counters never go down.
func (c *CounterVec) Add(delta float64, values ...string) {
	if delta < 0 {
		panic("metrics: counter cannot decrease")
	}
	checkLabels(c.name, c.labels, values)
	k := seriesKey(values)
	c.mu.Lock()
	s, ok := c.series[k]
	if !ok {
		s = &counterSeries{values: append([]string(nil), values...)}
		c.series[k] = s
	}
	s.value += delta
	c.mu.Unlock()
}

// Inc increases the counter by one.
func (c *CounterVec) Inc(values ...string) { c.Add(1, values...) }

// Value returns the current value of one series (0 if it does not exist).
func (c *CounterVec) Value(values ...string) float64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	if s, ok := c.series[seriesKey(values)]; ok {
		return s.value
	}
	return 0
}

func (c *CounterVec) metricName() string { return c.name }

func (c *CounterVec) write(buf *bytes.Buffer) {
	writeHeader(buf, c.name, c.help, "counter")
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, k := range sortedKeys(c.series) {
		s := c.series[k]
		writeSample(buf, c.name, c.labels, s.values, s.value)
	}
}

// -------------------------------------------------------------- histogram

// HistogramVec counts observations into cumulative buckets.
type HistogramVec struct {
	name, help string
	labels     []string
	buckets    []float64
	mu         sync.Mutex
	series     map[string]*histogramSeries
}

type histogramSeries struct {
	values []string
	counts []uint64 // non-cumulative count per bucket
	sum    float64
	count  uint64
}

// NewHistogramVec registers a histogram. Buckets must be sorted ascending.
func (r *Registry) NewHistogramVec(name, help string, buckets []float64, labels ...string) *HistogramVec {
	if !sort.Float64sAreSorted(buckets) {
		panic("metrics: histogram buckets must be sorted")
	}
	h := &HistogramVec{
		name: name, help: help, labels: labels,
		buckets: append([]float64(nil), buckets...),
		series:  make(map[string]*histogramSeries),
	}
	r.register(h)
	return h
}

// Observe records one value.
func (h *HistogramVec) Observe(v float64, values ...string) {
	checkLabels(h.name, h.labels, values)
	k := seriesKey(values)
	h.mu.Lock()
	defer h.mu.Unlock()
	s, ok := h.series[k]
	if !ok {
		s = &histogramSeries{values: append([]string(nil), values...), counts: make([]uint64, len(h.buckets))}
		h.series[k] = s
	}
	// first bucket whose upper bound is >= v ("le" is inclusive)
	if i := sort.SearchFloat64s(h.buckets, v); i < len(h.buckets) {
		s.counts[i]++
	}
	s.sum += v
	s.count++
}

// Count returns the number of observations of one series.
func (h *HistogramVec) Count(values ...string) uint64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	if s, ok := h.series[seriesKey(values)]; ok {
		return s.count
	}
	return 0
}

func (h *HistogramVec) metricName() string { return h.name }

func (h *HistogramVec) write(buf *bytes.Buffer) {
	writeHeader(buf, h.name, h.help, "histogram")
	names := append(append([]string(nil), h.labels...), "le")
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, k := range sortedKeys(h.series) {
		s := h.series[k]
		values := append(append([]string(nil), s.values...), "")
		var cumulative uint64
		for i, upper := range h.buckets {
			cumulative += s.counts[i]
			values[len(values)-1] = formatFloat(upper)
			writeSample(buf, h.name+"_bucket", names, values, float64(cumulative))
		}
		values[len(values)-1] = "+Inf"
		writeSample(buf, h.name+"_bucket", names, values, float64(s.count))
		writeSample(buf, h.name+"_sum", h.labels, s.values, s.sum)
		writeSample(buf, h.name+"_count", h.labels, s.values, float64(s.count))
	}
}

// ------------------------------------------------------------------ gauge

// GaugeFunc is a gauge whose samples are produced by a callback at scrape time.
// It is used for values that already live elsewhere (backend health,
// active connections), so they never get out of sync.
type GaugeFunc struct {
	name, help string
	labels     []string
	collect    func(emit func(value float64, labelValues ...string))
}

// NewGaugeFunc registers a callback gauge.
func (r *Registry) NewGaugeFunc(name, help string, labels []string, collect func(emit func(value float64, labelValues ...string))) {
	r.register(&GaugeFunc{name: name, help: help, labels: labels, collect: collect})
}

func (g *GaugeFunc) metricName() string { return g.name }

func (g *GaugeFunc) write(buf *bytes.Buffer) {
	type sample struct {
		values []string
		value  float64
	}
	var samples []sample
	g.collect(func(v float64, values ...string) {
		checkLabels(g.name, g.labels, values)
		samples = append(samples, sample{append([]string(nil), values...), v})
	})
	sort.SliceStable(samples, func(i, j int) bool {
		return seriesKey(samples[i].values) < seriesKey(samples[j].values)
	})
	writeHeader(buf, g.name, g.help, "gauge")
	for _, s := range samples {
		writeSample(buf, g.name, g.labels, s.values, s.value)
	}
}

// ---------------------------------------------------------------- helpers

var (
	labelEscaper = strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`)
	helpEscaper  = strings.NewReplacer(`\`, `\\`, "\n", `\n`)
)

func writeHeader(buf *bytes.Buffer, name, help, typ string) {
	fmt.Fprintf(buf, "# HELP %s %s\n# TYPE %s %s\n", name, helpEscaper.Replace(help), name, typ)
}

func writeSample(buf *bytes.Buffer, name string, labels, values []string, v float64) {
	buf.WriteString(name)
	if len(labels) > 0 {
		buf.WriteByte('{')
		for i, l := range labels {
			if i > 0 {
				buf.WriteByte(',')
			}
			buf.WriteString(l)
			buf.WriteString(`="`)
			buf.WriteString(labelEscaper.Replace(values[i]))
			buf.WriteByte('"')
		}
		buf.WriteByte('}')
	}
	buf.WriteByte(' ')
	buf.WriteString(formatFloat(v))
	buf.WriteByte('\n')
}

func formatFloat(v float64) string {
	switch {
	case math.IsInf(v, 1):
		return "+Inf"
	case math.IsInf(v, -1):
		return "-Inf"
	case math.IsNaN(v):
		return "NaN"
	}
	return strconv.FormatFloat(v, 'g', -1, 64)
}

func checkLabels(name string, labels, values []string) {
	if len(labels) != len(values) {
		panic(fmt.Sprintf("metrics: %s expects %d label values, got %d", name, len(labels), len(values)))
	}
}

func seriesKey(values []string) string { return strings.Join(values, "\xff") }

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
