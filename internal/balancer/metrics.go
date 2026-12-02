package balancer

import "github.com/neubauerlukas207-cell/go-balancer/internal/metrics"

// Metrics groups everything the balancer exports on /metrics.
type Metrics struct {
	Registry *metrics.Registry

	Requests         *metrics.CounterVec   // responses sent to clients, by status code
	Duration         *metrics.HistogramVec // total request latency as seen by the client
	UpstreamRequests *metrics.CounterVec   // individual attempts, by backend and status code
	Retries          *metrics.CounterVec
	HealthChecks     *metrics.CounterVec
	BreakerChanges   *metrics.CounterVec
}

func newMetrics(pool *Pool) *Metrics {
	r := metrics.NewRegistry()
	m := &Metrics{
		Registry: r,
		Requests: r.NewCounterVec("balancer_requests_total",
			"Responses sent to clients.", "code"),
		Duration: r.NewHistogramVec("balancer_request_duration_seconds",
			"Time from receiving a request to the end of the response, retries included.",
			metrics.DefaultBuckets),
		UpstreamRequests: r.NewCounterVec("balancer_upstream_requests_total",
			"Requests sent to backends, including retries. code is \"error\" when no response arrived.",
			"backend", "code"),
		Retries: r.NewCounterVec("balancer_retries_total",
			"Requests repeated on another backend."),
		HealthChecks: r.NewCounterVec("balancer_health_checks_total",
			"Active health checks by result.", "backend", "result"),
		BreakerChanges: r.NewCounterVec("balancer_circuit_breaker_transitions_total",
			"Circuit breaker state changes.", "backend", "to"),
	}
	r.NewGaugeFunc("balancer_backend_up",
		"1 if the backend passes active health checks.", []string{"backend"},
		func(emit func(float64, ...string)) {
			for _, b := range pool.Backends() {
				v := 0.0
				if b.Healthy() {
					v = 1
				}
				emit(v, b.Name)
			}
		})
	r.NewGaugeFunc("balancer_backend_active_requests",
		"Requests currently in flight to the backend.", []string{"backend"},
		func(emit func(float64, ...string)) {
			for _, b := range pool.Backends() {
				emit(float64(b.Active()), b.Name)
			}
		})
	r.NewGaugeFunc("balancer_circuit_breaker_state",
		"Circuit breaker state: 0 closed, 1 open, 2 half-open.", []string{"backend"},
		func(emit func(float64, ...string)) {
			for _, b := range pool.Backends() {
				emit(float64(b.Breaker().State()), b.Name)
			}
		})
	return m
}
