package balancer

import (
	"net/http"
	"testing"
	"time"

	"github.com/neubauerlukas207-cell/go-balancer/internal/config"
)

func TestProbeStateHysteresis(t *testing.T) {
	var s probeState
	healthy := true
	steps := []struct {
		ok   bool
		want bool
	}{
		{false, true},  // one failure is not enough (threshold 3)
		{false, true},  // two
		{true, true},   // success resets the failure run
		{false, true},  // 1
		{false, true},  // 2
		{false, false}, // 3 -> down
		{false, false},
		{true, false}, // 1 success of 2 needed
		{false, false},
		{true, false},
		{true, true}, // 2 in a row -> up
	}
	for i, st := range steps {
		healthy = s.observe(st.ok, healthy, 2, 3)
		if healthy != st.want {
			t.Fatalf("step %d (ok=%v): healthy=%v, want %v", i, st.ok, healthy, st.want)
		}
	}
}

func TestProbeBackoff(t *testing.T) {
	const interval, maxDelay = time.Second, 10 * time.Second
	tests := []struct {
		failures int
		healthy  bool
		want     time.Duration
	}{
		{0, true, time.Second},
		{2, true, time.Second}, // still healthy: normal interval
		{3, false, time.Second},
		{4, false, 2 * time.Second},
		{5, false, 4 * time.Second},
		{6, false, 8 * time.Second},
		{7, false, 10 * time.Second}, // capped
		{1000, false, 10 * time.Second},
	}
	for _, tt := range tests {
		if got := nextProbeDelay(interval, maxDelay, tt.failures, 3, tt.healthy); got != tt.want {
			t.Errorf("failures=%d healthy=%v: got %s, want %s", tt.failures, tt.healthy, got, tt.want)
		}
	}
}

func TestHealthCheckMarksBackendDownAndUp(t *testing.T) {
	a := startBackend(t, "a")
	b := startBackend(t, "b")
	cfg := testConfig(t, config.RoundRobin, a.URL, b.URL)
	fastHealthChecks(cfg)
	lb, front := startLB(t, cfg)
	runHealthChecks(t, lb)
	backA := lb.Pool().Backends()[0]

	// outage
	a.down.Store(true)
	eventually(t, 2*time.Second, func() bool { return !backA.Healthy() }, "backend a marked unhealthy")
	before := b.hits.Load()
	for range 10 {
		if code, body := get(t, front.URL); code != http.StatusOK || body != "b" {
			t.Fatalf("during outage got %d %q, want 200 from b", code, body)
		}
	}
	if got := b.hits.Load() - before; got != 10 {
		t.Fatalf("b served %d of 10 requests during the outage", got)
	}
	if got := lb.Metrics().HealthChecks.Value("a", "failure"); got < 2 {
		t.Fatalf("failed health checks recorded: %v", got)
	}

	// recovery
	a.down.Store(false)
	eventually(t, 2*time.Second, backA.Healthy, "backend a healthy again")
	beforeA := a.hits.Load()
	for range 10 {
		get(t, front.URL)
	}
	if got := a.hits.Load() - beforeA; got != 5 {
		t.Fatalf("after recovery a served %d of 10 requests, want 5 (round robin)", got)
	}
}

func TestHealthCheckBacksOffWhileDown(t *testing.T) {
	a := startBackend(t, "a")
	a.down.Store(true)
	cfg := testConfig(t, config.RoundRobin, a.URL)
	fastHealthChecks(cfg)
	cfg.HealthCheck.Interval = config.D(2 * time.Millisecond)
	cfg.HealthCheck.MaxBackoff = config.D(100 * time.Millisecond)
	lb, _ := startLB(t, cfg)
	runHealthChecks(t, lb)

	time.Sleep(400 * time.Millisecond)
	// without backoff this would be ~200 probes; with it: 2+2+4+…+100 ms
	// reaches the cap after ~8 probes and then probes every 100 ms
	probes := lb.Metrics().HealthChecks.Value("a", "failure")
	if probes < 3 || probes > 20 {
		t.Fatalf("%v probes in 400 ms, expected exponential backoff (3..20)", probes)
	}
}
