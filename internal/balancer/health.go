package balancer

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/neubauerlukas207-cell/go-balancer/internal/config"
)

// HealthChecker actively probes every backend in its own goroutine.
type HealthChecker struct {
	backends []*Backend
	client   *http.Client
	cfg      config.HealthCheck
	logger   *slog.Logger
	metrics  *Metrics
}

// Run probes until ctx is cancelled.
func (h *HealthChecker) Run(ctx context.Context) {
	var wg sync.WaitGroup
	for _, b := range h.backends {
		wg.Add(1)
		go func() {
			defer wg.Done()
			h.watch(ctx, b)
		}()
	}
	wg.Wait()
}

func (h *HealthChecker) watch(ctx context.Context, b *Backend) {
	var st probeState
	timer := time.NewTimer(0) // first probe right away
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		ok := h.probe(ctx, b)
		if ctx.Err() != nil {
			return
		}
		result := "success"
		if !ok {
			result = "failure"
		}
		h.metrics.HealthChecks.Inc(b.Name, result)

		healthy := st.observe(ok, b.Healthy(), h.cfg.HealthyThreshold, h.cfg.UnhealthyThreshold)
		if b.setHealthy(healthy) {
			if healthy {
				h.logger.Info("backend is healthy again", "backend", b.Name)
			} else {
				h.logger.Warn("backend marked unhealthy", "backend", b.Name, "failures", st.failures)
			}
		}
		timer.Reset(nextProbeDelay(h.cfg.Interval.Duration, h.cfg.MaxBackoff.Duration,
			st.failures, h.cfg.UnhealthyThreshold, healthy))
	}
}

// probe sends GET <backend><path>; any 2xx or 3xx answer counts as healthy.
func (h *HealthChecker) probe(ctx context.Context, b *Backend) bool {
	ctx, cancel := context.WithTimeout(ctx, h.cfg.Timeout.Duration)
	defer cancel()
	target := strings.TrimSuffix(b.URL.String(), "/") + h.cfg.Path
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return false
	}
	req.Header.Set("User-Agent", "go-balancer-healthcheck")
	resp, err := h.client.Do(req)
	if err != nil {
		return false
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
	resp.Body.Close()
	return resp.StatusCode >= 200 && resp.StatusCode < 400
}

// probeState counts consecutive probe results for one backend.
type probeState struct {
	successes, failures int
}

// observe records a probe result and returns the new health state. A backend
// changes state only after a run of equal results (hysteresis), so a single
// lost probe does not flap it.
func (s *probeState) observe(ok, healthy bool, healthyThreshold, unhealthyThreshold int) bool {
	if ok {
		s.successes++
		s.failures = 0
		if !healthy && s.successes >= healthyThreshold {
			return true
		}
		return healthy
	}
	s.failures++
	s.successes = 0
	if healthy && s.failures >= unhealthyThreshold {
		return false
	}
	return healthy
}

// nextProbeDelay returns how long to wait before the next probe. Healthy
// backends are probed every interval; a dead backend is probed with
// exponential backoff (interval, 2×, 4×, … up to max) so that a long outage
// does not cost a request every few seconds.
func nextProbeDelay(interval, maxDelay time.Duration, failures, unhealthyThreshold int, healthy bool) time.Duration {
	if healthy {
		return interval
	}
	d := interval
	for i := unhealthyThreshold; i < failures && d < maxDelay; i++ {
		d *= 2
	}
	return min(d, maxDelay)
}
