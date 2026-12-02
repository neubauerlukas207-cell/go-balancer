package balancer

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/neubauerlukas207-cell/go-balancer/internal/config"
)

// testBackend is an httptest server that answers with its name and can be
// switched "down" (every request, health checks included, gets 503).
type testBackend struct {
	*httptest.Server
	name string
	hits atomic.Int64 // successfully served non-health requests
	down atomic.Bool
}

func startBackend(t *testing.T, name string) *testBackend {
	t.Helper()
	tb := &testBackend{name: name}
	tb.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if tb.down.Load() {
			http.Error(w, "down", http.StatusServiceUnavailable)
			return
		}
		if r.URL.Path == "/healthz" {
			_, _ = io.WriteString(w, "ok")
			return
		}
		tb.hits.Add(1)
		_, _ = io.WriteString(w, name)
	}))
	t.Cleanup(tb.Close)
	return tb
}

// startHandler starts a backend with a custom handler.
func startHandler(t *testing.T, h http.HandlerFunc) *httptest.Server {
	t.Helper()
	s := httptest.NewServer(h)
	t.Cleanup(s.Close)
	return s
}

// deadURL returns the address of a server that is no longer listening.
func deadURL(t *testing.T) string {
	t.Helper()
	s := httptest.NewServer(http.NotFoundHandler())
	u := s.URL
	s.Close()
	return u
}

// testConfig builds a valid configuration with backends named a, b, c, ...
// Health checks are disabled unless a test turns them on.
func testConfig(t *testing.T, strategy string, urls ...string) *config.Config {
	t.Helper()
	cfg := &config.Config{Strategy: strategy}
	for i, u := range urls {
		cfg.Backends = append(cfg.Backends, config.Backend{Name: string(rune('a' + i)), URL: u})
	}
	cfg.HealthCheck.Disabled = true
	cfg.ApplyDefaults()
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	return cfg
}

// fastHealthChecks makes active checks run every few milliseconds.
func fastHealthChecks(cfg *config.Config) {
	cfg.HealthCheck = config.HealthCheck{
		Path:               "/healthz",
		Interval:           config.D(5 * time.Millisecond),
		Timeout:            config.D(time.Second),
		MaxBackoff:         config.D(20 * time.Millisecond),
		HealthyThreshold:   2,
		UnhealthyThreshold: 2,
	}
}

// startLB builds a balancer and serves its proxy handler on a test server.
func startLB(t *testing.T, cfg *config.Config, opts ...Option) (*Balancer, *httptest.Server) {
	t.Helper()
	lb, err := New(cfg, nil, opts...)
	if err != nil {
		t.Fatal(err)
	}
	front := httptest.NewServer(lb.Handler())
	t.Cleanup(front.Close)
	return lb, front
}

// runHealthChecks runs active health checks until the test ends.
func runHealthChecks(t *testing.T, lb *Balancer) {
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		lb.health.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		wg.Wait()
	})
}

var testClient = &http.Client{
	Timeout:   10 * time.Second,
	Transport: &http.Transport{MaxIdleConnsPerHost: 100},
}

// fetch performs a request and returns status and body. It is safe to call
// from any goroutine.
func fetch(method, url string, body io.Reader) (int, string, error) {
	req, err := http.NewRequest(method, url, body)
	if err != nil {
		return 0, "", err
	}
	resp, err := testClient.Do(req)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b), err
}

// get is fetch for the test goroutine: it fails the test on transport errors.
func get(t *testing.T, url string) (int, string) {
	t.Helper()
	code, body, err := fetch(http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	return code, body
}

// eventually polls cond until it holds or the timeout expires.
func eventually(t *testing.T, timeout time.Duration, cond func() bool, format string, args ...any) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting: "+format, args...)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// fakeClock is a manually advanced clock for circuit breaker tests.
type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock() *fakeClock { return &fakeClock{now: time.Unix(1_700_000_000, 0)} }

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

func backendNames(bs []*Backend) string {
	s := ""
	for _, b := range bs {
		s += b.Name
	}
	return s
}

func newTestBackends(names ...string) []*Backend {
	var out []*Backend
	for _, n := range names {
		out = append(out, NewBackend(n, nil, 1, NewBreaker(3, time.Second, nil)))
	}
	return out
}
