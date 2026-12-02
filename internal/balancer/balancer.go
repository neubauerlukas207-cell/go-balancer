// Package balancer implements an HTTP (L7) reverse proxy and load balancer.
package balancer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"sync"
	"time"

	"github.com/neubauerlukas207-cell/go-balancer/internal/config"
)

// Balancer ties together the pool, the proxy, health checking and metrics.
type Balancer struct {
	cfg       *config.Config
	pool      *Pool
	proxy     *Proxy
	health    *HealthChecker
	metrics   *Metrics
	transport *http.Transport
	logger    *slog.Logger
}

// Option customises a Balancer (used mainly by tests).
type Option func(*options)

type options struct {
	now func() time.Time
}

// WithClock replaces time.Now in the circuit breakers.
func WithClock(now func() time.Time) Option {
	return func(o *options) { o.now = now }
}

// New builds a balancer from a validated configuration.
func New(cfg *config.Config, logger *slog.Logger, opts ...Option) (*Balancer, error) {
	var o options
	for _, opt := range opts {
		opt(&o)
	}
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	strategy, err := NewStrategy(cfg.Strategy)
	if err != nil {
		return nil, err
	}

	lb := &Balancer{cfg: cfg, logger: logger}
	backends := make([]*Backend, 0, len(cfg.Backends))
	for i, bc := range cfg.Backends {
		u, err := url.Parse(bc.URL)
		if err != nil {
			return nil, fmt.Errorf("backends[%d]: %w", i, err)
		}
		name := bc.Name
		if name == "" {
			name = u.Host
		}
		br := NewBreaker(cfg.CircuitBreaker.FailureThreshold, cfg.CircuitBreaker.OpenTimeout.Duration, o.now)
		br.onChange = func(from, to BreakerState) {
			lb.metrics.BreakerChanges.Inc(name, to.String())
			lb.logger.Warn("circuit breaker changed state", "backend", name, "from", from.String(), "to", to.String())
		}
		backends = append(backends, NewBackend(name, u, bc.Weight, br))
	}
	lb.pool = NewPool(backends, strategy)
	lb.metrics = newMetrics(lb.pool)

	lb.transport = &http.Transport{
		Proxy: nil, // never route backend traffic through HTTP_PROXY
		DialContext: (&net.Dialer{
			Timeout:   cfg.Timeouts.Dial.Duration,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		MaxIdleConns:          512,
		MaxIdleConnsPerHost:   64,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   5 * time.Second,
		ResponseHeaderTimeout: cfg.Timeouts.ResponseHeader.Duration,
		ForceAttemptHTTP2:     true,
	}
	lb.proxy = &Proxy{
		pool:         lb.pool,
		transport:    lb.transport,
		maxAttempts:  cfg.Retry.MaxAttempts,
		maxBodyBytes: cfg.Retry.MaxBodyBytes,
		metrics:      lb.metrics,
		logger:       logger,
	}
	lb.health = &HealthChecker{
		backends: backends,
		client: &http.Client{
			Transport: lb.transport,
			// a redirect is a valid answer; do not follow it
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		cfg:     cfg.HealthCheck,
		logger:  logger,
		metrics: lb.metrics,
	}
	return lb, nil
}

// Handler is the proxying handler.
func (lb *Balancer) Handler() http.Handler { return lb.proxy }

// Pool exposes the backends (for status output and tests).
func (lb *Balancer) Pool() *Pool { return lb.pool }

// Metrics exposes the metric set.
func (lb *Balancer) Metrics() *Metrics { return lb.metrics }

// AdminHandler serves /metrics, /status and /healthz.
func (lb *Balancer) AdminHandler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", lb.metrics.Registry.Handler())
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		_ = enc.Encode(lb.Status())
	})
	return mux
}

// BackendStatus is one entry of /status.
type BackendStatus struct {
	Name    string `json:"name"`
	URL     string `json:"url"`
	Weight  int    `json:"weight"`
	Healthy bool   `json:"healthy"`
	Breaker string `json:"circuit_breaker"`
	Active  int64  `json:"active_requests"`
}

// Status returns a snapshot of all backends.
func (lb *Balancer) Status() []BackendStatus {
	out := make([]BackendStatus, 0, len(lb.pool.backends))
	for _, b := range lb.pool.backends {
		out = append(out, BackendStatus{
			Name: b.Name, URL: b.URL.String(), Weight: b.Weight,
			Healthy: b.Healthy(), Breaker: b.breaker.State().String(), Active: b.Active(),
		})
	}
	return out
}

// Run listens on the configured addresses and serves until ctx is cancelled.
func (lb *Balancer) Run(ctx context.Context) error {
	ln, err := net.Listen("tcp", lb.cfg.Listen)
	if err != nil {
		return err
	}
	adminLn, err := net.Listen("tcp", lb.cfg.AdminListen)
	if err != nil {
		ln.Close()
		return err
	}
	return lb.Serve(ctx, ln, adminLn)
}

// Serve serves on the given listeners until ctx is cancelled, then shuts down
// gracefully: it stops accepting connections, waits for in-flight requests
// (at most timeouts.shutdown), stops health checks and closes idle
// connections to the backends.
func (lb *Balancer) Serve(ctx context.Context, ln, adminLn net.Listener) error {
	srv := &http.Server{
		Handler:           lb.proxy,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
		ErrorLog:          slog.NewLogLogger(lb.logger.Handler(), slog.LevelWarn),
	}
	admin := &http.Server{
		Handler:           lb.AdminHandler(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	healthCtx, stopHealth := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	if !lb.cfg.HealthCheck.Disabled {
		wg.Add(1)
		go func() {
			defer wg.Done()
			lb.health.Run(healthCtx)
		}()
	}

	errc := make(chan error, 2)
	go func() { errc <- srv.Serve(ln) }()
	go func() { errc <- admin.Serve(adminLn) }()
	lb.logger.Info("balancer started", "listen", ln.Addr().String(), "admin", adminLn.Addr().String(),
		"strategy", lb.cfg.Strategy, "backends", len(lb.pool.backends))

	var serveErr error
	select {
	case <-ctx.Done():
	case serveErr = <-errc:
	}

	lb.logger.Info("shutting down", "timeout", lb.cfg.Timeouts.Shutdown.String())
	shutdownCtx, cancel := context.WithTimeout(context.Background(), lb.cfg.Timeouts.Shutdown.Duration)
	defer cancel()
	shutdownErr := srv.Shutdown(shutdownCtx)
	_ = admin.Shutdown(shutdownCtx)
	stopHealth()
	wg.Wait()
	lb.transport.CloseIdleConnections()

	if serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
		return serveErr
	}
	if shutdownErr != nil {
		return fmt.Errorf("graceful shutdown: %w", shutdownErr)
	}
	lb.logger.Info("stopped")
	return nil
}
