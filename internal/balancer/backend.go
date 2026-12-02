package balancer

import (
	"net/url"
	"sync/atomic"
)

// Backend is one upstream server together with its runtime state.
type Backend struct {
	Name   string
	URL    *url.URL
	Weight int

	healthy atomic.Bool  // result of active health checks
	active  atomic.Int64 // requests currently in flight
	breaker *Breaker     // passive failure detection
}

// NewBackend creates a backend that starts healthy (optimistically, so traffic
// flows before the first health check finishes).
func NewBackend(name string, u *url.URL, weight int, breaker *Breaker) *Backend {
	if weight < 1 {
		weight = 1
	}
	b := &Backend{Name: name, URL: u, Weight: weight, breaker: breaker}
	b.healthy.Store(true)
	return b
}

// Healthy reports the result of active health checking.
func (b *Backend) Healthy() bool { return b.healthy.Load() }

// setHealthy stores the health state and reports whether it changed.
func (b *Backend) setHealthy(v bool) bool { return b.healthy.Swap(v) != v }

// Active returns the number of requests in flight.
func (b *Backend) Active() int64 { return b.active.Load() }

// Breaker returns the backend's circuit breaker.
func (b *Backend) Breaker() *Breaker { return b.breaker }

// available reports whether the backend may receive a request right now.
func (b *Backend) available() bool { return b.Healthy() && b.breaker.Ready() }
