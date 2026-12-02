package balancer

import (
	"sync"
	"time"
)

// BreakerState is the state of a circuit breaker.
type BreakerState int

// Circuit breaker states.
const (
	// StateClosed lets all requests through and counts consecutive failures.
	StateClosed BreakerState = iota
	// StateOpen rejects requests until the open timeout elapses.
	StateOpen
	// StateHalfOpen lets exactly one trial request through.
	StateHalfOpen
)

func (s BreakerState) String() string {
	switch s {
	case StateClosed:
		return "closed"
	case StateOpen:
		return "open"
	case StateHalfOpen:
		return "half-open"
	}
	return "unknown"
}

// Breaker is a passive circuit breaker for one backend.
//
//	closed ──(threshold consecutive failures)──► open
//	open ──(open timeout elapsed, next request)──► half-open
//	half-open ──(trial succeeds)──► closed
//	half-open ──(trial fails)──► open
type Breaker struct {
	threshold   int
	openTimeout time.Duration
	now         func() time.Time
	onChange    func(from, to BreakerState)

	mu       sync.Mutex
	state    BreakerState
	failures int
	openedAt time.Time
	trial    bool // a half-open trial request is in flight
}

// NewBreaker creates a closed breaker. now may be nil (time.Now is used).
func NewBreaker(threshold int, openTimeout time.Duration, now func() time.Time) *Breaker {
	if now == nil {
		now = time.Now
	}
	return &Breaker{threshold: threshold, openTimeout: openTimeout, now: now}
}

// State returns the current state.
func (b *Breaker) State() BreakerState {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.state
}

// Ready reports whether a request could be sent now. It does not change state.
func (b *Breaker) Ready() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	switch b.state {
	case StateOpen:
		return b.now().Sub(b.openedAt) >= b.openTimeout
	case StateHalfOpen:
		return !b.trial
	}
	return true
}

// Acquire reserves the right to send a request. In the half-open state only
// one caller wins; the others get false and must pick another backend.
// Every successful Acquire must be followed by Success, Failure or Release.
func (b *Breaker) Acquire() bool {
	b.mu.Lock()
	var from BreakerState
	changed := false
	ok := true
	switch b.state {
	case StateOpen:
		if b.now().Sub(b.openedAt) < b.openTimeout {
			ok = false
			break
		}
		from, changed = b.state, true
		b.state = StateHalfOpen
		b.trial = true
	case StateHalfOpen:
		if b.trial {
			ok = false
		} else {
			b.trial = true
		}
	}
	b.mu.Unlock()
	if changed {
		b.notify(from, StateHalfOpen)
	}
	return ok
}

// Success records a successful request and closes the breaker.
func (b *Breaker) Success() {
	b.mu.Lock()
	from := b.state
	b.failures = 0
	b.trial = false
	b.state = StateClosed
	b.mu.Unlock()
	if from != StateClosed {
		b.notify(from, StateClosed)
	}
}

// Failure records a failed request.
func (b *Breaker) Failure() {
	b.mu.Lock()
	from := b.state
	switch b.state {
	case StateClosed:
		b.failures++
		if b.failures >= b.threshold {
			b.open()
		}
	case StateHalfOpen:
		b.open()
	case StateOpen:
		// a request that started before the breaker opened; nothing to do
	}
	to := b.state
	b.mu.Unlock()
	if from != to {
		b.notify(from, to)
	}
}

// Release gives back an acquired slot without a verdict, e.g. when the client
// went away before the backend answered.
func (b *Breaker) Release() {
	b.mu.Lock()
	if b.state == StateHalfOpen {
		b.trial = false
	}
	b.mu.Unlock()
}

func (b *Breaker) open() {
	b.state = StateOpen
	b.openedAt = b.now()
	b.failures = 0
	b.trial = false
}

func (b *Breaker) notify(from, to BreakerState) {
	if b.onChange != nil {
		b.onChange(from, to)
	}
}
