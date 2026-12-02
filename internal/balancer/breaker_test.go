package balancer

import (
	"testing"
	"time"
)

func TestBreakerOpensAfterConsecutiveFailures(t *testing.T) {
	clock := newFakeClock()
	b := NewBreaker(3, 10*time.Second, clock.Now)

	b.Failure()
	b.Failure()
	b.Success() // a success in between resets the count
	b.Failure()
	b.Failure()
	if b.State() != StateClosed || !b.Ready() {
		t.Fatalf("breaker should still be closed, state %s", b.State())
	}
	b.Failure()
	if b.State() != StateOpen {
		t.Fatalf("state %s, want open after 3 consecutive failures", b.State())
	}
	if b.Ready() || b.Acquire() {
		t.Fatal("open breaker must reject requests")
	}
}

func TestBreakerHalfOpenAllowsSingleTrial(t *testing.T) {
	clock := newFakeClock()
	b := NewBreaker(1, 10*time.Second, clock.Now)
	b.Failure()

	clock.Advance(9999 * time.Millisecond)
	if b.Ready() {
		t.Fatal("ready before the open timeout elapsed")
	}
	clock.Advance(time.Millisecond)
	if !b.Ready() {
		t.Fatal("not ready after the open timeout")
	}
	if !b.Acquire() {
		t.Fatal("first request after the timeout must be let through")
	}
	if b.State() != StateHalfOpen {
		t.Fatalf("state %s, want half-open", b.State())
	}
	if b.Ready() || b.Acquire() {
		t.Fatal("only one trial request may be in flight")
	}
	b.Success()
	if b.State() != StateClosed || !b.Acquire() || !b.Acquire() {
		t.Fatal("successful trial must close the breaker")
	}
}

func TestBreakerFailedTrialReopens(t *testing.T) {
	clock := newFakeClock()
	b := NewBreaker(2, 5*time.Second, clock.Now)
	b.Failure()
	b.Failure()
	clock.Advance(5 * time.Second)
	if !b.Acquire() {
		t.Fatal("trial not allowed")
	}
	b.Failure()
	if b.State() != StateOpen {
		t.Fatalf("state %s, want open again", b.State())
	}
	// the open timeout starts again from the failed trial
	clock.Advance(4 * time.Second)
	if b.Ready() {
		t.Fatal("reopened breaker must wait a full timeout again")
	}
	clock.Advance(time.Second)
	if !b.Ready() {
		t.Fatal("breaker should be ready after the second timeout")
	}
}

func TestBreakerReleaseFreesTrialSlot(t *testing.T) {
	clock := newFakeClock()
	b := NewBreaker(1, time.Second, clock.Now)
	b.Failure()
	clock.Advance(time.Second)
	if !b.Acquire() {
		t.Fatal("trial not allowed")
	}
	b.Release() // e.g. the client disconnected
	if b.State() != StateHalfOpen || !b.Acquire() {
		t.Fatal("released trial slot must be available again")
	}
}

func TestBreakerLateFailureWhileOpenIsIgnored(t *testing.T) {
	clock := newFakeClock()
	b := NewBreaker(1, 10*time.Second, clock.Now)
	b.Failure() // opens at t0
	clock.Advance(8 * time.Second)
	b.Failure() // a slow request that started before the breaker opened
	clock.Advance(2 * time.Second)
	if !b.Ready() {
		t.Fatal("late failure must not extend the open period")
	}
}

func TestBreakerReportsTransitions(t *testing.T) {
	clock := newFakeClock()
	b := NewBreaker(1, time.Second, clock.Now)
	var got []string
	b.onChange = func(from, to BreakerState) { got = append(got, from.String()+"->"+to.String()) }

	b.Failure()
	clock.Advance(time.Second)
	b.Acquire()
	b.Failure()
	clock.Advance(time.Second)
	b.Acquire()
	b.Success()
	b.Success() // no transition

	want := []string{"closed->open", "open->half-open", "half-open->open", "open->half-open", "half-open->closed"}
	if len(got) != len(want) {
		t.Fatalf("transitions %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("transitions %v, want %v", got, want)
		}
	}
}
