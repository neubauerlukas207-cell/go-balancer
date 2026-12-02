package balancer

import (
	"strings"
	"testing"
	"time"

	"github.com/neubauerlukas207-cell/go-balancer/internal/config"
)

func sequence(t *testing.T, s Strategy, bs []*Backend, n int) string {
	t.Helper()
	var sb strings.Builder
	for range n {
		sb.WriteString(s.Next(bs).Name)
	}
	return sb.String()
}

func TestRoundRobinCycles(t *testing.T) {
	s, _ := NewStrategy(config.RoundRobin)
	bs := newTestBackends("a", "b", "c")
	if got := sequence(t, s, bs, 7); got != "abcabca" {
		t.Fatalf("got %s", got)
	}
	// a shrinking candidate list (one backend down) keeps working
	if got := sequence(t, s, bs[:2], 4); len(got) != 4 || strings.Contains(got, "c") {
		t.Fatalf("got %s", got)
	}
}

func TestSmoothWeightedRoundRobin(t *testing.T) {
	s, _ := NewStrategy(config.Weighted)
	bs := newTestBackends("a", "b", "c")
	bs[0].Weight = 5
	// the classic nginx example: interleaved, not "aaaaabc"
	if got := sequence(t, s, bs, 14); got != "aabacaa"+"aabacaa" {
		t.Fatalf("got %s", got)
	}
}

func TestWeightedDistribution(t *testing.T) {
	s, _ := NewStrategy(config.Weighted)
	bs := newTestBackends("a", "b", "c")
	bs[0].Weight, bs[1].Weight, bs[2].Weight = 3, 2, 1
	counts := map[string]int{}
	for _, r := range sequence(t, s, bs, 600) {
		counts[string(r)]++
	}
	if counts["a"] != 300 || counts["b"] != 200 || counts["c"] != 100 {
		t.Fatalf("counts %v, want 300/200/100", counts)
	}
}

func TestLeastConnPrefersIdleBackend(t *testing.T) {
	s, _ := NewStrategy(config.LeastConn)
	bs := newTestBackends("a", "b", "c")
	bs[0].active.Store(4)
	bs[1].active.Store(1)
	bs[2].active.Store(2)
	for i := range 6 {
		if got := s.Next(bs).Name; got != "b" {
			t.Fatalf("pick %d: got %s, want b (fewest active)", i, got)
		}
	}
}

func TestLeastConnRotatesTies(t *testing.T) {
	s, _ := NewStrategy(config.LeastConn)
	bs := newTestBackends("a", "b", "c")
	if got := sequence(t, s, bs, 6); got != "abcabc" {
		t.Fatalf("ties should rotate, got %s", got)
	}
}

func TestUnknownStrategy(t *testing.T) {
	if _, err := NewStrategy("random"); err == nil {
		t.Fatal("expected error")
	}
}

func TestPoolSkipsUnavailableBackends(t *testing.T) {
	clock := newFakeClock()
	bs := []*Backend{
		NewBackend("up", nil, 1, NewBreaker(1, time.Minute, clock.Now)),
		NewBackend("sick", nil, 1, NewBreaker(1, time.Minute, clock.Now)),
		NewBackend("broken", nil, 1, NewBreaker(1, time.Minute, clock.Now)),
	}
	bs[1].setHealthy(false)
	bs[2].Breaker().Failure() // open
	p := NewPool(bs, &roundRobin{})
	for range 5 {
		if b := p.Pick(nil); b == nil || b.Name != "up" {
			t.Fatalf("picked %v, want up", b)
		}
		bs[0].Breaker().Success()
	}
	if b := p.Pick(map[*Backend]bool{bs[0]: true}); b != nil {
		t.Fatalf("picked %s although every backend is excluded or unavailable", b.Name)
	}
}

func TestPoolHalfOpenTrialGoesToOneCaller(t *testing.T) {
	clock := newFakeClock()
	bs := []*Backend{
		NewBackend("recovering", nil, 1, NewBreaker(1, time.Second, clock.Now)),
		NewBackend("other", nil, 1, NewBreaker(1, time.Second, clock.Now)),
	}
	bs[0].Breaker().Failure()
	clock.Advance(time.Second)
	p := NewPool(bs, &leastConn{})

	first := p.Pick(map[*Backend]bool{bs[1]: true})
	if first != bs[0] {
		t.Fatalf("first pick %v, want the recovering backend", first)
	}
	// while the trial is in flight nobody else may use the recovering backend
	for range 4 {
		if b := p.Pick(nil); b != bs[1] {
			t.Fatalf("picked %v during the half-open trial", b.Name)
		}
		bs[1].Breaker().Success()
	}
	if b := p.Pick(map[*Backend]bool{bs[1]: true}); b != nil {
		t.Fatalf("picked %s, want nil", b.Name)
	}
}
