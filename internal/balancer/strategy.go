package balancer

import (
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/neubauerlukas207-cell/go-balancer/internal/config"
)

// Strategy chooses one backend out of the currently available candidates.
// Candidates are never empty and implementations must be safe for concurrent use.
type Strategy interface {
	Next(candidates []*Backend) *Backend
}

// NewStrategy returns the strategy with the given configuration name.
func NewStrategy(name string) (Strategy, error) {
	switch name {
	case config.RoundRobin:
		return &roundRobin{}, nil
	case config.LeastConn:
		return &leastConn{}, nil
	case config.Weighted:
		return &weightedRR{current: make(map[*Backend]int)}, nil
	}
	return nil, fmt.Errorf("unknown strategy %q", name)
}

// roundRobin cycles through the candidates with a lock-free counter.
type roundRobin struct {
	next atomic.Uint64
}

func (r *roundRobin) Next(c []*Backend) *Backend {
	i := r.next.Add(1) - 1
	return c[i%uint64(len(c))]
}

// leastConn picks the candidate with the fewest requests in flight. Ties are
// broken by a rotating start index, otherwise the first backend would get all
// traffic whenever the balancer is idle.
type leastConn struct {
	next atomic.Uint64
}

func (l *leastConn) Next(c []*Backend) *Backend {
	n := uint64(len(c))
	start := (l.next.Add(1) - 1) % n
	best := c[start]
	bestActive := best.Active()
	for i := uint64(1); i < n; i++ {
		b := c[(start+i)%n]
		if a := b.Active(); a < bestActive {
			best, bestActive = b, a
		}
	}
	return best
}

// weightedRR is the "smooth weighted round-robin" known from nginx: weights
// 5,1,1 give a a b a c a a instead of a a a a a b c, so a heavy backend does
// not receive bursts.
type weightedRR struct {
	mu      sync.Mutex
	current map[*Backend]int
}

func (w *weightedRR) Next(c []*Backend) *Backend {
	w.mu.Lock()
	defer w.mu.Unlock()
	total := 0
	var best *Backend
	for _, b := range c {
		w.current[b] += b.Weight
		total += b.Weight
		if best == nil || w.current[b] > w.current[best] {
			best = b
		}
	}
	w.current[best] -= total
	return best
}
