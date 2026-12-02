package balancer

// Pool is the set of backends plus the strategy that picks among them.
type Pool struct {
	backends []*Backend
	strategy Strategy
}

// NewPool creates a pool.
func NewPool(backends []*Backend, strategy Strategy) *Pool {
	return &Pool{backends: backends, strategy: strategy}
}

// Backends returns all backends, available or not.
func (p *Pool) Backends() []*Backend { return p.backends }

// Pick chooses an available backend that is not in exclude and reserves it in
// its circuit breaker. It returns nil when no backend can take the request.
func (p *Pool) Pick(exclude map[*Backend]bool) *Backend {
	var lost map[*Backend]bool // backends whose half-open slot someone else took
	candidates := make([]*Backend, 0, len(p.backends))
	for {
		candidates = candidates[:0]
		for _, b := range p.backends {
			if !exclude[b] && !lost[b] && b.available() {
				candidates = append(candidates, b)
			}
		}
		if len(candidates) == 0 {
			return nil
		}
		b := p.strategy.Next(candidates)
		if b.breaker.Acquire() {
			return b
		}
		if lost == nil {
			lost = make(map[*Backend]bool)
		}
		lost[b] = true
	}
}
