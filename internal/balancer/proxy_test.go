package balancer

import (
	"bufio"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/neubauerlukas207-cell/go-balancer/internal/config"
)

func TestRoundRobinThroughProxy(t *testing.T) {
	a, b, c := startBackend(t, "a"), startBackend(t, "b"), startBackend(t, "c")
	_, front := startLB(t, testConfig(t, config.RoundRobin, a.URL, b.URL, c.URL))

	var order strings.Builder
	for range 9 {
		code, body := get(t, front.URL+"/x")
		if code != http.StatusOK {
			t.Fatalf("status %d", code)
		}
		order.WriteString(body)
	}
	if order.String() != "abcabcabc" {
		t.Fatalf("order %s, want abcabcabc", order.String())
	}
}

func TestWeightedThroughProxy(t *testing.T) {
	a, b := startBackend(t, "a"), startBackend(t, "b")
	cfg := testConfig(t, config.Weighted, a.URL, b.URL)
	cfg.Backends[0].Weight = 3
	_, front := startLB(t, cfg)
	for range 400 {
		get(t, front.URL)
	}
	if a.hits.Load() != 300 || b.hits.Load() != 100 {
		t.Fatalf("a=%d b=%d, want 300/100", a.hits.Load(), b.hits.Load())
	}
}

func TestLeastConnAvoidsBusyBackend(t *testing.T) {
	release := make(chan struct{})
	releaseAll := sync.OnceFunc(func() { close(release) })
	arrived := make(chan struct{}, 16)
	slow := startHandler(t, func(w http.ResponseWriter, _ *http.Request) {
		arrived <- struct{}{}
		<-release
		_, _ = io.WriteString(w, "slow")
	})
	t.Cleanup(releaseAll) // runs before the servers are closed
	fast := startBackend(t, "fast")
	lb, front := startLB(t, testConfig(t, config.LeastConn, slow.URL, fast.URL))
	t.Cleanup(releaseAll)
	fastBackend := lb.Pool().Backends()[1]

	var wg sync.WaitGroup
	slowCount := 0
	for range 10 {
		done := make(chan string, 1)
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, body, err := fetch(http.MethodGet, front.URL, nil)
			if err != nil {
				t.Error(err)
			}
			done <- body
		}()
		select {
		case <-arrived:
			slowCount++
		case body := <-done:
			if body != "fast" {
				t.Fatalf("got %q", body)
			}
			eventually(t, time.Second, func() bool { return fastBackend.Active() == 0 }, "fast request finished")
		case <-time.After(5 * time.Second):
			t.Fatal("request neither reached the slow backend nor finished")
		}
	}
	// Round robin would have sent 5 of 10 requests to the stuck backend.
	if slowCount != 1 {
		t.Fatalf("slow backend got %d requests, want exactly 1", slowCount)
	}
	releaseAll()
	wg.Wait()
}

func TestRetryOnDeadBackendAndCircuitBreaker(t *testing.T) {
	b := startBackend(t, "b")
	cfg := testConfig(t, config.RoundRobin, deadURL(t), b.URL)
	cfg.CircuitBreaker.FailureThreshold = 3
	lb, front := startLB(t, cfg)

	for i := range 20 {
		if code, body := get(t, front.URL); code != http.StatusOK || body != "b" {
			t.Fatalf("request %d: %d %q, want 200 from b", i, code, body)
		}
	}
	m := lb.Metrics()
	if errs := m.UpstreamRequests.Value("a", "error"); errs != 3 {
		t.Fatalf("dead backend was tried %v times, breaker should stop it after 3", errs)
	}
	if m.Retries.Value() != 3 {
		t.Fatalf("retries = %v, want 3", m.Retries.Value())
	}
	if st := lb.Pool().Backends()[0].Breaker().State(); st != StateOpen {
		t.Fatalf("breaker %s, want open", st)
	}
	if m.Requests.Value("200") != 20 {
		t.Fatalf("200 responses = %v", m.Requests.Value("200"))
	}
}

func TestBreakerLetsRecoveredBackendBackIn(t *testing.T) {
	clock := newFakeClock()
	a, b := startBackend(t, "a"), startBackend(t, "b")
	cfg := testConfig(t, config.RoundRobin, a.URL, b.URL)
	cfg.CircuitBreaker.FailureThreshold = 2
	cfg.CircuitBreaker.OpenTimeout = config.D(30 * time.Second)
	lb, front := startLB(t, cfg, WithClock(clock.Now))
	backA := lb.Pool().Backends()[0]

	a.down.Store(true) // answers 503, health checks are off: only passive detection
	for range 10 {
		if code, body := get(t, front.URL); code != http.StatusOK || body != "b" {
			t.Fatalf("got %d %q, want 200 from b", code, body)
		}
	}
	if backA.Breaker().State() != StateOpen {
		t.Fatalf("breaker %s, want open", backA.Breaker().State())
	}

	a.down.Store(false)
	for range 4 { // still open: a gets nothing
		get(t, front.URL)
	}
	if a.hits.Load() != 0 {
		t.Fatalf("a served %d requests while its breaker was open", a.hits.Load())
	}

	clock.Advance(30 * time.Second)
	for range 10 {
		get(t, front.URL)
	}
	if backA.Breaker().State() != StateClosed {
		t.Fatalf("breaker %s, want closed after a successful trial", backA.Breaker().State())
	}
	if got := a.hits.Load(); got < 4 {
		t.Fatalf("a served only %d of 10 requests after recovery", got)
	}
}

func TestGatewayErrorIsRetriedForIdempotentRequests(t *testing.T) {
	a, b := startBackend(t, "a"), startBackend(t, "b")
	a.down.Store(true)
	lb, front := startLB(t, testConfig(t, config.RoundRobin, a.URL, b.URL))

	// GET: first attempt goes to a (503), the retry to b
	if code, body := get(t, front.URL); code != http.StatusOK || body != "b" {
		t.Fatalf("GET: %d %q", code, body)
	}
	// POST is not idempotent: round robin sends it to a and a's 503 reaches the client
	code, body, err := fetch(http.MethodPost, front.URL, strings.NewReader("x"))
	if err != nil {
		t.Fatal(err)
	}
	if code != http.StatusServiceUnavailable || !strings.Contains(body, "down") {
		t.Fatalf("POST to a: %d %q, want the backend's own 503", code, body)
	}
	// the next POST goes to b
	if code, _, err = fetch(http.MethodPost, front.URL, strings.NewReader("x")); err != nil || code != http.StatusOK {
		t.Fatalf("POST to b: %d %v", code, err)
	}
	if got := lb.Metrics().Retries.Value(); got != 1 {
		t.Fatalf("retries = %v, want 1", got)
	}
}

func TestLastGatewayErrorIsReturnedWhenAllFail(t *testing.T) {
	a, b := startBackend(t, "a"), startBackend(t, "b")
	a.down.Store(true)
	b.down.Store(true)
	_, front := startLB(t, testConfig(t, config.RoundRobin, a.URL, b.URL))
	code, body := get(t, front.URL)
	if code != http.StatusServiceUnavailable || !strings.Contains(body, "down") {
		t.Fatalf("got %d %q, want the backend's 503", code, body)
	}
}

func TestServerErrorIsNotRetried(t *testing.T) {
	var calls atomic.Int64
	broken := startHandler(t, func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		http.Error(w, "bug", http.StatusInternalServerError)
	})
	b := startBackend(t, "b")
	lb, front := startLB(t, testConfig(t, config.RoundRobin, broken.URL, b.URL))
	if code, _ := get(t, front.URL); code != http.StatusInternalServerError {
		t.Fatalf("got %d, want 500 passed through", code)
	}
	if b.hits.Load() != 0 || calls.Load() != 1 {
		t.Fatal("a 500 must not be retried")
	}
	if st := lb.Pool().Backends()[0].Breaker().State(); st != StateClosed {
		t.Fatalf("500 counted as a backend failure, breaker %s", st)
	}
}

func TestPostIsRetriedOnlyWhenConnectionFailed(t *testing.T) {
	// a backend that reads the request and then drops the connection
	var dropped atomic.Int64
	dropper := startHandler(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		dropped.Add(1)
		conn, _, err := w.(http.Hijacker).Hijack()
		if err == nil {
			conn.Close()
		}
	})
	b := startBackend(t, "b")

	t.Run("request reached the backend", func(t *testing.T) {
		_, front := startLB(t, testConfig(t, config.RoundRobin, dropper.URL, b.URL))
		code, _, err := fetch(http.MethodPost, front.URL, strings.NewReader("order=1"))
		if err != nil {
			t.Fatal(err)
		}
		if code != http.StatusBadGateway {
			t.Fatalf("got %d, want 502", code)
		}
		if b.hits.Load() != 0 {
			t.Fatal("POST was repeated on another backend after the first one received it")
		}
		// the same failure on GET is retried (round robin: b directly, then dropper -> b)
		for range 2 {
			if code, body := get(t, front.URL); code != http.StatusOK || body != "b" {
				t.Fatalf("GET: %d %q", code, body)
			}
		}
		if dropped.Load() != 2 {
			t.Fatalf("dropping backend saw %d requests, want 2 (POST + one GET)", dropped.Load())
		}
	})

	t.Run("connection refused", func(t *testing.T) {
		_, front := startLB(t, testConfig(t, config.RoundRobin, deadURL(t), b.URL))
		code, body, err := fetch(http.MethodPost, front.URL, strings.NewReader("order=2"))
		if err != nil {
			t.Fatal(err)
		}
		if code != http.StatusOK || body != "b" {
			t.Fatalf("got %d %q, want POST retried on b", code, body)
		}
	})
}

func TestRequestBodyIsReplayedOnRetry(t *testing.T) {
	failing := startHandler(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		http.Error(w, "busy", http.StatusServiceUnavailable)
	})
	echo := startHandler(t, func(w http.ResponseWriter, r *http.Request) {
		// read everything first: an HTTP/1 handler may not read the body after writing
		b, _ := io.ReadAll(r.Body)
		_, _ = w.Write(b)
	})
	_, front := startLB(t, testConfig(t, config.RoundRobin, failing.URL, echo.URL))
	payload := strings.Repeat("data ", 1000)
	code, body, err := fetch(http.MethodPut, front.URL, strings.NewReader(payload))
	if err != nil {
		t.Fatal(err)
	}
	if code != http.StatusOK || body != payload {
		t.Fatalf("got %d and %d bytes, want 200 and the original %d bytes", code, len(body), len(payload))
	}
}

func TestLargeBodyIsStreamedWithoutRetry(t *testing.T) {
	var received atomic.Int64
	failing := startHandler(t, func(w http.ResponseWriter, r *http.Request) {
		n, _ := io.Copy(io.Discard, r.Body)
		received.Store(n)
		http.Error(w, "busy", http.StatusServiceUnavailable)
	})
	b := startBackend(t, "b")
	cfg := testConfig(t, config.RoundRobin, failing.URL, b.URL)
	cfg.Retry.MaxBodyBytes = 100
	_, front := startLB(t, cfg)

	// chunked body (unknown length) larger than the buffer limit
	body := io.MultiReader(strings.NewReader(strings.Repeat("x", 150)), strings.NewReader(strings.Repeat("y", 150)))
	code, _, err := fetch(http.MethodPut, front.URL, io.NopCloser(body))
	if err != nil {
		t.Fatal(err)
	}
	if code != http.StatusServiceUnavailable {
		t.Fatalf("got %d, want 503 (body too large to replay)", code)
	}
	if received.Load() != 300 {
		t.Fatalf("backend received %d bytes, want all 300", received.Load())
	}
	if b.hits.Load() != 0 {
		t.Fatal("request with a non-replayable body was retried")
	}
}

func TestNoBackendAvailable(t *testing.T) {
	t.Run("all unhealthy gives 503", func(t *testing.T) {
		a := startBackend(t, "a")
		lb, front := startLB(t, testConfig(t, config.RoundRobin, a.URL))
		lb.Pool().Backends()[0].setHealthy(false)
		if code, _ := get(t, front.URL); code != http.StatusServiceUnavailable {
			t.Fatalf("got %d", code)
		}
	})
	t.Run("all unreachable gives 502", func(t *testing.T) {
		lb, front := startLB(t, testConfig(t, config.RoundRobin, deadURL(t), deadURL(t)))
		if code, _ := get(t, front.URL); code != http.StatusBadGateway {
			t.Fatalf("got %d", code)
		}
		if got := lb.Metrics().Requests.Value("502"); got != 1 {
			t.Fatalf("502 counter = %v", got)
		}
	})
}

func TestForwardedRequest(t *testing.T) {
	type seen struct {
		path, query, host, xff, xfh, xfp, custom, secret string
	}
	got := make(chan seen, 1)
	backend := startHandler(t, func(w http.ResponseWriter, r *http.Request) {
		got <- seen{
			path: r.URL.Path, query: r.URL.RawQuery, host: r.Host,
			xff: r.Header.Get("X-Forwarded-For"), xfh: r.Header.Get("X-Forwarded-Host"),
			xfp: r.Header.Get("X-Forwarded-Proto"), custom: r.Header.Get("X-Custom"),
			secret: r.Header.Get("X-Hop"),
		}
		w.Header().Set("Connection", "X-Internal")
		w.Header().Set("X-Internal", "1")
		w.Header().Set("X-Backend", "yes")
		w.WriteHeader(http.StatusTeapot)
	})
	_, front := startLB(t, testConfig(t, config.RoundRobin, backend.URL+"/api/"))

	req, _ := http.NewRequest(http.MethodGet, front.URL+"/users/7?full=1", nil)
	req.Host = "shop.example"
	req.Header.Set("X-Forwarded-For", "203.0.113.9")
	req.Header.Set("X-Custom", "kept")
	req.Header.Set("Connection", "X-Hop")
	req.Header.Set("X-Hop", "dropped")
	resp, err := testClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()

	s := <-got
	backendHost := strings.TrimPrefix(backend.URL, "http://")
	checks := []struct{ name, got, want string }{
		{"path", s.path, "/api/users/7"},
		{"query", s.query, "full=1"},
		{"host", s.host, backendHost},
		{"X-Forwarded-For", s.xff, "203.0.113.9, 127.0.0.1"},
		{"X-Forwarded-Host", s.xfh, "shop.example"},
		{"X-Forwarded-Proto", s.xfp, "http"},
		{"X-Custom", s.custom, "kept"},
		{"X-Hop (named in Connection)", s.secret, ""},
	}
	for _, c := range checks {
		if c.got != c.want {
			t.Errorf("%s = %q, want %q", c.name, c.got, c.want)
		}
	}
	if resp.StatusCode != http.StatusTeapot || resp.Header.Get("X-Backend") != "yes" {
		t.Errorf("response status %d / header %q not passed through", resp.StatusCode, resp.Header.Get("X-Backend"))
	}
	if resp.Header.Get("X-Internal") != "" {
		t.Error("hop-by-hop response header named in Connection was forwarded")
	}
}

func TestStreamingResponseIsFlushed(t *testing.T) {
	step := make(chan struct{})
	stepOnce := sync.OnceFunc(func() { close(step) })
	backend := startHandler(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "first\n")
		w.(http.Flusher).Flush()
		<-step
		_, _ = io.WriteString(w, "second\n")
	})
	t.Cleanup(stepOnce)
	_, front := startLB(t, testConfig(t, config.RoundRobin, backend.URL))
	t.Cleanup(stepOnce)

	resp, err := testClient.Get(front.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	r := bufio.NewReader(resp.Body)
	lines := make(chan string, 1)
	go func() {
		line, _ := r.ReadString('\n')
		lines <- line
	}()
	select {
	case line := <-lines:
		if line != "first\n" {
			t.Fatalf("got %q", line)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("first chunk was buffered by the proxy instead of flushed")
	}
	stepOnce()
	rest, _ := io.ReadAll(r)
	if string(rest) != "second\n" {
		t.Fatalf("rest %q", rest)
	}
}

func TestConcurrentRequests(t *testing.T) {
	const workers, perWorker = 32, 50
	for _, strategy := range []string{config.RoundRobin, config.LeastConn, config.Weighted} {
		t.Run(strategy, func(t *testing.T) {
			a, b := startBackend(t, "a"), startBackend(t, "b")
			cfg := testConfig(t, strategy, a.URL, b.URL)
			cfg.Backends[0].Weight = 3
			lb, front := startLB(t, cfg)

			var wg sync.WaitGroup
			var failures atomic.Int64
			for range workers {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for range perWorker {
						code, _, err := fetch(http.MethodGet, front.URL, nil)
						if err != nil || code != http.StatusOK {
							failures.Add(1)
						}
					}
				}()
			}
			wg.Wait()

			total := int64(workers * perWorker)
			if failures.Load() != 0 {
				t.Fatalf("%d failed requests", failures.Load())
			}
			if a.hits.Load()+b.hits.Load() != total {
				t.Fatalf("served %d, want %d", a.hits.Load()+b.hits.Load(), total)
			}
			switch strategy {
			case config.RoundRobin: // weight is ignored
				if a.hits.Load() != total/2 {
					t.Fatalf("a=%d b=%d, want an even split", a.hits.Load(), b.hits.Load())
				}
			case config.Weighted:
				if a.hits.Load() != total*3/4 {
					t.Fatalf("a=%d b=%d, want 3:1", a.hits.Load(), b.hits.Load())
				}
			}
			for _, be := range lb.Pool().Backends() {
				eventually(t, time.Second, func() bool { return be.Active() == 0 }, "%s in-flight counter back to 0", be.Name)
			}
		})
	}
}

func TestMetricsEndpoint(t *testing.T) {
	a := startBackend(t, "a")
	cfg := testConfig(t, config.RoundRobin, a.URL, deadURL(t))
	lb, front := startLB(t, cfg)
	for range 4 {
		get(t, front.URL)
	}
	admin := httptest.NewServer(lb.AdminHandler())
	defer admin.Close()

	code, body := get(t, admin.URL+"/metrics")
	if code != http.StatusOK {
		t.Fatalf("status %d", code)
	}
	for _, line := range []string{
		`balancer_requests_total{code="200"} 4`,
		`balancer_upstream_requests_total{backend="a",code="200"} 4`,
		`balancer_upstream_requests_total{backend="b",code="error"} 3`,
		`balancer_retries_total 3`,
		`balancer_request_duration_seconds_count 4`,
		`balancer_backend_up{backend="a"} 1`,
		`balancer_backend_active_requests{backend="a"} 0`,
		`balancer_circuit_breaker_state{backend="b"} 0`,
		`# TYPE balancer_request_duration_seconds histogram`,
	} {
		if !strings.Contains(body, line+"\n") {
			t.Errorf("missing %q", line)
		}
	}
	if t.Failed() {
		t.Log(body)
	}

	code, body = get(t, admin.URL+"/status")
	if code != http.StatusOK || !strings.Contains(body, `"circuit_breaker": "closed"`) {
		t.Fatalf("/status: %d %s", code, body)
	}
}
