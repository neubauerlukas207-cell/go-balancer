package balancer

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/neubauerlukas207-cell/go-balancer/internal/config"
)

type serveHarness struct {
	addr, adminAddr string
	cancel          context.CancelFunc
	done            chan error
}

func serve(t *testing.T, lb *Balancer) *serveHarness {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	adminLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	h := &serveHarness{addr: ln.Addr().String(), adminAddr: adminLn.Addr().String(), cancel: cancel, done: make(chan error, 1)}
	go func() { h.done <- lb.Serve(ctx, ln, adminLn) }()
	t.Cleanup(cancel)
	return h
}

func slowBackend(t *testing.T) (url string, arrived <-chan struct{}, release func()) {
	t.Helper()
	ch := make(chan struct{}, 8)
	gate := make(chan struct{})
	releaseOnce := sync.OnceFunc(func() { close(gate) })
	s := startHandler(t, func(w http.ResponseWriter, _ *http.Request) {
		ch <- struct{}{}
		<-gate
		_, _ = io.WriteString(w, "finished")
	})
	t.Cleanup(releaseOnce) // before the server is closed
	return s.URL, ch, releaseOnce
}

func TestGracefulShutdownWaitsForInFlightRequests(t *testing.T) {
	url, arrived, release := slowBackend(t)
	cfg := testConfig(t, config.RoundRobin, url)
	cfg.Timeouts.Shutdown = config.D(10 * time.Second)
	lb, err := New(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	h := serve(t, lb)

	type result struct {
		code int
		body string
		err  error
	}
	res := make(chan result, 1)
	go func() {
		code, body, err := fetch(http.MethodGet, "http://"+h.addr+"/work", nil)
		res <- result{code, body, err}
	}()
	select {
	case <-arrived:
	case <-time.After(5 * time.Second):
		t.Fatal("request did not reach the backend")
	}

	h.cancel() // like SIGTERM
	// the listener closes: new clients are refused ...
	eventually(t, 5*time.Second, func() bool {
		c, err := net.DialTimeout("tcp", h.addr, 100*time.Millisecond)
		if err == nil {
			c.Close()
		}
		return err != nil
	}, "listener closed after shutdown started")
	// ... but Serve keeps waiting for the request in flight
	select {
	case err := <-h.done:
		t.Fatalf("Serve returned (%v) while a request was still in flight", err)
	case <-time.After(50 * time.Millisecond):
	}

	release()
	r := <-res
	if r.err != nil || r.code != http.StatusOK || r.body != "finished" {
		t.Fatalf("in-flight request: %d %q %v, want 200 finished", r.code, r.body, r.err)
	}
	select {
	case err := <-h.done:
		if err != nil {
			t.Fatalf("Serve returned %v, want nil", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Serve did not return after the last request finished")
	}
}

func TestShutdownTimeout(t *testing.T) {
	url, arrived, release := slowBackend(t)
	cfg := testConfig(t, config.RoundRobin, url)
	cfg.Timeouts.Shutdown = config.D(100 * time.Millisecond)
	lb, err := New(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	h := serve(t, lb)
	go func() { _, _, _ = fetch(http.MethodGet, "http://"+h.addr, nil) }()
	<-arrived

	start := time.Now()
	h.cancel()
	err = <-h.done
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Serve returned %v, want a deadline error", err)
	}
	if waited := time.Since(start); waited > 3*time.Second {
		t.Fatalf("shutdown took %s despite a 100ms timeout", waited)
	}
	release()
}

func TestServeRunsHealthChecksAndAdmin(t *testing.T) {
	a := startBackend(t, "a")
	cfg := testConfig(t, config.RoundRobin, a.URL)
	fastHealthChecks(cfg)
	lb, err := New(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	h := serve(t, lb)

	a.down.Store(true)
	eventually(t, 2*time.Second, func() bool { return !lb.Pool().Backends()[0].Healthy() }, "health checks running under Serve")

	code, body := get(t, "http://"+h.adminAddr+"/metrics")
	if code != http.StatusOK || !containsLine(body, `balancer_backend_up{backend="a"} 0`) {
		t.Fatalf("/metrics: %d\n%s", code, body)
	}
	if code, _ := get(t, "http://"+h.addr+"/"); code != http.StatusServiceUnavailable {
		t.Fatalf("proxy with no healthy backend: %d, want 503", code)
	}

	h.cancel()
	if err := <-h.done; err != nil {
		t.Fatal(err)
	}
}

func containsLine(text, line string) bool {
	return slices.Contains(strings.Split(text, "\n"), line)
}
