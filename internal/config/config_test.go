package config

import (
	"strings"
	"testing"
	"time"
)

func TestParseAppliesDefaults(t *testing.T) {
	cfg, err := Parse(strings.NewReader(`{"backends": [{"url": "http://10.0.0.1:8000"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Listen != ":8080" || cfg.AdminListen != ":9090" || cfg.Strategy != RoundRobin {
		t.Errorf("listen/admin/strategy defaults: %q %q %q", cfg.Listen, cfg.AdminListen, cfg.Strategy)
	}
	b := cfg.Backends[0]
	if b.Name != "10.0.0.1:8000" || b.Weight != 1 {
		t.Errorf("backend defaults: name %q weight %d", b.Name, b.Weight)
	}
	hc := cfg.HealthCheck
	if hc.Disabled || hc.Path != "/healthz" || hc.Interval.Duration != 5*time.Second ||
		hc.HealthyThreshold != 2 || hc.UnhealthyThreshold != 3 {
		t.Errorf("health check defaults: %+v", hc)
	}
	if cfg.Retry.MaxAttempts != 3 || cfg.Retry.MaxBodyBytes != 1<<20 {
		t.Errorf("retry defaults: %+v", cfg.Retry)
	}
	if cfg.CircuitBreaker.FailureThreshold != 5 || cfg.CircuitBreaker.OpenTimeout.Duration != 30*time.Second {
		t.Errorf("breaker defaults: %+v", cfg.CircuitBreaker)
	}
}

func TestLoadExampleConfig(t *testing.T) {
	cfg, err := Load("../../examples/balancer.json")
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.Backends) != 2 || cfg.Backends[1].Name != "b" {
		t.Fatalf("backends: %+v", cfg.Backends)
	}
	if cfg.HealthCheck.Timeout.Duration != 500*time.Millisecond {
		t.Errorf("timeout = %s, want 500ms", cfg.HealthCheck.Timeout)
	}
	if cfg.CircuitBreaker.FailureThreshold != 3 {
		t.Errorf("failure threshold = %d", cfg.CircuitBreaker.FailureThreshold)
	}
}

func TestLoadMissingFile(t *testing.T) {
	if _, err := Load("does-not-exist.json"); err == nil {
		t.Fatal("expected an error for a missing file")
	}
}

func TestValidationErrors(t *testing.T) {
	tests := []struct {
		name, json, want string
	}{
		{"no backends", `{}`, "backends: at least one backend"},
		{"unknown strategy", `{"strategy": "random", "backends": [{"url": "http://a"}]}`, `unknown strategy "random"`},
		{"bad scheme", `{"backends": [{"url": "ftp://a"}]}`, "backends[0].url: scheme must be http or https"},
		{"missing host", `{"backends": [{"url": "http://"}]}`, "backends[0].url: host is missing"},
		{"missing url", `{"backends": [{"name": "x"}]}`, "backends[0].url: is required"},
		{"negative weight", `{"backends": [{"url": "http://a", "weight": -1}]}`, "backends[0].weight: must not be negative"},
		{"duplicate names", `{"backends": [{"url": "http://a", "name": "x"}, {"url": "http://b", "name": "x"}]}`,
			`backends[1].name: duplicate name "x" (also backends[0])`},
		{"duplicate default names", `{"backends": [{"url": "http://a:1"}, {"url": "http://a:1/v2"}]}`, "duplicate name"},
		{"relative health path", `{"backends": [{"url": "http://a"}], "health_check": {"path": "healthz"}}`, "health_check.path: must start with /"},
		{"backoff below interval", `{"backends": [{"url": "http://a"}], "health_check": {"interval": "10s", "max_backoff": "5s"}}`,
			"health_check.max_backoff: must be at least the interval"},
		{"negative duration", `{"backends": [{"url": "http://a"}], "timeouts": {"dial": "-1s"}}`, "timeouts.dial: must be positive"},
		{"negative threshold", `{"backends": [{"url": "http://a"}], "circuit_breaker": {"failure_threshold": -2}}`,
			"circuit_breaker.failure_threshold: must be at least 1"},
		{"bad duration", `{"backends": [{"url": "http://a"}], "timeouts": {"dial": "fast"}}`, "invalid duration"},
		{"duration as number", `{"backends": [{"url": "http://a"}], "timeouts": {"dial": 5}}`, "duration must be a string"},
		{"unknown field", `{"backends": [{"url": "http://a"}], "retries": 3}`, `unknown field "retries"`},
		{"not json", `listen: 8080`, "invalid JSON"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Parse(strings.NewReader(tt.json))
			if err == nil {
				t.Fatalf("expected error containing %q", tt.want)
			}
			if !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("error %q does not contain %q", err, tt.want)
			}
		})
	}
}

func TestValidationReportsAllProblems(t *testing.T) {
	_, err := Parse(strings.NewReader(`{"strategy": "x", "backends": [{"url": "ftp://a", "weight": -3}]}`))
	if err == nil {
		t.Fatal("expected an error")
	}
	for _, want := range []string{"strategy", "backends[0].url", "backends[0].weight"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not mention %s", err, want)
		}
	}
}

func TestDurationRoundTrip(t *testing.T) {
	var d Duration
	if err := d.UnmarshalJSON([]byte(`"1m30s"`)); err != nil {
		t.Fatal(err)
	}
	if d.Duration != 90*time.Second {
		t.Fatalf("got %s", d)
	}
	out, err := d.MarshalJSON()
	if err != nil || string(out) != `"1m30s"` {
		t.Fatalf("marshal: %s %v", out, err)
	}
}
