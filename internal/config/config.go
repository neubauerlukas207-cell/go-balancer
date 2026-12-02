// Package config loads and validates the balancer configuration (JSON).
package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"time"
)

// Load-balancing strategies.
const (
	RoundRobin = "round_robin"
	LeastConn  = "least_conn"
	Weighted   = "weighted"
)

// Duration is a time.Duration that is written as a string in JSON ("2s", "150ms").
type Duration struct {
	time.Duration
}

// D is a shorthand for building a Duration in code and tests.
func D(d time.Duration) Duration { return Duration{d} }

// UnmarshalJSON parses a Go duration string.
func (d *Duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return fmt.Errorf("duration must be a string such as \"2s\", got %s", string(b))
	}
	v, err := time.ParseDuration(s)
	if err != nil {
		return err
	}
	d.Duration = v
	return nil
}

// MarshalJSON writes the duration as a string.
func (d Duration) MarshalJSON() ([]byte, error) {
	return json.Marshal(d.String())
}

// Config is the whole balancer configuration.
type Config struct {
	Listen         string         `json:"listen"`
	AdminListen    string         `json:"admin_listen"`
	Strategy       string         `json:"strategy"`
	Backends       []Backend      `json:"backends"`
	HealthCheck    HealthCheck    `json:"health_check"`
	CircuitBreaker CircuitBreaker `json:"circuit_breaker"`
	Retry          Retry          `json:"retry"`
	Timeouts       Timeouts       `json:"timeouts"`
}

// Backend is one upstream server.
type Backend struct {
	Name   string `json:"name"`
	URL    string `json:"url"`
	Weight int    `json:"weight"`
}

// HealthCheck configures active health checking.
type HealthCheck struct {
	Disabled           bool     `json:"disabled"`
	Path               string   `json:"path"`
	Interval           Duration `json:"interval"`
	Timeout            Duration `json:"timeout"`
	MaxBackoff         Duration `json:"max_backoff"`
	HealthyThreshold   int      `json:"healthy_threshold"`
	UnhealthyThreshold int      `json:"unhealthy_threshold"`
}

// CircuitBreaker configures passive failure detection.
type CircuitBreaker struct {
	FailureThreshold int      `json:"failure_threshold"`
	OpenTimeout      Duration `json:"open_timeout"`
}

// Retry configures retries on another backend.
type Retry struct {
	MaxAttempts  int   `json:"max_attempts"`
	MaxBodyBytes int64 `json:"max_body_bytes"`
}

// Timeouts groups network timeouts.
type Timeouts struct {
	Dial           Duration `json:"dial"`
	ResponseHeader Duration `json:"response_header"`
	Shutdown       Duration `json:"shutdown"`
}

// Load reads, defaults and validates a configuration file.
func Load(path string) (*Config, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	cfg, err := Parse(f)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return cfg, nil
}

// Parse decodes a configuration, fills in defaults and validates it.
// Unknown fields are rejected so that typos do not silently fall back to defaults.
func Parse(r io.Reader) (*Config, error) {
	dec := json.NewDecoder(r)
	dec.DisallowUnknownFields()
	var cfg Config
	if err := dec.Decode(&cfg); err != nil {
		return nil, fmt.Errorf("invalid JSON: %w", err)
	}
	cfg.ApplyDefaults()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &cfg, nil
}

// ApplyDefaults replaces zero values with sensible defaults.
func (c *Config) ApplyDefaults() {
	setStr(&c.Listen, ":8080")
	setStr(&c.AdminListen, ":9090")
	setStr(&c.Strategy, RoundRobin)
	for i := range c.Backends {
		b := &c.Backends[i]
		if b.Weight == 0 {
			b.Weight = 1
		}
		if b.Name == "" {
			if u, err := url.Parse(b.URL); err == nil && u.Host != "" {
				b.Name = u.Host
			}
		}
	}
	hc := &c.HealthCheck
	setStr(&hc.Path, "/healthz")
	setDur(&hc.Interval, 5*time.Second)
	setDur(&hc.Timeout, 2*time.Second)
	setDur(&hc.MaxBackoff, time.Minute)
	setInt(&hc.HealthyThreshold, 2)
	setInt(&hc.UnhealthyThreshold, 3)

	setInt(&c.CircuitBreaker.FailureThreshold, 5)
	setDur(&c.CircuitBreaker.OpenTimeout, 30*time.Second)

	setInt(&c.Retry.MaxAttempts, 3)
	if c.Retry.MaxBodyBytes == 0 {
		c.Retry.MaxBodyBytes = 1 << 20
	}

	setDur(&c.Timeouts.Dial, 3*time.Second)
	setDur(&c.Timeouts.ResponseHeader, 30*time.Second)
	setDur(&c.Timeouts.Shutdown, 15*time.Second)
}

// Validate reports every problem in the configuration at once.
func (c *Config) Validate() error {
	var errs []error
	fail := func(field, format string, args ...any) {
		errs = append(errs, fmt.Errorf("%s: %s", field, fmt.Sprintf(format, args...)))
	}

	switch c.Strategy {
	case RoundRobin, LeastConn, Weighted:
	default:
		fail("strategy", "unknown strategy %q (expected %s, %s or %s)", c.Strategy, RoundRobin, LeastConn, Weighted)
	}
	if len(c.Backends) == 0 {
		fail("backends", "at least one backend is required")
	}
	names := make(map[string]int)
	for i, b := range c.Backends {
		field := fmt.Sprintf("backends[%d]", i)
		u, err := url.Parse(b.URL)
		switch {
		case b.URL == "":
			fail(field+".url", "is required")
		case err != nil:
			fail(field+".url", "%v", err)
		case u.Scheme != "http" && u.Scheme != "https":
			fail(field+".url", "scheme must be http or https, got %q", u.Scheme)
		case u.Host == "":
			fail(field+".url", "host is missing")
		}
		if b.Weight < 0 {
			fail(field+".weight", "must not be negative")
		}
		if b.Name != "" {
			if j, dup := names[b.Name]; dup {
				fail(field+".name", "duplicate name %q (also backends[%d])", b.Name, j)
			}
			names[b.Name] = i
		}
	}

	hc := c.HealthCheck
	if hc.Path == "" || hc.Path[0] != '/' {
		fail("health_check.path", "must start with /")
	}
	positive(fail, "health_check.interval", hc.Interval)
	positive(fail, "health_check.timeout", hc.Timeout)
	if hc.MaxBackoff.Duration < hc.Interval.Duration {
		fail("health_check.max_backoff", "must be at least the interval (%s)", hc.Interval)
	}
	atLeastOne(fail, "health_check.healthy_threshold", hc.HealthyThreshold)
	atLeastOne(fail, "health_check.unhealthy_threshold", hc.UnhealthyThreshold)

	atLeastOne(fail, "circuit_breaker.failure_threshold", c.CircuitBreaker.FailureThreshold)
	positive(fail, "circuit_breaker.open_timeout", c.CircuitBreaker.OpenTimeout)

	atLeastOne(fail, "retry.max_attempts", c.Retry.MaxAttempts)
	if c.Retry.MaxBodyBytes < 0 {
		fail("retry.max_body_bytes", "must not be negative")
	}

	positive(fail, "timeouts.dial", c.Timeouts.Dial)
	positive(fail, "timeouts.response_header", c.Timeouts.ResponseHeader)
	positive(fail, "timeouts.shutdown", c.Timeouts.Shutdown)

	return errors.Join(errs...)
}

type failFunc func(field, format string, args ...any)

func positive(fail failFunc, field string, d Duration) {
	if d.Duration <= 0 {
		fail(field, "must be positive")
	}
}

func atLeastOne(fail failFunc, field string, n int) {
	if n < 1 {
		fail(field, "must be at least 1")
	}
}

func setStr(p *string, v string) {
	if *p == "" {
		*p = v
	}
}

func setInt(p *int, v int) {
	if *p == 0 {
		*p = v
	}
}

func setDur(p *Duration, v time.Duration) {
	if p.Duration == 0 {
		p.Duration = v
	}
}
