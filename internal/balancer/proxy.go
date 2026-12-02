package balancer

import (
	"bytes"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// Proxy is the HTTP handler that forwards requests to the pool.
type Proxy struct {
	pool         *Pool
	transport    http.RoundTripper
	maxAttempts  int
	maxBodyBytes int64
	metrics      *Metrics
	logger       *slog.Logger
}

// Hop-by-hop headers are meaningful only for a single connection and must not
// be forwarded (RFC 9110, section 7.6.1).
var hopHeaders = []string{
	"Connection", "Proxy-Connection", "Keep-Alive", "Proxy-Authenticate",
	"Proxy-Authorization", "Te", "Trailer", "Transfer-Encoding", "Upgrade",
}

// upstream is a response that has not been sent to the client yet.
type upstream struct {
	backend *Backend
	resp    *http.Response
}

// close discards the response and ends the backend's in-flight request.
func (u *upstream) close() {
	u.resp.Body.Close()
	u.backend.active.Add(-1)
}

func (p *Proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	body, err := bufferBody(r, p.maxBodyBytes)
	if err != nil {
		p.fail(w, start, http.StatusBadRequest, "cannot read request body")
		return
	}
	// Idempotent requests may be repeated on another backend. Others only when
	// the connection could not even be opened, because then the backend never
	// saw the request.
	retryAny := body.replayable && isIdempotent(r.Method)

	tried := make(map[*Backend]bool)
	var pending *upstream // last 502/503/504 answer, sent if no retry succeeds
	var lastErr error

	for attempt := 1; attempt <= p.maxAttempts; attempt++ {
		b := p.pool.Pick(tried)
		if b == nil {
			break
		}
		tried[b] = true
		if attempt > 1 {
			p.metrics.Retries.Inc()
		}
		if pending != nil {
			pending.close()
			pending = nil
		}

		resp, err := p.roundTrip(r, b, body)
		if err != nil {
			if r.Context().Err() != nil {
				// The client gave up; this says nothing about the backend.
				b.breaker.Release()
				p.metrics.UpstreamRequests.Inc(b.Name, "canceled")
				p.metrics.Requests.Inc("499")
				return
			}
			b.breaker.Failure()
			p.metrics.UpstreamRequests.Inc(b.Name, "error")
			p.logger.Warn("backend request failed", "backend", b.Name, "attempt", attempt, "err", err)
			lastErr = err
			if retryAny || (body.replayable && isDialError(err)) {
				continue
			}
			break
		}

		u := &upstream{backend: b, resp: resp}
		p.metrics.UpstreamRequests.Inc(b.Name, strconv.Itoa(resp.StatusCode))
		if isGatewayError(resp.StatusCode) {
			b.breaker.Failure()
			if retryAny {
				pending = u
				continue
			}
		} else {
			b.breaker.Success()
		}
		p.send(w, u, start)
		return
	}

	switch {
	case pending != nil:
		p.send(w, pending, start)
	case lastErr != nil:
		p.fail(w, start, http.StatusBadGateway, "bad gateway: no backend answered")
	default:
		p.fail(w, start, http.StatusServiceUnavailable, "service unavailable: no healthy backend")
	}
}

// roundTrip sends one attempt to backend b. On success the caller owns the
// response and must close it through upstream.close or send.
func (p *Proxy) roundTrip(in *http.Request, b *Backend, body *requestBody) (*http.Response, error) {
	out := in.Clone(in.Context())
	out.RequestURI = ""
	out.URL.Scheme = b.URL.Scheme
	out.URL.Host = b.URL.Host
	if base := b.URL.Path; base != "" && base != "/" {
		out.URL.Path = joinPath(base, in.URL.Path)
		out.URL.RawPath = ""
	}
	out.Host = "" // use the backend's host; the original goes to X-Forwarded-Host
	out.Close = false
	body.attach(out)

	out.Header = in.Header.Clone()
	if out.Header == nil {
		out.Header = make(http.Header)
	}
	removeHopHeaders(out.Header)
	if ip, _, err := net.SplitHostPort(in.RemoteAddr); err == nil {
		if prior := out.Header.Values("X-Forwarded-For"); len(prior) > 0 {
			ip = strings.Join(prior, ", ") + ", " + ip
		}
		out.Header.Set("X-Forwarded-For", ip)
	}
	out.Header.Set("X-Forwarded-Host", in.Host)
	proto := "http"
	if in.TLS != nil {
		proto = "https"
	}
	out.Header.Set("X-Forwarded-Proto", proto)

	b.active.Add(1)
	resp, err := p.transport.RoundTrip(out)
	if err != nil {
		b.active.Add(-1)
		return nil, err
	}
	return resp, nil
}

// send copies the backend's response to the client.
func (p *Proxy) send(w http.ResponseWriter, u *upstream, start time.Time) {
	defer u.close()
	resp := u.resp
	removeHopHeaders(resp.Header)
	dst := w.Header()
	for k, vv := range resp.Header {
		dst[k] = append(dst[k], vv...)
	}
	w.WriteHeader(resp.StatusCode)

	// Responses of unknown length (streams, server-sent events) are flushed
	// after every read so the client sees data as soon as the backend sends it.
	var copyErr error
	if resp.ContentLength == -1 {
		copyErr = copyFlushing(w, resp.Body)
	} else {
		_, copyErr = io.Copy(w, resp.Body)
	}
	if copyErr != nil {
		p.logger.Debug("copying response failed", "backend", u.backend.Name, "err", copyErr)
	}
	p.metrics.Requests.Inc(strconv.Itoa(resp.StatusCode))
	p.metrics.Duration.Observe(time.Since(start).Seconds())
}

func (p *Proxy) fail(w http.ResponseWriter, start time.Time, code int, msg string) {
	http.Error(w, msg, code)
	p.metrics.Requests.Inc(strconv.Itoa(code))
	p.metrics.Duration.Observe(time.Since(start).Seconds())
}

func copyFlushing(w http.ResponseWriter, r io.Reader) error {
	rc := http.NewResponseController(w)
	buf := make([]byte, 32<<10)
	for {
		n, err := r.Read(buf)
		if n > 0 {
			if _, werr := w.Write(buf[:n]); werr != nil {
				return werr
			}
			_ = rc.Flush()
		}
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

// requestBody is the client's body, buffered when it is small enough so that
// it can be sent again on a retry.
type requestBody struct {
	buf        []byte
	stream     io.ReadCloser // set when the body was too large to buffer
	length     int64
	replayable bool
}

func bufferBody(r *http.Request, limit int64) (*requestBody, error) {
	if r.Body == nil || r.Body == http.NoBody {
		return &requestBody{replayable: true}, nil
	}
	if r.ContentLength > limit {
		return &requestBody{stream: r.Body, length: r.ContentLength}, nil
	}
	buf, err := io.ReadAll(io.LimitReader(r.Body, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(buf)) > limit {
		// chunked body larger than the limit: stream it, no retries
		rest := io.MultiReader(bytes.NewReader(buf), r.Body)
		return &requestBody{stream: readCloser{rest, r.Body}, length: -1}, nil
	}
	return &requestBody{buf: buf, length: int64(len(buf)), replayable: true}, nil
}

func (b *requestBody) attach(out *http.Request) {
	out.TransferEncoding = nil
	if !b.replayable {
		out.Body = b.stream
		out.ContentLength = b.length
		return
	}
	out.ContentLength = int64(len(b.buf))
	if len(b.buf) == 0 {
		out.Body = http.NoBody
		out.GetBody = nil
		return
	}
	out.Body = io.NopCloser(bytes.NewReader(b.buf))
	out.GetBody = func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(b.buf)), nil
	}
}

type readCloser struct {
	io.Reader
	io.Closer
}

func isIdempotent(method string) bool {
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodOptions, http.MethodTrace,
		http.MethodPut, http.MethodDelete:
		return true
	}
	return false
}

// isGatewayError reports statuses that mean "this backend cannot serve now"
// rather than "the application rejected the request". Plain 500 is passed
// through: retrying a deterministic bug elsewhere would not help.
func isGatewayError(code int) bool {
	return code == http.StatusBadGateway || code == http.StatusServiceUnavailable ||
		code == http.StatusGatewayTimeout
}

// isDialError reports whether the TCP connection could not be established.
func isDialError(err error) bool {
	var opErr *net.OpError
	return errors.As(err, &opErr) && opErr.Op == "dial"
}

func removeHopHeaders(h http.Header) {
	for _, f := range h.Values("Connection") {
		for _, name := range strings.Split(f, ",") {
			if name = strings.TrimSpace(name); name != "" {
				h.Del(name)
			}
		}
	}
	for _, name := range hopHeaders {
		h.Del(name)
	}
}

func joinPath(base, path string) string {
	switch {
	case strings.HasSuffix(base, "/") && strings.HasPrefix(path, "/"):
		return base + path[1:]
	case !strings.HasSuffix(base, "/") && !strings.HasPrefix(path, "/"):
		return base + "/" + path
	}
	return base + path
}
