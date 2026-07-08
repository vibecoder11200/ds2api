package client

import (
	"bytes"
	"io"
	"net/http"
	"sync/atomic"

	trans "ds2api/internal/deepseek/transport"
)

// maxFailoverAttempts caps how many proxies a single request may burn through
// before giving up. Each attempt moves to the next doer in the slice.
const maxFailoverAttempts = 3

// rotatingDoer wraps a slice of per-proxy doers and selects one per request
// according to the group strategy:
//   - round-robin: advance the global counter every `sticky` requests; sticky=1
//     means a different proxy each request.
//   - random:      pick uniformly at random per request.
//   - failover:    start at a round-robin offset; on error or 5xx/408/429, retry
//     on the next doer (up to maxFailoverAttempts), rewinding the request body.
//
// round-robin and random never retry — they pick one and return whatever it
// returns. Only failover retries. This keeps round-robin/random cheap and
// predictable, while failover trades latency for resilience.
type rotatingDoer struct {
	doers    []trans.Doer
	strategy string
	sticky   int64
	counter  atomic.Int64
	seed     atomic.Uint64
}

func newRotatingDoer(doers []trans.Doer, strategy string, sticky int) *rotatingDoer {
	if sticky < 1 {
		sticky = 1
	}
	return &rotatingDoer{doers: doers, strategy: strategy, sticky: int64(sticky)}
}

func (r *rotatingDoer) Do(req *http.Request) (*http.Response, error) {
	switch r.strategy {
	case "failover":
		return r.doFailover(req)
	case "random":
		return r.doers[r.randomIndex()].Do(req)
	default: // "round-robin" (also the safe fallback)
		return r.doers[r.roundRobinIndex()].Do(req)
	}
}

func (r *rotatingDoer) roundRobinIndex() int {
	n := r.counter.Add(1)
	idx := int((n-1)/r.sticky) % len(r.doers)
	if idx < 0 {
		idx += len(r.doers)
	}
	return idx
}

// randomIndex mixes the monotonic counter into a cheap xorshift to produce a
// well-spread per-request index. This is not cryptographically random — it only
// needs to distribute proxy selection reasonably across concurrent requests.
func (r *rotatingDoer) randomIndex() int {
	x := r.seed.Add(0x9E3779B97F4A7C15) ^ uint64(r.counter.Load())
	x ^= x << 13
	x ^= x >> 7
	x ^= x << 17
	return int(x % uint64(len(r.doers)))
}

// doFailover tries doers in order starting from a round-robin offset (so load
// is spread even within failover), retrying on transport errors or server-side
// responses that look like proxy/upstream trouble (5xx, 408, 429).
func (r *rotatingDoer) doFailover(req *http.Request) (*http.Response, error) {
	// Buffer the body once so every retry can replay it. nil/GET bodies are
	// left untouched; only rewindable when we actually read bytes.
	var bodyBytes []byte
	hasBody := req != nil && req.Body != nil
	if hasBody {
		var err error
		bodyBytes, err = io.ReadAll(req.Body)
		if err != nil {
			return nil, err
		}
		_ = req.Body.Close()
	}

	start := r.roundRobinIndex()
	var lastResp *http.Response
	var lastErr error
	attempts := len(r.doers)
	if attempts > maxFailoverAttempts {
		attempts = maxFailoverAttempts
	}
	for i := 0; i < attempts; i++ {
		idx := (start + i) % len(r.doers)
		if hasBody {
			req.Body = io.NopCloser(bytes.NewReader(bodyBytes))
			req.GetBody = func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(bodyBytes)), nil }
		}
		resp, err := r.doers[idx].Do(req)
		if err == nil && !shouldFailover(resp) {
			return resp, nil
		}
		// Failure: drain/close the response we won't return, then try the next doer.
		if resp != nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
		}
		lastResp = resp
		lastErr = err
	}
	// Every attempt failed — return the last response (if any) or error so the
	// caller sees a real failure rather than a silent drop.
	if lastResp != nil {
		return lastResp, lastErr
	}
	return nil, lastErr
}

// shouldFailover reports whether a successful response still warrants trying
// the next proxy. We fail over on upstream trouble that's often proxy-induced:
// gateway errors, timeouts, and rate limiting. 4xx (other than 408/429) are
// the client's fault and should NOT trigger a proxy switch.
func shouldFailover(resp *http.Response) bool {
	if resp == nil {
		return true
	}
	sc := resp.StatusCode
	return sc == http.StatusRequestTimeout ||
		sc == http.StatusTooManyRequests ||
		sc >= 500
}

