package chaos

import (
	"context"
	"math/rand/v2"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// Config controls the disturbances applied to outbound requests.
type Config struct {
	Enabled      bool
	JitterMean   time.Duration
	JitterStdDev time.Duration
	DropRate     float64
	FuzzRate     float64
	RandomSeed   int64
}

type trackingKey struct{}

// Track returns a request with per-attempt tracking and a function for reading
// whether any disturbance was applied, including when RoundTrip fails.
func Track(req *http.Request) (*http.Request, func() bool) {
	injected := new(atomic.Bool)
	return req.WithContext(context.WithValue(req.Context(), trackingKey{}, injected)), injected.Load
}

func markInjected(req *http.Request) {
	if injected, ok := req.Context().Value(trackingKey{}).(*atomic.Bool); ok {
		injected.Store(true)
	}
}

// ChaosTransport wraps an HTTP transport and is safe for concurrent use.
type ChaosTransport struct {
	base http.RoundTripper
	cfg  Config
	mu   sync.Mutex
	rng  *rand.Rand
}

func NewChaosTransport(base http.RoundTripper, cfg Config) *ChaosTransport {
	if base == nil {
		base = http.DefaultTransport
	}
	t := &ChaosTransport{base: base, cfg: cfg}
	if cfg.RandomSeed != 0 {
		seed := uint64(cfg.RandomSeed)
		t.rng = rand.New(rand.NewPCG(seed, ^seed))
	}
	return t
}

func (t *ChaosTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if err := req.Context().Err(); err != nil {
		closeRequestBody(req)
		return nil, err
	}

	drop, fuzz, delay := t.disturbances()
	if drop {
		return dropRequest(req)
	}
	if delay > 0 {
		markInjected(req)
		if err := waitForJitter(req.Context(), delay); err != nil {
			closeRequestBody(req)
			return nil, err
		}
	}
	if fuzz {
		req = fuzzRequest(req)
	}
	return t.base.RoundTrip(req)
}

func (t *ChaosTransport) disturbances() (drop, fuzz bool, delay time.Duration) {
	uniform, normal := rand.Float64, rand.NormFloat64
	if t.rng != nil {
		t.mu.Lock()
		defer t.mu.Unlock()
		uniform, normal = t.rng.Float64, t.rng.NormFloat64
	}
	drop = t.cfg.DropRate > 0 && uniform() < t.cfg.DropRate
	if !drop {
		fuzz = t.cfg.FuzzRate > 0 && uniform() < t.cfg.FuzzRate
		delay = jitterDelay(t.cfg.JitterMean, t.cfg.JitterStdDev, normal)
	}
	return drop, fuzz, delay
}

func (t *ChaosTransport) CloseIdleConnections() {
	if closer, ok := t.base.(interface{ CloseIdleConnections() }); ok {
		closer.CloseIdleConnections()
	}
}

func closeRequestBody(req *http.Request) {
	if req.Body != nil {
		_ = req.Body.Close()
	}
}
