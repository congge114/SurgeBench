package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/yourname/pulsechaos/internal/chaos"
	"github.com/yourname/pulsechaos/internal/metrics"
)

type LoadRunner interface {
	Run(ctx context.Context) (*metrics.WindowSnapshot, error)
	ActiveVUs() int32
}

// Config describes one load profile and the request repeated by its workers.
// Staged profiles start at VUs and default to the sum of their stage durations.
type Config struct {
	Mode            LoadMode
	VUs             int
	Duration        time.Duration
	Stages          []Stage
	URL             string
	Method          string
	Headers         http.Header
	Body            []byte
	RequestTimeout  time.Duration
	GracePeriod     time.Duration
	InsecureSkipTLS bool
	Chaos           chaos.Config

	// Collector optionally receives this run's metrics and supports live snapshots.
	Collector *metrics.ShardedCollector
	// RequestBuilder replaces URL, Headers, and Body for each request. It must
	// be safe to call concurrently and keep the returned body valid for the request.
	RequestBuilder func() (url string, headers http.Header, body []byte, err error)
}

type Runner struct {
	cfg      Config
	duration time.Duration
	maxVUs   int
	active   atomic.Int32
	running  atomic.Bool
}

var _ LoadRunner = (*Runner)(nil)

func NewRunner(cfg Config) (*Runner, error) {
	if cfg.Mode == "" {
		cfg.Mode = ModeConstant
	}
	duration, maxVUs, err := cfg.profile()
	if err != nil {
		return nil, err
	}
	if cfg.Method == "" {
		cfg.Method = http.MethodGet
	}
	if cfg.RequestBuilder == nil {
		if _, err := newLoadRequest(context.Background(), cfg.Method, cfg.URL, nil); err != nil {
			return nil, fmt.Errorf("invalid load request: %w", err)
		}
	} else if _, err := http.NewRequest(cfg.Method, "", nil); err != nil {
		return nil, fmt.Errorf("invalid load method: %w", err)
	}
	if cfg.RequestTimeout < 0 || cfg.GracePeriod < 0 {
		return nil, errors.New("request timeout and grace period must be nonnegative")
	}
	if cfg.RequestTimeout == 0 {
		cfg.RequestTimeout = 30 * time.Second
	}
	if cfg.GracePeriod == 0 {
		cfg.GracePeriod = 2 * time.Second
	}
	if cfg.Chaos.Enabled {
		if !(cfg.Chaos.DropRate >= 0 && cfg.Chaos.DropRate <= 1 &&
			cfg.Chaos.FuzzRate >= 0 && cfg.Chaos.FuzzRate <= 1) {
			return nil, errors.New("chaos probabilities must be between 0 and 1")
		}
		if cfg.Chaos.JitterStdDev < 0 {
			return nil, errors.New("chaos jitter standard deviation must be nonnegative")
		}
	}
	cfg.Stages = slices.Clone(cfg.Stages)
	cfg.Body = bytes.Clone(cfg.Body)
	cfg.Headers = cfg.Headers.Clone()
	return &Runner{cfg: cfg, duration: duration, maxVUs: maxVUs}, nil
}

func (r *Runner) ActiveVUs() int32 {
	return r.active.Load()
}

func (r *Runner) Run(ctx context.Context) (*metrics.WindowSnapshot, error) {
	if !r.running.CompareAndSwap(false, true) {
		return nil, errors.New("load runner is already running")
	}
	defer r.running.Store(false)

	collector := r.cfg.Collector
	if collector == nil {
		collector = metrics.NewShardedCollector()
	}
	if err := ctx.Err(); err != nil {
		snapshot := collector.Snapshot(0, true)
		return &snapshot, err
	}
	client := &http.Client{
		Transport: newTransport(r.cfg, r.maxVUs),
		Timeout:   r.cfg.RequestTimeout,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	defer client.CloseIdleConnections()

	start := time.Now()
	stopWorkers, stopScheduling := context.WithDeadline(ctx, start.Add(r.duration))
	defer stopScheduling()
	// Preserve context values and let in-flight requests drain after scheduling stops.
	requests, cancelRequests := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelRequests()

	var workers sync.WaitGroup
	var nextWorkerID int
	var cancels []context.CancelFunc
	resize := func(target int) {
		for len(cancels) > target {
			last := len(cancels) - 1
			cancels[last]()
			cancels[last] = nil
			cancels = cancels[:last]
		}
		for len(cancels) < target && stopWorkers.Err() == nil {
			workerCtx, cancel := context.WithCancel(requests)
			cancels = append(cancels, cancel)
			workerID := nextWorkerID
			nextWorkerID++
			workers.Add(1)
			r.active.Add(1)
			go func() {
				defer workers.Done()
				defer r.active.Add(-1)
				defer cancel()
				for stopWorkers.Err() == nil && workerCtx.Err() == nil {
					r.request(workerCtx, client, collector, workerID)
				}
			}()
		}
	}

	var ticks <-chan time.Time
	if r.cfg.Mode != ModeConstant {
		ticker := time.NewTicker(profileInterval)
		defer ticker.Stop()
		ticks = ticker.C
	}
	resize(r.cfg.targetVUs(0))

schedule:
	for {
		select {
		case <-stopWorkers.Done():
			break schedule
		case <-ticks:
			elapsed := time.Since(start)
			if elapsed >= r.duration || stopWorkers.Err() != nil {
				break schedule
			}
			resize(r.cfg.targetVUs(elapsed))
		}
	}

	// First stop scheduling. Cancel outstanding requests only if draining expires.
	stopScheduling()
	runErr := ctx.Err()
	drained := make(chan struct{})
	go func() {
		workers.Wait()
		close(drained)
	}()
	grace := time.NewTimer(r.cfg.GracePeriod)
	defer grace.Stop()
	select {
	case <-drained:
	case <-grace.C:
		cancelRequests()
		<-drained
	}
	snapshot := collector.Snapshot(r.ActiveVUs(), true)
	return &snapshot, runErr
}

type countedBody struct {
	io.ReadCloser
	bytes *atomic.Int64
}

func (b countedBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	b.bytes.Add(int64(n))
	return n, err
}

func newLoadRequest(ctx context.Context, method, url string, body []byte) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, method, url, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	if (req.URL.Scheme != "http" && req.URL.Scheme != "https") || req.URL.Hostname() == "" {
		return nil, errors.New("load URL must be an absolute HTTP or HTTPS URL")
	}
	return req, nil
}

func (r *Runner) buildRequest(ctx context.Context) (*http.Request, error) {
	url, headers, body := r.cfg.URL, r.cfg.Headers, r.cfg.Body
	if r.cfg.RequestBuilder != nil {
		var err error
		url, headers, body, err = r.cfg.RequestBuilder()
		if err != nil {
			return nil, err
		}
	}
	req, err := newLoadRequest(ctx, r.cfg.Method, url, body)
	if err != nil {
		return nil, err
	}
	req.Header = headers.Clone()
	if host := req.Header.Get("Host"); host != "" {
		req.Host = host
		req.Header.Del("Host")
	}
	return req, nil
}

func (r *Runner) request(ctx context.Context, client *http.Client, collector *metrics.ShardedCollector, workerID int) {
	start := time.Now()
	var metric metrics.RequestMetric
	var sent atomic.Int64
	req, err := r.buildRequest(ctx)
	if err == nil {
		if req.ContentLength > 0 {
			req.Body = countedBody{req.Body, &sent}
			getBody := req.GetBody
			req.GetBody = func() (io.ReadCloser, error) {
				body, err := getBody()
				if err != nil {
					return nil, err
				}
				return countedBody{body, &sent}, nil
			}
		}

		var injected func() bool
		if r.cfg.Chaos.Enabled {
			req, injected = chaos.Track(req)
		}
		var resp *http.Response
		resp, err = client.Do(req)
		if err == nil {
			metric.StatusCode = resp.StatusCode
			metric.BytesRecv, err = io.Copy(io.Discard, resp.Body)
			closeErr := resp.Body.Close()
			if err == nil {
				err = closeErr
			}
		}
		if injected != nil {
			metric.ChaosInjected = injected()
		}
	}

	now := time.Now()
	metric.Timestamp = now.UnixNano()
	metric.LatencyNs = now.Sub(start).Nanoseconds()
	metric.BytesSent = sent.Load()
	metric.ErrorCat = classifyError(err)
	collector.Record(workerID, metric)
}
