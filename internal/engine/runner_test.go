package engine

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/yourname/pulsechaos/internal/chaos"
	"github.com/yourname/pulsechaos/internal/metrics"
)

func TestConstantRunnerDrainsBodiesAndReusesConnection(t *testing.T) {
	var connections, badRequests atomic.Int32
	payload := strings.Repeat("x", 32*1024)
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		body, err := io.ReadAll(req.Body)
		if err != nil || string(body) != "input" || req.Method != http.MethodPost ||
			req.Header.Get("X-Load-Test") != "true" || req.Header.Get("Accept-Encoding") != "" {
			badRequests.Add(1)
		}
		_, _ = io.WriteString(w, payload)
	}))
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			connections.Add(1)
		}
	}
	server.Start()
	defer server.Close()

	cfg := Config{
		Mode: ModeConstant, VUs: 1, Duration: 250 * time.Millisecond, URL: server.URL,
		Method: http.MethodPost, Headers: http.Header{"X-Load-Test": {"true"}}, Body: []byte("input"),
	}
	runner := mustRunner(t, cfg)
	snapshot, err := runner.Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if badRequests.Load() != 0 || connections.Load() != 1 || snapshot.TotalRequests < 2 {
		t.Fatalf("bad requests=%d connections=%d snapshot=%+v", badRequests.Load(), connections.Load(), snapshot)
	}
	if !snapshot.Finished || snapshot.ActiveVUs != 0 || runner.ActiveVUs() != 0 ||
		snapshot.ElapsedSec < cfg.Duration.Seconds() || snapshot.SuccessRate != 1 ||
		snapshot.StatusCodes[200] != snapshot.TotalRequests || len(snapshot.ErrorBreakdown) != 0 ||
		snapshot.ThroughputMBps <= 0 {
		t.Fatalf("unexpected final snapshot: %+v", snapshot)
	}
	estimatedBytes := snapshot.ThroughputMBps * 1_000_000 * min(1, snapshot.ElapsedSec)
	if expected := float64(snapshot.TotalRequests * uint64(len(payload)+len(cfg.Body))); estimatedBytes < expected-1 || estimatedBytes > expected+1 {
		t.Fatalf("measured bytes=%.0f, want %.0f", estimatedBytes, expected)
	}
}

func TestRunnerPublishesRedirectsToSharedCollector(t *testing.T) {
	var followed atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path == "/destination" {
			followed.Add(1)
			w.WriteHeader(http.StatusNoContent)
			return
		}
		http.Redirect(w, req, "/destination", http.StatusFound)
	}))
	defer server.Close()

	collector := metrics.NewShardedCollector()
	runner := mustRunner(t, Config{VUs: 1, Duration: time.Minute, URL: server.URL, Collector: collector})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	result := startRunner(ctx, runner)

	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	var live metrics.WindowSnapshot
	for live.TotalRequests == 0 {
		select {
		case <-ticker.C:
			live = collector.Snapshot(runner.ActiveVUs(), false)
		case <-ctx.Done():
			t.Fatal("shared collector did not receive live metrics")
		}
	}
	if live.Finished || live.ActiveVUs != 1 || live.SuccessRate != 1 ||
		live.StatusCodes[http.StatusFound] != live.TotalRequests {
		t.Fatalf("unexpected live redirect metrics: %+v", live)
	}
	cancel()
	outcome := awaitResult(t, result)
	if !errors.Is(outcome.err, context.Canceled) || outcome.snapshot == nil {
		t.Fatalf("missing final snapshot: %+v, error=%v", outcome.snapshot, outcome.err)
	}
	final := outcome.snapshot
	next := collector.Snapshot(0, false)
	if !final.Finished || final.ActiveVUs != 0 || final.TotalRequests < live.TotalRequests ||
		final.EventID <= live.EventID || next.EventID != final.EventID+1 ||
		final.TotalRequests != next.TotalRequests || final.SuccessRate != 1 || followed.Load() != 0 {
		t.Fatalf("live=%+v final=%+v next=%+v followed=%d", live, final, next, followed.Load())
	}
}

func TestStagedProfiles(t *testing.T) {
	for _, mode := range []LoadMode{ModeRampUp, ModeSpike} {
		t.Run(string(mode), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				time.Sleep(5 * time.Millisecond)
				w.WriteHeader(http.StatusNoContent)
			}))
			defer server.Close()
			cfg := Config{Mode: mode, VUs: 1, URL: server.URL, Stages: []Stage{
				{Duration: 400 * time.Millisecond, TargetVUs: 5},
				{Duration: 400 * time.Millisecond, TargetVUs: 1},
			}}
			for _, check := range []struct {
				at time.Duration
				vu int
			}{
				{0, 1}, {100 * time.Millisecond, 2}, {400 * time.Millisecond, 5},
				{500 * time.Millisecond, 4}, {700 * time.Millisecond, 2}, {800 * time.Millisecond, 1},
			} {
				if got := cfg.targetVUs(check.at); got != check.vu {
					t.Fatalf("at %v target=%d, want %d", check.at, got, check.vu)
				}
			}
			runner := mustRunner(t, cfg)
			ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
			defer cancel()
			result := startRunner(ctx, runner)

			ticker := time.NewTicker(5 * time.Millisecond)
			defer ticker.Stop()
			var grew, shrank bool
			for {
				select {
				case <-ctx.Done():
					t.Fatal("staged run timed out")
				case <-ticker.C:
					active := runner.ActiveVUs()
					grew = grew || active >= 4
					shrank = shrank || (grew && active > 0 && active <= 2)
				case outcome := <-result:
					if outcome.err != nil || !grew || !shrank || outcome.snapshot.ActiveVUs != 0 ||
						outcome.snapshot.TotalRequests == 0 || !outcome.snapshot.Finished {
						t.Fatalf("grew=%v shrank=%v result=%+v error=%v", grew, shrank, outcome.snapshot, outcome.err)
					}
					return
				}
			}
		})
	}
}

func TestCancellationDrainsInflightRequest(t *testing.T) {
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	interrupted := make(chan struct{}, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		select {
		case started <- struct{}{}:
		default:
		}
		select {
		case <-release:
			w.WriteHeader(http.StatusNoContent)
		case <-req.Context().Done():
			interrupted <- struct{}{}
		}
	}))
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
		server.Close()
	}()

	runner := mustRunner(t, Config{VUs: 1, Duration: time.Minute, URL: server.URL, GracePeriod: time.Second})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	result := startRunner(ctx, runner)
	awaitSignal(t, started)
	if runner.ActiveVUs() != 1 {
		t.Fatalf("active VUs=%d", runner.ActiveVUs())
	}
	if _, err := runner.Run(ctx); err == nil {
		t.Fatal("concurrent run succeeded")
	}
	cancel()
	select {
	case <-interrupted:
		t.Fatal("in-flight request was interrupted during the grace period")
	case premature := <-result:
		t.Fatalf("runner returned before the request completed: %+v", premature.snapshot)
	case <-time.After(30 * time.Millisecond):
	}
	close(release)
	outcome := awaitResult(t, result)
	if !errors.Is(outcome.err, context.Canceled) || outcome.snapshot.TotalRequests != 1 ||
		outcome.snapshot.SuccessRate != 1 || outcome.snapshot.ActiveVUs != 0 || !outcome.snapshot.Finished {
		t.Fatalf("snapshot=%+v error=%v", outcome.snapshot, outcome.err)
	}
}

func TestCancellationForcesShutdownAfterGrace(t *testing.T) {
	started, interrupted := make(chan struct{}), make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, req *http.Request) {
		close(started)
		<-req.Context().Done()
		close(interrupted)
	}))
	defer server.Close()

	grace := 50 * time.Millisecond
	runner := mustRunner(t, Config{VUs: 1, Duration: time.Minute, URL: server.URL, GracePeriod: grace})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	result := startRunner(ctx, runner)
	awaitSignal(t, started)
	start := time.Now()
	cancel()
	outcome := awaitResult(t, result)
	awaitSignal(t, interrupted)
	if time.Since(start) < grace || !errors.Is(outcome.err, context.Canceled) ||
		outcome.snapshot.TotalRequests != 1 || outcome.snapshot.ErrorBreakdown[metrics.ErrOther] != 1 ||
		outcome.snapshot.ActiveVUs != 0 || !outcome.snapshot.Finished {
		t.Fatalf("elapsed=%v snapshot=%+v error=%v", time.Since(start), outcome.snapshot, outcome.err)
	}
}

func TestChaosAndNetworkErrorsReachMetrics(t *testing.T) {
	t.Run("drop", func(t *testing.T) {
		var hits atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { hits.Add(1) }))
		defer server.Close()
		runner := mustRunner(t, Config{
			VUs: 2, Duration: 40 * time.Millisecond, URL: server.URL,
			Chaos: chaos.Config{Enabled: true, DropRate: 1},
		})
		snapshot, err := runner.Run(context.Background())
		if err != nil || snapshot.TotalRequests == 0 || snapshot.TotalRequests != snapshot.ChaosCount ||
			snapshot.TotalRequests != snapshot.ErrorBreakdown[metrics.ErrChaosDropped] ||
			snapshot.SuccessRate != 0 || snapshot.ThroughputMBps != 0 || hits.Load() != 0 {
			t.Fatalf("hits=%d snapshot=%+v error=%v", hits.Load(), snapshot, err)
		}
	})

	t.Run("fuzz", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			if req.Header.Get("X-Chaos-Fuzz") == "true" {
				w.WriteHeader(http.StatusUnsupportedMediaType)
			}
		}))
		defer server.Close()
		runner := mustRunner(t, Config{
			VUs: 1, Duration: 80 * time.Millisecond, URL: server.URL,
			Chaos: chaos.Config{Enabled: true, FuzzRate: 1},
		})
		snapshot, err := runner.Run(context.Background())
		if err != nil || snapshot.TotalRequests == 0 || snapshot.TotalRequests != snapshot.ChaosCount ||
			snapshot.TotalRequests != snapshot.StatusCodes[http.StatusUnsupportedMediaType] {
			t.Fatalf("snapshot=%+v error=%v", snapshot, err)
		}
	})

	t.Run("partial body", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Length", "100")
			_, _ = io.WriteString(w, "too short")
		}))
		defer server.Close()
		runner := mustRunner(t, Config{VUs: 1, Duration: 80 * time.Millisecond, URL: server.URL})
		snapshot, err := runner.Run(context.Background())
		if err != nil || snapshot.TotalRequests == 0 || snapshot.SuccessRate != 0 ||
			snapshot.StatusCodes[http.StatusOK] != snapshot.TotalRequests ||
			snapshot.ErrorBreakdown[metrics.ErrEOF] != snapshot.TotalRequests {
			t.Fatalf("snapshot=%+v error=%v", snapshot, err)
		}
	})

	t.Run("timeout", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, req *http.Request) {
			<-req.Context().Done()
		}))
		defer server.Close()
		runner := mustRunner(t, Config{
			VUs: 1, Duration: 80 * time.Millisecond, RequestTimeout: 20 * time.Millisecond, URL: server.URL,
		})
		snapshot, err := runner.Run(context.Background())
		if err != nil || snapshot.TotalRequests == 0 || snapshot.ErrorBreakdown[metrics.ErrTimeout] != snapshot.TotalRequests {
			t.Fatalf("snapshot=%+v error=%v", snapshot, err)
		}
	})
}

func TestClassifyErrors(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want metrics.ErrorCategory
	}{
		{nil, metrics.ErrNone},
		{context.DeadlineExceeded, metrics.ErrTimeout},
		{syscall.ECONNREFUSED, metrics.ErrConnRefused},
		{io.EOF, metrics.ErrEOF},
		{io.ErrUnexpectedEOF, metrics.ErrEOF},
		{&net.DNSError{Err: "unavailable", Name: "load.invalid"}, metrics.ErrDNS},
		{&net.DNSError{Err: "timed out", IsTimeout: true}, metrics.ErrTimeout},
		{http.ErrSchemeMismatch, metrics.ErrTLS},
		{errors.New("remote failure"), metrics.ErrOther},
		{chaos.ErrChaosInjected, metrics.ErrChaosDropped},
	} {
		err := tc.err
		if err != nil {
			err = fmt.Errorf("wrapped: %w", err)
		}
		if got := classifyError(err); got != tc.want {
			t.Errorf("classifyError(%v)=%q, want %q", err, got, tc.want)
		}
	}
}

func TestTransportSettingsAndTLS(t *testing.T) {
	transport := newTransport(Config{InsecureSkipTLS: true}, 5).(*http.Transport)
	if transport.MaxIdleConns != 10 || transport.MaxIdleConnsPerHost != 5 ||
		transport.MaxConnsPerHost != 5 || transport.IdleConnTimeout != 90*time.Second ||
		!transport.DisableCompression || !transport.TLSClientConfig.InsecureSkipVerify {
		t.Fatalf("transport settings: %+v", transport)
	}
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	server.Config.ErrorLog = log.New(io.Discard, "", 0)
	server.StartTLS()
	defer server.Close()
	cfg := Config{VUs: 1, Duration: 100 * time.Millisecond, URL: server.URL}
	verified, err := mustRunner(t, cfg).Run(context.Background())
	if err != nil || verified.TotalRequests == 0 || verified.ErrorBreakdown[metrics.ErrTLS] != verified.TotalRequests {
		t.Fatalf("TLS verification snapshot=%+v error=%v", verified, err)
	}
	cfg.InsecureSkipTLS = true
	insecure, err := mustRunner(t, cfg).Run(context.Background())
	if err != nil || insecure.TotalRequests == 0 || insecure.SuccessRate != 1 {
		t.Fatalf("TLS skip snapshot=%+v error=%v", insecure, err)
	}
}

func TestInvalidProfilesAndPreCanceledRun(t *testing.T) {
	for _, cfg := range []Config{
		{URL: "http://localhost", Duration: time.Second},
		{URL: "localhost", VUs: 1, Duration: time.Second},
		{URL: "http://localhost", Mode: ModeSpike, Stages: []Stage{{Duration: -time.Second, TargetVUs: 5}}},
		{URL: "http://localhost", Mode: ModeRampUp, Stages: []Stage{{Duration: time.Second, TargetVUs: -1}}},
		{URL: "http://localhost", VUs: 1, Duration: time.Second, Chaos: chaos.Config{Enabled: true, FuzzRate: 1.5}},
	} {
		if _, err := NewRunner(cfg); err == nil {
			t.Errorf("invalid config accepted: %+v", cfg)
		}
	}
	runner := mustRunner(t, Config{URL: "http://localhost", VUs: 1, Duration: time.Second})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	snapshot, err := runner.Run(ctx)
	if !errors.Is(err, context.Canceled) || !snapshot.Finished || snapshot.TotalRequests != 0 {
		t.Fatalf("snapshot=%+v error=%v", snapshot, err)
	}
}

type runResult struct {
	snapshot *metrics.WindowSnapshot
	err      error
}

func mustRunner(t *testing.T, cfg Config) *Runner {
	t.Helper()
	runner, err := NewRunner(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return runner
}

func startRunner(ctx context.Context, runner *Runner) <-chan runResult {
	result := make(chan runResult, 1)
	go func() {
		snapshot, err := runner.Run(ctx)
		result <- runResult{snapshot, err}
	}()
	return result
}

func awaitSignal(t *testing.T, signal <-chan struct{}) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for server")
	}
}

func awaitResult(t *testing.T, result <-chan runResult) runResult {
	t.Helper()
	select {
	case outcome := <-result:
		return outcome
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for runner")
		return runResult{}
	}
}
