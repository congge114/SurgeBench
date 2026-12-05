package chaos

import (
	"context"
	"errors"
	"io"
	"mime"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestDropClosesBodyAndSkipsServer(t *testing.T) {
	var hits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		hits.Add(1)
	}))
	defer server.Close()

	body := &closeSpy{Reader: strings.NewReader("payload")}
	req, err := http.NewRequest(http.MethodPost, server.URL, body)
	if err != nil {
		t.Fatal(err)
	}
	req, injected := Track(req)
	client := &http.Client{Transport: NewChaosTransport(server.Client().Transport, Config{DropRate: 1})}
	resp, err := client.Do(req)
	if resp != nil || !errors.Is(err, ErrChaosInjected) || !injected() || !body.closed.Load() || hits.Load() != 0 {
		t.Fatalf("response=%v error=%v injected=%v closed=%v hits=%v", resp, err, injected(), body.closed.Load(), hits.Load())
	}
}

func TestFuzzClonesHeadersAndPreservesBody(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		_, _, typeErr := mime.ParseMediaType(req.Header.Get("Content-Type"))
		body, readErr := io.ReadAll(req.Body)
		if req.Header.Get("X-Chaos-Fuzz") != "true" || typeErr == nil || readErr != nil || string(body) != "payload" {
			http.Error(w, "unexpected request", http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	req, err := http.NewRequest(http.MethodPost, server.URL, strings.NewReader("payload"))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req, injected := Track(req)
	client := &http.Client{Transport: NewChaosTransport(server.Client().Transport, Config{FuzzRate: 1})}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent || !injected() ||
		req.Header.Get("Content-Type") != "application/json" || req.Header.Get("X-Chaos-Fuzz") != "" {
		t.Fatalf("status=%d injected=%v original headers=%v", resp.StatusCode, injected(), req.Header)
	}
}

func TestJitterDelaysAndHonorsCancellation(t *testing.T) {
	if got := jitterDelay(10, 10, func() float64 { return -2 }); got != 0 {
		t.Fatalf("negative jitter returned %v", got)
	}
	if got := jitterDelay(10, 10, func() float64 { return 2 }); got != 30 {
		t.Fatalf("normal jitter returned %v", got)
	}
	var hits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	req, _ := http.NewRequest(http.MethodGet, server.URL, nil)
	req, injected := Track(req)
	delay := 20 * time.Millisecond
	client := &http.Client{Transport: NewChaosTransport(server.Client().Transport, Config{JitterMean: delay})}
	start := time.Now()
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if !injected() || time.Since(start) < delay {
		t.Fatalf("jitter not applied: injected=%v elapsed=%v", injected(), time.Since(start))
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	body := &closeSpy{Reader: strings.NewReader("body")}
	req, _ = http.NewRequestWithContext(ctx, http.MethodPost, server.URL, body)
	req, injected = Track(req)
	client.Transport = NewChaosTransport(server.Client().Transport, Config{JitterMean: 5 * time.Second})
	result := make(chan error, 1)
	go func() {
		resp, err := client.Do(req)
		if resp != nil {
			resp.Body.Close()
		}
		result <- err
	}()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	timeout := time.NewTimer(time.Second)
	defer timeout.Stop()
	for !injected() {
		select {
		case <-ticker.C:
		case <-timeout.C:
			t.Fatal("did not enter jitter")
		}
	}
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) || !body.closed.Load() || hits.Load() != 1 {
			t.Fatalf("error=%v closed=%v hits=%v", err, body.closed.Load(), hits.Load())
		}
	case <-time.After(time.Second):
		t.Fatal("jitter sleep ignored cancellation")
	}
}

func TestSeedRepeatabilityAndConcurrentUse(t *testing.T) {
	cfg := Config{DropRate: 0.3, FuzzRate: 0.4, JitterMean: 5, JitterStdDev: 5, RandomSeed: 37}
	first, second := NewChaosTransport(nil, cfg), NewChaosTransport(nil, cfg)
	var drops, fuzzes int
	for range 100 {
		drop, fuzz, delay := first.disturbances()
		expectedDrop, expectedFuzz, expectedDelay := second.disturbances()
		if drop != expectedDrop || fuzz != expectedFuzz || delay != expectedDelay {
			t.Fatal("same seed produced different sequences")
		}
		if drop {
			drops++
		}
		if fuzz {
			fuzzes++
		}
	}
	if drops == 0 || drops == 100 || fuzzes == 0 {
		t.Fatalf("unexpected seeded decisions: drops=%d fuzzes=%d", drops, fuzzes)
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	client := &http.Client{Transport: NewChaosTransport(server.Client().Transport, cfg)}
	var workers sync.WaitGroup
	for range 12 {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for range 10 {
				resp, err := client.Get(server.URL)
				if err != nil {
					if !errors.Is(err, ErrChaosInjected) {
						t.Errorf("unexpected transport error: %v", err)
					}
					continue
				}
				resp.Body.Close()
				if resp.StatusCode != http.StatusNoContent {
					t.Errorf("unexpected status: %d", resp.StatusCode)
				}
			}
		}()
	}
	workers.Wait()
}

type closeSpy struct {
	io.Reader
	closed atomic.Bool
}

func (spy *closeSpy) Close() error {
	spy.closed.Store(true)
	return nil
}
