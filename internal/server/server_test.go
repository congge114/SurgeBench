package server

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/yourname/pulsechaos/internal/metrics"
)

func TestLiveSSEDelivery(t *testing.T) {
	broker := NewSSEBroker()
	server := httptest.NewServer(broker)
	t.Cleanup(server.Close)
	response := openStream(t, server.URL, "")
	for name, want := range map[string]string{
		"Content-Type":      "text/event-stream",
		"Cache-Control":     "no-cache",
		"Connection":        "keep-alive",
		"X-Accel-Buffering": "no",
	} {
		if got := response.Header.Get(name); got != want {
			t.Errorf("%s = %q, want %q", name, got, want)
		}
	}
	reader := bufio.NewReader(response.Body)

	broker.Publish(metrics.WindowSnapshot{
		EventID: 1, ActiveVUs: 45, WindowQPS: 124.5, SuccessRate: 0.985,
		ErrorBreakdown: map[metrics.ErrorCategory]uint64{metrics.ErrTimeout: 2},
	})
	got := readEvent(t, reader, 1)
	if got.ActiveVUs != 45 || got.WindowQPS != 124.5 || got.SuccessRate != 0.985 ||
		got.ErrorBreakdown[metrics.ErrTimeout] != 2 {
		t.Fatalf("unexpected metrics: %+v", got)
	}
	response.Body.Close()
	deadline := time.Now().Add(time.Second)
	for {
		broker.mu.Lock()
		clients := len(broker.clients)
		broker.mu.Unlock()
		if clients == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("disconnected client remained subscribed")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestLastEventIDReplay(t *testing.T) {
	broker := NewSSEBroker()
	server := httptest.NewServer(broker)
	t.Cleanup(server.Close)
	first := openStream(t, server.URL, "")
	broker.Publish(metrics.WindowSnapshot{EventID: 1})
	broker.Publish(metrics.WindowSnapshot{EventID: 2})
	firstReader := bufio.NewReader(first.Body)
	readEvent(t, firstReader, 1)
	last := readEvent(t, firstReader, 2)
	first.Body.Close()

	for id := uint64(3); id <= 125; id++ {
		broker.Publish(metrics.WindowSnapshot{EventID: id})
	}
	reconnected := openStream(t, server.URL, strconv.FormatUint(last.EventID, 10))
	reader := bufio.NewReader(reconnected.Body)
	// IDs 3–5 were evicted while the client was disconnected.
	for id := uint64(6); id <= 125; id++ {
		readEvent(t, reader, id)
	}
	broker.Publish(metrics.WindowSnapshot{EventID: 126, Finished: true})
	if got := readEvent(t, reader, 126); !got.Finished {
		t.Fatal("live frame after replay lacked the final marker")
	}
}

func TestSlowClientDoesNotBlockPublish(t *testing.T) {
	broker := NewSSEBroker()
	unread := make(chan []byte, 1)
	broker.subscribe(unread, 0, false)
	// Start with a full queue so each publish takes the non-blocking path.
	snapshot := metrics.WindowSnapshot{
		ActiveVUs: 20, WindowQPS: 120.5, StatusCodes: map[int]uint64{200: 100, 503: 3},
		ErrorBreakdown: map[metrics.ErrorCategory]uint64{metrics.ErrTimeout: 1},
	}
	broker.Publish(snapshot)
	done := make(chan time.Duration, 1)
	go func() {
		start := time.Now()
		for id := uint64(1); id <= 100; id++ {
			snapshot.EventID = id
			broker.Publish(snapshot)
		}
		done <- time.Since(start)
	}()
	select {
	case elapsed := <-done:
		if elapsed >= 10*time.Millisecond {
			t.Fatalf("publish took %v, want less than 10 ms", elapsed)
		}
	case <-time.After(100 * time.Millisecond):
		t.Fatal("publish blocked with a full client queue")
	}
	if got := len(unread); got != 1 {
		t.Fatalf("queue length = %d, want 1", got)
	}
}

func TestEmbeddedAssetsAndHealth(t *testing.T) {
	telemetry, err := NewTelemetryServer("")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		path, contentType, contains string
	}{
		{"/", "text/html", "<canvas"},
		{"/style.css", "text/css", ".panel-grid"},
		{"/app.js", "javascript", "new EventSource(\"/events\")"},
		{"/api/health", "application/json", "{\"status\":\"ok\"}"},
	} {
		t.Run(tc.path, func(t *testing.T) {
			w := httptest.NewRecorder()
			telemetry.ServeHTTP(w, httptest.NewRequest(http.MethodGet, tc.path, nil))
			if w.Code != http.StatusOK || !strings.Contains(w.Header().Get("Content-Type"), tc.contentType) ||
				!strings.Contains(w.Body.String(), tc.contains) {
				t.Fatalf("GET %s: status=%d headers=%v expected body to contain %q", tc.path, w.Code, w.Header(), tc.contains)
			}
		})
	}
}

func TestStartCancellationDrainsSSE(t *testing.T) {
	telemetry, err := NewTelemetryServer("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := make(chan string, 1)
	telemetry.http.BaseContext = func(l net.Listener) context.Context {
		address <- l.Addr().String()
		return context.Background()
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- telemetry.Start(ctx) }()

	var url string
	select {
	case addr := <-address:
		url = "http://" + addr + "/events"
	case err := <-result:
		t.Fatalf("server stopped before listening: %v", err)
	case <-time.After(3 * time.Second):
		t.Fatal("server did not start")
	}
	response := openStream(t, url, "")
	cancel()
	if _, err := bufio.NewReader(response.Body).ReadByte(); !errors.Is(err, io.EOF) {
		t.Fatalf("stream read returned %v, want EOF", err)
	}
	select {
	case err := <-result:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("SSE prevented graceful shutdown")
	}
}

func openStream(t *testing.T, url, lastEventID string) *http.Response {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	if lastEventID != "" {
		req.Header.Set("Last-Event-ID", lastEventID)
	}
	response, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { response.Body.Close() })
	if response.StatusCode != http.StatusOK {
		t.Fatalf("SSE response status = %d", response.StatusCode)
	}
	return response
}

func readEvent(t *testing.T, reader *bufio.Reader, id uint64) metrics.WindowSnapshot {
	t.Helper()
	readLine := func() string {
		line, err := reader.ReadString('\n')
		if err != nil {
			t.Fatalf("read event %d: %v", id, err)
		}
		return line
	}
	if got, want := readLine(), fmt.Sprintf("id: %d\n", id); got != want {
		t.Fatalf("SSE ID line = %q, want %q", got, want)
	}
	if got := readLine(); got != "event: metrics\n" {
		t.Fatalf("SSE event line = %q", got)
	}
	line := readLine()
	data, ok := strings.CutPrefix(line, "data: ")
	if !ok {
		t.Fatalf("SSE data line = %q", line)
	}
	var snapshot metrics.WindowSnapshot
	if err := json.Unmarshal([]byte(data), &snapshot); err != nil || snapshot.EventID != id {
		t.Fatalf("SSE payload for event %d = %s, error=%v", id, data, err)
	}
	if line = readLine(); line != "\n" {
		t.Fatalf("expected a blank frame terminator, got %q", line)
	}
	return snapshot
}
