package server

import (
	"cmp"
	"encoding/json"
	"net/http"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/yourname/pulsechaos/internal/metrics"
)

const (
	historyCapacity = 120
	clientCapacity  = 32
	pingInterval    = 15 * time.Second
	writeTimeout    = 5 * time.Second
)

type sseEvent struct {
	id    uint64
	frame []byte
}

// SSEBroker retains recent metrics and fans them out to connected clients.
type SSEBroker struct {
	mu        sync.Mutex
	clients   map[chan []byte]struct{}
	history   [historyCapacity]sseEvent
	next      int
	size      int
	done      chan struct{}
	closeOnce sync.Once
}

func NewSSEBroker() *SSEBroker {
	return &SSEBroker{
		clients: make(map[chan []byte]struct{}),
		done:    make(chan struct{}),
	}
}

// Publish encodes a snapshot once. Clients with full queues miss the frame.
func (b *SSEBroker) Publish(snap metrics.WindowSnapshot) {
	data, err := json.Marshal(snap)
	if err != nil {
		return
	}
	frame := make([]byte, 0, len(data)+48)
	frame = append(frame, "id: "...)
	frame = strconv.AppendUint(frame, snap.EventID, 10)
	frame = append(frame, "\nevent: metrics\ndata: "...)
	frame = append(frame, data...)
	frame = append(frame, '\n', '\n')

	b.mu.Lock()
	defer b.mu.Unlock()
	select {
	case <-b.done:
		return
	default:
	}
	b.history[b.next] = sseEvent{id: snap.EventID, frame: frame}
	b.next = (b.next + 1) % len(b.history)
	b.size = min(b.size+1, len(b.history))
	for ch := range b.clients {
		select {
		case ch <- frame:
		default:
		}
	}
}

// subscribe captures replay and registers for live events under the same lock.
func (b *SSEBroker) subscribe(ch chan []byte, lastID uint64, hasLastID bool) []sseEvent {
	b.mu.Lock()
	defer b.mu.Unlock()
	replay := make([]sseEvent, 0, b.size)
	start := (b.next + len(b.history) - b.size) % len(b.history)
	for i := 0; i < b.size; i++ {
		event := b.history[(start+i)%len(b.history)]
		if !hasLastID || event.id > lastID {
			replay = append(replay, event)
		}
	}
	b.clients[ch] = struct{}{}
	return replay
}

func (b *SSEBroker) close() {
	b.closeOnce.Do(func() {
		b.mu.Lock()
		close(b.done)
		b.mu.Unlock()
	})
}

func (b *SSEBroker) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if _, ok := w.(http.Flusher); !ok {
		http.Error(w, "SSE requires response flushing", http.StatusInternalServerError)
		return
	}
	select {
	case <-b.done:
		http.Error(w, "telemetry is shutting down", http.StatusServiceUnavailable)
		return
	default:
	}

	ch := make(chan []byte, clientCapacity)
	lastID, err := strconv.ParseUint(r.Header.Get("Last-Event-ID"), 10, 64)
	replay := b.subscribe(ch, lastID, err == nil)
	defer func() {
		b.mu.Lock()
		delete(b.clients, ch)
		b.mu.Unlock()
	}()
	slices.SortStableFunc(replay, func(a, b sseEvent) int { return cmp.Compare(a.id, b.id) })

	headers := w.Header()
	headers.Set("Content-Type", "text/event-stream")
	headers.Set("Cache-Control", "no-cache")
	headers.Set("Connection", "keep-alive")
	headers.Set("X-Accel-Buffering", "no")
	controller := http.NewResponseController(w)
	write := func(frame []byte) bool {
		// Bound socket stalls independently of the broker's in-memory queue.
		_ = controller.SetWriteDeadline(time.Now().Add(writeTimeout))
		defer controller.SetWriteDeadline(time.Time{})
		if len(frame) > 0 {
			if _, err := w.Write(frame); err != nil {
				return false
			}
		}
		return controller.Flush() == nil
	}
	if !write(nil) {
		return
	}
	for _, event := range replay {
		if r.Context().Err() != nil || !write(event.frame) {
			return
		}
	}

	ping := time.NewTimer(pingInterval)
	defer ping.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case <-b.done:
			// No new frames can be published after close. Flush the queue so
			// a recently published final snapshot can reach connected clients.
			for range len(ch) {
				if r.Context().Err() != nil || !write(<-ch) {
					return
				}
			}
			return
		case frame := <-ch:
			if !write(frame) {
				return
			}
			if !ping.Stop() {
				<-ping.C
			}
			ping.Reset(pingInterval)
		case <-ping.C:
			if !write([]byte(": ping\n\n")) {
				return
			}
			ping.Reset(pingInterval)
		}
	}
}
