package server

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"net"
	"net/http"
	"time"

	"github.com/yourname/pulsechaos/web"
)

const shutdownTimeout = 5 * time.Second

// TelemetryServer serves the dashboard and its metrics stream.
type TelemetryServer struct {
	Broker *SSEBroker
	http   *http.Server
}

func NewTelemetryServer(addr string) (*TelemetryServer, error) {
	dist, err := fs.Sub(web.DistFS, "dist")
	if err != nil {
		return nil, err
	}

	broker := NewSSEBroker()
	mux := http.NewServeMux()
	mux.Handle("GET /", http.FileServer(http.FS(dist)))
	mux.Handle("GET /events", broker)
	mux.HandleFunc("GET /api/health", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"status":"ok"}`)
	})
	return &TelemetryServer{
		Broker: broker,
		http: &http.Server{
			Addr:              addr,
			Handler:           mux,
			ReadHeaderTimeout: 5 * time.Second,
		},
	}, nil
}

func (s *TelemetryServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.http.Handler.ServeHTTP(w, r)
}

// Start listens until the server is shut down or ctx is canceled.
func (s *TelemetryServer) Start(ctx context.Context) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	addr := s.http.Addr
	if addr == "" {
		addr = ":http"
	}
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	return s.Serve(ctx, listener)
}

// Serve takes ownership of an already-bound listener.
func (s *TelemetryServer) Serve(ctx context.Context, listener net.Listener) error {
	if err := ctx.Err(); err != nil {
		_ = listener.Close()
		return err
	}
	result := make(chan error, 1)
	go func() {
		err := s.http.Serve(listener)
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
		result <- err
	}()

	select {
	case err := <-result:
		return err
	case <-ctx.Done():
		shutdownErr := s.Shutdown(context.Background())
		return errors.Join(shutdownErr, <-result)
	}
}

// Shutdown ends the SSE streams before draining the remaining HTTP requests.
func (s *TelemetryServer) Shutdown(ctx context.Context) error {
	s.Broker.close()
	ctx, cancel := context.WithTimeout(ctx, shutdownTimeout)
	defer cancel()
	if err := s.http.Shutdown(ctx); err != nil {
		_ = s.http.Close()
		return err
	}
	return nil
}
