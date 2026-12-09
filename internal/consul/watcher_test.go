package consul

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"nomad2mqtt/internal/config"
)

type recordingHandler struct {
	mu        sync.Mutex
	snapshots []struct {
		checks  []HealthCheck
		initial bool
	}
}

func (h *recordingHandler) HandleConsulSnapshot(checks []HealthCheck, initial bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.snapshots = append(h.snapshots, struct {
		checks  []HealthCheck
		initial bool
	}{checks: checks, initial: initial})
}

func (h *recordingHandler) len() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.snapshots)
}

func TestWatcherBlockingQueriesAndIndexReset(t *testing.T) {
	var calls atomic.Int32
	var seenIndices []string
	var mu sync.Mutex

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Consul-Token") != "consul-tok" {
			t.Errorf("missing X-Consul-Token header: %q", r.Header.Get("X-Consul-Token"))
		}
		mu.Lock()
		seenIndices = append(seenIndices, r.URL.Query().Get("index"))
		mu.Unlock()

		n := calls.Add(1)
		switch n {
		case 1:
			w.Header().Set("X-Consul-Index", "50")
			io.WriteString(w, `[{"Node":"orangepi4pro","CheckID":"service:app","ServiceID":"app","ServiceName":"app","Status":"passing"}]`)
		case 2:
			// Simulate error on 2nd poll to verify backoff & recovery.
			http.Error(w, "consul unavailable", http.StatusServiceUnavailable)
		case 3:
			// Simulate Raft index reset (< 50).
			w.Header().Set("X-Consul-Index", "10")
			io.WriteString(w, `[{"Node":"orangepi4pro","CheckID":"service:app","ServiceID":"app","ServiceName":"app","Status":"critical"}]`)
		default:
			<-r.Context().Done()
		}
	}))
	defer srv.Close()

	w := NewWatcher(config.ConsulConfig{
		Enabled:  true,
		Addr:     srv.URL,
		Token:    "consul-tok",
		WaitTime: time.Second,
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	w.BaseBackoff = 10 * time.Millisecond
	w.MaxBackoff = 20 * time.Millisecond

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	h := &recordingHandler{}
	done := make(chan struct{})
	go func() {
		w.Run(ctx, h)
		close(done)
	}()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if h.len() >= 2 && calls.Load() >= 4 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	cancel()
	<-done

	mu.Lock()
	defer mu.Unlock()
	if len(seenIndices) < 4 {
		t.Fatalf("expected >=4 queries, got %v", seenIndices)
	}
	if seenIndices[0] != "0" || seenIndices[1] != "50" || seenIndices[2] != "50" || seenIndices[3] != "0" {
		t.Fatalf("unexpected index progression (expected 0, 50, 50, 0): %v", seenIndices)
	}
	if !h.snapshots[0].initial || h.snapshots[1].initial {
		t.Fatalf("expected initial=true only on first snapshot: %+v", h.snapshots)
	}
}

