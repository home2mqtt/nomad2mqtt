package nomad

import (
	"context"
	"fmt"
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
	mu         sync.Mutex
	bootstraps []struct {
		snap    Snapshot
		initial bool
	}
	events []Event
}

func (h *recordingHandler) HandleNomadBootstrap(snap Snapshot, initial bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.bootstraps = append(h.bootstraps, struct {
		snap    Snapshot
		initial bool
	}{snap: snap, initial: initial})
}

func (h *recordingHandler) HandleNomadEvent(ev Event) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.events = append(h.events, ev)
}

func (h *recordingHandler) counts() (int, int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.bootstraps), len(h.events)
}

func TestBootstrapDecodesPeriodicBoolAndMinIndex(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Nomad-Token") != "secret-token" {
			t.Errorf("missing X-Nomad-Token header: %q", r.Header.Get("X-Nomad-Token"))
		}
		switch r.URL.Path {
		case "/v1/jobs":
			w.Header().Set("X-Nomad-Index", "120")
			io.WriteString(w, `[{"ID":"nightly","Name":"nightly","Namespace":"default","Type":"batch","Status":"running","Periodic":true,"JobSummary":{"Summary":{"main":{"Running":1}}}}]`)
		case "/v1/allocations":
			w.Header().Set("X-Nomad-Index", "115")
			io.WriteString(w, `[{"ID":"alloc-1","JobID":"nightly","TaskGroup":"main","DesiredStatus":"run","ClientStatus":"running"}]`)
		case "/v1/nodes":
			w.Header().Set("X-Nomad-Index", "130")
			io.WriteString(w, `[{"ID":"node-1","Name":"f2rpi40","Status":"ready","SchedulingEligibility":"eligible","Drain":false}]`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	c := NewClient(config.NomadConfig{
		Addr:        srv.URL,
		Token:       "secret-token",
		Namespace:   "*",
		Topics:      []string{"Job", "Allocation", "Deployment", "Node"},
		ReadTimeout: time.Second,
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))

	snap, err := c.Bootstrap(context.Background())
	if err != nil {
		t.Fatalf("Bootstrap failed: %v", err)
	}
	if snap.Index != 115 {
		t.Fatalf("expected min index 115, got %d", snap.Index)
	}
	if len(snap.Jobs) != 1 || !snap.Jobs[0].Periodic || snap.Jobs[0].DesiredCount != 1 {
		t.Fatalf("unexpected jobs decoded: %+v", snap.Jobs)
	}
	if len(snap.Allocations) != 1 || snap.Allocations[0].ID != "alloc-1" {
		t.Fatalf("unexpected allocations decoded: %+v", snap.Allocations)
	}
	if len(snap.Nodes) != 1 || snap.Nodes[0].Name != "f2rpi40" {
		t.Fatalf("unexpected nodes decoded: %+v", snap.Nodes)
	}
}

func TestStreamEventsHeartbeatsAndIndexReset(t *testing.T) {
	var streamCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/jobs":
			w.Header().Set("X-Nomad-Index", "100")
			io.WriteString(w, `[]`)
		case "/v1/allocations":
			w.Header().Set("X-Nomad-Index", "100")
			io.WriteString(w, `[]`)
		case "/v1/nodes":
			w.Header().Set("X-Nomad-Index", "100")
			io.WriteString(w, `[]`)
		case "/v1/event/stream":
			call := streamCalls.Add(1)
			w.Header().Set("Content-Type", "application/json")
			flusher, _ := w.(http.Flusher)
			if call == 1 {
				if idx := r.URL.Query().Get("index"); idx != "101" {
					t.Errorf("expected stream start index=101, got %q", idx)
				}
				// Heartbeat, then valid event at index 105, then index reset (<105).
				fmt.Fprintln(w, "{}")
				fmt.Fprintln(w, `{"Index":105,"Events":[{"Topic":"Node","Type":"NodeRegistration","Index":105,"Payload":{"Node":{"ID":"n1","Name":"f2rpi40","Status":"ready","SchedulingEligibility":"eligible"}}}]}`)
				if flusher != nil {
					flusher.Flush()
				}
				fmt.Fprintln(w, `{"Index":40,"Events":[{"Topic":"Node","Type":"NodeRegistration","Index":40,"Payload":{"Node":{"ID":"n1","Name":"f2rpi40","Status":"ready"}}}]}`)
				if flusher != nil {
					flusher.Flush()
				}
				return
			}
			// Second stream: just emit a heartbeat and block until client cancels.
			fmt.Fprintln(w, "{}")
			if flusher != nil {
				flusher.Flush()
			}
			<-r.Context().Done()
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	c := NewClient(config.NomadConfig{
		Addr:        srv.URL,
		Namespace:   "*",
		Topics:      []string{"Job", "Allocation", "Deployment", "Node"},
		ReadTimeout: 2 * time.Second,
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	c.BaseBackoff = 10 * time.Millisecond
	c.MaxBackoff = 50 * time.Millisecond

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	h := &recordingHandler{}
	done := make(chan struct{})
	go func() {
		c.Run(ctx, h)
		close(done)
	}()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		bs, evs := h.counts()
		if bs >= 2 && evs >= 1 && c.Connected() {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	cancel()
	<-done

	bs, evs := h.counts()
	if bs < 2 {
		t.Fatalf("expected re-bootstrap after index reset, got %d bootstraps", bs)
	}
	if evs != 1 {
		t.Fatalf("expected 1 event before reset, got %d", evs)
	}
}

func TestStreamReadTimeoutReconnect(t *testing.T) {
	var streamCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/jobs", "/v1/allocations", "/v1/nodes":
			w.Header().Set("X-Nomad-Index", "10")
			io.WriteString(w, `[]`)
		case "/v1/event/stream":
			call := streamCalls.Add(1)
			flusher, _ := w.(http.Flusher)
			w.WriteHeader(http.StatusOK)
			if flusher != nil {
				flusher.Flush()
			}
			if call == 1 {
				// Hang without sending anything so ReadTimeout fires.
				<-r.Context().Done()
				return
			}
			fmt.Fprintln(w, "{}")
			if flusher != nil {
				flusher.Flush()
			}
			<-r.Context().Done()
		}
	}))
	defer srv.Close()

	c := NewClient(config.NomadConfig{
		Addr:        srv.URL,
		Namespace:   "*",
		Topics:      []string{"Node"},
		ReadTimeout: 80 * time.Millisecond,
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	c.BaseBackoff = 10 * time.Millisecond
	c.MaxBackoff = 20 * time.Millisecond

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	h := &recordingHandler{}
	done := make(chan struct{})
	go func() {
		c.Run(ctx, h)
		close(done)
	}()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if streamCalls.Load() >= 2 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	cancel()
	<-done

	if streamCalls.Load() < 2 {
		t.Fatalf("expected reconnect after read timeout, streamCalls=%d", streamCalls.Load())
	}
}

