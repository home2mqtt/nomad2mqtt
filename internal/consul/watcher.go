package consul

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"nomad2mqtt/internal/config"
)

// Handler receives full Consul health check snapshots from blocking queries.
type Handler interface {
	HandleConsulSnapshot(checks []HealthCheck, initial bool)
}

// Watcher runs a Consul blocking query loop on /v1/health/state/any.
type Watcher struct {
	cfg        config.ConsulConfig
	logger     *slog.Logger
	httpClient *http.Client

	BaseBackoff time.Duration
	MaxBackoff  time.Duration

	connected atomic.Bool
	lastIndex atomic.Uint64
}

// NewWatcher constructs a Consul health check watcher.
func NewWatcher(cfg config.ConsulConfig, logger *slog.Logger) *Watcher {
	if logger == nil {
		logger = slog.Default()
	}
	wait := cfg.WaitTime
	if wait <= 0 {
		wait = 5 * time.Minute
	}
	return &Watcher{
		cfg:         cfg,
		logger:      logger,
		httpClient:  &http.Client{Timeout: wait + 30*time.Second},
		BaseBackoff: 1 * time.Second,
		MaxBackoff:  30 * time.Second,
	}
}

// Connected reports whether the last Consul query succeeded and the loop is healthy.
func (w *Watcher) Connected() bool {
	return w.connected.Load()
}

// LastIndex returns the current Consul Raft index.
func (w *Watcher) LastIndex() uint64 {
	return w.lastIndex.Load()
}

// Run blocks on Consul's /v1/health/state/any until ctx is cancelled.
func (w *Watcher) Run(ctx context.Context, handler Handler) {
	backoff := w.BaseBackoff
	syncedOnce := false

	for {
		if ctx.Err() != nil {
			w.connected.Store(false)
			return
		}

		checks, respIndex, err := w.query(ctx, w.lastIndex.Load())
		if err != nil {
			w.connected.Store(false)
			if ctx.Err() != nil {
				return
			}
			w.logger.Warn("consul blocking query failed", "err", err, "retry_in", backoff)
			if !sleepCtx(ctx, backoff) {
				return
			}
			backoff = nextBackoff(backoff, w.MaxBackoff)
			continue
		}

		prev := w.lastIndex.Load()
		if respIndex == 0 || respIndex < prev {
			// Consul Raft/cluster reset: reset index to 0 per spec.
			w.lastIndex.Store(0)
		} else {
			w.lastIndex.Store(respIndex)
		}

		w.connected.Store(true)
		backoff = w.BaseBackoff
		handler.HandleConsulSnapshot(checks, !syncedOnce)
		syncedOnce = true
	}
}

func (w *Watcher) query(ctx context.Context, index uint64) ([]HealthCheck, uint64, error) {
	base := strings.TrimRight(w.cfg.Addr, "/") + "/v1/health/state/any"
	u, err := url.Parse(base)
	if err != nil {
		return nil, 0, err
	}
	q := u.Query()
	q.Set("index", strconv.FormatUint(index, 10))
	if w.cfg.WaitTime > 0 {
		q.Set("wait", w.cfg.WaitTime.String())
	}
	u.RawQuery = q.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, 0, err
	}
	if w.cfg.Token != "" {
		req.Header.Set("X-Consul-Token", w.cfg.Token)
	}

	resp, err := w.httpClient.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return nil, 0, fmt.Errorf("GET /v1/health/state/any returned %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	var checks []HealthCheck
	if err := json.NewDecoder(resp.Body).Decode(&checks); err != nil {
		return nil, 0, fmt.Errorf("decode consul checks: %w", err)
	}

	var respIndex uint64
	if raw := resp.Header.Get("X-Consul-Index"); raw != "" {
		if parsed, err := strconv.ParseUint(raw, 10, 64); err == nil {
			respIndex = parsed
		}
	}
	return checks, respIndex, nil
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

func nextBackoff(current, max time.Duration) time.Duration {
	if current <= 0 {
		current = time.Second
	}
	next := current * 2
	if max > 0 && next > max {
		return max
	}
	return next
}

