package nomad

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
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

var errIndexReset = errors.New("nomad event index reset or lagged behind buffer")

// Handler receives Nomad bootstrap snapshots and streaming events.
type Handler interface {
	HandleNomadBootstrap(snap Snapshot, initial bool)
	HandleNomadEvent(ev Event)
}

// Client streams cluster state and events from the Nomad HTTP API.
type Client struct {
	cfg          config.NomadConfig
	logger       *slog.Logger
	apiClient    *http.Client
	streamClient *http.Client

	BaseBackoff time.Duration
	MaxBackoff  time.Duration

	connected atomic.Bool
	lastIndex atomic.Uint64
}

// NewClient constructs a Nomad API and event stream client.
func NewClient(cfg config.NomadConfig, logger *slog.Logger) *Client {
	if logger == nil {
		logger = slog.Default()
	}
	return &Client{
		cfg:          cfg,
		logger:       logger,
		apiClient:    &http.Client{Timeout: 30 * time.Second},
		streamClient: &http.Client{Timeout: 0},
		BaseBackoff:  1 * time.Second,
		MaxBackoff:   30 * time.Second,
	}
}

// Connected reports whether the event stream is currently active.
func (c *Client) Connected() bool {
	return c.connected.Load()
}

// LastIndex returns the highest Nomad Raft index processed so far.
func (c *Client) LastIndex() uint64 {
	return c.lastIndex.Load()
}

// Bootstrap fetches the current snapshot of jobs, allocations, and nodes.
func (c *Client) Bootstrap(ctx context.Context) (Snapshot, error) {
	var snap Snapshot
	var indices []uint64

	var jobStubs []JobListStub
	idx, err := c.getJSON(ctx, "/v1/jobs", true, &jobStubs)
	if err != nil {
		return snap, fmt.Errorf("bootstrap jobs: %w", err)
	}
	if idx > 0 {
		indices = append(indices, idx)
	}
	snap.Jobs = make([]JobInfo, 0, len(jobStubs))
	for _, stub := range jobStubs {
		snap.Jobs = append(snap.Jobs, stub.ToJobInfo())
	}

	idx, err = c.getJSON(ctx, "/v1/allocations", true, &snap.Allocations)
	if err != nil {
		return snap, fmt.Errorf("bootstrap allocations: %w", err)
	}
	if idx > 0 {
		indices = append(indices, idx)
	}

	idx, err = c.getJSON(ctx, "/v1/nodes", false, &snap.Nodes)
	if err != nil {
		return snap, fmt.Errorf("bootstrap nodes: %w", err)
	}
	if idx > 0 {
		indices = append(indices, idx)
	}

	// Use the minimum non-zero index across the three snapshot calls so no
	// transitions occurring between requests are skipped.
	for _, i := range indices {
		if snap.Index == 0 || i < snap.Index {
			snap.Index = i
		}
	}
	return snap, nil
}

// Run loops forever until ctx is cancelled, maintaining bootstrap and event stream sync.
func (c *Client) Run(ctx context.Context, handler Handler) {
	backoff := c.BaseBackoff
	bootstrappedOnce := false

	for {
		if ctx.Err() != nil {
			c.connected.Store(false)
			return
		}

		snap, err := c.Bootstrap(ctx)
		if err != nil {
			c.connected.Store(false)
			if ctx.Err() != nil {
				return
			}
			c.logger.Warn("nomad bootstrap failed", "err", err, "retry_in", backoff)
			if !sleepCtx(ctx, backoff) {
				return
			}
			backoff = nextBackoff(backoff, c.MaxBackoff)
			continue
		}

		c.lastIndex.Store(snap.Index)
		handler.HandleNomadBootstrap(snap, !bootstrappedOnce)
		bootstrappedOnce = true

		c.logger.Info("nomad bootstrap completed",
			"index", snap.Index,
			"jobs", len(snap.Jobs),
			"allocations", len(snap.Allocations),
			"nodes", len(snap.Nodes),
		)

		err = c.stream(ctx, handler, &backoff)
		c.connected.Store(false)
		if ctx.Err() != nil {
			return
		}

		if errors.Is(err, errIndexReset) {
			c.logger.Warn("nomad event stream index reset, re-bootstrapping", "err", err)
			backoff = c.BaseBackoff
			continue
		}

		c.logger.Warn("nomad event stream disconnected", "err", err, "retry_in", backoff)
		if !sleepCtx(ctx, backoff) {
			return
		}
		backoff = nextBackoff(backoff, c.MaxBackoff)
	}
}

func (c *Client) stream(ctx context.Context, handler Handler, backoff *time.Duration) error {
	streamCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	reqURL, err := c.buildStreamURL(c.lastIndex.Load())
	if err != nil {
		return err
	}

	req, err := http.NewRequestWithContext(streamCtx, http.MethodGet, reqURL, nil)
	if err != nil {
		return err
	}
	c.setAuthHeader(req)

	resp, err := c.streamClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		// Nomad returns 400 or 500 when the requested index is older than event_buffer_size.
		if resp.StatusCode == http.StatusBadRequest {
			return fmt.Errorf("%w: status %d: %s", errIndexReset, resp.StatusCode, strings.TrimSpace(string(body)))
		}
		return fmt.Errorf("stream unexpected status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	c.connected.Store(true)
	*backoff = c.BaseBackoff
	c.logger.Info("nomad event stream connected", "start_index", c.lastIndex.Load())

	type lineResult struct {
		line []byte
		err  error
	}
	lines := make(chan lineResult, 1)

	go func() {
		defer close(lines)
		reader := bufio.NewReaderSize(resp.Body, 64*1024)
		for {
			line, err := reader.ReadBytes('\n')
			if len(line) > 0 {
				select {
				case lines <- lineResult{line: line, err: err}:
				case <-streamCtx.Done():
					return
				}
				if err != nil {
					return
				}
				continue
			}
			if err != nil {
				select {
				case lines <- lineResult{err: err}:
				case <-streamCtx.Done():
				}
				return
			}
		}
	}()

	timer := time.NewTimer(c.cfg.ReadTimeout)
	defer timer.Stop()

	for {
		select {
		case <-ctx.Done():
			cancel()
			return ctx.Err()
		case <-timer.C:
			cancel()
			resp.Body.Close()
			return fmt.Errorf("nomad stream read timeout after %s", c.cfg.ReadTimeout)
		case res, ok := <-lines:
			if !ok {
				return io.EOF
			}
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(c.cfg.ReadTimeout)

			trimmed := strings.TrimSpace(string(res.line))
			if trimmed != "" && trimmed != "{}" {
				var frame EventFrame
				if err := json.Unmarshal([]byte(trimmed), &frame); err != nil {
					return fmt.Errorf("decode event frame: %w", err)
				}
				if frame.Index > 0 {
					prev := c.lastIndex.Load()
					if prev > 0 && frame.Index < prev {
						return fmt.Errorf("%w: frame index %d < last index %d", errIndexReset, frame.Index, prev)
					}
					if frame.Index > prev {
						c.lastIndex.Store(frame.Index)
					}
				}
				for _, ev := range frame.Events {
					handler.HandleNomadEvent(ev)
				}
			}

			if res.err != nil {
				return res.err
			}
		}
	}
}

func (c *Client) getJSON(ctx context.Context, path string, withNamespace bool, dst any) (uint64, error) {
	base := strings.TrimRight(c.cfg.Addr, "/") + path
	u, err := url.Parse(base)
	if err != nil {
		return 0, err
	}
	if withNamespace && c.cfg.Namespace != "" {
		q := u.Query()
		q.Set("namespace", c.cfg.Namespace)
		u.RawQuery = q.Encode()
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return 0, err
	}
	c.setAuthHeader(req)

	resp, err := c.apiClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return 0, fmt.Errorf("GET %s returned %d: %s", path, resp.StatusCode, strings.TrimSpace(string(body)))
	}

	if err := json.NewDecoder(resp.Body).Decode(dst); err != nil {
		return 0, fmt.Errorf("decode %s: %w", path, err)
	}

	var idx uint64
	if raw := resp.Header.Get("X-Nomad-Index"); raw != "" {
		if parsed, err := strconv.ParseUint(raw, 10, 64); err == nil {
			idx = parsed
		}
	}
	return idx, nil
}

func (c *Client) buildStreamURL(lastIndex uint64) (string, error) {
	base := strings.TrimRight(c.cfg.Addr, "/") + "/v1/event/stream"
	u, err := url.Parse(base)
	if err != nil {
		return "", err
	}
	q := u.Query()
	for _, topic := range c.cfg.Topics {
		q.Add("topic", topic)
	}
	if c.cfg.Namespace != "" {
		q.Set("namespace", c.cfg.Namespace)
	}
	if lastIndex > 0 {
		q.Set("index", strconv.FormatUint(lastIndex+1, 10))
	}
	u.RawQuery = q.Encode()
	return u.String(), nil
}

func (c *Client) setAuthHeader(req *http.Request) {
	if c.cfg.Token != "" {
		req.Header.Set("X-Nomad-Token", c.cfg.Token)
	}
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

