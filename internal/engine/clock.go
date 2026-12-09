package engine

import (
	"sync"
	"time"
)

// Timer represents a cancellable one-shot timer.
type Timer interface {
	Stop() bool
}

// Clock abstracts time and timers for deterministic engine unit tests.
type Clock interface {
	Now() time.Time
	AfterFunc(d time.Duration, f func()) Timer
}

// RealClock delegates to the standard library time package.
type RealClock struct{}

func (RealClock) Now() time.Time {
	return time.Now().UTC()
}

func (RealClock) AfterFunc(d time.Duration, f func()) Timer {
	return time.AfterFunc(d, f)
}

type fakeTimer struct {
	clock    *FakeClock
	deadline time.Time
	seq      uint64
	fn       func()
	active   bool
}

func (t *fakeTimer) Stop() bool {
	t.clock.mu.Lock()
	defer t.clock.mu.Unlock()
	if !t.active {
		return false
	}
	t.active = false
	return true
}

// FakeClock is a deterministic Clock for testing debounce and cooldown behavior.
type FakeClock struct {
	mu     sync.Mutex
	now    time.Time
	seq    uint64
	timers []*fakeTimer
}

// NewFakeClock creates a FakeClock initialized at the given timestamp.
func NewFakeClock(start time.Time) *FakeClock {
	return &FakeClock{now: start.UTC()}
}

func (c *FakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *FakeClock) AfterFunc(d time.Duration, f func()) Timer {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seq++
	t := &fakeTimer{
		clock:    c,
		deadline: c.now.Add(d),
		seq:      c.seq,
		fn:       f,
		active:   true,
	}
	c.timers = append(c.timers, t)
	return t
}

// Advance moves the clock forward by d and fires all due timers in chronological order.
func (c *FakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	target := c.now.Add(d)
	for {
		var nextIdx = -1
		var nextTimer *fakeTimer
		for i, t := range c.timers {
			if !t.active {
				continue
			}
			if t.deadline.After(target) {
				continue
			}
			if nextTimer == nil ||
				t.deadline.Before(nextTimer.deadline) ||
				(t.deadline.Equal(nextTimer.deadline) && t.seq < nextTimer.seq) {
				nextTimer = t
				nextIdx = i
			}
		}
		if nextTimer == nil {
			break
		}
		nextTimer.active = false
		c.timers = append(c.timers[:nextIdx], c.timers[nextIdx+1:]...)
		if nextTimer.deadline.After(c.now) {
			c.now = nextTimer.deadline
		}
		fn := nextTimer.fn
		c.mu.Unlock()
		fn()
		c.mu.Lock()
	}
	if target.After(c.now) {
		c.now = target
	}
	c.mu.Unlock()
}

