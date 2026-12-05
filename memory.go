package queue

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// ErrClosed is returned after Close.
var ErrClosed = errors.New("queue: closed")

// MemoryOptions: Buffer per group (default 10000); Dedup window for Message.ID
// (default 2m, like JetStream; negative disables).
type MemoryOptions struct {
	Buffer int
	Dedup  time.Duration
}

// Memory is an in-process Broker for tests and single-process services.
// Not durable: messages are lost on restart. A publish reaches every group bound
// (Bind or Consume) to a matching pattern at that moment; with no group it is dropped.
// Publish blocks while a group's buffer is full (backpressure) until ctx is done.
type Memory struct {
	o      MemoryOptions
	mu     sync.RWMutex
	groups map[string]*memGroup
	closed atomic.Bool
	stop   chan struct{}

	dmu   sync.Mutex
	seen  map[string]time.Time
	swept time.Time

	dropped atomic.Uint64
	now     func() time.Time
}

type memGroup struct {
	pattern string
	ch      chan Message
}

func NewMemory(o MemoryOptions) *Memory {
	if o.Buffer <= 0 {
		o.Buffer = 10000
	}
	if o.Dedup == 0 {
		o.Dedup = 2 * time.Minute
	}
	return &Memory{o: o, groups: map[string]*memGroup{}, seen: map[string]time.Time{},
		stop: make(chan struct{}), now: time.Now}
}

// Bind creates the group so that messages published before Consume are kept.
func (q *Memory) Bind(pattern, group string) error {
	_, err := q.bind(pattern, group)
	return err
}

func (q *Memory) bind(pattern, group string) (*memGroup, error) {
	if !ValidPattern(pattern) || !validName(group) {
		return nil, fmt.Errorf("queue: bind %q/%q: invalid pattern or group", pattern, group)
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if g, ok := q.groups[group]; ok {
		if g.pattern != pattern {
			return nil, fmt.Errorf("queue: group %q is bound to %q, not %q", group, g.pattern, pattern)
		}
		return g, nil
	}
	g := &memGroup{pattern: pattern, ch: make(chan Message, q.o.Buffer)}
	q.groups[group] = g
	return g, nil
}

func (q *Memory) Publish(ctx context.Context, m Message) error {
	if q.closed.Load() {
		return ErrClosed
	}
	if !ValidSubject(m.Subject) {
		return fmt.Errorf("queue: subject %q: expected dot-separated tokens without wildcards", m.Subject)
	}
	if q.duplicate(m.ID) {
		return nil
	}
	m.Attempt, m.Time = 1, q.now()
	q.mu.RLock()
	defer q.mu.RUnlock()
	for _, g := range q.groups {
		if !Match(g.pattern, m.Subject) {
			continue
		}
		select {
		case g.ch <- m:
		case <-ctx.Done():
			return ctx.Err()
		case <-q.stop:
			return ErrClosed
		}
	}
	return nil
}

func (q *Memory) duplicate(id string) bool {
	if id == "" || q.o.Dedup < 0 {
		return false
	}
	now := q.now()
	q.dmu.Lock()
	defer q.dmu.Unlock()
	if now.Sub(q.swept) > q.o.Dedup {
		for k, t := range q.seen {
			if now.Sub(t) >= q.o.Dedup {
				delete(q.seen, k)
			}
		}
		q.swept = now
	}
	if t, ok := q.seen[id]; ok && now.Sub(t) < q.o.Dedup {
		return true
	}
	q.seen[id] = now
	return false
}

// Consume implements Consumer.
func (q *Memory) Consume(ctx context.Context, sub Subscription, h Handler) error {
	sub, err := sub.Normalize()
	if err != nil {
		return err
	}
	g, err := q.bind(sub.Subject, sub.Group)
	if err != nil {
		return err
	}
	var wg sync.WaitGroup
	for i := 0; i < sub.Concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-ctx.Done():
					return
				case <-q.stop:
					return
				case m := <-g.ch:
					q.settle(sub, g, m, Process(ctx, sub, h, m))
				}
			}
		}()
	}
	wg.Wait()
	if q.closed.Load() {
		return ErrClosed
	}
	return nil
}

func (q *Memory) settle(sub Subscription, g *memGroup, m Message, out Outcome) {
	switch out.Action {
	case Retry:
		m.Attempt++
		if out.Delay <= 0 {
			q.requeue(g, m)
			return
		}
		time.AfterFunc(out.Delay, func() { q.requeue(g, m) })
	case Dead:
		if sub.DeadLetter != "-" {
			_ = q.Publish(context.Background(), DeadLetterMessage(sub, m, out.Err))
		}
	}
}

func (q *Memory) requeue(g *memGroup, m Message) {
	select {
	case g.ch <- m:
	case <-q.stop:
		q.dropped.Add(1)
	default:
		q.dropped.Add(1)
	}
}

// Dropped counts redeliveries lost because a buffer was full or the broker closed.
func (q *Memory) Dropped() uint64 { return q.dropped.Load() }

// Len returns the number of messages waiting in group (not counting delayed retries).
func (q *Memory) Len(group string) int {
	q.mu.RLock()
	defer q.mu.RUnlock()
	if g, ok := q.groups[group]; ok {
		return len(g.ch)
	}
	return 0
}

// Close stops consumers; waiting and delayed messages are dropped.
func (q *Memory) Close() error {
	if q.closed.Swap(true) {
		return nil
	}
	close(q.stop)
	return nil
}
