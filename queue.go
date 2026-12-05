// Package queue: broker-independent messaging for commands, events and webhooks.
// Contract: at-least-once delivery; a Handler returning nil acknowledges the message,
// an error schedules a redelivery with backoff, Permanent(err) or the last attempt sends
// it to the dead-letter subject. Message.ID deduplicates publishes (broker window), so
// handlers must still be idempotent. Drivers: Memory (this package), NATS JetStream
// (github.com/testapiw/ai-sdk-queue-nats). Standard library only.
package queue

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// Message is one unit of work. Header keys are case-sensitive.
type Message struct {
	ID      string // idempotency / dedup key (event id, order id + action); empty → none
	Subject string // dot-separated: "orders.paid", "webhooks.stripe"
	Data    []byte
	Header  map[string]string
	Attempt int       // consumer side: 1 for the first delivery
	Time    time.Time // publish time (consumer side)
}

// Publisher stores a message durably (as durable as the driver) before returning.
type Publisher interface {
	Publish(ctx context.Context, m Message) error
}

// Handler processes one message. Return nil to ack, an error to retry,
// Permanent(err) to dead-letter now, RetryAfter(err, d) to retry after d.
type Handler func(ctx context.Context, m Message) error

// Consumer runs h for messages matching sub until ctx is done, then waits for
// in-flight handlers. Workers with the same Group share the messages.
type Consumer interface {
	Consume(ctx context.Context, sub Subscription, h Handler) error
}

// Broker is a driver.
type Broker interface {
	Publisher
	Consumer
	Close() error
}

// Subscription describes a consumer group. Zero values get the defaults noted.
type Subscription struct {
	Subject     string                          // exact or wildcard: "orders.*", "webhooks.>"
	Group       string                          // durable group name, [A-Za-z0-9_-] (required)
	Concurrency int                             // parallel handlers per Consume call; default 1
	MaxAttempts int                             // deliveries before dead-letter; default 5
	Timeout     time.Duration                   // per message (handler ctx deadline); default 30s
	Backoff     func(attempt int) time.Duration // delay before delivery attempt+1; default ExpBackoff(1s, 5m)
	DeadLetter  string                          // subject for failed messages; default "dlq.<Group>"; "-" = drop
	Observer    Observer                        // optional metrics hook
}

// Observer receives the outcome of each delivery: "ack", "retry", "dead", "drop".
type Observer interface {
	Handled(group, subject, outcome string, d time.Duration)
}

// Normalize fills defaults and validates; drivers call it.
func (s Subscription) Normalize() (Subscription, error) {
	if !validName(s.Group) {
		return s, fmt.Errorf("queue: Group %q: expected 1-64 chars of A-Z a-z 0-9 _ -", s.Group)
	}
	if !ValidPattern(s.Subject) {
		return s, fmt.Errorf("queue: Subject %q: expected dot-separated tokens, '*' or a final '>'", s.Subject)
	}
	if s.Concurrency <= 0 {
		s.Concurrency = 1
	}
	if s.MaxAttempts <= 0 {
		s.MaxAttempts = 5
	}
	if s.Timeout <= 0 {
		s.Timeout = 30 * time.Second
	}
	if s.Backoff == nil {
		s.Backoff = ExpBackoff(time.Second, 5*time.Minute)
	}
	if s.DeadLetter == "" {
		s.DeadLetter = "dlq." + s.Group
	}
	return s, nil
}

// ExpBackoff returns base·2^(attempt-1) capped by max.
func ExpBackoff(base, max time.Duration) func(int) time.Duration {
	return func(attempt int) time.Duration {
		d := base
		for i := 1; i < attempt && d < max; i++ {
			d *= 2
		}
		return min(d, max)
	}
}

type permanent struct{ error }

func (p permanent) Unwrap() error { return p.error }

// Permanent marks err as not retryable: the message goes to the dead-letter subject.
func Permanent(err error) error { return permanent{err} }

type retryAfter struct {
	error
	d time.Duration
}

func (r retryAfter) Unwrap() error { return r.error }

// RetryAfter asks for redelivery after d (rate limits, provider Retry-After).
func RetryAfter(err error, d time.Duration) error { return retryAfter{err, d} }

// Action is what a driver must do with a delivered message.
type Action uint8

const (
	Ack   Action = iota // done
	Retry               // redeliver after Delay
	Dead                // publish to DeadLetter (unless "-"), then ack/terminate
)

// Outcome of Process.
type Outcome struct {
	Action Action
	Delay  time.Duration
	Err    error
}

// Process runs h for m with the subscription's timeout, panic recovery and retry
// policy, reports to the Observer, and tells the driver what to do. Drivers must
// set m.Attempt (1-based) before calling it.
func Process(ctx context.Context, sub Subscription, h Handler, m Message) Outcome {
	start := time.Now()
	hctx, cancel := context.WithTimeout(ctx, sub.Timeout)
	err := safeCall(hctx, h, m)
	cancel()
	var out Outcome
	var p permanent
	var ra retryAfter
	switch {
	case err == nil:
		out = Outcome{Action: Ack}
	case ctx.Err() != nil:
		out = Outcome{Action: Retry, Delay: 0, Err: err} // shutting down: hand back at once
	case errors.As(err, &p) || m.Attempt >= sub.MaxAttempts:
		out = Outcome{Action: Dead, Err: err}
	case errors.As(err, &ra):
		out = Outcome{Action: Retry, Delay: ra.d, Err: err}
	default:
		out = Outcome{Action: Retry, Delay: sub.Backoff(m.Attempt), Err: err}
	}
	if sub.Observer != nil {
		name := [...]string{"ack", "retry", "dead"}[out.Action]
		if out.Action == Dead && sub.DeadLetter == "-" {
			name = "drop"
		}
		sub.Observer.Handled(sub.Group, m.Subject, name, time.Since(start))
	}
	return out
}

// ErrPanic wraps a recovered handler panic.
var ErrPanic = errors.New("queue: handler panic")

func safeCall(ctx context.Context, h Handler, m Message) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("%w: %v", ErrPanic, r)
		}
	}()
	return h(ctx, m)
}

// DeadLetterMessage is what drivers publish to Subscription.DeadLetter: the original
// message with headers "dlq-subject", "dlq-group", "dlq-error", "dlq-attempts".
func DeadLetterMessage(sub Subscription, m Message, err error) Message {
	h := make(map[string]string, len(m.Header)+4)
	for k, v := range m.Header {
		h[k] = v
	}
	h["dlq-subject"] = m.Subject
	h["dlq-group"] = sub.Group
	h["dlq-attempts"] = fmt.Sprint(m.Attempt)
	if err != nil {
		msg := err.Error()
		if len(msg) > 1024 {
			msg = msg[:1024]
		}
		h["dlq-error"] = msg
	}
	id := m.ID
	if id != "" {
		id = "dlq:" + sub.Group + ":" + id
	}
	return Message{ID: id, Subject: sub.DeadLetter, Data: m.Data, Header: h}
}

func validName(s string) bool {
	if s == "" || len(s) > 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '-') {
			return false
		}
	}
	return true
}
