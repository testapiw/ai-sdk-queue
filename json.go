package queue

import (
	"context"
	"encoding/json"
	"fmt"
)

// PublishJSON marshals v and publishes it with the given id (dedup key; may be "").
func PublishJSON(ctx context.Context, p Publisher, subject, id string, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return fmt.Errorf("queue: encode %s: %w", subject, err)
	}
	return p.Publish(ctx, Message{ID: id, Subject: subject, Data: b,
		Header: map[string]string{"content-type": "application/json"}})
}

// JSON adapts a typed handler. A body that does not decode into T is a
// Permanent error (dead-letter): retrying cannot fix it.
func JSON[T any](h func(ctx context.Context, v T, m Message) error) Handler {
	return func(ctx context.Context, m Message) error {
		var v T
		if err := json.Unmarshal(m.Data, &v); err != nil {
			return Permanent(fmt.Errorf("queue: decode %s into %T: %w", m.Subject, v, err))
		}
		return h(ctx, v, m)
	}
}

// Middleware wraps a Handler (logging, tracing, tenant context).
type Middleware func(Handler) Handler

// Chain applies mws so that the first is the outermost.
func Chain(h Handler, mws ...Middleware) Handler {
	for i := len(mws) - 1; i >= 0; i-- {
		h = mws[i](h)
	}
	return h
}
