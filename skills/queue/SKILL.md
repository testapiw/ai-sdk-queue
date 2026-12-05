---
name: queue
description: Asynchronous processing in Go with github.com/testapiw/ai-sdk-queue (+ ai-sdk-queue-nats for NATS JetStream) — any flow of data: orders and their statuses, notifications, mass mailings, comments, payment webhooks, heavy rebuilds; workers, retries, dead letters. Use when processing must be decoupled from the request, when work arrives faster than it is processed, or must survive failures. Not for scheduling.
---

# queue — asynchronous processing

The queue decouples producing work from processing it: `Publish` costs one broker write;
consumers process asynchronously with concurrency matched to the downstream capacity.
Applicable to any stream of work (orders, statuses, notifications, comments, webhooks).
It is not a scheduler: it does not decide *when* work
exists. Timed business events (promotions, scheduled mailings) belong to an event
scheduler; its handler may publish the resulting work here.

Modules: `github.com/testapiw/ai-sdk-queue` (package `queue`, interfaces + Memory) and
`github.com/testapiw/ai-sdk-queue-nats` (package `natsq`, JetStream driver).

## Rules

1. Business code depends on `queue.Publisher` / `queue.Consumer` (or `queue.Broker`),
   never on a concrete broker. Build the broker in `main`; tests use `queue.NewMemory`.
2. Subjects: lower-case dot-separated `<context>.<name>`: `orders.paid`, `orders.status`,
   `mail.send`, `webhooks.stripe`, `comments.created`.
   Groups: one per consuming purpose (`mailer`, `billing`, `search-index`).
3. Delivery is at least once. Every handler is idempotent: dedupe by `m.ID`
   (store processed ids or use upserts). Always set `Message.ID` when a natural key exists
   (provider event id, `order-42:paid`) — the broker drops duplicate publishes in its window.
4. Handler returns: `nil` = done; error = retry with backoff; `queue.Permanent(err)` = will
   never succeed (bad data) → dead letter; `queue.RetryAfter(err, d)` = provider asked to wait.
5. Payloads: JSON via `queue.PublishJSON` / `queue.JSON[T]`; include ids and versions, not
   whole aggregates; never secrets or card data.
6. Webhooks from providers: verify the signature in the HTTP handler, publish the raw body
   with `ID: <provider event id>`, answer 2xx at once; process in a consumer.
7. Publishing together with a database change: publish after the commit; if the publish
   can fail, use an outbox table (insert in the same transaction, a relay publishes) —
   never publish before commit.
8. Consume a `dlq.<group>` subject (alert + inspect); do not ignore dead letters.

## Recipes

Mass mailing (the event handler splits, the queue paces, notify sends):

```go
// in the handler of a scheduled mailing (application module)
for _, r := range recipients {
    if err := queue.PublishJSON(ctx, q, "mail.send", "mailing-42:"+r.ID, Mail{To: r.Email, Template: "promo"}); err != nil {
        return err   // the event fires again; already published ids are deduplicated
    }
}
// consumer: Concurrency = what the SMTP provider allows
go q.Consume(ctx, queue.Subscription{Subject: "mail.send", Group: "mailer", Concurrency: 2},
    queue.JSON(func(ctx context.Context, m Mail, _ queue.Message) error { return mailer.Send(ctx, m) }))
```

```go
// main
nc, _ := nats.Connect(url, nats.MaxReconnects(-1))
q, err := natsq.New(ctx, natsq.Config{Conn: nc, Stream: "APP",
    Subjects: []string{"orders.>", "webhooks.>", "notify.>", "dlq.>"}, Replicas: 1})

// webhook endpoint (httpx)
mux.Handle("POST /webhooks/stripe", httpx.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
    body, _ := io.ReadAll(r.Body)
    evt, err := verifyStripe(r.Header, body)          // signature check first
    if err != nil {
        return httpx.NewProblem(http.StatusBadRequest, "invalid signature")
    }
    if err := q.Publish(r.Context(), queue.Message{ID: evt.ID, Subject: "webhooks.stripe", Data: body}); err != nil {
        return err                                     // 500 → provider retries the webhook
    }
    w.WriteHeader(http.StatusNoContent)
    return nil
}))

// consumer
go q.Consume(ctx, queue.Subscription{Subject: "webhooks.stripe", Group: "payments",
    Concurrency: 4, MaxAttempts: 8, Timeout: 30 * time.Second, Observer: metricsObserver},
    queue.JSON(func(ctx context.Context, e StripeEvent, m queue.Message) error {
        return payments.Apply(ctx, e)                  // idempotent by e.ID
    }))

// dead letters → alert
go q.Consume(ctx, queue.Subscription{Subject: "dlq.>", Group: "dlq-alerts"},
    func(ctx context.Context, m queue.Message) error {
        dispatcher.Notify(notify.Message{Topic: "alerts", Severity: notify.Critical,
            Subject: "dead letter " + m.Header["dlq-subject"], Text: m.Header["dlq-error"]})
        return nil
    })
```

Cross-cutting concerns: `queue.Chain(h, logging, tenant)` with `queue.Middleware`.
Metrics: `Subscription.Observer: metrics.NewQueue(reg)` (ai-sdk-metrics) →
`queue_messages_total{group,subject,outcome}` (`ack|retry|dead|drop`), shown by the shared Grafana dashboard.

## Testing

`q := queue.NewMemory(queue.MemoryOptions{})`, `q.Bind(subject, group)` before publishing,
run `Consume` in a goroutine with a cancellable ctx, wait with `q.Len(group) == 0`.
For the NATS driver: embedded `nats-server` (see natsq tests).

## Do not

- Do not call providers or send mail inside the HTTP request when it can be queued.
- Do not retry inside the handler in a loop; return the error.
- Do not use Memory in production for anything that must survive a restart.
