# ai-sdk-queue

Broker-independent message queue abstraction for Go: commands, domain events, webhooks
and notifications processed asynchronously with retries, dead letters and idempotency.
Core is standard library only; drivers: in-memory (here), NATS JetStream
([ai-sdk-queue-nats](https://github.com/testapiw/ai-sdk-queue-nats)).

```
go get github.com/testapiw/ai-sdk-queue@latest
```

## Purpose

The queue decouples the producer of work from its processing in time. Publishing is
bounded by the broker's write latency, independent of processing time; processing runs
asynchronously in consumer groups whose concurrency is set by the capacity of the
downstream resource (SMTP rate limits, provider APIs, CPU-bound rebuilds). Delivery is
at least once; failures are retried with backoff, unrecoverable messages are moved to a
dead-letter subject. Applicable to any stream of work: orders and status changes,
notifications and mailings, comments, payment webhooks, imports.

The queue does not schedule: the time and cause of work are determined by the caller. Modules of the application compose libraries, e.g. a
scheduled event fires (ai-sdk-events) → the application publishes one message per
recipient → a consumer sends each through ai-sdk-notify at the rate the channel allows.

Business code depends on four small types — `Publisher`, `Consumer`, `Handler`,
`Message` — not on a broker, so the broker can change and tests run in memory.

Typical subjects: `orders.paid`, `orders.status`, `mail.send`, `webhooks.stripe`,
`comments.created`, `site.rebuild`.

## How it works

```mermaid
sequenceDiagram
    autonumber
    participant P as Producer
    participant B as Broker<br/>(Memory / JetStream)
    participant W as Worker<br/>(group, × Concurrency)
    participant H as Handler
    participant D as dlq.{group}

    P->>B: Publish(Message{ID, Subject, Data})
    Note over B: duplicate ID within the window → dropped
    B-->>P: stored
    Note over P: Publish returns; processing is asynchronous

    B->>W: deliver (Attempt = 1)
    W->>H: Process: ctx with Timeout, panic recovery
    alt nil
        H-->>W: done
        W->>B: ack — message removed
    else error (temporary)
        H-->>W: err / RetryAfter(err, d)
        W->>B: redeliver after Backoff(attempt) or d
        Note over B,W: delay; the worker processes other messages
        B->>W: deliver (Attempt = 2 … MaxAttempts)
        W->>H: Process again (same ID → handler is idempotent)
    else Permanent(err) or last attempt
        H-->>W: err
        W->>D: publish copy + headers dlq-error, dlq-attempts, dlq-subject
        W->>B: ack — leaves the main flow
    end
```

Every group gets every matching message (fan-out between groups); workers inside a
group compete (load balancing). Delivery is **at least once**: handlers must be
idempotent — use `Message.ID` (provider event id, order id + action) as the key.

## Use

```go
var q queue.Broker = queue.NewMemory(queue.MemoryOptions{}) // tests, single process
// q, _ = natsq.New(ctx, natsq.Config{Conn: nc, Stream: "APP", Subjects: []string{"orders.>", "webhooks.>", "dlq.>"}})

// producer: webhook endpoint stores and answers 200 fast
err := q.Publish(ctx, queue.Message{ID: event.ID, Subject: "webhooks.stripe", Data: body})

// typed JSON
err = queue.PublishJSON(ctx, q, "orders.paid", orderID, OrderPaid{Order: orderID, Cents: 1999})

// consumer
go q.Consume(ctx, queue.Subscription{Subject: "orders.paid", Group: "mailer", Concurrency: 4},
    queue.JSON(func(ctx context.Context, e OrderPaid, m queue.Message) error {
        if err := mail.Send(ctx, e); err != nil {
            return err                                   // retry with backoff
        }
        return nil                                       // ack
    }))
```

Errors: `queue.Permanent(err)` → dead letter now (bad payload); `queue.RetryAfter(err, d)`
→ retry after `d` (rate limit). A body that does not decode in `queue.JSON` is permanent.

Defaults: Concurrency 1 · MaxAttempts 5 · Timeout 30 s · backoff 1 s doubling to 5 min ·
DeadLetter `dlq.<Group>` (`"-"` drops).

## Drivers

| | Memory | NATS JetStream |
|---|---|---|
| durable | no (process memory) | yes (file storage, replicas) |
| messages before the first consumer | kept if the group is `Bind`-ed | kept by the stream |
| dedup by ID | window (2 min) | `Nats-Msg-Id`, window `Duplicates` |
| use | tests, single binary | production, several instances |

Write a driver: implement `Publish` and `Consume`, call `sub.Normalize()` and
`queue.Process` for each delivery, map its `Action` to the broker's ack/nak/term.

## Performance

Memory driver, publish → handler → ack round trip: ~4 µs, 5 allocs (4-core laptop).
`queue.Match` (wildcards) allocates nothing.

## For AI agents

Skill: [`skills/queue/SKILL.md`](skills/queue/SKILL.md).

License: MIT.
