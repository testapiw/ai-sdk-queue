# ai-sdk-queue

Broker-independent work queue for Go: absorbs a flow of work that arrives faster or
burstier than its narrowest processing step can handle — buffers it, spreads it over
workers, retries failures, sets aside what can never succeed (dead letters).
Core is standard library only; drivers: in-memory (here), NATS JetStream
([ai-sdk-queue-nats](https://github.com/testapiw/ai-sdk-queue-nats)).

```
go get github.com/testapiw/ai-sdk-queue@latest
```

## Purpose

A queue fights a throughput mismatch: the producer is fast or bursty (a request, a
webhook storm, a mailing list of 10 000 addresses), the processing step is narrow (SMTP
rate limits, a provider API, a heavy rebuild). The producer hands work over and returns;
workers drain it at the pace the bottleneck allows; nothing is lost on failure.

A queue is not an event system and not a scheduler: it does not decide *when* or *why*
work exists — the caller does. Modules of the application compose libraries, e.g. a
scheduled event fires (ai-sdk-events) → the application publishes one message per
recipient → a consumer sends each through ai-sdk-notify at the rate the channel allows.

Business code depends on four small types — `Publisher`, `Consumer`, `Handler`,
`Message` — not on a broker, so the broker can change and tests run in memory.

Typical subjects: `mail.send`, `webhooks.stripe`, `site.rebuild`, `images.resize`.

## How it works

```mermaid
flowchart LR
    P["producer<br/>Publish(Message{ID, Subject, Data})"] --> B[("broker<br/>Memory / JetStream<br/>dedup by ID")]
    B --> G1["group billing<br/>(orders.*)"]
    B --> G2["group mailer<br/>(orders.paid)"]
    G1 --> W["workers × Concurrency"]
    W --> PR["queue.Process<br/>timeout · panic recovery · policy"]
    PR -- "nil" --> ACK["ack"]
    PR -- "error" --> RT["redeliver after Backoff(attempt)<br/>or RetryAfter(d)"]
    PR -- "Permanent / last attempt" --> DL["publish dlq.&lt;group&gt;<br/>+ headers dlq-error, dlq-attempts"]
    RT --> B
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
