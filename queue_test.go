package queue

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestMatchAndValidate(t *testing.T) {
	for _, c := range []struct {
		p, s string
		ok   bool
	}{
		{"orders.paid", "orders.paid", true},
		{"orders.*", "orders.paid", true},
		{"orders.*", "orders.paid.eu", false},
		{"orders.>", "orders.paid.eu", true},
		{"orders.>", "orders", false},
		{">", "a", true},
		{"*.paid", "orders.paid", true},
		{"orders", "orders.paid", false},
		{"orders.paid", "orders", false},
	} {
		if got := Match(c.p, c.s); got != c.ok {
			t.Errorf("Match(%q,%q)=%v", c.p, c.s, got)
		}
	}
	for _, s := range []string{"", "a..b", ".a", "a.", "a b", "a.*", "a.>"} {
		if ValidSubject(s) {
			t.Errorf("subject %q accepted", s)
		}
	}
	for _, p := range []string{"a.>.b", "a*", "a.b>"} {
		if ValidPattern(p) {
			t.Errorf("pattern %q accepted", p)
		}
	}
	if !ValidPattern("a.*.>") || testing.AllocsPerRun(100, func() { Match("a.*.>", "a.b.c.d") }) != 0 {
		t.Fatal("pattern")
	}
}

type obs struct {
	mu  sync.Mutex
	out map[string]int
}

func (o *obs) Handled(_, _, outcome string, _ time.Duration) {
	o.mu.Lock()
	if o.out == nil {
		o.out = map[string]int{}
	}
	o.out[outcome]++
	o.mu.Unlock()
}

func run(t *testing.T, q *Memory, sub Subscription, h Handler) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- q.Consume(ctx, sub, h) }()
	return func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}
}

func waitFor(t *testing.T, f func() bool) {
	t.Helper()
	for deadline := time.Now().Add(3 * time.Second); time.Now().Before(deadline); time.Sleep(2 * time.Millisecond) {
		if f() {
			return
		}
	}
	t.Fatal("timeout")
}

func TestRetryDeadLetterAndObserver(t *testing.T) {
	q := NewMemory(MemoryOptions{})
	defer q.Close()
	ctx := context.Background()
	if err := q.Bind("orders.*", "billing"); err != nil {
		t.Fatal(err)
	}
	if err := q.Bind("dlq.billing", "ops"); err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	o := &obs{}
	sub := Subscription{Subject: "orders.*", Group: "billing", MaxAttempts: 3, Concurrency: 2,
		Backoff: func(int) time.Duration { return time.Millisecond }, Observer: o}
	stop := run(t, q, sub, func(_ context.Context, m Message) error {
		calls.Add(1)
		switch string(m.Data) {
		case "ok":
			return nil
		case "flaky":
			if m.Attempt < 2 {
				return errors.New("try again")
			}
			return nil
		case "bad":
			return Permanent(errors.New("invalid"))
		case "panic":
			panic("boom")
		}
		return errors.New("always")
	})
	for _, d := range []string{"ok", "flaky", "bad", "panic"} {
		if err := q.Publish(ctx, Message{Subject: "orders.paid", Data: []byte(d)}); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, func() bool { return q.Len("ops") == 2 })
	stop()
	// ok 1 + flaky 2 + bad 1 + panic 3
	if calls.Load() != 7 {
		t.Fatalf("calls %d", calls.Load())
	}
	if o.out["ack"] != 2 || o.out["retry"] != 3 || o.out["dead"] != 2 {
		t.Fatalf("observer %v", o.out)
	}
	var dead []Message
	stop = run(t, q, Subscription{Subject: "dlq.billing", Group: "ops"}, func(_ context.Context, m Message) error {
		dead = append(dead, m)
		return nil
	})
	waitFor(t, func() bool { return q.Len("ops") == 0 })
	stop()
	if len(dead) != 2 || dead[0].Header["dlq-subject"] != "orders.paid" || dead[0].Header["dlq-error"] == "" {
		t.Fatalf("dead letters %+v", dead)
	}
}

func TestDedupFanOutAndCompetingConsumers(t *testing.T) {
	q := NewMemory(MemoryOptions{})
	defer q.Close()
	ctx := context.Background()
	_ = q.Bind("pay.>", "a")
	_ = q.Bind("pay.stripe", "b")
	for i := 0; i < 3; i++ {
		_ = q.Publish(ctx, Message{ID: "evt_1", Subject: "pay.stripe"})
	}
	_ = q.Publish(ctx, Message{ID: "evt_2", Subject: "pay.mollie"})
	if q.Len("a") != 2 || q.Len("b") != 1 {
		t.Fatalf("a=%d b=%d", q.Len("a"), q.Len("b"))
	}
	var n atomic.Int32
	h := func(context.Context, Message) error { n.Add(1); return nil }
	s1 := run(t, q, Subscription{Subject: "pay.>", Group: "a"}, h)
	s2 := run(t, q, Subscription{Subject: "pay.>", Group: "a"}, h)
	waitFor(t, func() bool { return n.Load() == 2 })
	s1()
	s2()
	if err := q.Bind("other", "a"); err == nil {
		t.Fatal("rebinding a group to another pattern accepted")
	}
}

func TestJSONAndChain(t *testing.T) {
	type Paid struct {
		Order string `json:"order"`
		Cents int64  `json:"cents"`
	}
	q := NewMemory(MemoryOptions{})
	defer q.Close()
	_ = q.Bind("orders.paid", "g")
	_ = q.Bind("dlq.g", "d")
	ctx := context.Background()
	if err := PublishJSON(ctx, q, "orders.paid", "o1", Paid{"o1", 1999}); err != nil {
		t.Fatal(err)
	}
	_ = q.Publish(ctx, Message{Subject: "orders.paid", Data: []byte("{not json")})
	var got []Paid
	var trace []string
	mw := func(name string) Middleware {
		return func(next Handler) Handler {
			return func(ctx context.Context, m Message) error { trace = append(trace, name); return next(ctx, m) }
		}
	}
	stop := run(t, q, Subscription{Subject: "orders.paid", Group: "g"}, Chain(JSON(func(_ context.Context, p Paid, m Message) error {
		got = append(got, p)
		return nil
	}), mw("outer"), mw("inner")))
	waitFor(t, func() bool { return q.Len("d") == 1 })
	stop()
	if len(got) != 1 || got[0].Cents != 1999 || trace[0] != "outer" || trace[1] != "inner" {
		t.Fatalf("got %+v trace %v", got, trace)
	}
}

func TestProcessPolicy(t *testing.T) {
	sub, _ := Subscription{Subject: "a", Group: "g", Timeout: 10 * time.Millisecond}.Normalize()
	ctx := context.Background()
	out := Process(ctx, sub, func(ctx context.Context, _ Message) error { <-ctx.Done(); return ctx.Err() }, Message{Attempt: 1})
	if out.Action != Retry || out.Delay != time.Second {
		t.Fatalf("timeout: %+v", out)
	}
	out = Process(ctx, sub, func(context.Context, Message) error { return RetryAfter(errors.New("429"), time.Minute) }, Message{Attempt: 1})
	if out.Action != Retry || out.Delay != time.Minute {
		t.Fatalf("retry-after: %+v", out)
	}
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	out = Process(cctx, sub, func(context.Context, Message) error { return errors.New("x") }, Message{Attempt: 5})
	if out.Action != Retry || out.Delay != 0 {
		t.Fatalf("shutdown must hand the message back, not dead-letter: %+v", out)
	}
	if _, err := (Subscription{Subject: "a.>", Group: "bad name"}).Normalize(); err == nil {
		t.Fatal("bad group accepted")
	}
	if b := ExpBackoff(time.Second, 5*time.Second); b(1) != time.Second || b(3) != 4*time.Second || b(10) != 5*time.Second {
		t.Fatal("backoff")
	}
}

func TestClose(t *testing.T) {
	q := NewMemory(MemoryOptions{Buffer: 1})
	_ = q.Bind("a", "g")
	_ = q.Publish(context.Background(), Message{Subject: "a"})
	done := make(chan error)
	go func() { done <- q.Publish(context.Background(), Message{Subject: "a"}) }() // blocks: buffer full
	time.Sleep(10 * time.Millisecond)
	q.Close()
	if err := <-done; !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
	if err := q.Consume(context.Background(), Subscription{Subject: "a", Group: "g"}, nil); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
}

func BenchmarkMemoryPublishConsume(b *testing.B) {
	q := NewMemory(MemoryOptions{Dedup: -1})
	defer q.Close()
	_ = q.Bind("bench.x", "g")
	var n atomic.Int64
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go q.Consume(ctx, Subscription{Subject: "bench.x", Group: "g", Concurrency: 4}, func(context.Context, Message) error {
		n.Add(1)
		return nil
	})
	m := Message{Subject: "bench.x", Data: []byte(`{"a":1}`)}
	b.ReportAllocs()
	for b.Loop() {
		_ = q.Publish(ctx, m)
	}
	for n.Load() < int64(b.N) {
		time.Sleep(time.Millisecond)
	}
}
