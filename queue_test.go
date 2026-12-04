package xeyqor_test

import (
	"context"
	"strings"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/lungtav/xeyqor"
	"github.com/redis/go-redis/v9"
)

func TestQueueNameValidation(t *testing.T) {
	ctx := t.Context()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })

	handler := func(context.Context, xeyqor.Job) error { return nil }

	valid := []string{"emails", "a", "A-Z_09", "queue-1", strings.Repeat("a", 64)}
	invalid := []string{
		"",
		"a b",
		"a{b",
		"a}b",
		"a:b",
		"a.b",
		"a/b",
		"é",
		"a\nb",
		strings.Repeat("a", 65),
	}

	for _, name := range valid {
		if _, err := xeyqor.NewQueue(ctx, xeyqor.QueueConfig{Name: name, Redis: rdb}); err != nil {
			t.Errorf("NewQueue(%q) = %v, want nil", name, err)
		}
		if _, err := xeyqor.NewWorker(ctx, xeyqor.WorkerConfig{Name: name, Redis: rdb, Handler: handler}); err != nil {
			t.Errorf("NewWorker(%q) = %v, want nil", name, err)
		}
	}

	for _, name := range invalid {
		if _, err := xeyqor.NewQueue(ctx, xeyqor.QueueConfig{Name: name, Redis: rdb}); err == nil {
			t.Errorf("NewQueue(%q) = nil, want error", name)
		}
		if _, err := xeyqor.NewWorker(ctx, xeyqor.WorkerConfig{Name: name, Redis: rdb, Handler: handler}); err == nil {
			t.Errorf("NewWorker(%q) = nil, want error", name)
		}
	}
}

func TestQueueAddIsIdempotent(t *testing.T) {
	ctx := t.Context()
	mr := miniredis.RunT(t)

	rdb := redis.NewClient(&redis.Options{
		Addr: mr.Addr(),
	})
	t.Cleanup(func() { _ = rdb.Close() })
	emails, err := xeyqor.NewQueue(ctx, xeyqor.QueueConfig{
		Name:  "emails",
		Redis: rdb,
	})

	if err != nil {
		t.Fatalf("queue error %v", err)
		return
	}

	first, err := emails.Add(ctx, xeyqor.Job{
		Description:    "email:send",
		IdempotencyKey: "345",
	})

	if err != nil {
		t.Fatalf("first add %v", err)
		return
	}

	second, err := emails.Add(ctx, xeyqor.Job{
		Description:    "email:send",
		IdempotencyKey: "345",
	})

	if err != nil {
		t.Fatalf("second add %v", err)
		return
	}

	if first != second {
		t.Fatalf("duplicate add returned %q, want %q", second, first)
		return
	}

	pending, err := rdb.LRange(ctx, "xeyqor:{emails}:pending", 0, -1).Result()

	if err != nil {
		t.Fatalf("read pending %v", err)
		return
	}

	if len(pending) != 1 || pending[0] != first {
		t.Fatalf("pending = %v, want [%s]", pending, first)
	}
}
