package xeyqor

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestReapRequeuesExpiredJob(t *testing.T) {
	w, rdb, mr := newRetryTestWorker(t, nil)
	ctx := t.Context()
	job := enqueueAndClaim(t, w, rdb, 2)

	mr.SetTime(time.Now().Add(time.Minute))

	if err := w.reapOnce(ctx); err != nil {
		t.Fatalf("reap: %v", err)
	}

	if pending := list(t, rdb, "pending"); len(pending) != 1 || pending[0] != job.ID {
		t.Fatalf("pending = %v, want [%s]", pending, job.ID)
	}
	if running := list(t, rdb, "running"); len(running) != 0 {
		t.Fatalf("running = %v, want empty", running)
	}

	leases, err := rdb.ZCard(ctx, testPrefix+"leases").Result()
	if err != nil {
		t.Fatalf("count leases: %v", err)
	}
	if leases != 0 {
		t.Fatalf("leases = %d, want 0", leases)
	}

	hash := jobHash(t, rdb, job.ID)
	if hash["status"] != "pending" {
		t.Fatalf("status = %q, want pending", hash["status"])
	}
	if hash["worker_id"] != "" {
		t.Fatalf("worker_id = %q, want empty", hash["worker_id"])
	}
	// A crash consumes the attempt because it was counted at claim.
	if hash["attempts"] != "1" {
		t.Fatalf("attempts = %q, want 1", hash["attempts"])
	}
}

func TestReapDeadLettersExhaustedJob(t *testing.T) {
	w, rdb, mr := newRetryTestWorker(t, nil)
	ctx := t.Context()
	job := enqueueAndClaim(t, w, rdb, 0)

	mr.SetTime(time.Now().Add(time.Minute))

	if err := w.reapOnce(ctx); err != nil {
		t.Fatalf("reap: %v", err)
	}

	if dead := list(t, rdb, "dead"); len(dead) != 1 || dead[0] != job.ID {
		t.Fatalf("dead = %v, want [%s]", dead, job.ID)
	}
	if pending := list(t, rdb, "pending"); len(pending) != 0 {
		t.Fatalf("pending = %v, want empty", pending)
	}

	hash := jobHash(t, rdb, job.ID)
	if hash["status"] != "dead" {
		t.Fatalf("status = %q, want dead", hash["status"])
	}
	if hash["dead_at"] == "" || hash["dead_at"] == "0" {
		t.Fatalf("dead_at = %q, want a timestamp", hash["dead_at"])
	}
	if hash["attempts"] != "1" {
		t.Fatalf("attempts = %q, want 1", hash["attempts"])
	}
}

func TestReapSkipsRenewedLease(t *testing.T) {
	w, rdb, _ := newRetryTestWorker(t, nil)
	ctx := t.Context()
	job := enqueueAndClaim(t, w, rdb, 2)

	renewed := time.Now().Add(time.Minute).UnixMilli()
	if err := rdb.ZAdd(ctx, testPrefix+"leases", redis.Z{
		Score:  float64(renewed),
		Member: job.ID,
	}).Err(); err != nil {
		t.Fatalf("renew lease: %v", err)
	}

	if err := w.reapOnce(ctx); err != nil {
		t.Fatalf("reap: %v", err)
	}

	if running := list(t, rdb, "running"); len(running) != 1 || running[0] != job.ID {
		t.Fatalf("running = %v, want [%s]", running, job.ID)
	}
	if hash := jobHash(t, rdb, job.ID); hash["status"] != "running" {
		t.Fatalf("status = %q, want running", hash["status"])
	}
}

func TestReapCleansStaleLease(t *testing.T) {
	w, rdb, mr := newRetryTestWorker(t, nil)
	ctx := t.Context()
	job := enqueueAndClaim(t, w, rdb, 2)

	// Simulate a lease whose job is no longer running.
	if err := rdb.LRem(ctx, testPrefix+"running", 1, job.ID).Err(); err != nil {
		t.Fatalf("remove running entry: %v", err)
	}
	mr.SetTime(time.Now().Add(time.Minute))

	if err := w.reapOnce(ctx); err != nil {
		t.Fatalf("reap: %v", err)
	}

	leases, err := rdb.ZCard(ctx, testPrefix+"leases").Result()
	if err != nil {
		t.Fatalf("count leases: %v", err)
	}
	if leases != 0 {
		t.Fatalf("leases = %d, want 0", leases)
	}
	if pending := list(t, rdb, "pending"); len(pending) != 0 {
		t.Fatalf("pending = %v, want empty", pending)
	}
	if dead := list(t, rdb, "dead"); len(dead) != 0 {
		t.Fatalf("dead = %v, want empty", dead)
	}
}

func TestReapIsIdempotent(t *testing.T) {
	w, rdb, mr := newRetryTestWorker(t, nil)
	ctx := t.Context()
	job := enqueueAndClaim(t, w, rdb, 2)

	mr.SetTime(time.Now().Add(time.Minute))

	for range 2 {
		if err := w.reapOnce(ctx); err != nil {
			t.Fatalf("reap: %v", err)
		}
	}

	if pending := list(t, rdb, "pending"); len(pending) != 1 || pending[0] != job.ID {
		t.Fatalf("pending = %v, want exactly [%s]", pending, job.ID)
	}
}

func TestReapHonorsBatchSize(t *testing.T) {
	w, rdb, mr := newRetryTestWorker(t, nil)
	ctx := t.Context()
	for range 3 {
		enqueueAndClaim(t, w, rdb, 2)
	}
	w.ReapBatchSize = 2

	mr.SetTime(time.Now().Add(time.Minute))

	if err := w.reapOnce(ctx); err != nil {
		t.Fatalf("first reap: %v", err)
	}
	if pending := list(t, rdb, "pending"); len(pending) != 2 {
		t.Fatalf("pending = %d, want 2", len(pending))
	}
	if running := list(t, rdb, "running"); len(running) != 1 {
		t.Fatalf("running = %d, want 1", len(running))
	}

	if err := w.reapOnce(ctx); err != nil {
		t.Fatalf("second reap: %v", err)
	}
	if pending := list(t, rdb, "pending"); len(pending) != 3 {
		t.Fatalf("pending = %d, want 3", len(pending))
	}
	if running := list(t, rdb, "running"); len(running) != 0 {
		t.Fatalf("running = %v, want empty", running)
	}
}

func TestReapDeletesIdempotencyKeyOnDead(t *testing.T) {
	w, rdb, mr := newRetryTestWorker(t, nil)
	ctx := t.Context()

	queue, err := NewQueue(ctx, QueueConfig{Name: "emails", Redis: rdb})
	if err != nil {
		t.Fatalf("new queue: %v", err)
	}
	jobID, err := queue.Add(ctx, Job{Description: "email:send", IdempotencyKey: "order-1"})
	if err != nil {
		t.Fatalf("add: %v", err)
	}
	if _, err := w.claim(ctx, "worker-1"); err != nil {
		t.Fatalf("claim: %v", err)
	}

	mr.SetTime(time.Now().Add(time.Minute))

	if err := w.reapOnce(ctx); err != nil {
		t.Fatalf("reap: %v", err)
	}

	if hash := jobHash(t, rdb, jobID); hash["idempotency_key"] != "order-1" {
		t.Fatalf("idempotency_key = %q, want order-1", hash["idempotency_key"])
	}
	if _, err := rdb.Get(ctx, testPrefix+"idempotency:order-1").Result(); !errors.Is(err, redis.Nil) {
		t.Fatalf("idempotency key still exists: %v", err)
	}

	again, err := queue.Add(ctx, Job{Description: "email:send", IdempotencyKey: "order-1"})
	if err != nil {
		t.Fatalf("re-add: %v", err)
	}
	if again == jobID {
		t.Fatal("re-add returned the dead job ID")
	}
}

func TestRetryDeletesIdempotencyKeyOnDead(t *testing.T) {
	w, rdb, _ := newRetryTestWorker(t, nil)
	ctx := t.Context()

	queue, err := NewQueue(ctx, QueueConfig{Name: "emails", Redis: rdb})
	if err != nil {
		t.Fatalf("new queue: %v", err)
	}
	jobID, err := queue.Add(ctx, Job{Description: "email:send", IdempotencyKey: "order-2"})
	if err != nil {
		t.Fatalf("add: %v", err)
	}
	job, err := w.claim(ctx, "worker-1")
	if err != nil {
		t.Fatalf("claim: %v", err)
	}

	if err := w.retry(ctx, job); err != nil {
		t.Fatalf("retry: %v", err)
	}

	if _, err := rdb.Get(ctx, testPrefix+"idempotency:order-2").Result(); !errors.Is(err, redis.Nil) {
		t.Fatalf("idempotency key still exists: %v", err)
	}

	again, err := queue.Add(ctx, Job{Description: "email:send", IdempotencyKey: "order-2"})
	if err != nil {
		t.Fatalf("re-add: %v", err)
	}
	if again == jobID {
		t.Fatal("re-add returned the dead job ID")
	}
}

func TestRunReapsExpiredLease(t *testing.T) {
	ran := make(chan struct{}, 1)
	w, rdb, mr := newRetryTestWorker(t, func(context.Context, Job) error {
		ran <- struct{}{}
		return nil
	})
	w.ReapInterval = 10 * time.Millisecond

	enqueueAndClaim(t, w, rdb, 2)
	mr.SetTime(time.Now().Add(time.Minute))

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()

	select {
	case <-ran:
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not recover the expired job")
	}

	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("Run returned %v, want context.Canceled", err)
	}
}
