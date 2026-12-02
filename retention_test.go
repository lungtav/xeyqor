package xeyqor

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestCleanupRetainsByDefault(t *testing.T) {
	w, rdb, mr := newRetryTestWorker(t, nil)
	ctx := t.Context()

	job := enqueueAndClaim(t, w, rdb, 1)
	base := time.Now()
	mr.SetTime(base)
	if err := w.complete(ctx, job.ID, job.WorkerID, job.FencingToken); err != nil {
		t.Fatalf("complete: %v", err)
	}

	mr.SetTime(base.Add(365 * 24 * time.Hour))

	if err := w.cleanupOnce(ctx); err != nil {
		t.Fatalf("cleanup: %v", err)
	}
	if completed := list(t, rdb, "completed"); len(completed) != 1 || completed[0] != job.ID {
		t.Fatalf("completed = %v, want [%s]", completed, job.ID)
	}
	if exists, err := rdb.Exists(ctx, testPrefix+"job:"+job.ID).Result(); err != nil || exists != 1 {
		t.Fatalf("job hash exists = %d, err = %v; want 1, nil", exists, err)
	}
}

func TestCleanupRemovesExpiredCompletedJob(t *testing.T) {
	w, rdb, mr := newRetryTestWorker(t, nil)
	w.CompletedRetention = time.Hour
	ctx := t.Context()

	base := time.Now()
	mr.SetTime(base)

	queue, err := NewQueue(ctx, QueueConfig{Name: "emails", Redis: rdb})
	if err != nil {
		t.Fatalf("new queue: %v", err)
	}
	jobID, err := queue.Add(ctx, Job{Description: "email:send", IdempotencyKey: "order-1", MaxRetries: 1})
	if err != nil {
		t.Fatalf("add: %v", err)
	}
	job, err := w.claim(ctx, "worker-1")
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	if err := w.complete(ctx, job.ID, job.WorkerID, job.FencingToken); err != nil {
		t.Fatalf("complete: %v", err)
	}

	if _, err := rdb.Get(ctx, testPrefix+"idempotency:order-1").Result(); err != nil {
		t.Fatalf("idempotency key before cleanup: %v", err)
	}

	mr.SetTime(base.Add(2 * time.Hour))

	if err := w.cleanupOnce(ctx); err != nil {
		t.Fatalf("cleanup: %v", err)
	}

	if completed := list(t, rdb, "completed"); len(completed) != 0 {
		t.Fatalf("completed = %v, want empty", completed)
	}
	if exists, err := rdb.Exists(ctx, testPrefix+"job:"+jobID).Result(); err != nil || exists != 0 {
		t.Fatalf("job hash exists = %d, err = %v; want 0, nil", exists, err)
	}
	if _, err := rdb.Get(ctx, testPrefix+"idempotency:order-1").Result(); !errors.Is(err, redis.Nil) {
		t.Fatalf("idempotency key still exists: %v", err)
	}
}

func TestCleanupKeepsYoungCompletedJob(t *testing.T) {
	w, rdb, mr := newRetryTestWorker(t, nil)
	w.CompletedRetention = time.Hour
	ctx := t.Context()

	job := enqueueAndClaim(t, w, rdb, 1)
	base := time.Now()
	mr.SetTime(base)
	if err := w.complete(ctx, job.ID, job.WorkerID, job.FencingToken); err != nil {
		t.Fatalf("complete: %v", err)
	}

	mr.SetTime(base.Add(30 * time.Minute))
	if err := w.cleanupOnce(ctx); err != nil {
		t.Fatalf("cleanup before the window: %v", err)
	}
	if completed := list(t, rdb, "completed"); len(completed) != 1 {
		t.Fatalf("completed = %v, want the job to stay", completed)
	}

	mr.SetTime(base.Add(61 * time.Minute))
	if err := w.cleanupOnce(ctx); err != nil {
		t.Fatalf("cleanup after the window: %v", err)
	}
	if completed := list(t, rdb, "completed"); len(completed) != 0 {
		t.Fatalf("completed = %v, want empty", completed)
	}
}

func TestCleanupStopsAtFirstFreshJob(t *testing.T) {
	w, rdb, mr := newRetryTestWorker(t, nil)
	w.CompletedRetention = time.Hour
	ctx := t.Context()

	base := time.Now()
	mr.SetTime(base)
	older := enqueueAndClaim(t, w, rdb, 1)
	if err := w.complete(ctx, older.ID, older.WorkerID, older.FencingToken); err != nil {
		t.Fatalf("complete older: %v", err)
	}

	mr.SetTime(base.Add(2 * time.Hour))
	newer := enqueueAndClaim(t, w, rdb, 1)
	if err := w.complete(ctx, newer.ID, newer.WorkerID, newer.FencingToken); err != nil {
		t.Fatalf("complete newer: %v", err)
	}

	mr.SetTime(base.Add(2*time.Hour + 30*time.Minute))
	if err := w.cleanupOnce(ctx); err != nil {
		t.Fatalf("cleanup: %v", err)
	}

	completed := list(t, rdb, "completed")
	if len(completed) != 1 || completed[0] != newer.ID {
		t.Fatalf("completed = %v, want [%s]", completed, newer.ID)
	}
	if exists, err := rdb.Exists(ctx, testPrefix+"job:"+older.ID).Result(); err != nil || exists != 0 {
		t.Fatalf("older hash exists = %d, err = %v; want 0, nil", exists, err)
	}
	if exists, err := rdb.Exists(ctx, testPrefix+"job:"+newer.ID).Result(); err != nil || exists != 1 {
		t.Fatalf("newer hash exists = %d, err = %v; want 1, nil", exists, err)
	}
}

func TestCleanupRemovesExpiredDeadJob(t *testing.T) {
	w, rdb, mr := newRetryTestWorker(t, nil)
	w.DeadRetention = time.Hour
	ctx := t.Context()

	base := time.Now()
	mr.SetTime(base)

	job := enqueueAndClaim(t, w, rdb, 0)
	if err := w.retry(ctx, job); err != nil {
		t.Fatalf("retry: %v", err)
	}
	if dead := list(t, rdb, "dead"); len(dead) != 1 || dead[0] != job.ID {
		t.Fatalf("dead = %v, want [%s]", dead, job.ID)
	}

	mr.SetTime(base.Add(2 * time.Hour))

	if err := w.cleanupOnce(ctx); err != nil {
		t.Fatalf("cleanup: %v", err)
	}
	if dead := list(t, rdb, "dead"); len(dead) != 0 {
		t.Fatalf("dead = %v, want empty", dead)
	}
	if exists, err := rdb.Exists(ctx, testPrefix+"job:"+job.ID).Result(); err != nil || exists != 0 {
		t.Fatalf("job hash exists = %d, err = %v; want 0, nil", exists, err)
	}
}

func TestRunCleansExpiredJobs(t *testing.T) {
	w, rdb, mr := newRetryTestWorker(t, nil)
	w.CompletedRetention = time.Hour
	w.ReapInterval = 10 * time.Millisecond
	ctx := t.Context()

	base := time.Now()
	mr.SetTime(base)

	job := enqueueAndClaim(t, w, rdb, 1)
	if err := w.complete(ctx, job.ID, job.WorkerID, job.FencingToken); err != nil {
		t.Fatalf("complete: %v", err)
	}

	mr.SetTime(base.Add(2 * time.Hour))

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	done := make(chan error, 1)
	go func() { done <- w.Run(runCtx) }()

	deadline := time.Now().Add(5 * time.Second)
	for {
		exists, err := rdb.Exists(ctx, testPrefix+"job:"+job.ID).Result()
		if err != nil {
			t.Fatalf("check job hash: %v", err)
		}
		if exists == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("Run did not clean up the expired job")
		}
		time.Sleep(10 * time.Millisecond)
	}

	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("Run returned %v, want context.Canceled", err)
	}
}
