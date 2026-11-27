package xeyqor

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

const testPrefix = "xeyqor:{emails}:"

func newRetryTestWorker(t *testing.T, handler Handler) (*Worker, *redis.Client, *miniredis.Miniredis) {
	t.Helper()

	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })

	if handler == nil {
		handler = func(context.Context, Job) error { return nil }
	}

	w, err := NewWorker(t.Context(), WorkerConfig{
		Name:    "emails",
		Redis:   rdb,
		Handler: handler,
	})
	if err != nil {
		t.Fatalf("new worker: %v", err)
	}

	return w, rdb, mr
}

func enqueueAndClaim(t *testing.T, w *Worker, rdb *redis.Client, maxRetries int64) Job {
	t.Helper()
	ctx := t.Context()

	queue, err := NewQueue(ctx, QueueConfig{Name: "emails", Redis: rdb})
	if err != nil {
		t.Fatalf("new queue: %v", err)
	}
	if _, err := queue.Add(ctx, Job{Description: "email:send", MaxRetries: maxRetries}); err != nil {
		t.Fatalf("add: %v", err)
	}

	job, err := w.claim(ctx, "worker-1")
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	return job
}

func jobHash(t *testing.T, rdb *redis.Client, jobID string) map[string]string {
	t.Helper()

	hash, err := rdb.HGetAll(t.Context(), testPrefix+"job:"+jobID).Result()
	if err != nil {
		t.Fatalf("read job hash: %v", err)
	}
	return hash
}

func list(t *testing.T, rdb *redis.Client, key string) []string {
	t.Helper()

	values, err := rdb.LRange(t.Context(), testPrefix+key, 0, -1).Result()
	if err != nil {
		t.Fatalf("read %s: %v", key, err)
	}
	return values
}

func TestRetryRequeuesJob(t *testing.T) {
	w, rdb, _ := newRetryTestWorker(t, nil)
	ctx := t.Context()

	job := enqueueAndClaim(t, w, rdb, 2)
	if job.Attempts != 1 {
		t.Fatalf("attempts after claim = %d, want 1", job.Attempts)
	}

	notificationsBefore, err := rdb.LLen(ctx, testPrefix+"notifications").Result()
	if err != nil {
		t.Fatalf("count notifications: %v", err)
	}

	if err := w.retry(ctx, job); err != nil {
		t.Fatalf("retry: %v", err)
	}

	pending := list(t, rdb, "pending")
	if len(pending) != 1 || pending[0] != job.ID {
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

	notificationsAfter, err := rdb.LLen(ctx, testPrefix+"notifications").Result()
	if err != nil {
		t.Fatalf("count notifications: %v", err)
	}
	if notificationsAfter != notificationsBefore+1 {
		t.Fatalf("notifications = %d, want %d", notificationsAfter, notificationsBefore+1)
	}

	hash := jobHash(t, rdb, job.ID)
	if hash["worker_id"] != "" {
		t.Fatalf("worker_id = %q, want empty", hash["worker_id"])
	}
	if hash["attempts"] != "1" {
		t.Fatalf("attempts = %q, want 1", hash["attempts"])
	}
	if _, ok := hash["status"]; ok {
		t.Fatalf("status = %q, want unset", hash["status"])
	}
}

func TestRetryRejectsWrongOwner(t *testing.T) {
	w, rdb, _ := newRetryTestWorker(t, nil)
	ctx := t.Context()
	job := enqueueAndClaim(t, w, rdb, 2)

	wrongWorker := job
	wrongWorker.WorkerID = "someone-else"
	if err := w.retry(ctx, wrongWorker); err == nil {
		t.Fatal("retry with a different worker ID succeeded")
	}

	wrongToken := job
	wrongToken.FencingToken++
	if err := w.retry(ctx, wrongToken); err == nil {
		t.Fatal("retry with a different fencing token succeeded")
	}

	if running := list(t, rdb, "running"); len(running) != 1 || running[0] != job.ID {
		t.Fatalf("running = %v, want [%s]", running, job.ID)
	}
	if pending := list(t, rdb, "pending"); len(pending) != 0 {
		t.Fatalf("pending = %v, want empty", pending)
	}
}

func TestRetryRejectsExpiredLease(t *testing.T) {
	w, rdb, mr := newRetryTestWorker(t, nil)
	ctx := t.Context()
	job := enqueueAndClaim(t, w, rdb, 2)

	mr.SetTime(time.Now().Add(time.Minute))

	if err := w.retry(ctx, job); err == nil {
		t.Fatal("retry with an expired lease succeeded")
	}
	if running := list(t, rdb, "running"); len(running) != 1 {
		t.Fatalf("running = %v, want the job to stay", running)
	}
}

func TestRetryDeadLettersExhaustedJob(t *testing.T) {
	w, rdb, _ := newRetryTestWorker(t, nil)
	ctx := t.Context()
	job := enqueueAndClaim(t, w, rdb, 0)

	notificationsBefore, err := rdb.LLen(ctx, testPrefix+"notifications").Result()
	if err != nil {
		t.Fatalf("count notifications: %v", err)
	}

	if err := w.retry(ctx, job); err != nil {
		t.Fatalf("retry: %v", err)
	}

	dead := list(t, rdb, "dead")
	if len(dead) != 1 || dead[0] != job.ID {
		t.Fatalf("dead = %v, want [%s]", dead, job.ID)
	}
	if pending := list(t, rdb, "pending"); len(pending) != 0 {
		t.Fatalf("pending = %v, want empty", pending)
	}

	notificationsAfter, err := rdb.LLen(ctx, testPrefix+"notifications").Result()
	if err != nil {
		t.Fatalf("count notifications: %v", err)
	}
	if notificationsAfter != notificationsBefore {
		t.Fatalf("notifications = %d, want %d", notificationsAfter, notificationsBefore)
	}

	hash := jobHash(t, rdb, job.ID)
	if hash["status"] != "dead" {
		t.Fatalf("status = %q, want dead", hash["status"])
	}
	if hash["worker_id"] != "" {
		t.Fatalf("worker_id = %q, want empty", hash["worker_id"])
	}
}

func TestRetryRejectsJobNotRunning(t *testing.T) {
	w, rdb, _ := newRetryTestWorker(t, nil)
	ctx := t.Context()
	job := enqueueAndClaim(t, w, rdb, 2)

	if err := w.retry(ctx, job); err != nil {
		t.Fatalf("first retry: %v", err)
	}
	if err := w.retry(ctx, job); err == nil {
		t.Fatal("second retry succeeded")
	}

	if pending := list(t, rdb, "pending"); len(pending) != 1 {
		t.Fatalf("pending = %v, want exactly one entry", pending)
	}
}

func TestProcessRetriesFailedHandler(t *testing.T) {
	calls := 0
	w, rdb, _ := newRetryTestWorker(t, func(context.Context, Job) error {
		calls++
		if calls == 1 {
			return errors.New("boom")
		}
		return nil
	})
	ctx := t.Context()
	job := enqueueAndClaim(t, w, rdb, 2)

	if err := w.process(ctx, job); err == nil {
		t.Fatal("process returned nil for a failed handler")
	}

	retried, err := w.claim(ctx, "worker-1")
	if err != nil {
		t.Fatalf("re-claim: %v", err)
	}
	if retried.ID != job.ID || retried.Attempts != 2 {
		t.Fatalf("retried job = %s with attempts %d, want %s with 2", retried.ID, retried.Attempts, job.ID)
	}

	if err := w.process(ctx, retried); err != nil {
		t.Fatalf("second process: %v", err)
	}

	completed := list(t, rdb, "completed")
	if len(completed) != 1 || completed[0] != job.ID {
		t.Fatalf("completed = %v, want [%s]", completed, job.ID)
	}
}

func TestProcessDoesNotRetryOnShutdown(t *testing.T) {
	started := make(chan struct{})
	w, rdb, _ := newRetryTestWorker(t, func(ctx context.Context, _ Job) error {
		close(started)
		<-ctx.Done()
		return ctx.Err()
	})
	job := enqueueAndClaim(t, w, rdb, 3)

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- w.process(ctx, job) }()

	<-started
	cancel()

	if err := <-done; err == nil {
		t.Fatal("process returned nil after shutdown")
	}

	if pending := list(t, rdb, "pending"); len(pending) != 0 {
		t.Fatalf("pending = %v, want empty", pending)
	}
	if running := list(t, rdb, "running"); len(running) != 1 || running[0] != job.ID {
		t.Fatalf("running = %v, want [%s]", running, job.ID)
	}
}
