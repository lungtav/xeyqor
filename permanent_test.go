package xeyqor

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestPermanentNil(t *testing.T) {
	if err := Permanent(nil); err != nil {
		t.Fatalf("Permanent(nil) = %v, want nil", err)
	}
}

func TestPermanentErrorMatching(t *testing.T) {
	cause := errors.New("boom")
	err := Permanent(cause)

	if !errors.Is(err, ErrPermanent) {
		t.Fatal("Permanent error does not match ErrPermanent")
	}
	if !errors.Is(err, cause) {
		t.Fatal("Permanent error does not unwrap to its cause")
	}
	if err.Error() != cause.Error() {
		t.Fatalf("message = %q, want %q", err.Error(), cause.Error())
	}

	wrapped := fmt.Errorf("handler: %w", err)
	if !errors.Is(wrapped, ErrPermanent) {
		t.Fatal("ErrPermanent not found through another wrapper")
	}
}

func TestPermanentErrorDeadLettersImmediately(t *testing.T) {
	cause := errors.New("invalid payload")
	w, rdb, _ := newRetryTestWorker(t, func(context.Context, Job) error {
		return Permanent(cause)
	})
	ctx := t.Context()

	queue, err := NewQueue(ctx, QueueConfig{Name: "emails", Redis: rdb})
	if err != nil {
		t.Fatalf("new queue: %v", err)
	}
	jobID, err := queue.Add(ctx, Job{Description: "email:send", IdempotencyKey: "order-perm", MaxRetries: 3})
	if err != nil {
		t.Fatalf("add: %v", err)
	}
	job, err := w.claim(ctx, "worker-1")
	if err != nil {
		t.Fatalf("claim: %v", err)
	}

	err = w.process(ctx, job)
	if err == nil {
		t.Fatal("process returned nil for a permanent failure")
	}
	if !errors.Is(err, ErrPermanent) {
		t.Fatalf("process error does not match ErrPermanent: %v", err)
	}
	if !errors.Is(err, cause) {
		t.Fatalf("process error does not wrap the cause: %v", err)
	}

	if dead := list(t, rdb, "dead"); len(dead) != 1 || dead[0] != jobID {
		t.Fatalf("dead = %v, want [%s]", dead, jobID)
	}
	if pending := list(t, rdb, "pending"); len(pending) != 0 {
		t.Fatalf("pending = %v, want empty", pending)
	}
	if running := list(t, rdb, "running"); len(running) != 0 {
		t.Fatalf("running = %v, want empty", running)
	}

	hash := jobHash(t, rdb, jobID)
	if hash["status"] != "dead" {
		t.Fatalf("status = %q, want dead", hash["status"])
	}
	if hash["attempts"] != "1" {
		t.Fatalf("attempts = %q, want 1 (no retries consumed)", hash["attempts"])
	}
	if hash["dead_at"] == "" || hash["dead_at"] == "0" {
		t.Fatalf("dead_at = %q, want a timestamp", hash["dead_at"])
	}
	if _, err := rdb.Get(ctx, testPrefix+"idempotency:order-perm").Result(); !errors.Is(err, redis.Nil) {
		t.Fatalf("idempotency key still exists: %v", err)
	}

	again, err := queue.Add(ctx, Job{Description: "email:send", IdempotencyKey: "order-perm"})
	if err != nil {
		t.Fatalf("re-add: %v", err)
	}
	if again == jobID {
		t.Fatal("re-add returned the dead job ID")
	}
}

func TestPermanentErrorDuringShutdownReleases(t *testing.T) {
	started := make(chan struct{})
	w, rdb, _ := newRetryTestWorker(t, func(ctx context.Context, _ Job) error {
		close(started)
		<-ctx.Done()
		return Permanent(errors.New("shutdown"))
	})
	job := enqueueAndClaim(t, w, rdb, 3)

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- w.process(ctx, job) }()

	<-started
	cancel()

	if err := <-done; err != nil {
		t.Fatalf("process: %v", err)
	}
	if dead := list(t, rdb, "dead"); len(dead) != 0 {
		t.Fatalf("dead = %v, want empty", dead)
	}
	if pending := list(t, rdb, "pending"); len(pending) != 1 || pending[0] != job.ID {
		t.Fatalf("pending = %v, want [%s]", pending, job.ID)
	}

	hash := jobHash(t, rdb, job.ID)
	if hash["status"] != "pending" {
		t.Fatalf("status = %q, want pending", hash["status"])
	}
	if hash["attempts"] != "0" {
		t.Fatalf("attempts = %q, want 0 (refunded)", hash["attempts"])
	}
}

func TestRunReportsPermanentError(t *testing.T) {
	cause := errors.New("invalid payload")
	w, rdb, _ := newRetryTestWorker(t, func(context.Context, Job) error {
		return Permanent(cause)
	})
	reported := make(chan error, 1)
	w.OnError = func(err error) { reported <- err }

	queue, err := NewQueue(t.Context(), QueueConfig{Name: "emails", Redis: rdb})
	if err != nil {
		t.Fatalf("new queue: %v", err)
	}
	jobID, err := queue.Add(t.Context(), Job{Description: "email:send", MaxRetries: 3})
	if err != nil {
		t.Fatalf("add: %v", err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()

	select {
	case err := <-reported:
		var jobErr *JobError
		if !errors.As(err, &jobErr) {
			t.Fatalf("reported %T, want *JobError", err)
		}
		if jobErr.JobID != jobID {
			t.Fatalf("reported job %s, want %s", jobErr.JobID, jobID)
		}
		if !errors.Is(err, ErrPermanent) {
			t.Fatalf("reported error does not match ErrPermanent: %v", err)
		}
		if !errors.Is(err, cause) {
			t.Fatalf("reported error does not wrap the cause: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not report the permanent failure")
	}

	if dead := list(t, rdb, "dead"); len(dead) != 1 || dead[0] != jobID {
		t.Fatalf("dead = %v, want [%s]", dead, jobID)
	}
	if hash := jobHash(t, rdb, jobID); hash["attempts"] != "1" {
		t.Fatalf("attempts = %q, want 1", hash["attempts"])
	}

	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("Run returned %v, want context.Canceled", err)
	}
}
