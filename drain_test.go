package xeyqor

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func addDrainJob(t *testing.T, rdb *redis.Client, desc string, maxRetries int64) string {
	t.Helper()

	queue, err := NewQueue(t.Context(), QueueConfig{Name: "emails", Redis: rdb})
	if err != nil {
		t.Fatalf("new queue: %v", err)
	}
	id, err := queue.Add(t.Context(), Job{Description: desc, MaxRetries: maxRetries})
	if err != nil {
		t.Fatalf("add: %v", err)
	}
	return id
}

func TestDrainCompletesInFlightJob(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})

	w, rdb, _ := newRetryTestWorker(t, func(context.Context, Job) error {
		close(started)
		<-release
		return nil
	})
	w.DrainTimeout = 5 * time.Second

	jobID := addDrainJob(t, rdb, "email:send", 0)

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()

	<-started
	cancel()
	close(release)

	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want context.Canceled", err)
	}

	if completed := list(t, rdb, "completed"); len(completed) != 1 || completed[0] != jobID {
		t.Fatalf("completed = %v, want [%s]", completed, jobID)
	}
	if pending := list(t, rdb, "pending"); len(pending) != 0 {
		t.Fatalf("pending = %v, want none", pending)
	}
	if hash := jobHash(t, rdb, jobID); hash["attempts"] != "1" {
		t.Fatalf("attempts = %q, want 1 (not refunded)", hash["attempts"])
	}
}

func TestDrainRetriesFailureInWindow(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})

	w, rdb, _ := newRetryTestWorker(t, func(context.Context, Job) error {
		close(started)
		<-release
		return errors.New("boom")
	})
	w.DrainTimeout = 5 * time.Second

	jobID := addDrainJob(t, rdb, "email:send", 1)

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()

	<-started
	cancel()
	close(release)

	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want context.Canceled", err)
	}

	if pending := list(t, rdb, "pending"); len(pending) != 1 || pending[0] != jobID {
		t.Fatalf("pending = %v, want [%s]", pending, jobID)
	}
	if hash := jobHash(t, rdb, jobID); hash["attempts"] != "1" {
		t.Fatalf("attempts = %q, want 1 (not refunded)", hash["attempts"])
	}
}

func TestDrainHardDeadlineReleases(t *testing.T) {
	started := make(chan struct{})

	w, rdb, _ := newRetryTestWorker(t, func(ctx context.Context, _ Job) error {
		close(started)
		<-ctx.Done()
		return ctx.Err()
	})
	w.DrainTimeout = 100 * time.Millisecond

	jobID := addDrainJob(t, rdb, "email:send", 0)

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()

	<-started
	start := time.Now()
	cancel()

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run = %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not stop")
	}
	if elapsed := time.Since(start); elapsed < w.DrainTimeout/2 {
		t.Fatalf("Run returned after %s, want it to wait for the drain window", elapsed)
	}

	if pending := list(t, rdb, "pending"); len(pending) != 1 || pending[0] != jobID {
		t.Fatalf("pending = %v, want [%s]", pending, jobID)
	}
	if hash := jobHash(t, rdb, jobID); hash["attempts"] != "0" {
		t.Fatalf("attempts = %q, want 0 (refunded)", hash["attempts"])
	}
}

func TestDrainZeroCancelsImmediately(t *testing.T) {
	started := make(chan struct{})

	w, rdb, _ := newRetryTestWorker(t, func(ctx context.Context, _ Job) error {
		close(started)
		<-ctx.Done()
		return ctx.Err()
	})
	// DrainTimeout is zero, the default: handlers are cancelled at once.

	jobID := addDrainJob(t, rdb, "email:send", 0)

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()

	<-started
	cancel()

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run = %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not stop")
	}

	if pending := list(t, rdb, "pending"); len(pending) != 1 || pending[0] != jobID {
		t.Fatalf("pending = %v, want [%s]", pending, jobID)
	}
	if hash := jobHash(t, rdb, jobID); hash["attempts"] != "0" {
		t.Fatalf("attempts = %q, want 0 (refunded)", hash["attempts"])
	}
}

func TestDrainDoesNotClaimNewJobs(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})

	w, rdb, _ := newRetryTestWorker(t, func(_ context.Context, job Job) error {
		if job.Description == "first" {
			close(started)
			<-release
		}
		return nil
	})
	w.DrainTimeout = 5 * time.Second

	firstID := addDrainJob(t, rdb, "first", 0)

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()

	<-started
	cancel()

	// The worker must stop claiming as soon as shutdown begins, even though it
	// is still draining the first job.
	time.Sleep(50 * time.Millisecond)
	secondID := addDrainJob(t, rdb, "second", 0)

	close(release)
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want context.Canceled", err)
	}

	if pending := list(t, rdb, "pending"); len(pending) != 1 || pending[0] != secondID {
		t.Fatalf("pending = %v, want [%s]", pending, secondID)
	}
	if completed := list(t, rdb, "completed"); len(completed) != 1 || completed[0] != firstID {
		t.Fatalf("completed = %v, want [%s]", completed, firstID)
	}
}
