package xeyqor

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestJobTimeoutDeadLetters(t *testing.T) {
	w, rdb, _ := newRetryTestWorker(t, func(ctx context.Context, _ Job) error {
		<-ctx.Done()
		return ctx.Err()
	})
	w.JobTimeout = 20 * time.Millisecond
	sink := &metricSink{}
	w.OnMetric = sink.add

	job := enqueueAndClaim(t, w, rdb, 0)

	err := w.process(t.Context(), job)
	if err == nil {
		t.Fatal("process returned nil for a timed out job")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("process error = %v, want context.DeadlineExceeded", err)
	}

	if dead := list(t, rdb, "dead"); len(dead) != 1 || dead[0] != job.ID {
		t.Fatalf("dead = %v, want [%s]", dead, job.ID)
	}
	if hash := jobHash(t, rdb, job.ID); hash["attempts"] != "1" {
		t.Fatalf("attempts = %q, want 1", hash["attempts"])
	}
	if got := sink.sum(MetricJobsTimedOut, MetricCounter); got != 1 {
		t.Fatalf("%s = %v, want 1", MetricJobsTimedOut, got)
	}
	if got := sink.sum(MetricJobsTimeoutStuck, MetricCounter); got != 0 {
		t.Fatalf("%s = %v, want 0", MetricJobsTimeoutStuck, got)
	}
}

func TestJobTimeoutRequeues(t *testing.T) {
	w, rdb, _ := newRetryTestWorker(t, func(ctx context.Context, _ Job) error {
		<-ctx.Done()
		return ctx.Err()
	})
	w.JobTimeout = 20 * time.Millisecond
	sink := &metricSink{}
	w.OnMetric = sink.add

	job := enqueueAndClaim(t, w, rdb, 2)

	if err := w.process(t.Context(), job); err == nil {
		t.Fatal("process returned nil for a timed out job")
	}

	if pending := list(t, rdb, "pending"); len(pending) != 1 || pending[0] != job.ID {
		t.Fatalf("pending = %v, want [%s]", pending, job.ID)
	}
	hash := jobHash(t, rdb, job.ID)
	if hash["status"] != "pending" {
		t.Fatalf("status = %q, want pending", hash["status"])
	}
	if hash["attempts"] != "1" {
		t.Fatalf("attempts = %q, want 1", hash["attempts"])
	}
	if got := sink.sum(MetricJobsTimedOut, MetricCounter); got != 1 {
		t.Fatalf("%s = %v, want 1", MetricJobsTimedOut, got)
	}
}

func TestJobTimeoutShutdownWins(t *testing.T) {
	started := make(chan struct{})
	w, rdb, _ := newRetryTestWorker(t, func(ctx context.Context, _ Job) error {
		close(started)
		<-ctx.Done()
		return ctx.Err()
	})
	w.JobTimeout = 5 * time.Second
	sink := &metricSink{}
	w.OnMetric = sink.add

	job := enqueueAndClaim(t, w, rdb, 2)

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- w.process(ctx, job) }()

	<-started
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("process: %v", err)
	}

	if pending := list(t, rdb, "pending"); len(pending) != 1 || pending[0] != job.ID {
		t.Fatalf("pending = %v, want [%s]", pending, job.ID)
	}
	if hash := jobHash(t, rdb, job.ID); hash["attempts"] != "0" {
		t.Fatalf("attempts = %q, want 0 (refunded)", hash["attempts"])
	}
	if got := sink.sum(MetricJobsTimedOut, MetricCounter); got != 0 {
		t.Fatalf("%s = %v, want 0", MetricJobsTimedOut, got)
	}
}

func TestJobTimeoutAbandonsStuckHandler(t *testing.T) {
	release := make(chan struct{})
	defer close(release)

	w, rdb, mr := newRetryTestWorker(t, func(context.Context, Job) error {
		// Ignores cancellation on purpose.
		<-release
		return nil
	})
	w.JobTimeout = 20 * time.Millisecond
	sink := &metricSink{}
	w.OnMetric = sink.add

	job := enqueueAndClaim(t, w, rdb, 2)

	start := time.Now()
	err := w.process(t.Context(), job)
	if err == nil {
		t.Fatal("process returned nil for a stuck handler")
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("process took %s, want it to abandon promptly", elapsed)
	}
	if got := sink.sum(MetricJobsTimeoutStuck, MetricCounter); got != 1 {
		t.Fatalf("%s = %v, want 1", MetricJobsTimeoutStuck, got)
	}
	if got := sink.sum(MetricJobsTimedOut, MetricCounter); got != 0 {
		t.Fatalf("%s = %v, want 0", MetricJobsTimedOut, got)
	}

	// The abandoned job is left in running for the reaper to recover.
	if running := list(t, rdb, "running"); len(running) != 1 || running[0] != job.ID {
		t.Fatalf("running = %v, want [%s]", running, job.ID)
	}

	mr.SetTime(time.Now().Add(time.Minute))
	if err := w.reapOnce(t.Context()); err != nil {
		t.Fatalf("reap: %v", err)
	}
	if pending := list(t, rdb, "pending"); len(pending) != 1 || pending[0] != job.ID {
		t.Fatalf("pending = %v, want [%s]", pending, job.ID)
	}
	if hash := jobHash(t, rdb, job.ID); hash["attempts"] != "1" {
		t.Fatalf("attempts = %q, want 1", hash["attempts"])
	}
}

func TestJobTimeoutDoesNotAffectFastHandler(t *testing.T) {
	w, rdb, _ := newRetryTestWorker(t, nil)
	w.JobTimeout = time.Second
	sink := &metricSink{}
	w.OnMetric = sink.add

	job := enqueueAndClaim(t, w, rdb, 0)
	if err := w.process(t.Context(), job); err != nil {
		t.Fatalf("process: %v", err)
	}

	if completed := list(t, rdb, "completed"); len(completed) != 1 || completed[0] != job.ID {
		t.Fatalf("completed = %v, want [%s]", completed, job.ID)
	}
	if got := sink.sum(MetricJobsTimedOut, MetricCounter); got != 0 {
		t.Fatalf("%s = %v, want 0", MetricJobsTimedOut, got)
	}
	if got := sink.sum(MetricJobsTimeoutStuck, MetricCounter); got != 0 {
		t.Fatalf("%s = %v, want 0", MetricJobsTimeoutStuck, got)
	}
}
