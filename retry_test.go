package xeyqor

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"sync/atomic"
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

func TestClaimSetsInitialLease(t *testing.T) {
	w, rdb, mr := newRetryTestWorker(t, nil)
	ctx := t.Context()

	now := time.Now()
	mr.SetTime(now)

	job := enqueueAndClaim(t, w, rdb, 2)

	score, err := rdb.ZScore(ctx, testPrefix+"leases", job.ID).Result()
	if err != nil {
		t.Fatalf("read lease: %v", err)
	}
	want := float64(now.UnixMilli() + defaultLeaseDuration.Milliseconds())
	if score != want {
		t.Fatalf("lease expiry = %f, want %f", score, want)
	}
}

func TestClaimSkipsJobWithMissingHash(t *testing.T) {
	w, rdb, _ := newRetryTestWorker(t, nil)
	sink := &metricSink{}
	w.OnMetric = sink.add
	ctx := t.Context()

	queue, err := NewQueue(ctx, QueueConfig{Name: "emails", Redis: rdb})
	if err != nil {
		t.Fatalf("new queue: %v", err)
	}

	orphanID, err := queue.Add(ctx, Job{Description: "orphan", MaxRetries: 1})
	if err != nil {
		t.Fatalf("add orphan: %v", err)
	}
	validID, err := queue.Add(ctx, Job{Description: "valid", MaxRetries: 1})
	if err != nil {
		t.Fatalf("add valid: %v", err)
	}

	if err := rdb.Del(ctx, testPrefix+"job:"+orphanID).Err(); err != nil {
		t.Fatalf("delete orphan hash: %v", err)
	}

	job, err := w.claim(ctx, "worker-1")
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	if job.ID != validID {
		t.Fatalf("claimed %s, want %s", job.ID, validID)
	}

	if pending := list(t, rdb, "pending"); len(pending) != 0 {
		t.Fatalf("pending = %v, want empty", pending)
	}
	if running := list(t, rdb, "running"); len(running) != 1 || running[0] != validID {
		t.Fatalf("running = %v, want [%s]", running, validID)
	}

	if exists, err := rdb.Exists(ctx, testPrefix+"job:"+orphanID).Result(); err != nil || exists != 0 {
		t.Fatalf("orphan hash exists = %d, err = %v; want 0, nil", exists, err)
	}
	if _, err := rdb.ZScore(ctx, testPrefix+"leases", orphanID).Result(); !errors.Is(err, redis.Nil) {
		t.Fatalf("orphan lease still exists: %v", err)
	}
	if orphans := list(t, rdb, "orphaned"); len(orphans) != 1 || orphans[0] != orphanID {
		t.Fatalf("orphaned = %v, want [%s]", orphans, orphanID)
	}
	if got := sink.sum(MetricJobsOrphaned, MetricCounter); got != 1 {
		t.Fatalf("%s = %v, want 1", MetricJobsOrphaned, got)
	}
}

// TestClaimQuarantinesAllOrphans covers the case where every pending entry is
// an orphan. The claim returns no job, but the orphans are still recorded.
func TestClaimQuarantinesAllOrphans(t *testing.T) {
	w, rdb, _ := newRetryTestWorker(t, nil)
	sink := &metricSink{}
	w.OnMetric = sink.add
	ctx := t.Context()

	queue, err := NewQueue(ctx, QueueConfig{Name: "emails", Redis: rdb})
	if err != nil {
		t.Fatalf("new queue: %v", err)
	}

	first, err := queue.Add(ctx, Job{Description: "first"})
	if err != nil {
		t.Fatalf("add first: %v", err)
	}
	second, err := queue.Add(ctx, Job{Description: "second"})
	if err != nil {
		t.Fatalf("add second: %v", err)
	}

	for _, id := range []string{first, second} {
		if err := rdb.Del(ctx, testPrefix+"job:"+id).Err(); err != nil {
			t.Fatalf("delete job hash %s: %v", id, err)
		}
	}

	job, ok, err := w.tryClaim(ctx, "worker-1")
	if err != nil {
		t.Fatalf("try claim: %v", err)
	}
	if ok {
		t.Fatalf("claimed %s, want no job", job.ID)
	}

	orphans := list(t, rdb, "orphaned")
	if len(orphans) != 2 {
		t.Fatalf("orphaned = %v, want two entries", orphans)
	}
	if got := sink.sum(MetricJobsOrphaned, MetricCounter); got != 2 {
		t.Fatalf("%s = %v, want 2", MetricJobsOrphaned, got)
	}
	if pending := list(t, rdb, "pending"); len(pending) != 0 {
		t.Fatalf("pending = %v, want empty", pending)
	}
	if running := list(t, rdb, "running"); len(running) != 0 {
		t.Fatalf("running = %v, want empty", running)
	}
}

func TestRetryRequeuesJob(t *testing.T) {
	w, rdb, _ := newRetryTestWorker(t, nil)
	ctx := t.Context()

	job := enqueueAndClaim(t, w, rdb, 2)
	if job.Attempts != 1 {
		t.Fatalf("attempts after claim = %d, want 1", job.Attempts)
	}

	// Drain the wake token left by enqueue so retry has to raise a new one.
	if err := rdb.Del(ctx, testPrefix+"notifications").Err(); err != nil {
		t.Fatalf("drain notifications: %v", err)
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
	if notificationsAfter != 1 {
		t.Fatalf("notifications = %d, want 1", notificationsAfter)
	}

	hash := jobHash(t, rdb, job.ID)
	if hash["worker_id"] != "" {
		t.Fatalf("worker_id = %q, want empty", hash["worker_id"])
	}
	if hash["attempts"] != "1" {
		t.Fatalf("attempts = %q, want 1", hash["attempts"])
	}
	if hash["status"] != "pending" {
		t.Fatalf("status = %q, want pending", hash["status"])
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
	if hash["dead_at"] == "" || hash["dead_at"] == "0" {
		t.Fatalf("dead_at = %q, want a timestamp", hash["dead_at"])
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

func TestRunRetriesFailedJob(t *testing.T) {
	var calls atomic.Int64
	succeeded := make(chan struct{}, 1)

	w, rdb, _ := newRetryTestWorker(t, func(context.Context, Job) error {
		if calls.Add(1) == 1 {
			return errors.New("boom")
		}
		succeeded <- struct{}{}
		return nil
	})

	queue, err := NewQueue(t.Context(), QueueConfig{Name: "emails", Redis: rdb})
	if err != nil {
		t.Fatalf("new queue: %v", err)
	}
	jobID, err := queue.Add(t.Context(), Job{Description: "email:send", MaxRetries: 1})
	if err != nil {
		t.Fatalf("add: %v", err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()

	select {
	case <-succeeded:
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not retry the failed job")
	}

	// The handler returns before completion is recorded, so wait for it.
	deadline := time.Now().Add(5 * time.Second)
	for {
		completed := list(t, rdb, "completed")
		if len(completed) == 1 && completed[0] == jobID {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("completed = %v, want [%s]", completed, jobID)
		}
		time.Sleep(10 * time.Millisecond)
	}

	if got := calls.Load(); got != 2 {
		t.Fatalf("handler calls = %d, want 2", got)
	}
	hash := jobHash(t, rdb, jobID)
	if hash["attempts"] != "2" {
		t.Fatalf("attempts = %q, want 2", hash["attempts"])
	}
	if hash["status"] != "completed" {
		t.Fatalf("status = %q, want completed", hash["status"])
	}

	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("Run returned %v, want context.Canceled", err)
	}
}

func TestProcessReleasesJobOnShutdown(t *testing.T) {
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

	if err := <-done; err != nil {
		t.Fatalf("process: %v", err)
	}

	if pending := list(t, rdb, "pending"); len(pending) != 1 || pending[0] != job.ID {
		t.Fatalf("pending = %v, want [%s]", pending, job.ID)
	}
	if running := list(t, rdb, "running"); len(running) != 0 {
		t.Fatalf("running = %v, want empty", running)
	}

	leases, err := rdb.ZCard(t.Context(), testPrefix+"leases").Result()
	if err != nil {
		t.Fatalf("count leases: %v", err)
	}
	if leases != 0 {
		t.Fatalf("leases = %d, want 0", leases)
	}

	hash := jobHash(t, rdb, job.ID)
	if hash["attempts"] != "0" {
		t.Fatalf("attempts = %q, want 0 (refunded)", hash["attempts"])
	}
	if hash["status"] != "pending" {
		t.Fatalf("status = %q, want pending", hash["status"])
	}
	if hash["worker_id"] != "" {
		t.Fatalf("worker_id = %q, want empty", hash["worker_id"])
	}
}

func TestReleaseRefundsAttempt(t *testing.T) {
	w, rdb, _ := newRetryTestWorker(t, nil)
	ctx := t.Context()
	job := enqueueAndClaim(t, w, rdb, 2)

	if job.Attempts != 1 {
		t.Fatalf("attempts after claim = %d, want 1", job.Attempts)
	}

	if err := w.release(ctx, job); err != nil {
		t.Fatalf("release: %v", err)
	}

	if pending := list(t, rdb, "pending"); len(pending) != 1 || pending[0] != job.ID {
		t.Fatalf("pending = %v, want [%s]", pending, job.ID)
	}
	if running := list(t, rdb, "running"); len(running) != 0 {
		t.Fatalf("running = %v, want empty", running)
	}

	hash := jobHash(t, rdb, job.ID)
	if hash["attempts"] != "0" {
		t.Fatalf("attempts = %q, want 0", hash["attempts"])
	}
	if hash["status"] != "pending" {
		t.Fatalf("status = %q, want pending", hash["status"])
	}

	// A second release must not refund twice or requeue twice.
	if err := w.release(ctx, job); err == nil {
		t.Fatal("second release succeeded")
	}
	if pending := list(t, rdb, "pending"); len(pending) != 1 {
		t.Fatalf("pending = %v, want one entry", pending)
	}

	again, err := w.claim(ctx, "worker-1")
	if err != nil {
		t.Fatalf("re-claim: %v", err)
	}
	if again.Attempts != 1 {
		t.Fatalf("attempts after re-claim = %d, want 1", again.Attempts)
	}
}

func TestReleaseRejectsExpiredLease(t *testing.T) {
	w, rdb, mr := newRetryTestWorker(t, nil)
	ctx := t.Context()
	job := enqueueAndClaim(t, w, rdb, 2)

	mr.SetTime(time.Now().Add(time.Minute))

	if err := w.release(ctx, job); err == nil {
		t.Fatal("release with an expired lease succeeded")
	}
	if running := list(t, rdb, "running"); len(running) != 1 || running[0] != job.ID {
		t.Fatalf("running = %v, want [%s]", running, job.ID)
	}
	if hash := jobHash(t, rdb, job.ID); hash["attempts"] != "1" {
		t.Fatalf("attempts = %q, want 1 (not refunded)", hash["attempts"])
	}
}

func TestProcessRecoversHandlerPanic(t *testing.T) {
	w, rdb, _ := newRetryTestWorker(t, func(context.Context, Job) error {
		panic("boom")
	})
	ctx := t.Context()
	job := enqueueAndClaim(t, w, rdb, 2)

	err := w.process(ctx, job)
	if err == nil {
		t.Fatal("process returned nil after a panicking handler")
	}
	if !strings.Contains(err.Error(), "panicked") {
		t.Fatalf("process error = %v, want it to mention the panic", err)
	}

	if pending := list(t, rdb, "pending"); len(pending) != 1 || pending[0] != job.ID {
		t.Fatalf("pending = %v, want [%s]", pending, job.ID)
	}
	if running := list(t, rdb, "running"); len(running) != 0 {
		t.Fatalf("running = %v, want empty", running)
	}

	// A panic is a real failure, so the attempt is not refunded.
	if hash := jobHash(t, rdb, job.ID); hash["attempts"] != "1" {
		t.Fatalf("attempts = %q, want 1", hash["attempts"])
	}
}

func TestProcessCompletesHandlerSuccessDuringShutdown(t *testing.T) {
	w, rdb, _ := newRetryTestWorker(t, nil)
	ctx := t.Context()

	// With an already cancelled context the heartbeat and the handler are
	// ready together, so select picks a branch at random. A success must be
	// recorded whichever branch wins.
	for i := range 20 {
		job := enqueueAndClaim(t, w, rdb, 0)

		runCtx, cancel := context.WithCancel(ctx)
		cancel()

		if err := w.process(runCtx, job); err != nil {
			t.Fatalf("iteration %d: process: %v", i, err)
		}
	}

	if completed := list(t, rdb, "completed"); len(completed) != 20 {
		t.Fatalf("completed = %d jobs, want 20", len(completed))
	}
}

func TestClaimStopsOnCancel(t *testing.T) {
	w, _, _ := newRetryTestWorker(t, nil)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	if _, err := w.claim(ctx, "worker-1"); !errors.Is(err, context.Canceled) {
		t.Fatalf("claim error = %v, want context.Canceled", err)
	}
}

func TestRunStopsWhenIdle(t *testing.T) {
	w, _, _ := newRetryTestWorker(t, nil)

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()

	// Let Run reach the blocking read on the notification list.
	time.Sleep(100 * time.Millisecond)
	cancel()

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run returned %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not stop after cancellation")
	}
}

func TestRunReportsJobError(t *testing.T) {
	cause := errors.New("boom")
	w, rdb, _ := newRetryTestWorker(t, func(context.Context, Job) error {
		return cause
	})
	reported := make(chan error, 1)
	w.OnError = func(err error) { reported <- err }

	queue, err := NewQueue(t.Context(), QueueConfig{Name: "emails", Redis: rdb})
	if err != nil {
		t.Fatalf("new queue: %v", err)
	}
	jobID, err := queue.Add(t.Context(), Job{Description: "email:send"})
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
		if !errors.Is(err, cause) {
			t.Fatalf("reported %v, want it to wrap the handler error", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not report the job error")
	}

	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("Run returned %v, want context.Canceled", err)
	}
}

func TestRunDoesNotReportShutdownRelease(t *testing.T) {
	started := make(chan struct{})
	w, rdb, _ := newRetryTestWorker(t, func(ctx context.Context, _ Job) error {
		close(started)
		<-ctx.Done()
		return ctx.Err()
	})
	reported := make(chan error, 1)
	w.OnError = func(err error) { reported <- err }

	queue, err := NewQueue(t.Context(), QueueConfig{Name: "emails", Redis: rdb})
	if err != nil {
		t.Fatalf("new queue: %v", err)
	}
	if _, err := queue.Add(t.Context(), Job{Description: "email:send"}); err != nil {
		t.Fatalf("add: %v", err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()

	<-started
	cancel()

	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("Run returned %v, want context.Canceled", err)
	}
	select {
	case err := <-reported:
		t.Fatalf("unexpected report for a released job: %v", err)
	default:
	}
}

func TestJobStatusTransitions(t *testing.T) {
	w, rdb, _ := newRetryTestWorker(t, nil)
	ctx := t.Context()

	queue, err := NewQueue(ctx, QueueConfig{Name: "emails", Redis: rdb})
	if err != nil {
		t.Fatalf("new queue: %v", err)
	}
	jobID, err := queue.Add(ctx, Job{Description: "email:send"})
	if err != nil {
		t.Fatalf("add: %v", err)
	}
	if hash := jobHash(t, rdb, jobID); hash["status"] != "pending" {
		t.Fatalf("status after add = %q, want pending", hash["status"])
	}

	job, err := w.claim(ctx, "worker-1")
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	if job.Status != "running" {
		t.Fatalf("claimed status = %q, want running", job.Status)
	}
	if hash := jobHash(t, rdb, job.ID); hash["status"] != "running" {
		t.Fatalf("status after claim = %q, want running", hash["status"])
	}

	if err := w.complete(ctx, job.ID, job.WorkerID, job.FencingToken); err != nil {
		t.Fatalf("complete: %v", err)
	}
	hash := jobHash(t, rdb, job.ID)
	if hash["status"] != "completed" {
		t.Fatalf("status after complete = %q, want completed", hash["status"])
	}
	completedAt, err := strconv.ParseInt(hash["completed_at"], 10, 64)
	if err != nil || completedAt <= 0 {
		t.Fatalf("completed_at = %q, want a timestamp", hash["completed_at"])
	}
}
