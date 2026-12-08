//go:build integration

package xeyqor

import (
	"bytes"
	"context"
	"errors"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

// TestIntegration* exercises the Lua scripts and worker loop against a real
// Redis. Run them with -tags integration and XEYQOR_REDIS_ADDR set.
//
// Each test uses a unique queue name and removes only its own keys, so the
// suite never flushes a shared database.

func integrationRedis(t *testing.T) *redis.Client {
	t.Helper()

	addr := os.Getenv("XEYQOR_REDIS_ADDR")
	if addr == "" {
		t.Skip("XEYQOR_REDIS_ADDR is not set; skipping real-Redis integration tests")
	}

	var (
		rdb *redis.Client
		err error
	)
	if strings.Contains(addr, "://") {
		var opts *redis.Options
		opts, err = redis.ParseURL(addr)
		if err == nil {
			rdb = redis.NewClient(opts)
		}
	} else {
		rdb = redis.NewClient(&redis.Options{Addr: addr})
	}
	if err != nil {
		t.Fatalf("parse redis address %q: %v", addr, err)
	}
	t.Cleanup(func() { _ = rdb.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := rdb.Ping(ctx).Err(); err != nil {
		t.Fatalf("ping redis at %q: %v", addr, err)
	}
	return rdb
}

func integrationQueue(t *testing.T, rdb redis.UniversalClient) (*Queue, string) {
	t.Helper()

	name := "it-" + strings.ReplaceAll(uuid.NewString(), "-", "")[:12]
	queue, err := NewQueue(t.Context(), QueueConfig{Name: name, Redis: rdb})
	if err != nil {
		t.Fatalf("new queue: %v", err)
	}

	prefix := "xeyqor:{" + name + "}:"
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		var cursor uint64
		for {
			keys, next, err := rdb.Scan(ctx, cursor, prefix+"*", 100).Result()
			if err != nil {
				t.Logf("clean up %s: %v", prefix, err)
				return
			}
			if len(keys) > 0 {
				if err := rdb.Del(ctx, keys...).Err(); err != nil {
					t.Logf("delete keys for %s: %v", prefix, err)
					return
				}
			}
			cursor = next
			if cursor == 0 {
				return
			}
		}
	})

	return queue, name
}

func integrationWorker(t *testing.T, rdb redis.UniversalClient, name string, cfg WorkerConfig) *Worker {
	t.Helper()

	cfg.Name = name
	cfg.Redis = rdb
	if cfg.Handler == nil {
		cfg.Handler = func(context.Context, Job) error { return nil }
	}

	w, err := NewWorker(t.Context(), cfg)
	if err != nil {
		t.Fatalf("new worker: %v", err)
	}
	return w
}

// integrationRun starts a worker and returns a stop function that cancels it
// and waits for Run to return. The stop function is also registered with the
// test, so calling it early is optional.
func integrationRun(t *testing.T, w *Worker) func() {
	t.Helper()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()

	var (
		once sync.Once
		err  error
	)
	stop := func() {
		once.Do(func() {
			cancel()
			select {
			case err = <-done:
			case <-time.After(15 * time.Second):
				t.Errorf("worker did not stop within 15s")
			}
		})
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Errorf("worker stopped with: %v", err)
		}
	}
	t.Cleanup(stop)
	return stop
}

func integrationWaitFor(t *testing.T, timeout time.Duration, what string, condition func() bool) {
	t.Helper()

	deadline := time.Now().Add(timeout)
	for {
		if condition() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %s waiting for %s", timeout, what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestIntegrationRoundTrip(t *testing.T) {
	rdb := integrationRedis(t)
	queue, name := integrationQueue(t, rdb)
	ctx := t.Context()

	payload := []byte{0x00, 0x01, 0xff, 'h', 'i', '{', '}'}
	id, err := queue.Add(ctx, Job{
		Description:    "email:send",
		Payload:        payload,
		IdempotencyKey: "order-1",
	})
	if err != nil {
		t.Fatalf("add: %v", err)
	}

	duplicate, err := queue.Add(ctx, Job{
		Description:    "email:send",
		Payload:        []byte("different"),
		IdempotencyKey: "order-1",
	})
	if err != nil {
		t.Fatalf("add duplicate: %v", err)
	}
	if duplicate != id {
		t.Fatalf("duplicate id = %s, want %s", duplicate, id)
	}

	stats, err := queue.Stats(ctx)
	if err != nil {
		t.Fatalf("stats: %v", err)
	}
	if stats.Pending != 1 {
		t.Fatalf("pending = %d, want 1 after the duplicate was collapsed", stats.Pending)
	}

	received := make(chan Job, 4)
	w := integrationWorker(t, rdb, name, WorkerConfig{
		Concurrency:   1,
		LeaseDuration: 2 * time.Second,
		LeaseRenewal:  time.Second,
		ReapInterval:  50 * time.Millisecond,
		Handler: func(_ context.Context, job Job) error {
			received <- job
			return nil
		},
	})
	stop := integrationRun(t, w)
	defer stop()

	select {
	case job := <-received:
		if job.ID != id {
			t.Fatalf("handled job = %s, want %s", job.ID, id)
		}
		if !bytes.Equal(job.Payload, payload) {
			t.Fatalf("handled payload = %v, want %v", job.Payload, payload)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("handler was not called within 10s")
	}

	integrationWaitFor(t, 10*time.Second, "job to complete", func() bool {
		job, err := queue.GetJob(context.Background(), id)
		return err == nil && job.Status == "completed"
	})

	job, err := queue.GetJob(ctx, id)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.Attempts != 1 {
		t.Fatalf("attempts = %d, want 1", job.Attempts)
	}
	if !bytes.Equal(job.Payload, payload) {
		t.Fatalf("stored payload = %v, want %v", job.Payload, payload)
	}

	stats, err = queue.Stats(ctx)
	if err != nil {
		t.Fatalf("stats after completion: %v", err)
	}
	if stats.Pending != 0 || stats.Running != 0 || stats.Completed != 1 {
		t.Fatalf("stats = %+v, want pending 0, running 0, completed 1", stats)
	}
}

func TestIntegrationDelayedJob(t *testing.T) {
	rdb := integrationRedis(t)
	queue, name := integrationQueue(t, rdb)
	ctx := t.Context()

	received := make(chan Job, 1)
	w := integrationWorker(t, rdb, name, WorkerConfig{
		Concurrency:   1,
		LeaseDuration: 2 * time.Second,
		LeaseRenewal:  time.Second,
		ReapInterval:  50 * time.Millisecond,
		Handler: func(_ context.Context, job Job) error {
			received <- job
			return nil
		},
	})
	stop := integrationRun(t, w)
	defer stop()

	const delay = 500 * time.Millisecond
	start := time.Now()
	id, err := queue.AddAfter(ctx, Job{Description: "email:send"}, delay)
	if err != nil {
		t.Fatalf("add after: %v", err)
	}

	stats, err := queue.Stats(ctx)
	if err != nil {
		t.Fatalf("stats: %v", err)
	}
	if stats.Scheduled != 1 || stats.Pending != 0 {
		t.Fatalf("stats = %+v, want one scheduled job and nothing pending", stats)
	}

	select {
	case <-received:
		t.Fatal("delayed job ran before its delay")
	case <-time.After(200 * time.Millisecond):
	}

	select {
	case job := <-received:
		if job.ID != id {
			t.Fatalf("handled job = %s, want %s", job.ID, id)
		}
		if elapsed := time.Since(start); elapsed < delay/2 {
			t.Fatalf("job ran after %s, want at least %s", elapsed, delay/2)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("delayed job was not handled within 10s")
	}

	integrationWaitFor(t, 10*time.Second, "delayed job to complete", func() bool {
		job, err := queue.GetJob(context.Background(), id)
		return err == nil && job.Status == "completed"
	})
}

func TestIntegrationRetryThenDeadLetter(t *testing.T) {
	rdb := integrationRedis(t)
	queue, name := integrationQueue(t, rdb)
	ctx := t.Context()

	payload := []byte(`{"order":42}`)
	var calls atomic.Int64
	w := integrationWorker(t, rdb, name, WorkerConfig{
		Concurrency:   1,
		LeaseDuration: 2 * time.Second,
		LeaseRenewal:  time.Second,
		ReapInterval:  50 * time.Millisecond,
		Retry: RetryPolicy{
			Backoff:     BackoffConstant,
			BaseDelayMs: 20,
		},
		Handler: func(context.Context, Job) error {
			calls.Add(1)
			return errors.New("boom")
		},
	})
	stop := integrationRun(t, w)
	defer stop()

	id, err := queue.Add(ctx, Job{
		Description: "order:charge",
		Payload:     payload,
		MaxRetries:  1,
	})
	if err != nil {
		t.Fatalf("add: %v", err)
	}

	integrationWaitFor(t, 10*time.Second, "job to be dead-lettered", func() bool {
		stats, err := queue.Stats(context.Background())
		return err == nil && stats.Dead == 1
	})

	if got := calls.Load(); got != 2 {
		t.Fatalf("handler calls = %d, want 2 (MaxRetries + 1)", got)
	}

	job, err := queue.GetJob(ctx, id)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.Status != "dead" {
		t.Fatalf("status = %q, want dead", job.Status)
	}
	if job.Attempts != 2 {
		t.Fatalf("attempts = %d, want 2", job.Attempts)
	}
	if !bytes.Equal(job.Payload, payload) {
		t.Fatalf("dead payload = %v, want %v", job.Payload, payload)
	}

	dead, err := queue.DeadJobs(ctx, 10, 0)
	if err != nil {
		t.Fatalf("dead jobs: %v", err)
	}
	if len(dead) != 1 || dead[0].ID != id {
		t.Fatalf("dead jobs = %+v, want only %s", dead, id)
	}
}

func TestIntegrationReapsExpiredLease(t *testing.T) {
	rdb := integrationRedis(t)
	queue, name := integrationQueue(t, rdb)
	ctx := t.Context()

	id, err := queue.Add(ctx, Job{Description: "email:send", MaxRetries: 1})
	if err != nil {
		t.Fatalf("add: %v", err)
	}

	// Claim the job but never run it, mimicking a worker that crashes with a
	// job in flight. Its lease expires and the healthy worker must recover it.
	crashed := integrationWorker(t, rdb, name, WorkerConfig{
		Concurrency:   1,
		LeaseDuration: 300 * time.Millisecond,
		LeaseRenewal:  100 * time.Millisecond,
		ReapInterval:  50 * time.Millisecond,
	})
	job, err := crashed.claim(ctx, "crashed-worker")
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	if job.ID != id {
		t.Fatalf("claimed job = %s, want %s", job.ID, id)
	}

	stats, err := queue.Stats(ctx)
	if err != nil {
		t.Fatalf("stats: %v", err)
	}
	if stats.Running != 1 {
		t.Fatalf("running = %d, want 1 after the simulated crash", stats.Running)
	}

	received := make(chan Job, 1)
	healthy := integrationWorker(t, rdb, name, WorkerConfig{
		Concurrency:   1,
		LeaseDuration: 300 * time.Millisecond,
		LeaseRenewal:  100 * time.Millisecond,
		ReapInterval:  50 * time.Millisecond,
		Handler: func(_ context.Context, job Job) error {
			received <- job
			return nil
		},
	})
	stop := integrationRun(t, healthy)
	defer stop()

	select {
	case job := <-received:
		if job.ID != id {
			t.Fatalf("recovered job = %s, want %s", job.ID, id)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("expired lease was not recovered within 10s")
	}

	integrationWaitFor(t, 10*time.Second, "recovered job to complete", func() bool {
		job, err := queue.GetJob(context.Background(), id)
		return err == nil && job.Status == "completed"
	})

	job, err = queue.GetJob(ctx, id)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.Attempts != 2 {
		t.Fatalf("attempts = %d, want 2 (crash consumed the first claim)", job.Attempts)
	}
}

func TestIntegrationMaintenanceElection(t *testing.T) {
	rdb := integrationRedis(t)
	_, name := integrationQueue(t, rdb)
	ctx := t.Context()

	sinkA, sinkB := &metricSink{}, &metricSink{}
	newElector := func(sink *metricSink) *Worker {
		w := integrationWorker(t, rdb, name, WorkerConfig{
			Concurrency:         1,
			LeaseDuration:       2 * time.Second,
			LeaseRenewal:        time.Second,
			ReapInterval:        100 * time.Millisecond,
			MaintenanceElection: true,
		})
		w.OnMetric = sink.add
		return w
	}
	a := newElector(sinkA)
	b := newElector(sinkB)
	stopA := integrationRun(t, a)
	stopB := integrationRun(t, b)
	defer stopA()
	defer stopB()

	lockKey := "xeyqor:{" + name + "}:maintenance_lock"
	integrationWaitFor(t, 10*time.Second, "a maintenance leader and both gauges", func() bool {
		exists, err := rdb.Exists(context.Background(), lockKey).Result()
		if err != nil || exists == 0 {
			return false
		}
		_, aReported := sinkA.last(MetricMaintenanceLeader, MetricGauge)
		_, bReported := sinkB.last(MetricMaintenanceLeader, MetricGauge)
		return aReported && bReported
	})

	leaders := 0
	if metric, ok := sinkA.last(MetricMaintenanceLeader, MetricGauge); ok && metric.Value == 1 {
		leaders++
	}
	if metric, ok := sinkB.last(MetricMaintenanceLeader, MetricGauge); ok && metric.Value == 1 {
		leaders++
	}
	if leaders != 1 {
		t.Fatalf("leaders = %d, want exactly one of the two workers", leaders)
	}

	pttl, err := rdb.PTTL(ctx, lockKey).Result()
	if err != nil {
		t.Fatalf("read lock ttl: %v", err)
	}
	if pttl <= 0 || pttl > 2*time.Second {
		t.Fatalf("lock ttl = %s, want a live ttl no greater than 2s", pttl)
	}

	stopA()
	stopB()

	integrationWaitFor(t, 5*time.Second, "the maintenance lock to be released", func() bool {
		exists, err := rdb.Exists(context.Background(), lockKey).Result()
		return err == nil && exists == 0
	})
}
