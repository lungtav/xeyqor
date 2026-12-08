package xeyqor

import (
	"context"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

const maintenanceLockKey = testPrefix + "maintenance_lock"

func newTestWorkerOn(t *testing.T, rdb *redis.Client, cfg WorkerConfig) *Worker {
	t.Helper()

	if cfg.Name == "" {
		cfg.Name = "emails"
	}
	if cfg.Redis == nil {
		cfg.Redis = rdb
	}
	if cfg.Handler == nil {
		cfg.Handler = func(context.Context, Job) error { return nil }
	}

	w, err := NewWorker(t.Context(), cfg)
	if err != nil {
		t.Fatalf("new worker: %v", err)
	}
	return w
}

func waitForCondition(t *testing.T, timeout time.Duration, condition func() bool) {
	t.Helper()

	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("condition was not met before the deadline")
}

func TestMaintenanceLockHasOneLeader(t *testing.T) {
	_, rdb, _ := newRetryTestWorker(t, nil)
	ctx := t.Context()

	first := newTestWorkerOn(t, rdb, WorkerConfig{})
	second := newTestWorkerOn(t, rdb, WorkerConfig{})

	lead, err := first.renewMaintenanceLock(ctx, "first", 5*time.Second)
	if err != nil || !lead {
		t.Fatalf("first acquire = %v, %v; want true, nil", lead, err)
	}

	lead, err = second.renewMaintenanceLock(ctx, "second", 5*time.Second)
	if err != nil {
		t.Fatalf("second acquire: %v", err)
	}
	if lead {
		t.Fatal("second worker acquired the lock while the first held it")
	}

	lead, err = first.renewMaintenanceLock(ctx, "first", 5*time.Second)
	if err != nil || !lead {
		t.Fatalf("first renew = %v, %v; want true, nil", lead, err)
	}

	if err := first.releaseMaintenanceLock(ctx, "first"); err != nil {
		t.Fatalf("release: %v", err)
	}

	lead, err = second.renewMaintenanceLock(ctx, "second", 5*time.Second)
	if err != nil || !lead {
		t.Fatalf("second acquire after release = %v, %v; want true, nil", lead, err)
	}
}

func TestMaintenanceLockExpiresForFailover(t *testing.T) {
	_, rdb, mr := newRetryTestWorker(t, nil)
	ctx := t.Context()

	first := newTestWorkerOn(t, rdb, WorkerConfig{})
	second := newTestWorkerOn(t, rdb, WorkerConfig{})

	lead, err := first.renewMaintenanceLock(ctx, "first", 5*time.Second)
	if err != nil || !lead {
		t.Fatalf("first acquire = %v, %v; want true, nil", lead, err)
	}

	mr.FastForward(6 * time.Second)

	lead, err = second.renewMaintenanceLock(ctx, "second", 5*time.Second)
	if err != nil || !lead {
		t.Fatalf("second acquire after expiry = %v, %v; want true, nil", lead, err)
	}
}

func TestMaintenanceElectionOnlyLeaderPromotes(t *testing.T) {
	w, rdb, mr := newRetryTestWorker(t, nil)
	w.MaintenanceElection = true
	sink := &metricSink{}
	w.OnMetric = sink.add

	ctx := t.Context()
	now := time.Now()
	mr.SetTime(now)

	queue, err := NewQueue(ctx, QueueConfig{Name: "emails", Redis: rdb})
	if err != nil {
		t.Fatalf("new queue: %v", err)
	}
	if _, err := queue.AddAfter(ctx, Job{Description: "email:send"}, time.Second); err != nil {
		t.Fatalf("add after: %v", err)
	}

	// Another worker holds maintenance. The loop must stay a follower.
	if err := rdb.Set(ctx, maintenanceLockKey, "other", 10*time.Second).Err(); err != nil {
		t.Fatalf("hold lock: %v", err)
	}

	// Make the delayed job due without expiring the lock.
	mr.SetTime(now.Add(2 * time.Second))

	loopCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		w.maintenanceLoop(loopCtx, 20*time.Millisecond, 20*time.Millisecond)
	}()

	waitForCondition(t, time.Second, func() bool {
		metric, ok := sink.last(MetricMaintenanceLeader, MetricGauge)
		return ok && metric.Value == 0
	})

	if scheduled, err := rdb.ZCard(ctx, testPrefix+"scheduled").Result(); err != nil {
		t.Fatalf("count scheduled: %v", err)
	} else if scheduled != 1 {
		t.Fatalf("scheduled = %d, want 1 while a follower", scheduled)
	}
	if pending := list(t, rdb, "pending"); len(pending) != 0 {
		t.Fatalf("pending = %v, want empty while a follower", pending)
	}

	// Once the other worker goes away, this one takes over and promotes.
	if err := rdb.Del(ctx, maintenanceLockKey).Err(); err != nil {
		t.Fatalf("release external lock: %v", err)
	}

	waitForCondition(t, time.Second, func() bool {
		scheduled, _ := rdb.ZCard(ctx, testPrefix+"scheduled").Result()
		return scheduled == 0
	})

	if pending := list(t, rdb, "pending"); len(pending) != 1 {
		t.Fatalf("pending = %v, want one promoted job", pending)
	}
	if metric, ok := sink.last(MetricMaintenanceLeader, MetricGauge); !ok || metric.Value != 1 {
		t.Fatalf("%s = %+v, want 1 after takeover", MetricMaintenanceLeader, metric)
	}

	cancel()
	<-done

	if exists, err := rdb.Exists(ctx, maintenanceLockKey).Result(); err != nil {
		t.Fatalf("check released lock: %v", err)
	} else if exists != 0 {
		t.Fatal("maintenance lock still exists after the loop stopped")
	}
}

func TestMaintenanceElectionOnlyLeaderReaps(t *testing.T) {
	w, rdb, _ := newRetryTestWorker(t, nil)
	w.MaintenanceElection = true
	sink := &metricSink{}
	w.OnMetric = sink.add

	ctx := t.Context()
	job := enqueueAndClaim(t, w, rdb, 1)

	// Force the lease into the past directly. Advancing miniredis time would
	// also expire the maintenance lock used by this test.
	if err := rdb.ZAdd(ctx, testPrefix+"leases", redis.Z{
		Score:  float64(time.Now().Add(-time.Minute).UnixMilli()),
		Member: job.ID,
	}).Err(); err != nil {
		t.Fatalf("expire lease: %v", err)
	}

	if err := rdb.Set(ctx, maintenanceLockKey, "other", 10*time.Second).Err(); err != nil {
		t.Fatalf("hold lock: %v", err)
	}

	loopCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		w.maintenanceLoop(loopCtx, 20*time.Millisecond, 20*time.Millisecond)
	}()

	waitForCondition(t, time.Second, func() bool {
		metric, ok := sink.last(MetricMaintenanceLeader, MetricGauge)
		return ok && metric.Value == 0
	})

	if running := list(t, rdb, "running"); len(running) != 1 {
		t.Fatalf("running = %v, want the job still in flight while a follower", running)
	}
	if hash := jobHash(t, rdb, job.ID); hash["status"] != "running" {
		t.Fatalf("status = %q, want running while a follower", hash["status"])
	}

	if err := rdb.Del(ctx, maintenanceLockKey).Err(); err != nil {
		t.Fatalf("release external lock: %v", err)
	}

	waitForCondition(t, time.Second, func() bool {
		status, _ := rdb.HGet(ctx, testPrefix+"job:"+job.ID, "status").Result()
		return status == "pending"
	})

	if pending := list(t, rdb, "pending"); len(pending) != 1 || pending[0] != job.ID {
		t.Fatalf("pending = %v, want [%s]", pending, job.ID)
	}
	if got := sink.sum(MetricJobsReaped, MetricCounter); got != 1 {
		t.Fatalf("%s = %v, want 1", MetricJobsReaped, got)
	}

	cancel()
	<-done
}
