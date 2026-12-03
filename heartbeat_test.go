package xeyqor

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func TestHeartbeatRenewsLease(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})

	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })

	w, err := NewWorker(t.Context(), WorkerConfig{
		Name:  "emails",
		Redis: rdb,
		Handler: func(context.Context, Job) error {
			close(started)
			<-release
			return nil
		},
		// Short renewal so the test does not wait seconds for a heartbeat.
		LeaseDuration: 5 * time.Second,
		LeaseRenewal:  20 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("new worker: %v", err)
	}

	queue, err := NewQueue(t.Context(), QueueConfig{Name: "emails", Redis: rdb})
	if err != nil {
		t.Fatalf("new queue: %v", err)
	}
	if _, err := queue.Add(t.Context(), Job{Description: "email:send", MaxRetries: 1}); err != nil {
		t.Fatalf("add: %v", err)
	}

	job, err := w.claim(t.Context(), "worker-1")
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	initial, err := rdb.ZScore(t.Context(), testPrefix+"leases", job.ID).Result()
	if err != nil {
		t.Fatalf("read initial lease: %v", err)
	}

	done := make(chan error, 1)
	go func() { done <- w.process(t.Context(), job) }()

	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("handler did not start")
	}

	// The heartbeat must push the expiry forward while the handler is running.
	deadline := time.Now().Add(5 * time.Second)
	for {
		score, err := rdb.ZScore(t.Context(), testPrefix+"leases", job.ID).Result()
		if err != nil {
			t.Fatalf("read renewed lease: %v", err)
		}
		if score > initial {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("lease was not renewed: still %f", score)
		}
		time.Sleep(5 * time.Millisecond)
	}

	close(release)
	if err := <-done; err != nil {
		t.Fatalf("process: %v", err)
	}

	// Completion clears the lease; nothing is left for the reaper to steal.
	if _, err := rdb.ZScore(t.Context(), testPrefix+"leases", job.ID).Result(); !errors.Is(err, redis.Nil) {
		t.Fatalf("lease still exists after completion: %v", err)
	}
	if completed := list(t, rdb, "completed"); len(completed) != 1 || completed[0] != job.ID {
		t.Fatalf("completed = %v, want [%s]", completed, job.ID)
	}
}
