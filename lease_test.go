package xeyqor

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func TestClaimUsesConfiguredLease(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })

	w, err := NewWorker(t.Context(), WorkerConfig{
		Name:          "emails",
		Redis:         rdb,
		Handler:       func(context.Context, Job) error { return nil },
		LeaseDuration: 5 * time.Second,
		LeaseRenewal:  time.Second,
	})
	if err != nil {
		t.Fatalf("new worker: %v", err)
	}

	now := time.Now()
	mr.SetTime(now)

	queue, err := NewQueue(t.Context(), QueueConfig{Name: "emails", Redis: rdb})
	if err != nil {
		t.Fatalf("new queue: %v", err)
	}
	if _, err := queue.Add(t.Context(), Job{Description: "email:send"}); err != nil {
		t.Fatalf("add: %v", err)
	}

	job, err := w.claim(t.Context(), "worker-1")
	if err != nil {
		t.Fatalf("claim: %v", err)
	}

	score, err := rdb.ZScore(t.Context(), testPrefix+"leases", job.ID).Result()
	if err != nil {
		t.Fatalf("read lease: %v", err)
	}
	want := float64(now.UnixMilli() + (5 * time.Second).Milliseconds())
	if score != want {
		t.Fatalf("lease expiry = %f, want %f", score, want)
	}
}
