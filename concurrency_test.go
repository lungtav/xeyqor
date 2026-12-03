package xeyqor

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

// TestWorkersClaimEachJobOnce runs several workers against one queue and
// checks that every job is delivered exactly once.
func TestWorkersClaimEachJobOnce(t *testing.T) {
	const (
		workers = 4
		jobs    = 200
	)

	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })

	var (
		mu   sync.Mutex
		seen = make(map[string]int)
	)
	handler := func(_ context.Context, job Job) error {
		mu.Lock()
		seen[job.ID]++
		mu.Unlock()
		return nil
	}

	queue, err := NewQueue(t.Context(), QueueConfig{Name: "emails", Redis: rdb})
	if err != nil {
		t.Fatalf("new queue: %v", err)
	}
	for i := 0; i < jobs; i++ {
		if _, err := queue.Add(t.Context(), Job{Description: "email:send"}); err != nil {
			t.Fatalf("add %d: %v", i, err)
		}
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	done := make(chan error, workers)
	for i := 0; i < workers; i++ {
		w, err := NewWorker(t.Context(), WorkerConfig{
			Name:        "emails",
			Redis:       rdb,
			Concurrency: 2,
			Handler:     handler,
		})
		if err != nil {
			t.Fatalf("new worker %d: %v", i, err)
		}
		go func() { done <- w.Run(ctx) }()
	}

	// Wait for every job to complete.
	deadline := time.Now().Add(10 * time.Second)
	for {
		completed, err := rdb.LLen(ctx, testPrefix+"completed").Result()
		if err != nil {
			t.Fatalf("count completed: %v", err)
		}
		if completed == jobs {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("completed %d/%d jobs", completed, jobs)
		}
		time.Sleep(5 * time.Millisecond)
	}

	cancel()
	for i := 0; i < workers; i++ {
		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("worker returned %v, want context.Canceled", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("worker did not stop")
		}
	}

	mu.Lock()
	defer mu.Unlock()
	if len(seen) != jobs {
		t.Fatalf("handler saw %d distinct jobs, want %d", len(seen), jobs)
	}
	for id, count := range seen {
		if count != 1 {
			t.Fatalf("job %s was delivered %d times, want 1", id, count)
		}
	}

	completed := list(t, rdb, "completed")
	if len(completed) != jobs {
		t.Fatalf("completed = %d, want %d", len(completed), jobs)
	}
	if unique := uniqueCount(completed); unique != jobs {
		t.Fatalf("completed has %d unique jobs, want %d", unique, jobs)
	}
	for _, key := range []string{"pending", "running", "retry", "dead"} {
		if got := len(list(t, rdb, key)); got != 0 {
			t.Fatalf("%s = %d, want 0", key, got)
		}
	}
}

func uniqueCount(values []string) int {
	seen := make(map[string]struct{}, len(values))
	for _, v := range values {
		seen[v] = struct{}{}
	}
	return len(seen)
}
