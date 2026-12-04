package xeyqor

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestRetryPolicyDelay(t *testing.T) {
	tests := []struct {
		name     string
		policy   RetryPolicy
		attempts int64
		want     int64
	}{
		{name: "none", policy: RetryPolicy{}, attempts: 3, want: 0},
		{name: "constant", policy: RetryPolicy{Backoff: BackoffConstant, BaseDelayMs: 500}, attempts: 3, want: 500},
		{name: "linear", policy: RetryPolicy{Backoff: BackoffLinear, BaseDelayMs: 500}, attempts: 3, want: 1500},
		{name: "exponential", policy: RetryPolicy{Backoff: BackoffExponential, BaseDelayMs: 500}, attempts: 4, want: 4000},
		{name: "capped", policy: RetryPolicy{Backoff: BackoffExponential, BaseDelayMs: 500, MaxDelayMs: 3000}, attempts: 4, want: 3000},
		{name: "attempt zero", policy: RetryPolicy{Backoff: BackoffLinear, BaseDelayMs: 500}, attempts: 0, want: 500},
		{name: "overflow", policy: RetryPolicy{Backoff: BackoffExponential, BaseDelayMs: 1}, attempts: 100, want: maxDelayMs},
		{name: "capped overflow", policy: RetryPolicy{Backoff: BackoffExponential, BaseDelayMs: 1, MaxDelayMs: 60000}, attempts: 100, want: 60000},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.policy.delay(tt.attempts); got != tt.want {
				t.Fatalf("delay(%d) = %d, want %d", tt.attempts, got, tt.want)
			}
		})
	}
}

func TestRetrySchedulesBackoff(t *testing.T) {
	w, rdb, mr := newRetryTestWorker(t, nil)
	w.Retry = RetryPolicy{Backoff: BackoffConstant, BaseDelayMs: 5000}
	ctx := t.Context()
	job := enqueueAndClaim(t, w, rdb, 2)

	now := time.Now()
	mr.SetTime(now)

	if err := w.retry(ctx, job); err != nil {
		t.Fatalf("retry: %v", err)
	}

	if pending := list(t, rdb, "pending"); len(pending) != 0 {
		t.Fatalf("pending = %v, want empty while the retry is delayed", pending)
	}

	score, err := rdb.ZScore(ctx, testPrefix+"retry", job.ID).Result()
	if err != nil {
		t.Fatalf("read retry score: %v", err)
	}
	want := float64(now.UnixMilli() + 5000)
	if score != want {
		t.Fatalf("retry score = %f, want %f", score, want)
	}

	hash := jobHash(t, rdb, job.ID)
	if hash["status"] != "pending" {
		t.Fatalf("status = %q, want pending", hash["status"])
	}
	if hash["worker_id"] != "" {
		t.Fatalf("worker_id = %q, want empty", hash["worker_id"])
	}
}

func TestPromoteDueRetry(t *testing.T) {
	w, rdb, mr := newRetryTestWorker(t, nil)
	w.Retry = RetryPolicy{Backoff: BackoffConstant, BaseDelayMs: 5000}
	ctx := t.Context()
	job := enqueueAndClaim(t, w, rdb, 2)

	now := time.Now()
	mr.SetTime(now)

	if err := w.retry(ctx, job); err != nil {
		t.Fatalf("retry: %v", err)
	}

	moved, err := w.promoteOnce(ctx)
	if err != nil {
		t.Fatalf("promote before due: %v", err)
	}
	if moved != 0 {
		t.Fatalf("moved = %d, want 0 before the retry is due", moved)
	}
	if pending := list(t, rdb, "pending"); len(pending) != 0 {
		t.Fatalf("pending = %v, want empty", pending)
	}

	mr.SetTime(now.Add(5 * time.Second))

	moved, err = w.promoteOnce(ctx)
	if err != nil {
		t.Fatalf("promote: %v", err)
	}
	if moved != 1 {
		t.Fatalf("moved = %d, want 1", moved)
	}
	if pending := list(t, rdb, "pending"); len(pending) != 1 || pending[0] != job.ID {
		t.Fatalf("pending = %v, want [%s]", pending, job.ID)
	}
	if _, err := rdb.ZScore(ctx, testPrefix+"retry", job.ID).Result(); !errors.Is(err, redis.Nil) {
		t.Fatalf("retry entry still exists: %v", err)
	}
}

func TestReapSchedulesBackoff(t *testing.T) {
	w, rdb, mr := newRetryTestWorker(t, nil)
	w.Retry = RetryPolicy{Backoff: BackoffConstant, BaseDelayMs: 5000}
	ctx := t.Context()
	job := enqueueAndClaim(t, w, rdb, 2)

	now := time.Now()
	mr.SetTime(now.Add(time.Minute))

	if err := w.reapOnce(ctx); err != nil {
		t.Fatalf("reap: %v", err)
	}

	if pending := list(t, rdb, "pending"); len(pending) != 0 {
		t.Fatalf("pending = %v, want empty while the retry is delayed", pending)
	}

	score, err := rdb.ZScore(ctx, testPrefix+"retry", job.ID).Result()
	if err != nil {
		t.Fatalf("read retry score: %v", err)
	}
	want := float64(now.Add(time.Minute).UnixMilli() + 5000)
	if score != want {
		t.Fatalf("retry score = %f, want %f", score, want)
	}
}

func TestRunPromotesDueRetry(t *testing.T) {
	ran := make(chan struct{}, 1)
	w, rdb, mr := newRetryTestWorker(t, func(context.Context, Job) error {
		ran <- struct{}{}
		return nil
	})
	w.Retry = RetryPolicy{Backoff: BackoffConstant, BaseDelayMs: 1000}
	w.ReapInterval = 10 * time.Millisecond

	job := enqueueAndClaim(t, w, rdb, 2)
	if err := w.retry(t.Context(), job); err != nil {
		t.Fatalf("retry: %v", err)
	}

	mr.SetTime(time.Now().Add(2 * time.Second))

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()

	select {
	case <-ran:
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not promote the due retry")
	}

	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("Run returned %v, want context.Canceled", err)
	}
}

func TestRetryPolicyJitterStaysInBounds(t *testing.T) {
	policy := RetryPolicy{Backoff: BackoffConstant, BaseDelayMs: 1000, Jitter: 0.5}
	for i := 0; i < 200; i++ {
		if got := policy.delay(1); got < 500 || got > 1000 {
			t.Fatalf("delay = %d, want within [500, 1000]", got)
		}
	}

	full := RetryPolicy{Backoff: BackoffConstant, BaseDelayMs: 1000, Jitter: 1}
	for i := 0; i < 200; i++ {
		if got := full.delay(1); got < 0 || got > 1000 {
			t.Fatalf("delay = %d, want within [0, 1000]", got)
		}
	}
}

func TestRetryPolicyJitterDoesNotExceedCap(t *testing.T) {
	policy := RetryPolicy{
		Backoff:     BackoffExponential,
		BaseDelayMs: 10_000,
		MaxDelayMs:  1000,
		Jitter:      0.5,
	}
	for i := 0; i < 200; i++ {
		if got := policy.delay(10); got < 500 || got > 1000 {
			t.Fatalf("delay = %d, want within [500, 1000]", got)
		}
	}
}

func TestRetryPolicyJitterZeroIsExact(t *testing.T) {
	policy := RetryPolicy{Backoff: BackoffExponential, BaseDelayMs: 250}
	if got := policy.delay(3); got != 1000 {
		t.Fatalf("delay = %d, want 1000", got)
	}
}

func TestRetryPolicyJitterValidation(t *testing.T) {
	for _, jitter := range []float64{-0.1, 1.1} {
		policy := RetryPolicy{Backoff: BackoffConstant, BaseDelayMs: 1, Jitter: jitter}
		if err := policy.validate(); err == nil {
			t.Fatalf("jitter %v accepted, want error", jitter)
		}
	}
}
