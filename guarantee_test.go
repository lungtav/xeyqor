package xeyqor

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// assertAccountedFor checks that a job is still represented by a job hash and
// sits in exactly one queue container. A job missing from all of them has been
// silently lost.
func assertAccountedFor(t *testing.T, rdb *redis.Client, jobID string) string {
	t.Helper()
	ctx := t.Context()

	exists, err := rdb.Exists(ctx, testPrefix+"job:"+jobID).Result()
	if err != nil {
		t.Fatalf("check job hash: %v", err)
	}
	if exists != 1 {
		t.Fatalf("job hash for %s is missing", jobID)
	}

	var found []string
	for _, key := range []string{"pending", "running", "completed", "dead"} {
		_, err := rdb.LPos(ctx, testPrefix+key, jobID, redis.LPosArgs{}).Result()
		switch {
		case err == nil:
			found = append(found, key)
		case errors.Is(err, redis.Nil):
		default:
			t.Fatalf("search %s: %v", key, err)
		}
	}

	_, err = rdb.ZScore(ctx, testPrefix+"retry", jobID).Result()
	switch {
	case err == nil:
		found = append(found, "retry")
	case errors.Is(err, redis.Nil):
	default:
		t.Fatalf("search retry: %v", err)
	}

	if len(found) != 1 {
		t.Fatalf("job %s is in %v, want exactly one container", jobID, found)
	}
	return found[0]
}

// A crashed worker stops renewing its lease. The reaper must return the job to
// pending while retries remain, and dead-letter it once they are gone.
func TestJobIsAccountedForAfterCrash(t *testing.T) {
	tests := []struct {
		name       string
		maxRetries int64
		want       string
	}{
		{name: "retry budget remains", maxRetries: 1, want: "pending"},
		{name: "retry budget exhausted", maxRetries: 0, want: "dead"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			w, rdb, mr := newRetryTestWorker(t, nil)
			job := enqueueAndClaim(t, w, rdb, tt.maxRetries)

			mr.SetTime(time.Now().Add(time.Minute))

			if err := w.reapOnce(t.Context()); err != nil {
				t.Fatalf("reap: %v", err)
			}

			if got := assertAccountedFor(t, rdb, job.ID); got != tt.want {
				t.Fatalf("job is in %s, want %s", got, tt.want)
			}
			if hash := jobHash(t, rdb, job.ID); hash["status"] != tt.want {
				t.Fatalf("status = %q, want %q", hash["status"], tt.want)
			}
		})
	}
}

// A graceful shutdown hands the job back instead of leaving it in running.
func TestJobIsAccountedForAfterGracefulRelease(t *testing.T) {
	w, rdb, _ := newRetryTestWorker(t, nil)
	job := enqueueAndClaim(t, w, rdb, 0)

	if err := w.release(t.Context(), job); err != nil {
		t.Fatalf("release: %v", err)
	}

	if got := assertAccountedFor(t, rdb, job.ID); got != "pending" {
		t.Fatalf("job is in %s, want pending", got)
	}
	if hash := jobHash(t, rdb, job.ID); hash["attempts"] != "0" {
		t.Fatalf("attempts = %q, want 0 (refunded)", hash["attempts"])
	}
}

// A handler can finish after its lease expired. Completion is rejected, and the
// reaper must recover the job rather than let it vanish.
func TestJobIsAccountedForWhenCompletionIsRejected(t *testing.T) {
	w, rdb, mr := newRetryTestWorker(t, nil)
	job := enqueueAndClaim(t, w, rdb, 1)

	mr.SetTime(time.Now().Add(time.Minute))
	if err := w.complete(t.Context(), job.ID, job.WorkerID, job.FencingToken); err == nil {
		t.Fatal("complete succeeded with an expired lease")
	}

	if got := assertAccountedFor(t, rdb, job.ID); got != "running" {
		t.Fatalf("job is in %s, want running until the reaper runs", got)
	}

	if err := w.reapOnce(t.Context()); err != nil {
		t.Fatalf("reap: %v", err)
	}
	if got := assertAccountedFor(t, rdb, job.ID); got != "pending" {
		t.Fatalf("job is in %s, want pending", got)
	}
}

// A handler that honors its deadline fails normally, so the attempt counts
// against the retry budget and the job is requeued.
func TestJobIsAccountedForAfterHandlerTimeout(t *testing.T) {
	w, rdb, _ := newRetryTestWorker(t, func(ctx context.Context, _ Job) error {
		<-ctx.Done()
		return ctx.Err()
	})
	w.JobTimeout = 25 * time.Millisecond

	job := enqueueAndClaim(t, w, rdb, 1)

	if err := w.process(t.Context(), job); err == nil {
		t.Fatal("process succeeded, want a timeout failure")
	}

	if got := assertAccountedFor(t, rdb, job.ID); got != "pending" {
		t.Fatalf("job is in %s, want pending", got)
	}
}
