package xeyqor

import (
	"strconv"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func newScheduleQueue(t *testing.T, rdb *redis.Client) *Queue {
	t.Helper()

	q, err := NewQueue(t.Context(), QueueConfig{Name: "emails", Redis: rdb})
	if err != nil {
		t.Fatalf("new queue: %v", err)
	}
	return q
}

func TestAddAfterSchedulesJob(t *testing.T) {
	_, rdb, mr := newRetryTestWorker(t, nil)
	ctx := t.Context()
	mr.SetTime(time.Now())

	q := newScheduleQueue(t, rdb)
	const delay = 5 * time.Second

	id, err := q.AddAfter(ctx, Job{Description: "email:send", MaxRetries: 1}, delay)
	if err != nil {
		t.Fatalf("add after: %v", err)
	}

	hash := jobHash(t, rdb, id)
	if hash["status"] != "scheduled" {
		t.Fatalf("status = %q, want scheduled", hash["status"])
	}

	enqueuedAt, err := strconv.ParseInt(hash["enqueued_at"], 10, 64)
	if err != nil {
		t.Fatalf("enqueued_at = %q: %v", hash["enqueued_at"], err)
	}
	want := enqueuedAt + delay.Milliseconds()
	if got := hash["scheduled_at"]; got != strconv.FormatInt(want, 10) {
		t.Fatalf("scheduled_at = %q, want %d", got, want)
	}

	score, err := rdb.ZScore(ctx, testPrefix+"scheduled", id).Result()
	if err != nil {
		t.Fatalf("read scheduled score: %v", err)
	}
	if score != float64(want) {
		t.Fatalf("scheduled score = %f, want %d", score, want)
	}

	if pending := list(t, rdb, "pending"); len(pending) != 0 {
		t.Fatalf("pending = %v, want empty", pending)
	}
	if notifications, err := rdb.LLen(ctx, testPrefix+"notifications").Result(); err != nil {
		t.Fatalf("count notifications: %v", err)
	} else if notifications != 0 {
		t.Fatalf("notifications = %d, want 0", notifications)
	}

	job, err := q.GetJob(ctx, id)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.Status != "scheduled" || job.ScheduledAt != want {
		t.Fatalf("job = %+v, want status scheduled and scheduled_at %d", job, want)
	}
}

func TestAddAfterZeroDelayEnqueuesImmediately(t *testing.T) {
	_, rdb, _ := newRetryTestWorker(t, nil)
	ctx := t.Context()

	q := newScheduleQueue(t, rdb)
	id, err := q.AddAfter(ctx, Job{Description: "email:send"}, 0)
	if err != nil {
		t.Fatalf("add after: %v", err)
	}

	if pending := list(t, rdb, "pending"); len(pending) != 1 || pending[0] != id {
		t.Fatalf("pending = %v, want [%s]", pending, id)
	}
	if scheduled, err := rdb.ZCard(ctx, testPrefix+"scheduled").Result(); err != nil {
		t.Fatalf("count scheduled: %v", err)
	} else if scheduled != 0 {
		t.Fatalf("scheduled = %d, want 0", scheduled)
	}

	hash := jobHash(t, rdb, id)
	if hash["status"] != "pending" {
		t.Fatalf("status = %q, want pending", hash["status"])
	}
	if hash["scheduled_at"] != "0" {
		t.Fatalf("scheduled_at = %q, want 0", hash["scheduled_at"])
	}
	if notifications, err := rdb.LLen(ctx, testPrefix+"notifications").Result(); err != nil {
		t.Fatalf("count notifications: %v", err)
	} else if notifications != 1 {
		t.Fatalf("notifications = %d, want 1", notifications)
	}
}

func TestAddAfterRejectsNegativeDelay(t *testing.T) {
	_, rdb, _ := newRetryTestWorker(t, nil)

	q := newScheduleQueue(t, rdb)
	if _, err := q.AddAfter(t.Context(), Job{Description: "email:send"}, -time.Millisecond); err == nil {
		t.Fatal("negative delay accepted, want error")
	}
}

func TestPromoteDueScheduledJob(t *testing.T) {
	w, rdb, mr := newRetryTestWorker(t, nil)
	ctx := t.Context()
	now := time.Now()
	mr.SetTime(now)

	q := newScheduleQueue(t, rdb)
	id, err := q.AddAfter(ctx, Job{Description: "email:send"}, 5*time.Second)
	if err != nil {
		t.Fatalf("add after: %v", err)
	}

	moved, err := w.promoteOnce(ctx)
	if err != nil {
		t.Fatalf("promote before due: %v", err)
	}
	if moved != 0 {
		t.Fatalf("moved = %d, want 0 before the job is due", moved)
	}
	if scheduled, err := rdb.ZCard(ctx, testPrefix+"scheduled").Result(); err != nil {
		t.Fatalf("count scheduled: %v", err)
	} else if scheduled != 1 {
		t.Fatalf("scheduled = %d, want 1", scheduled)
	}

	mr.SetTime(now.Add(5 * time.Second))

	moved, err = w.promoteOnce(ctx)
	if err != nil {
		t.Fatalf("promote: %v", err)
	}
	if moved != 1 {
		t.Fatalf("moved = %d, want 1", moved)
	}

	if scheduled, err := rdb.ZCard(ctx, testPrefix+"scheduled").Result(); err != nil {
		t.Fatalf("count scheduled: %v", err)
	} else if scheduled != 0 {
		t.Fatalf("scheduled = %d, want 0", scheduled)
	}
	if pending := list(t, rdb, "pending"); len(pending) != 1 || pending[0] != id {
		t.Fatalf("pending = %v, want [%s]", pending, id)
	}
	if hash := jobHash(t, rdb, id); hash["status"] != "pending" {
		t.Fatalf("status = %q, want pending", hash["status"])
	}
	if notifications, err := rdb.LLen(ctx, testPrefix+"notifications").Result(); err != nil {
		t.Fatalf("count notifications: %v", err)
	} else if notifications != 1 {
		t.Fatalf("notifications = %d, want 1", notifications)
	}
}

func TestScheduledJobIsDelivered(t *testing.T) {
	w, rdb, mr := newRetryTestWorker(t, nil)
	ctx := t.Context()
	now := time.Now()
	mr.SetTime(now)

	q := newScheduleQueue(t, rdb)
	id, err := q.AddAfter(ctx, Job{Description: "email:send"}, time.Minute)
	if err != nil {
		t.Fatalf("add after: %v", err)
	}

	if job, ok, err := w.tryClaim(ctx, "worker-1"); err != nil {
		t.Fatalf("claim before due: %v", err)
	} else if ok {
		t.Fatalf("claimed %s before it was due", job.ID)
	}

	mr.SetTime(now.Add(time.Minute))
	if _, err := w.promoteOnce(ctx); err != nil {
		t.Fatalf("promote: %v", err)
	}

	job, ok, err := w.tryClaim(ctx, "worker-1")
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	if !ok || job.ID != id {
		t.Fatalf("claimed %q (ok=%v), want %s", job.ID, ok, id)
	}
	if err := w.process(ctx, job); err != nil {
		t.Fatalf("process: %v", err)
	}

	if completed := list(t, rdb, "completed"); len(completed) != 1 || completed[0] != id {
		t.Fatalf("completed = %v, want [%s]", completed, id)
	}
}

func TestStatsCountsScheduledJobs(t *testing.T) {
	_, rdb, _ := newRetryTestWorker(t, nil)

	q := newScheduleQueue(t, rdb)
	if _, err := q.AddAfter(t.Context(), Job{Description: "email:send"}, time.Hour); err != nil {
		t.Fatalf("add after: %v", err)
	}

	stats, err := q.Stats(t.Context())
	if err != nil {
		t.Fatalf("stats: %v", err)
	}
	if stats.Scheduled != 1 || stats.Pending != 0 || stats.Retry != 0 {
		t.Fatalf("stats = %+v, want only scheduled", stats)
	}
}

func TestMetricsCountScheduledPromotion(t *testing.T) {
	w, rdb, mr := newRetryTestWorker(t, nil)
	sink := &metricSink{}
	w.OnMetric = sink.add

	now := time.Now()
	mr.SetTime(now)

	q := newScheduleQueue(t, rdb)
	if _, err := q.AddAfter(t.Context(), Job{Description: "email:send"}, 5*time.Second); err != nil {
		t.Fatalf("add after: %v", err)
	}

	mr.SetTime(now.Add(5 * time.Second))
	if _, err := w.promoteOnce(t.Context()); err != nil {
		t.Fatalf("promote: %v", err)
	}

	if got := sink.sum(MetricScheduledPromoted, MetricCounter); got != 1 {
		t.Fatalf("%s = %v, want 1", MetricScheduledPromoted, got)
	}
	if got := sink.sum(MetricRetriesPromoted, MetricCounter); got != 0 {
		t.Fatalf("%s = %v, want 0", MetricRetriesPromoted, got)
	}
}

func TestMetricsObserveScheduledGauge(t *testing.T) {
	w, rdb, _ := newRetryTestWorker(t, nil)
	sink := &metricSink{}
	w.OnMetric = sink.add

	q := newScheduleQueue(t, rdb)
	if _, err := q.AddAfter(t.Context(), Job{Description: "email:send"}, time.Hour); err != nil {
		t.Fatalf("add after: %v", err)
	}

	w.observeGauges(t.Context())

	metric, ok := sink.last(MetricScheduledJobs, MetricGauge)
	if !ok || metric.Value != 1 {
		t.Fatalf("%s = %+v, want 1", MetricScheduledJobs, metric)
	}
}

func TestScheduledJobHonorsIdempotency(t *testing.T) {
	_, rdb, _ := newRetryTestWorker(t, nil)
	ctx := t.Context()

	q := newScheduleQueue(t, rdb)
	first, err := q.AddAfter(ctx, Job{Description: "first", IdempotencyKey: "order-1"}, time.Hour)
	if err != nil {
		t.Fatalf("add first: %v", err)
	}
	second, err := q.AddAfter(ctx, Job{Description: "second", IdempotencyKey: "order-1"}, time.Minute)
	if err != nil {
		t.Fatalf("add second: %v", err)
	}
	if first != second {
		t.Fatalf("second job ID = %s, want %s", second, first)
	}
	if scheduled, err := rdb.ZCard(ctx, testPrefix+"scheduled").Result(); err != nil {
		t.Fatalf("count scheduled: %v", err)
	} else if scheduled != 1 {
		t.Fatalf("scheduled = %d, want 1", scheduled)
	}
}
