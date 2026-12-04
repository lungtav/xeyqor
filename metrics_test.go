package xeyqor

import (
	"context"
	"sync"
	"testing"
	"time"
)

type metricSink struct {
	mu     sync.Mutex
	values []Metric
}

func (s *metricSink) add(m Metric) {
	s.mu.Lock()
	s.values = append(s.values, m)
	s.mu.Unlock()
}

func (s *metricSink) sum(name string, kind MetricKind) float64 {
	s.mu.Lock()
	defer s.mu.Unlock()

	var total float64
	for _, m := range s.values {
		if m.Name == name && m.Kind == kind {
			total += m.Value
		}
	}
	return total
}

func (s *metricSink) last(name string, kind MetricKind) (Metric, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for i := len(s.values) - 1; i >= 0; i-- {
		if s.values[i].Name == name && s.values[i].Kind == kind {
			return s.values[i], true
		}
	}
	return Metric{}, false
}

func TestMetricsCountSuccessfulJob(t *testing.T) {
	w, rdb, _ := newRetryTestWorker(t, nil)
	sink := &metricSink{}
	w.OnMetric = sink.add

	job := enqueueAndClaim(t, w, rdb, 0)
	if err := w.process(t.Context(), job); err != nil {
		t.Fatalf("process: %v", err)
	}

	if got := sink.sum(MetricJobsClaimed, MetricCounter); got != 1 {
		t.Fatalf("%s = %v, want 1", MetricJobsClaimed, got)
	}
	if got := sink.sum(MetricJobsCompleted, MetricCounter); got != 1 {
		t.Fatalf("%s = %v, want 1", MetricJobsCompleted, got)
	}
}

func TestMetricsCountRetriedAndDeadJobs(t *testing.T) {
	retried, retriedRedis, _ := newRetryTestWorker(t, nil)
	retriedSink := &metricSink{}
	retried.OnMetric = retriedSink.add
	retriedJob := enqueueAndClaim(t, retried, retriedRedis, 2)
	if err := retried.retry(t.Context(), retriedJob); err != nil {
		t.Fatalf("retry: %v", err)
	}
	if got := retriedSink.sum(MetricJobsRetried, MetricCounter); got != 1 {
		t.Fatalf("%s = %v, want 1", MetricJobsRetried, got)
	}
	if got := retriedSink.sum(MetricJobsDead, MetricCounter); got != 0 {
		t.Fatalf("%s = %v, want 0", MetricJobsDead, got)
	}

	dead, deadRedis, _ := newRetryTestWorker(t, nil)
	deadSink := &metricSink{}
	dead.OnMetric = deadSink.add
	deadJob := enqueueAndClaim(t, dead, deadRedis, 0)
	if err := dead.retry(t.Context(), deadJob); err != nil {
		t.Fatalf("retry: %v", err)
	}
	if got := deadSink.sum(MetricJobsRetried, MetricCounter); got != 0 {
		t.Fatalf("%s = %v, want 0", MetricJobsRetried, got)
	}
	if got := deadSink.sum(MetricJobsDead, MetricCounter); got != 1 {
		t.Fatalf("%s = %v, want 1", MetricJobsDead, got)
	}
}

func TestMetricsCountReapedJob(t *testing.T) {
	w, rdb, mr := newRetryTestWorker(t, nil)
	sink := &metricSink{}
	w.OnMetric = sink.add

	enqueueAndClaim(t, w, rdb, 2)
	mr.SetTime(time.Now().Add(time.Minute))

	if err := w.reapOnce(t.Context()); err != nil {
		t.Fatalf("reap: %v", err)
	}
	if got := sink.sum(MetricJobsReaped, MetricCounter); got != 1 {
		t.Fatalf("%s = %v, want 1", MetricJobsReaped, got)
	}
	if got := sink.sum(MetricJobsDead, MetricCounter); got != 0 {
		t.Fatalf("%s = %v, want 0", MetricJobsDead, got)
	}
}

func TestMetricsCountReleasedJob(t *testing.T) {
	started := make(chan struct{})
	w, rdb, _ := newRetryTestWorker(t, func(ctx context.Context, _ Job) error {
		close(started)
		<-ctx.Done()
		return ctx.Err()
	})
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

	if got := sink.sum(MetricJobsReleased, MetricCounter); got != 1 {
		t.Fatalf("%s = %v, want 1", MetricJobsReleased, got)
	}
}

func TestMetricsCountPromotedRetries(t *testing.T) {
	w, rdb, mr := newRetryTestWorker(t, nil)
	w.Retry = RetryPolicy{Backoff: BackoffConstant, BaseDelayMs: 5000}
	sink := &metricSink{}
	w.OnMetric = sink.add

	job := enqueueAndClaim(t, w, rdb, 2)
	if err := w.retry(t.Context(), job); err != nil {
		t.Fatalf("retry: %v", err)
	}

	mr.SetTime(time.Now().Add(10 * time.Second))
	if _, err := w.promoteOnce(t.Context()); err != nil {
		t.Fatalf("promote: %v", err)
	}

	if got := sink.sum(MetricRetriesPromoted, MetricCounter); got != 1 {
		t.Fatalf("%s = %v, want 1", MetricRetriesPromoted, got)
	}
}

func TestMetricsObserveGauges(t *testing.T) {
	w, rdb, _ := newRetryTestWorker(t, nil)
	sink := &metricSink{}
	w.OnMetric = sink.add

	queue, err := NewQueue(t.Context(), QueueConfig{Name: "emails", Redis: rdb})
	if err != nil {
		t.Fatalf("new queue: %v", err)
	}
	for i := 0; i < 3; i++ {
		if _, err := queue.Add(t.Context(), Job{Description: "email:send"}); err != nil {
			t.Fatalf("add %d: %v", i, err)
		}
	}

	w.observeGauges(t.Context())

	pending, ok := sink.last(MetricPendingJobs, MetricGauge)
	if !ok {
		t.Fatalf("%s was not reported", MetricPendingJobs)
	}
	if pending.Value != 3 {
		t.Fatalf("%s = %v, want 3", MetricPendingJobs, pending.Value)
	}

	notifications, ok := sink.last(MetricNotifications, MetricGauge)
	if !ok {
		t.Fatalf("%s was not reported", MetricNotifications)
	}
	if notifications.Value != 1 {
		t.Fatalf("%s = %v, want 1", MetricNotifications, notifications.Value)
	}

	retry, ok := sink.last(MetricRetryJobs, MetricGauge)
	if !ok {
		t.Fatalf("%s was not reported", MetricRetryJobs)
	}
	if retry.Value != 0 {
		t.Fatalf("%s = %v, want 0", MetricRetryJobs, retry.Value)
	}

	age, ok := sink.last(MetricOldestPendingSeconds, MetricGauge)
	if !ok {
		t.Fatalf("%s was not reported", MetricOldestPendingSeconds)
	}
	if age.Value < 0 {
		t.Fatalf("%s = %v, want >= 0", MetricOldestPendingSeconds, age.Value)
	}

	// Once the queue drains the age resets to zero instead of holding its last
	// value.
	for i := 0; i < 3; i++ {
		if _, err := w.claim(t.Context(), "worker-1"); err != nil {
			t.Fatalf("claim %d: %v", i, err)
		}
	}
	w.observeGauges(t.Context())
	if age, ok := sink.last(MetricOldestPendingSeconds, MetricGauge); !ok || age.Value != 0 {
		t.Fatalf("%s = %v, want 0", MetricOldestPendingSeconds, age.Value)
	}
}
