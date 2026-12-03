package xeyqor

import "testing"

func TestNotificationsStayBounded(t *testing.T) {
	w, rdb, _ := newRetryTestWorker(t, nil)
	ctx := t.Context()

	queue, err := NewQueue(ctx, QueueConfig{Name: "emails", Redis: rdb})
	if err != nil {
		t.Fatalf("new queue: %v", err)
	}

	for i := 0; i < 1500; i++ {
		if _, err := queue.Add(ctx, Job{Description: "email:send"}); err != nil {
			t.Fatalf("add %d: %v", i, err)
		}
	}

	if got := rdb.LLen(ctx, testPrefix+"notifications").Val(); got != 1 {
		t.Fatalf("notifications = %d, want 1", got)
	}

	// A woken worker drains pending directly, so the single token is enough.
	job, err := w.claim(ctx, "worker-1")
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	if job.ID == "" {
		t.Fatal("claim returned an empty job")
	}
}

func TestNotificationsCollapseLegacyBacklog(t *testing.T) {
	_, rdb, _ := newRetryTestWorker(t, nil)
	ctx := t.Context()

	for i := 0; i < 50; i++ {
		if err := rdb.LPush(ctx, testPrefix+"notifications", "stale").Err(); err != nil {
			t.Fatalf("seed notifications: %v", err)
		}
	}

	queue, err := NewQueue(ctx, QueueConfig{Name: "emails", Redis: rdb})
	if err != nil {
		t.Fatalf("new queue: %v", err)
	}
	if _, err := queue.Add(ctx, Job{Description: "email:send"}); err != nil {
		t.Fatalf("add: %v", err)
	}

	if got := rdb.LLen(ctx, testPrefix+"notifications").Val(); got != 1 {
		t.Fatalf("notifications = %d, want 1", got)
	}
}
