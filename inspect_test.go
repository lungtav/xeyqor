package xeyqor

import (
	"context"
	"errors"
	"testing"
)

func TestInspectDeadAndGetJob(t *testing.T) {
	w, rdb, _ := newRetryTestWorker(t, func(context.Context, Job) error {
		return errors.New("boom")
	})

	first := enqueueAndClaim(t, w, rdb, 0)
	if err := w.process(t.Context(), first); err == nil {
		t.Fatal("process returned nil for a failed job")
	}
	second := enqueueAndClaim(t, w, rdb, 0)
	if err := w.process(t.Context(), second); err == nil {
		t.Fatal("process returned nil for a failed job")
	}

	q, err := NewQueue(t.Context(), QueueConfig{Name: "emails", Redis: rdb})
	if err != nil {
		t.Fatalf("new queue: %v", err)
	}

	count, err := q.DeadCount(t.Context())
	if err != nil {
		t.Fatalf("dead count: %v", err)
	}
	if count != 2 {
		t.Fatalf("dead count = %d, want 2", count)
	}

	// Newest first: second was dead-lettered after first.
	jobs, err := q.DeadJobs(t.Context(), 10, 0)
	if err != nil {
		t.Fatalf("dead jobs: %v", err)
	}
	if len(jobs) != 2 || jobs[0].ID != second.ID || jobs[1].ID != first.ID {
		t.Fatalf("dead jobs = %v, want [%s %s]", jobIDs(jobs), second.ID, first.ID)
	}
	if jobs[0].Status != "dead" {
		t.Fatalf("status = %q, want dead", jobs[0].Status)
	}

	page, err := q.DeadJobs(t.Context(), 1, 1)
	if err != nil {
		t.Fatalf("dead jobs page: %v", err)
	}
	if len(page) != 1 || page[0].ID != first.ID {
		t.Fatalf("page = %v, want [%s]", jobIDs(page), first.ID)
	}

	empty, err := q.DeadJobs(t.Context(), 10, 2)
	if err != nil {
		t.Fatalf("dead jobs beyond end: %v", err)
	}
	if len(empty) != 0 {
		t.Fatalf("dead jobs beyond end = %v, want empty", jobIDs(empty))
	}

	if _, err := q.DeadJobs(t.Context(), 10, -1); err == nil {
		t.Fatal("negative offset accepted, want error")
	}
	if none, err := q.DeadJobs(t.Context(), 0, 0); err != nil || len(none) != 0 {
		t.Fatalf("zero limit = %v, %v; want empty, nil", jobIDs(none), err)
	}

	job, err := q.GetJob(t.Context(), first.ID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.ID != first.ID || job.Status != "dead" {
		t.Fatalf("job = %+v, want id %s status dead", job, first.ID)
	}

	if _, err := q.GetJob(t.Context(), "missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing job error = %v, want ErrNotFound", err)
	}
}

func TestStatsCounts(t *testing.T) {
	w, rdb, _ := newRetryTestWorker(t, nil)
	q, err := NewQueue(t.Context(), QueueConfig{Name: "emails", Redis: rdb})
	if err != nil {
		t.Fatalf("new queue: %v", err)
	}

	for i := 0; i < 2; i++ {
		if _, err := q.Add(t.Context(), Job{Description: "email:send"}); err != nil {
			t.Fatalf("add %d: %v", i, err)
		}
	}

	stats, err := q.Stats(t.Context())
	if err != nil {
		t.Fatalf("stats: %v", err)
	}
	if stats.Pending != 2 {
		t.Fatalf("pending = %d, want 2", stats.Pending)
	}
	if stats.Running != 0 || stats.Retry != 0 || stats.Completed != 0 || stats.Dead != 0 {
		t.Fatalf("stats = %+v, want only pending", stats)
	}

	job, err := w.claim(t.Context(), "worker-1")
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	if err := w.process(t.Context(), job); err != nil {
		t.Fatalf("process: %v", err)
	}

	stats, err = q.Stats(t.Context())
	if err != nil {
		t.Fatalf("stats after completion: %v", err)
	}
	if stats.Pending != 1 || stats.Completed != 1 {
		t.Fatalf("stats = %+v, want pending 1 completed 1", stats)
	}
	if stats.Running != 0 || stats.Retry != 0 || stats.Dead != 0 {
		t.Fatalf("stats = %+v, want no other jobs", stats)
	}
}

func jobIDs(jobs []Job) []string {
	ids := make([]string, len(jobs))
	for i, job := range jobs {
		ids[i] = job.ID
	}
	return ids
}
