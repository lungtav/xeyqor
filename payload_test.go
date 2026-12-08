package xeyqor

import (
	"bytes"
	"context"
	"errors"
	"testing"
)

func TestEnqueueCarriesPayload(t *testing.T) {
	w, rdb, _ := newRetryTestWorker(t, nil)
	ctx := t.Context()

	queue, err := NewQueue(ctx, QueueConfig{Name: "emails", Redis: rdb})
	if err != nil {
		t.Fatalf("new queue: %v", err)
	}

	payload := []byte(`{"to":"a@b.com","subject":"Hi"}`)
	id, err := queue.Add(ctx, Job{Description: "email:send", Payload: payload})
	if err != nil {
		t.Fatalf("add: %v", err)
	}

	if got := jobHash(t, rdb, id)["payload"]; got != string(payload) {
		t.Fatalf("stored payload = %q, want %q", got, payload)
	}

	stored, err := queue.GetJob(ctx, id)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if !bytes.Equal(stored.Payload, payload) {
		t.Fatalf("GetJob payload = %q, want %q", stored.Payload, payload)
	}

	claimed, ok, err := w.tryClaim(ctx, "worker-1")
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	if !ok {
		t.Fatal("claim returned no job")
	}
	if !bytes.Equal(claimed.Payload, payload) {
		t.Fatalf("claimed payload = %q, want %q", claimed.Payload, payload)
	}
}

func TestPayloadIsOptional(t *testing.T) {
	_, rdb, _ := newRetryTestWorker(t, nil)
	ctx := t.Context()

	queue, err := NewQueue(ctx, QueueConfig{Name: "emails", Redis: rdb})
	if err != nil {
		t.Fatalf("new queue: %v", err)
	}

	id, err := queue.Add(ctx, Job{Description: "email:send"})
	if err != nil {
		t.Fatalf("add: %v", err)
	}

	job, err := queue.GetJob(ctx, id)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if len(job.Payload) != 0 {
		t.Fatalf("payload = %q, want empty", job.Payload)
	}
}

func TestPayloadIsBinarySafe(t *testing.T) {
	_, rdb, _ := newRetryTestWorker(t, nil)
	ctx := t.Context()

	queue, err := NewQueue(ctx, QueueConfig{Name: "emails", Redis: rdb})
	if err != nil {
		t.Fatalf("new queue: %v", err)
	}

	payload := []byte{0x00, 0x01, 0xff, 0xfe, 0x00, 'h', 'i'}
	id, err := queue.Add(ctx, Job{Description: "binary", Payload: payload})
	if err != nil {
		t.Fatalf("add: %v", err)
	}

	job, err := queue.GetJob(ctx, id)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if !bytes.Equal(job.Payload, payload) {
		t.Fatalf("payload = %v, want %v", job.Payload, payload)
	}
}

func TestPayloadSurvivesDeadLetter(t *testing.T) {
	w, rdb, _ := newRetryTestWorker(t, func(context.Context, Job) error {
		return errors.New("boom")
	})
	ctx := t.Context()

	queue, err := NewQueue(ctx, QueueConfig{Name: "emails", Redis: rdb})
	if err != nil {
		t.Fatalf("new queue: %v", err)
	}

	payload := []byte(`{"order_id":123}`)
	id, err := queue.Add(ctx, Job{Description: "order:charge", Payload: payload})
	if err != nil {
		t.Fatalf("add: %v", err)
	}

	job, ok, err := w.tryClaim(ctx, "worker-1")
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	if !ok {
		t.Fatal("claim returned no job")
	}
	if err := w.process(ctx, job); err == nil {
		t.Fatal("process succeeded, want the handler failure")
	}

	dead, err := queue.DeadJobs(ctx, 10, 0)
	if err != nil {
		t.Fatalf("dead jobs: %v", err)
	}
	if len(dead) != 1 || dead[0].ID != id {
		t.Fatalf("dead jobs = %+v, want only %s", dead, id)
	}
	if !bytes.Equal(dead[0].Payload, payload) {
		t.Fatalf("dead payload = %q, want %q", dead[0].Payload, payload)
	}

	stored, err := queue.GetJob(ctx, id)
	if err != nil {
		t.Fatalf("get dead job: %v", err)
	}
	if stored.Status != "dead" {
		t.Fatalf("status = %q, want dead", stored.Status)
	}
	if !bytes.Equal(stored.Payload, payload) {
		t.Fatalf("dead job payload = %q, want %q", stored.Payload, payload)
	}
}
