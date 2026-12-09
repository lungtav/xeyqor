package xeyqor_test

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/lungtav/xeyqor"
	"github.com/redis/go-redis/v9"
)

func exampleRedis() (*redis.Client, func()) {
	mr, err := miniredis.Run()
	if err != nil {
		panic(err)
	}
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	return rdb, func() {
		_ = rdb.Close()
		mr.Close()
	}
}

func exampleQueue(ctx context.Context, rdb redis.UniversalClient) *xeyqor.Queue {
	queue, err := xeyqor.NewQueue(ctx, xeyqor.QueueConfig{
		Name:  "emails",
		Redis: rdb,
	})
	if err != nil {
		panic(err)
	}
	return queue
}

func Example() {
	ctx := context.Background()
	rdb, cleanup := exampleRedis()
	defer cleanup()

	queue := exampleQueue(ctx, rdb)

	handled := make(chan string, 1)
	worker, err := xeyqor.NewWorker(ctx, xeyqor.WorkerConfig{
		Name:  "emails",
		Redis: rdb,
		Handler: func(ctx context.Context, job xeyqor.Job) error {
			handled <- job.Description
			return nil
		},
	})
	if err != nil {
		panic(err)
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	done := make(chan error, 1)
	go func() { done <- worker.Run(runCtx) }()

	if _, err := queue.Add(ctx, xeyqor.Job{Description: "email:send"}); err != nil {
		panic(err)
	}

	select {
	case description := <-handled:
		fmt.Println("handled", description)
	case <-time.After(5 * time.Second):
		panic("timed out waiting for the job")
	}

	cancel()
	if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
		panic(err)
	}

	// Output: handled email:send
}

func ExampleNewQueue() {
	ctx := context.Background()
	rdb, cleanup := exampleRedis()
	defer cleanup()

	queue, err := xeyqor.NewQueue(ctx, xeyqor.QueueConfig{
		Name:  "emails",
		Redis: rdb,
	})
	if err != nil {
		panic(err)
	}

	fmt.Println(queue.Name)

	// Output: emails
}

func ExampleQueue_Add() {
	ctx := context.Background()
	rdb, cleanup := exampleRedis()
	defer cleanup()
	queue := exampleQueue(ctx, rdb)

	jobID, err := queue.Add(ctx, xeyqor.Job{
		Description: "email:send",
		Payload:     []byte(`{"to":"a@b.com"}`),
		MaxRetries:  3,
	})
	if err != nil {
		panic(err)
	}

	job, err := queue.GetJob(ctx, jobID)
	if err != nil {
		panic(err)
	}

	fmt.Println(job.Description)
	fmt.Println(string(job.Payload))
	fmt.Println(job.MaxRetries, job.Status)

	// Output:
	// email:send
	// {"to":"a@b.com"}
	// 3 pending
}

func ExampleQueue_AddAfter() {
	ctx := context.Background()
	rdb, cleanup := exampleRedis()
	defer cleanup()
	queue := exampleQueue(ctx, rdb)

	jobID, err := queue.AddAfter(ctx, xeyqor.Job{
		Description: "email:send",
	}, time.Hour)
	if err != nil {
		panic(err)
	}

	job, err := queue.GetJob(ctx, jobID)
	if err != nil {
		panic(err)
	}

	fmt.Println(job.Status)
	fmt.Println(job.ScheduledAt > job.EnqueuedAt)

	// Output:
	// scheduled
	// true
}

func ExampleQueue_GetJob() {
	ctx := context.Background()
	rdb, cleanup := exampleRedis()
	defer cleanup()
	queue := exampleQueue(ctx, rdb)

	jobID, err := queue.Add(ctx, xeyqor.Job{Description: "email:send"})
	if err != nil {
		panic(err)
	}

	job, err := queue.GetJob(ctx, jobID)
	if err != nil {
		panic(err)
	}

	fmt.Println(job.ID == jobID)
	fmt.Println(job.Status)

	// Output:
	// true
	// pending
}

func ExampleQueue_Stats() {
	ctx := context.Background()
	rdb, cleanup := exampleRedis()
	defer cleanup()
	queue := exampleQueue(ctx, rdb)

	if _, err := queue.Add(ctx, xeyqor.Job{Description: "email:send"}); err != nil {
		panic(err)
	}
	if _, err := queue.AddAfter(ctx, xeyqor.Job{Description: "email:send"}, time.Hour); err != nil {
		panic(err)
	}

	stats, err := queue.Stats(ctx)
	if err != nil {
		panic(err)
	}

	fmt.Println(stats.Pending, stats.Scheduled)

	// Output: 1 1
}

func ExampleQueue_DeadJobs() {
	ctx := context.Background()
	rdb, cleanup := exampleRedis()
	defer cleanup()
	queue := exampleQueue(ctx, rdb)

	worker, err := xeyqor.NewWorker(ctx, xeyqor.WorkerConfig{
		Name:  "emails",
		Redis: rdb,
		Handler: func(context.Context, xeyqor.Job) error {
			return errors.New("boom")
		},
	})
	if err != nil {
		panic(err)
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	done := make(chan error, 1)
	go func() { done <- worker.Run(runCtx) }()

	if _, err := queue.Add(ctx, xeyqor.Job{Description: "order:charge"}); err != nil {
		panic(err)
	}

	deadline := time.Now().Add(5 * time.Second)
	for {
		stats, err := queue.Stats(ctx)
		if err != nil {
			panic(err)
		}
		if stats.Dead == 1 {
			break
		}
		if time.Now().After(deadline) {
			panic("timed out waiting for the job to be dead-lettered")
		}
		time.Sleep(10 * time.Millisecond)
	}

	cancel()
	if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
		panic(err)
	}

	jobs, err := queue.DeadJobs(ctx, 10, 0)
	if err != nil {
		panic(err)
	}

	fmt.Println(jobs[0].Description)
	fmt.Println(jobs[0].Status)

	// Output:
	// order:charge
	// dead
}

func ExampleNewWorker() {
	ctx := context.Background()
	rdb, cleanup := exampleRedis()
	defer cleanup()

	worker, err := xeyqor.NewWorker(ctx, xeyqor.WorkerConfig{
		Name:        "emails",
		Redis:       rdb,
		Concurrency: 4,
		Handler: func(context.Context, xeyqor.Job) error {
			return nil
		},
	})
	if err != nil {
		panic(err)
	}

	fmt.Println(worker.Name, worker.Concurrency)

	// Output: emails 4
}

func ExampleJob() {
	job := xeyqor.Job{
		Description: "email:send",
		Payload:     []byte(`{"to":"a@b.com"}`),
		MaxRetries:  3,
	}

	fmt.Println(job.Description)
	fmt.Println(string(job.Payload))
	fmt.Println(job.MaxRetries)

	// Output:
	// email:send
	// {"to":"a@b.com"}
	// 3
}

func ExampleRetryPolicy() {
	policy := xeyqor.RetryPolicy{
		Backoff:     xeyqor.BackoffExponential,
		BaseDelayMs: 500,
		MaxDelayMs:  60_000,
		Jitter:      0.5,
	}

	fmt.Println(policy.Backoff, policy.BaseDelayMs)

	// Output: exponential 500
}

func ExampleMetric() {
	metric := xeyqor.Metric{
		Name:  xeyqor.MetricJobsCompleted,
		Kind:  xeyqor.MetricCounter,
		Value: 1,
	}

	switch metric.Kind {
	case xeyqor.MetricCounter:
		fmt.Println(metric.Name, "counter", metric.Value)
	case xeyqor.MetricGauge:
		fmt.Println(metric.Name, "gauge", metric.Value)
	}

	// Output: jobs_completed counter 1
}

func ExampleJobError() {
	err := &xeyqor.JobError{JobID: "job-1", Err: errors.New("boom")}

	fmt.Println(err)

	// Output: xeyqor: job job-1: boom
}

func ExampleReaperError() {
	err := &xeyqor.ReaperError{Err: errors.New("scan failed")}

	fmt.Println(err)

	// Output: xeyqor: reaper: scan failed
}

func ExampleHandler() {
	var handler xeyqor.Handler = func(context.Context, xeyqor.Job) error {
		return nil
	}

	fmt.Println(handler(context.Background(), xeyqor.Job{}) == nil)

	// Output: true
}

func ExamplePermanent() {
	err := xeyqor.Permanent(errors.New("invalid payload"))

	fmt.Println(errors.Is(err, xeyqor.ErrPermanent))
	fmt.Println(xeyqor.Permanent(nil) == nil)

	// Output:
	// true
	// true
}
