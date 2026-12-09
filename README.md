# xeyqor

**xeyqor** is a Redis-backed job queue for Go. Every state transition is a single
Lua script, so claiming, completion, retries, and crash recovery are atomic.

> Pre-1.0. The API and Redis key layout may change between minor versions; pin a
> version and upgrade deliberately.

## Install

```sh
go get github.com/lungtav/xeyqor
```

Requires Go 1.27+ and Redis 6.2+.

## Quick start

```go
ctx := context.Background()
rdb := redis.NewClient(&redis.Options{Addr: "localhost:6379"})
defer rdb.Close()

queue, err := xeyqor.NewQueue(ctx, xeyqor.QueueConfig{
	Name:  "emails",
	Redis: rdb,
})
if err != nil {
	return err
}

jobID, err := queue.Add(ctx, xeyqor.Job{
	Description:    "email:send",
	Payload:        []byte(`{"to":"a@b.com","subject":"Hi"}`),
	IdempotencyKey: "order-123-confirmation",
	MaxRetries:     3,
})
if err != nil {
	return err
}
log.Printf("enqueued %s", jobID)

worker, err := xeyqor.NewWorker(ctx, xeyqor.WorkerConfig{
	Name:  "emails",
	Redis: rdb,
	Handler: func(ctx context.Context, job xeyqor.Job) error {
		var email Email
		if err := json.Unmarshal(job.Payload, &email); err != nil {
			return err
		}
		return sendEmail(ctx, email)
	},
})
if err != nil {
	return err
}

// Run blocks until ctx is cancelled.
err = worker.Run(ctx)
if err != nil && !errors.Is(err, context.Canceled) {
	return err
}
```

The queue and worker must use the same `Name` and the same Redis database.

## Queue

### `NewQueue`

```go
func NewQueue(ctx context.Context, cfg QueueConfig) (*Queue, error)
```

```go
type QueueConfig struct {
	Name  string
	Redis redis.UniversalClient
}

type Queue struct {
	Name   string
	Config QueueConfig
}
```

```go
queue, err := xeyqor.NewQueue(ctx, xeyqor.QueueConfig{
	Name:  "emails",
	Redis: rdb,
})
if err != nil {
	return err
}
```

`Name` is required, at most 64 characters, and may contain only letters,
digits, `_`, and `-`. `Redis` is required. `NewQueue` validates the name and
pings Redis.

### `Add`

```go
func (q *Queue) Add(ctx context.Context, job Job) (string, error)
```

```go
jobID, err := queue.Add(ctx, xeyqor.Job{
	Description:    "email:send",                              // required
	Payload:        []byte(`{"to":"a@b.com","subject":"Hi"}`), // optional
	IdempotencyKey: "order-123-confirmation",                  // optional
	MaxRetries:     3,                                         // optional
})
if err != nil {
	return err
}
log.Printf("enqueued %s", jobID)
```

Returns the job ID. `Add` rejects an empty description, a job that already has a
`WorkerID`, a negative `FencingToken` or `MaxRetries`, and a job whose `Attempts`
is not zero.

### `AddAfter`

```go
func (q *Queue) AddAfter(ctx context.Context, job Job, delay time.Duration) (string, error)
```

```go
jobID, err := queue.AddAfter(ctx, xeyqor.Job{
	Description: "email:send",
	MaxRetries:  3,
}, 5*time.Minute)
if err != nil {
	return err
}
log.Printf("scheduled %s", jobID)
```

The first attempt becomes runnable no sooner than `delay` from now. The job is
stored with `Status == "scheduled"` and `ScheduledAt` set to the runnable time in
Unix milliseconds. A zero delay is the same as `Add`; a negative delay is
rejected. Delays are rounded down to milliseconds.

A worker's maintenance tick promotes due jobs into `pending` and resets their
status. Promotion runs at least once a second, so a delayed job can start up to
about a second late. A scheduled job consumes no retry before it is promoted.
Idempotency keys still apply.

### `GetJob`

```go
func (q *Queue) GetJob(ctx context.Context, id string) (Job, error)
```

```go
job, err := queue.GetJob(ctx, jobID)
if errors.Is(err, xeyqor.ErrNotFound) {
	// the job hash no longer exists
} else if err != nil {
	return err
}
fmt.Println(job.Status, job.Attempts, job.Payload)
```

Returns the full job record. `ErrNotFound` reports a missing job.

### `Stats`

```go
func (q *Queue) Stats(ctx context.Context) (Stats, error)

type Stats struct {
	Pending   int64
	Scheduled int64
	Running   int64
	Retry     int64
	Completed int64
	Dead      int64
}
```

```go
stats, err := queue.Stats(ctx)
if err != nil {
	return err
}
fmt.Println(stats.Pending, stats.Scheduled, stats.Running,
	stats.Retry, stats.Completed, stats.Dead)
```

### `DeadCount`

```go
func (q *Queue) DeadCount(ctx context.Context) (int64, error)
```

```go
count, err := queue.DeadCount(ctx)
if err != nil {
	return err
}
fmt.Println("dead jobs:", count)
```

### `DeadJobs`

```go
func (q *Queue) DeadJobs(ctx context.Context, limit, offset int64) ([]Job, error)
```

```go
jobs, err := queue.DeadJobs(ctx, 50, 0) // newest first: limit, offset
if err != nil {
	return err
}
for _, job := range jobs {
	fmt.Println(job.ID, job.Description, job.Payload, job.DeadAt)
}
```

Returns full job records. `limit <= 0` returns no jobs, and a negative `offset`
is rejected. Dead jobs are inspection-only: there is no retry-dead API.

## Job

```go
type Job struct {
	ID             string // assigned by xeyqor
	WorkerID       string // assigned by xeyqor
	Description    string // set by caller; required
	Payload        []byte // set by caller; optional
	FencingToken   int64  // assigned by xeyqor
	MaxRetries     int64  // set by caller; default 0
	Attempts       int64  // assigned by xeyqor
	Status         string // assigned by xeyqor
	EnqueuedAt     int64  // assigned by xeyqor; Unix milliseconds
	ScheduledAt    int64  // assigned by xeyqor; Unix milliseconds
	CompletedAt    int64  // assigned by xeyqor; Unix milliseconds
	DeadAt         int64  // assigned by xeyqor; Unix milliseconds
	IdempotencyKey string // set by caller; optional
}
```

`Status` is one of `pending`, `scheduled`, `running`, `completed`, or `dead`.

`Payload` is opaque, binary-safe application data. xeyqor never interprets it,
so the producer and handler choose the encoding; JSON is a common choice. A job
without a payload reads back with zero length.

```go
jobID, err := queue.Add(ctx, xeyqor.Job{
	Description: "user:notify",
	Payload:     []byte(`{"user_id":123,"template":"welcome"}`),
})
if err != nil {
	return err
}
log.Printf("enqueued %s", jobID)
```

The handler decodes it:

```go
func handle(ctx context.Context, job xeyqor.Job) error {
	var data struct {
		UserID   int    `json:"user_id"`
		Template string `json:"template"`
	}
	if err := json.Unmarshal(job.Payload, &data); err != nil {
		return err
	}
	return notify(ctx, data.UserID, data.Template)
}
```

A payload is input to the handler, not a result. The handler returns only an
error, and xeyqor stores no return value.

## Idempotency

Set `IdempotencyKey` to collapse duplicate enqueues. A duplicate returns the
original job ID instead of creating a second job.

```go
first, err := queue.Add(ctx, xeyqor.Job{
	Description:    "email:send",
	IdempotencyKey: "order-123-confirmation",
})
if err != nil {
	return err
}
second, err := queue.Add(ctx, xeyqor.Job{
	Description:    "email:send",
	IdempotencyKey: "order-123-confirmation",
	Payload:        []byte(`{"different":true}`),
})
if err != nil {
	return err
}
if first != second {
	return fmt.Errorf("idempotency key returned %s and %s", first, second)
}
```

```go
// Package variable, 24 hours by default.
xeyqor.IDEMPOTENCY_KEY_TTL = 12 * time.Hour
```

Keys expire after `xeyqor.IDEMPOTENCY_KEY_TTL` and are deleted when a job is
dead-lettered, so a fresh job can reuse the key. The payload does not
participate in idempotency; the key decides.

## Worker

### `NewWorker`

```go
func NewWorker(ctx context.Context, cfg WorkerConfig) (*Worker, error)
```

```go
worker, err := xeyqor.NewWorker(ctx, xeyqor.WorkerConfig{
	Name:        "emails", // required; must match the queue
	Redis:       rdb,      // required
	Concurrency: 4,        // default 1

	Handler: func(ctx context.Context, job xeyqor.Job) error {
		return nil
	}, // required

	// Lease: how long a claim stays valid, and how often to renew it.
	// LeaseRenewal must be > 0 and <= LeaseDuration/2.
	LeaseDuration: 30 * time.Second, // default 30s
	LeaseRenewal:  10 * time.Second, // default LeaseDuration/3

	// Handler deadline. 0, the default, sets no deadline.
	JobTimeout: 5 * time.Minute,

	// Shutdown window. 0, the default, cancels in-flight jobs immediately.
	DrainTimeout: 30 * time.Second,

	// Delay the first maintenance tick by a random fraction of ReapInterval.
	// Range [0, 1]. 0, the default, starts immediately.
	MaintenanceJitter: 0.2,

	// Run recovery, promotion, and retention on one leader per queue.
	// false, the default, has every worker run them.
	MaintenanceElection: true,

	// Expired-lease recovery.
	ReapInterval:  10 * time.Second, // default 10s
	ReapBatchSize: 1000,             // default 1000

	// Finished-job retention. 0, the default, keeps jobs forever.
	CompletedRetention: 24 * time.Hour,
	DeadRetention:      7 * 24 * time.Hour,

	// Retry backoff. The zero value retries immediately.
	Retry: xeyqor.RetryPolicy{
		Backoff:     xeyqor.BackoffExponential,
		BaseDelayMs: 500,
		MaxDelayMs:  60_000,
		Jitter:      0.5,
	},

	// Optional callbacks. Both are called from worker goroutines and must be
	// safe for concurrent use and must not block.
	OnError: func(err error) {
		slog.Error("job failed", "err", err)
	},
	OnMetric: func(m xeyqor.Metric) {
		// forward counters and gauges to your metrics library
	},
})
if err != nil {
	return err
}
```

`Worker` exposes the same exported fields as `WorkerConfig`. Set any field on
the worker before calling `Run`:

```go
worker.OnMetric = func(m xeyqor.Metric) { /* ... */ }
worker.OnError = func(err error) { /* ... */ }
```

`NewWorker` validates the configuration and pings Redis. `Handler` is required.

Run as many workers as needed against the same queue; claims are atomic, so a
job is delivered to one worker at a time. Use a different `Name` for each
independent queue.

### `Run`

```go
func (w *Worker) Run(ctx context.Context) error
```

```go
ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
defer stop()

if err := worker.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
	return err
}
```

`Run` blocks until `ctx` is cancelled. It keeps up to `Concurrency` jobs in
flight and claims the next job as soon as one finishes, so a slow job never
idles the other slots. Cancellation returns `context.Canceled` after the drain
window.

`Concurrency` defaults to 1. `LeaseDuration` defaults to 30s and `LeaseRenewal`
to `LeaseDuration/3`. `ReapInterval` defaults to 10s and `ReapBatchSize` to 1000.
`CompletedRetention` and `DeadRetention` default to 0, which keeps jobs forever.

### Handler

```go
type Handler func(ctx context.Context, job Job) error
```

```go
var handler xeyqor.Handler = func(ctx context.Context, job xeyqor.Job) error {
	return process(ctx, job)
}
```

Return `nil` on success and an error to retry or dead-letter the job. A panic is
treated as a failure, not a worker crash.

Handlers must honor `ctx` and pass it to every blocking call. xeyqor cannot
forcibly stop a goroutine. When `JobTimeout` expires, the context is cancelled;
if the handler ignores it, the worker abandons the run, stops renewing the
lease, and the reaper may run the job again. Handlers must therefore be
idempotent.

## Retry policy

```go
type BackoffType string

type RetryPolicy struct {
	Backoff     BackoffType
	BaseDelayMs int64
	MaxDelayMs  int64
	Jitter      float64
}
```

```go
worker.Retry = xeyqor.RetryPolicy{
	Backoff:     xeyqor.BackoffExponential,
	BaseDelayMs: 500,
	MaxDelayMs:  60_000,
	Jitter:      0.5,
}
```

| Backoff constant | Value | Delay after attempt `N` |
| --- | --- | --- |
| `xeyqor.BackoffNone` | `"none"` | immediate |
| `xeyqor.BackoffConstant` | `"constant"` | `BaseDelayMs` |
| `xeyqor.BackoffLinear` | `"linear"` | `BaseDelayMs × N` |
| `xeyqor.BackoffExponential` | `"exponential"` | `BaseDelayMs × 2^(N-1)` |

The zero value, or `BackoffNone`, retries immediately. `MaxDelayMs` caps the
delay; `0` means no cap. `Jitter` is a fraction in `[0, 1]`. Jitter only
shortens a delay: `0.5` picks uniformly between 50% and 100% of the delay, and
`1` picks anywhere from zero to the full delay. Because the result never exceeds
the computed delay, `MaxDelayMs` remains an upper bound. `0`, the default, keeps
delays exact.

`MaxRetries` is the number of retries after the first attempt; `0` disables
retries. Every claim increments `Attempts`, so a job is delivered at most
`MaxRetries + 1` times. Once the budget is exhausted, the job moves to `dead`
with `Status == "dead"` and `DeadAt` set. The reaper uses the same policy when it
recovers a crashed job.

## Permanent failures

```go
func Permanent(err error) error

var ErrPermanent = errors.New("xeyqor: permanent job error")
```

```go
return xeyqor.Permanent(fmt.Errorf("invalid payload: %q", body))

// Equivalent:
return fmt.Errorf("invalid payload: %q: %w", body, xeyqor.ErrPermanent)
```

The job is dead-lettered after the current run without consuming its remaining
retries; the attempt is still counted. Both forms satisfy
`errors.Is(err, xeyqor.ErrPermanent)`. `Permanent(nil)` returns `nil`. A shutdown
release still wins: if the context is cancelled, the job returns to `pending`
and the attempt is refunded.

## Shutdown

```go
worker.DrainTimeout = 30 * time.Second
```

With `DrainTimeout <= 0`, cancellation stops claims and immediately cancels
in-flight handlers, returning their jobs to `pending` with the attempt refunded.

With a positive `DrainTimeout`, cancellation stops new claims at once but lets
in-flight jobs finish for up to that long. A job that finishes in the window is
recorded normally; one still running at the deadline is cancelled and released.
The process's own shutdown grace period must be longer than `DrainTimeout`.

## Maintenance

Every worker periodically recovers expired leases and promotes due retries and
scheduled jobs. `ReapInterval` controls lease scans, and at most `ReapBatchSize`
jobs are recovered per tick. A recovered job is requeued, or dead-lettered if it
has no attempts left. A crash consumes the attempt because it was counted at
claim; only a graceful release refunds it.

By default every worker runs maintenance. `MaintenanceJitter` delays each
worker's first tick by a random fraction of `ReapInterval` in `[0, 1]`, so
workers that start together do not scan in lockstep. `0`, the default, starts
immediately.

Set `MaintenanceElection` to make one worker per queue the maintenance leader:

```go
worker.MaintenanceElection = true
```

Only the leader runs lease recovery, retry/scheduled promotion, and retention.
The holder renews a lock on every maintenance tick and releases it on shutdown.
If it stops renewing, the lock expires after three reap intervals (at least one
second) and another worker takes over. Gauges are still sampled by every worker,
so each process reports the queue it serves.

Completed and dead jobs are kept forever by default. Set `CompletedRetention` or
`DeadRetention` to prune them. Retention is queue-wide, so configure the same
window on every worker. Removing the setting stops further pruning; it cannot
restore jobs already removed.

## Errors

```go
var ErrNotFound = errors.New("xeyqor: job not found")
var ErrPermanent = errors.New("xeyqor: permanent job error")

type JobError struct {
	JobID string
	Err   error
}

type ReaperError struct {
	Err error
}
```

```go
job, err := queue.GetJob(ctx, jobID)
if errors.Is(err, xeyqor.ErrNotFound) {
	// no such job
} else if err != nil {
	return err
}
fmt.Println(job.Status)

var jobErr *xeyqor.JobError
if errors.As(err, &jobErr) {
	fmt.Println(jobErr.JobID, jobErr.Err)
}

var reaperErr *xeyqor.ReaperError
if errors.As(err, &reaperErr) {
	// background maintenance failure
}
```

`JobError` and `ReaperError` implement `Unwrap`, so the underlying error works
with `errors.Is` and `errors.As`.

`OnError` receives job failures as `*JobError`: handler errors, panics, and
failed completion, retry, or release transitions. Background maintenance
failures that are not tied to one job, such as a failed lease scan, arrive as
`*ReaperError`. `Run` returns only worker-level failures (configuration, claim,
shutdown), so live job failures are reported through `OnError`, not `Run`.

## Metrics

```go
type MetricKind string

const (
	MetricCounter MetricKind = "counter"
	MetricGauge   MetricKind = "gauge"
)

type Metric struct {
	Name  string
	Kind  MetricKind
	Value float64
}
```

```go
worker.OnMetric = func(m xeyqor.Metric) {
	switch m.Kind {
	case xeyqor.MetricCounter:
		counters.Get(m.Name).Add(m.Value) // positive increment
	case xeyqor.MetricGauge:
		gauges.Get(m.Name).Set(m.Value) // absolute current value
	}
}
```

Counter constants:

| Constant | Value | Reported when |
| --- | --- | --- |
| `xeyqor.MetricJobsClaimed` | `jobs_claimed` | a worker claims a job |
| `xeyqor.MetricJobsCompleted` | `jobs_completed` | a job succeeds |
| `xeyqor.MetricJobsRetried` | `jobs_retried` | a failed job is requeued |
| `xeyqor.MetricJobsDead` | `jobs_dead` | a job is dead-lettered |
| `xeyqor.MetricJobsReaped` | `jobs_reaped` | a crashed job is recovered |
| `xeyqor.MetricJobsReleased` | `jobs_released` | an in-flight job is returned on shutdown |
| `xeyqor.MetricJobsOrphaned` | `jobs_orphaned` | a pending ID with no job hash is quarantined |
| `xeyqor.MetricJobsRemoved` | `jobs_removed` | retention deletes a finished job |
| `xeyqor.MetricRetriesPromoted` | `retries_promoted` | a due retry moves to `pending` |
| `xeyqor.MetricScheduledPromoted` | `scheduled_promoted` | a due delayed job moves to `pending` |
| `xeyqor.MetricJobsTimedOut` | `jobs_timed_out` | a handler returns after its deadline |
| `xeyqor.MetricJobsTimeoutStuck` | `jobs_timeout_stuck` | a handler ignores its deadline and is abandoned |

Gauge constants:

| Constant | Value | Meaning |
| --- | --- | --- |
| `xeyqor.MetricPendingJobs` | `pending_jobs` | jobs waiting to be claimed |
| `xeyqor.MetricScheduledJobs` | `scheduled_jobs` | delayed jobs not yet promoted |
| `xeyqor.MetricRunningJobs` | `running_jobs` | jobs currently held by workers |
| `xeyqor.MetricCompletedJobs` | `completed_jobs` | completed jobs still retained |
| `xeyqor.MetricDeadJobs` | `dead_jobs` | dead-lettered jobs still retained |
| `xeyqor.MetricRetryJobs` | `retry_jobs` | jobs waiting for a retry |
| `xeyqor.MetricNotifications` | `notifications` | wake-up tokens, normally 0 or 1 |
| `xeyqor.MetricMaintenanceLeader` | `maintenance_leader` | 1 for the leader, 0 for a follower |
| `xeyqor.MetricOldestPendingSeconds` | `oldest_pending_seconds` | age of the oldest pending job |

Gauges are sampled on the maintenance tick. `maintenance_leader` is emitted
only when `MaintenanceElection` is enabled.

## Delivery guarantees

xeyqor provides **at-least-once processing**, not exactly-once delivery.

- A claim moves the job to `running` and counts an attempt. If the worker
  crashes or its lease expires, the reaper returns the job to `pending`, or
  dead-letters it when no attempts remain.
- A graceful shutdown returns the job to `pending` and refunds the attempt.
- A handler can succeed while the completion write fails. The job is then run
  again after the lease expires, so handlers must be idempotent.
- A pending ID whose job hash is missing is moved to `orphaned` instead of being
  discarded.
- Retention is opt-in and deliberately removes finished jobs after the window.

This assumes Redis does not lose acknowledged writes. In production use durable
persistence (for example `appendonly yes`) and a `noeviction` maxmemory policy.
Redis Cluster failover is asynchronous, so a failover can still lose a write
that was acknowledged before it completed.

## Testing

```sh
go test ./...
CGO_ENABLED=1 go test -race ./...
```

Unit tests use [`miniredis`](https://github.com/alicebob/miniredis), so no Redis
server is required. A build-tagged suite runs the same paths against real Redis:

```sh
XEYQOR_REDIS_ADDR=localhost:6379 go test -tags integration -count=1 ./...
```

`XEYQOR_REDIS_ADDR` accepts a `host:port` address or a `redis://` URL. Each test
uses a unique queue name and deletes only that queue's keys.

## License

MIT — see [`LICENSE`](LICENSE).
