# xeyqor

<p align="center">
  <img src="logo.png" alt="Xeyqor logo" width="400">
</p>

**xeyqor** is a small Redis-backed job queue for Go. Every state transition is a
single Lua script, so job claiming and completion are atomic by construction.

> Early-stage. The API and the Redis layout will change; not ready for
> production use.

## Status

Enqueue and consumption work today. `Worker.Run` keeps up to `Concurrency`
jobs in flight, renews their leases until the outcome is recorded, and records
completion. Jobs can be enqueued immediately with `Add` or made runnable later
with `AddAfter`. A handler failure or panic is retried up to the job's
`MaxRetries`, then dead-lettered. Each worker also recovers expired leases left
behind by crashed workers.

## Requirements

- Go 1.27+ (see [`go.mod`](go.mod))
- Redis 6.2+, for `LMOVE`

## Usage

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
	Payload:        []byte(`{"to":"a@b.com","subject":"Hi"}`), // optional
	IdempotencyKey: "order-123-confirmation",                  // optional
	MaxRetries:     3,                                         // optional
})

// Or make the first attempt runnable no sooner than five minutes from now.
delayedID, err := queue.AddAfter(ctx, xeyqor.Job{
	Description: "email:send",
}, 5*time.Minute)
```

The queue name must be 1–64 characters from `[A-Za-z0-9_-]`. It becomes part of
every Redis key and the `{...}` hash tag, so characters such as braces or spaces
are rejected.

`Add` rejects a job without a description, one that already has a worker, a
negative fencing token or retry count, and one that does not start at zero
attempts.

`Job.Payload` is opaque application data carried with the job. xeyqor never
interprets it, so the producer and handler choose the encoding; JSON is a
common choice. A job without a payload reads back with zero length.

```go
func handle(ctx context.Context, job xeyqor.Job) error {
	var email Email
	if err := json.Unmarshal(job.Payload, &email); err != nil {
		return err
	}
	return sendEmail(ctx, email)
}
```

A payload is input to the handler, not a result. The handler still returns only
an error, and xeyqor does not store a return value. A payload does not
participate in idempotency: the key decides, and a duplicate returns the
original job even when the new payload differs.

Reusing an idempotency key returns the original job ID instead of enqueuing a
duplicate. Keys expire after 24 hours, and are deleted when a job is
dead-lettered so a permanent failure does not block a fresh job with the same
key.

## Run a worker

```go
worker, err := xeyqor.NewWorker(ctx, xeyqor.WorkerConfig{
	Name:        "emails",
	Redis:       rdb,
	Concurrency: 4,
	// Optional. Defaults: a 30s lease renewed every 10s.
	LeaseDuration: 30 * time.Second,
	LeaseRenewal:  10 * time.Second,
	// Optional. Zero, the default, sets no handler deadline.
	JobTimeout: 5 * time.Minute,
	// Optional. Zero, the default, cancels in-flight jobs at once.
	DrainTimeout: 30 * time.Second,
	// Optional. Zero, the default, starts maintenance immediately.
	MaintenanceJitter: 0.2,
	// Optional. Defaults: 10s interval, 1000 jobs per tick.
	ReapInterval:  10 * time.Second,
	ReapBatchSize: 1000,
	// Optional. The zero value retries immediately.
	Retry: xeyqor.RetryPolicy{
		Backoff:     xeyqor.BackoffExponential,
		BaseDelayMs: 500,
		MaxDelayMs:  60_000,
		Jitter:      0.5, // spread retries over the lower half of each delay
	},
	// Optional. Zero, the default, keeps finished jobs forever.
	CompletedRetention: 24 * time.Hour,
	DeadRetention:      7 * 24 * time.Hour,
	Handler: func(ctx context.Context, job xeyqor.Job) error {
		return sendEmail(ctx, job.Description)
	},
	OnError: func(err error) { // optional
		slog.Error("job failed", "err", err)
	},
	OnMetric: func(m xeyqor.Metric) { // optional
		// forward counters and gauges to your metrics library
	},
})
if err != nil {
	return err
}

return worker.Run(ctx) // blocks until ctx is cancelled
```

`Concurrency` defaults to 1 and `Handler` is required. `Run` keeps up to
`Concurrency` jobs in flight and claims the next job as soon as one finishes, so
a slow job never idles the other slots. When nothing is pending it blocks on the
queue's notification list in one-second waits, so cancellation is noticed
promptly.

`LeaseDuration` is how long a claim stays valid before the reaper may recover a
crashed worker's job. `LeaseRenewal` is how often a running job extends that
lease. The renewal must be positive and at most half the lease, so one slow
heartbeat cannot let the lease expire while the handler is still running. Zero
defaults to a 30s lease renewed every 10s (`LeaseDuration / 3`).

`JobTimeout` bounds how long a handler may run. Zero, the default, sets no
deadline. When set, the handler's context is cancelled at the deadline and the
run counts as a normal failure: it is retried or dead-lettered like any other
error. Go cannot forcibly stop a goroutine, so this is cooperative. If the
handler ignores its context and has not returned shortly after the deadline, the
worker abandons it: the slot is freed, the lease is no longer renewed, and the
reaper recovers the job once the lease expires. That may run the job again while
the old handler is still going, so handlers must honor `ctx` and pass it to
every blocking call.

`DrainTimeout` controls what happens to running jobs when `Run`'s context is
cancelled. Zero, the default, cancels them immediately and returns their jobs to
`pending` with the attempt refunded. A positive value stops new claims at once
but lets in-flight jobs finish for up to that long. A job that finishes during
the window is recorded normally; one still running at the deadline is cancelled
and released. Handlers must honor `ctx` for the deadline to take effect, and the
process's own shutdown grace period must be longer than `DrainTimeout`.

A job whose handler fails or panics is requeued and counted against
`MaxRetries`, which is the number of retries after the first attempt; `0`
disables retries. Each claim increments `attempts`, so a job is delivered at
most `MaxRetries + 1` times. Once a run exhausts the budget, the job moves to
`dead` with `status=dead` and a `dead_at` timestamp.

Backoff is off by default. Set `Retry.Backoff` to `constant`, `linear`, or
`exponential` and give a base delay in milliseconds. With `B` as the base and
`N` as the attempt that just failed, the delay is `B` for constant, `B × N` for
linear, and `B × 2^(N-1)` for exponential. `MaxDelayMs` caps the result; `0`
means no cap. A delayed job waits in the `retry` sorted set and is moved back to
`pending` once due. The reaper uses the same policy when it recovers a crashed
job.

`Retry.Jitter` spreads delays so a batch of failures does not retry in lockstep.
It is a fraction in `[0, 1]`: `0.5` picks uniformly from the lower half of each
delay, and `1` picks from zero up to the full delay. Jitter only shortens a
delay, so `MaxDelayMs` remains an upper bound. `0`, the default, keeps delays
exact.

Delay the first attempt with `AddAfter`. A positive delay stores the job in the
`scheduled` sorted set with `status=scheduled`; no wake-up token is raised and
no worker can claim it early.

```go
id, err := queue.AddAfter(ctx, xeyqor.Job{Description: "email:send"}, 5*time.Minute)
```

A worker's maintenance tick promotes due jobs into `pending` and resets their
status. Promotion runs at least once a second, so a delayed job can start up to
about a second late. Delays are rounded down to milliseconds, and `AddAfter`
rejects a negative delay. A delayed job is never attempted before it is
promoted, so it does not consume a retry. Idempotency keys still apply: adding
the same key again returns the scheduled job's ID.

A handler can mark a failure as permanent, for errors that will never succeed on
retry:

```go
return xeyqor.Permanent(fmt.Errorf("invalid payload: %q", body))
// or
return fmt.Errorf("invalid payload: %w", xeyqor.ErrPermanent)
```

The job is dead-lettered after that run without consuming its remaining
retries; the attempt is still counted. Both forms satisfy
`errors.Is(err, xeyqor.ErrPermanent)`, including through the `*JobError`
delivered to `OnError`. A shutdown release still wins: if the context is
cancelled, the job returns to `pending` and the attempt is refunded.

`Job.Status` mirrors the job hash: `pending`, `scheduled`, `running`,
`completed`, or `dead`. A delayed job also carries `ScheduledAt`, the Unix
millisecond time at which it becomes runnable. A completed job carries
`CompletedAt`, and a dead-lettered one carries `DeadAt`.

Completed and dead jobs are kept forever by default. Set `CompletedRetention`
or `DeadRetention` to prune them: on each maintenance tick, jobs older than the
window are removed from the list and their job hash and idempotency key are
deleted. The sweep reads Redis `TIME` and stops at the first job that is still
inside the window, so a worker's own clock never decides what is removed. It
works from the running configuration rather than a TTL written at completion,
so removing the setting (from every worker on the queue) stops further pruning;
it cannot restore jobs already removed. Retention is queue-wide, so configure
the same window on every worker.

On graceful shutdown an in-flight job is returned to `pending` and its attempt
is refunded, so a deploy does not consume the retry budget. A job abandoned by a
crashed worker is recovered by the reaper: every worker scans for expired leases
every `ReapInterval` (default 10s) and recovers at most `ReapBatchSize` jobs per
tick (default 1000). A recovered job is requeued, or dead-lettered if it had no
attempts left. A crash consumes the attempt because it was counted at claim;
only a graceful release refunds it.

By default every worker runs maintenance, so workers that start together would
scan in lockstep. `MaintenanceJitter` delays each worker's first maintenance
tick by a random fraction of `ReapInterval` (in `[0, 1]`), spreading the scans
out. `0`, the default, starts immediately.

Set `MaintenanceElection` to make one worker per queue the maintenance leader.
Only the leader runs lease recovery, retry/scheduled promotion, and retention.
Workers contend for a `maintenance_lock`; the holder renews it on every
maintenance tick and releases it on shutdown. If the leader stops renewing, the
lock expires after three reap intervals (at least one second) and another worker
takes over, so maintenance pauses for at most that long. Election is opt-in:
leave it off for a single worker, where it adds a lock round trip and can delay
maintenance after a restart with no benefit. Gauges are still sampled by every
worker, so each process reports the queue it serves.

`OnError` receives job failures: handler errors, panics, and failed completion,
retry or release transitions. Each one is a `*xeyqor.JobError`, which carries
the job ID and unwraps to the handler's error. Reaper failures that are not tied
to one job, such as a failed lease scan, arrive as `*xeyqor.ReaperError`. `Run`
only returns worker-level failures (configuration, claim, shutdown), so the two
never mix.

## Inspection

The queue exposes read-only helpers for operating a live queue:

```go
stats, err := queue.Stats(ctx)          // pending, running, retry, completed, dead
count, err := queue.DeadCount(ctx)      // how many jobs are dead-lettered
jobs, err := queue.DeadJobs(ctx, 50, 0) // newest first; limit and offset
job, err := queue.GetJob(ctx, jobID)    // ErrNotFound if it is gone
```

`DeadJobs` returns full job hashes, newest first. Dead jobs are inspection-only:
there is no retry-dead API, so an operator looks and then enqueues a fresh job
deliberately.

## Delivery guarantees

xeyqor provides **at-least-once processing**, not exactly-once delivery. A job
is attempted until it succeeds, is dead-lettered, or is removed by retention:

- A claim moves the job to `running` and counts an attempt. If the worker
  crashes or its lease expires, the reaper returns the job to `pending`, or
  dead-letters it when no attempts remain.
- A graceful shutdown returns the job to `pending` and refunds the attempt.
- A job that fails `MaxRetries + 1` times moves to `dead`; its idempotency key
  is deleted so a fresh job can reuse the key.
- A handler can succeed while the completion write fails. The job is then
  re-run after the lease expires, so handlers must be idempotent.
- A pending ID whose job hash is missing is moved to `orphaned` instead of
  being discarded, so the loss is visible.
- Retention is opt-in. When configured, it deliberately removes completed and
  dead jobs after the window, so those jobs are no longer available.

This assumes Redis does not lose acknowledged writes. In production use durable
persistence (for example `appendonly yes`) and a `noeviction` maxmemory policy.
Redis Cluster failover is asynchronous, so a failover can still lose a write
that was acknowledged before it completed.

The tests drive claim, crash, rejected completion, timeout, and shutdown paths
and assert that every job remains in exactly one of `pending`, `scheduled`,
`retry`, `running`, `completed`, or `dead`.

## Metrics

`OnMetric`, when set, receives counters and gauges describing queue activity. It
is called from worker goroutines, so it must be safe for concurrent use and must
not block.

```go
worker.OnMetric = func(m xeyqor.Metric) {
	switch m.Kind {
	case xeyqor.MetricCounter:
		counters.Get(m.Name).Add(m.Value)
	case xeyqor.MetricGauge:
		gauges.Get(m.Name).Set(m.Value)
	}
}
```

A counter is a positive increment; add it to a running total. A gauge is an
absolute current value; store it as-is.

| Counter | Reported when |
| --- | --- |
| `jobs_claimed` | a worker claims a job |
| `jobs_completed` | a job finishes successfully |
| `jobs_retried` | a failed job is requeued |
| `jobs_dead` | a job is dead-lettered |
| `jobs_reaped` | a crashed job is recovered |
| `jobs_released` | an in-flight job is returned on shutdown |
| `jobs_orphaned` | a pending ID with no job hash was quarantined |
| `jobs_removed` | retention deletes a finished job |
| `scheduled_promoted` | a due delayed job moves to `pending` |
| `retries_promoted` | due retries move back to `pending` |
| `jobs_timed_out` | a handler returned after its deadline |
| `jobs_timeout_stuck` | a handler ignored its deadline and was abandoned |

Gauges are sampled on the maintenance tick, at most once a second:
`pending_jobs`, `scheduled_jobs`, `running_jobs`, `completed_jobs`, `dead_jobs`,
`retry_jobs`, `notifications`, `maintenance_leader` (1 when this worker holds
the maintenance lock, 0 otherwise; emitted only when election is enabled), and
`oldest_pending_seconds` (the age of the oldest pending job, measured from
enqueue). The age gauge exposes starvation that queue depth alone hides.

## Redis keys

For a queue named `emails`, all keys share the `xeyqor:{emails}:` prefix. The
hash tag keeps them in one cluster slot, which is what allows the scripts to
touch several keys atomically.

| Key | Type | Purpose |
| --- | --- | --- |
| `pending` | list | Job IDs waiting to be claimed, oldest on the right. |
| `notifications` | list | Wake-up signal for idle workers. Holds at most one token. |
| `maintenance_lock` | string | Leader token for opt-in maintenance election. |
| `scheduled` | sorted set | Delayed job IDs → time they become runnable, in milliseconds. |
| `running` | list | Job IDs held by a worker. |
| `orphaned` | list | Pending IDs whose job hash disappeared; quarantined for inspection. |
| `leases` | sorted set | Job ID → lease expiry in milliseconds. |
| `retry` | sorted set | Job ID → time the next attempt is due, in milliseconds. |
| `completed` | list | Job IDs that finished successfully. |
| `dead` | list | Job IDs that exhausted their retries. |
| `job:<id>` | hash | Job fields: description, payload, worker, fencing token, attempts, retries, status, timestamps, idempotency key. |
| `idempotency:<key>` | string | Idempotency key → job ID. |

The layout is an implementation detail, not a stable contract.

## Development

```sh
go test ./...
```

Unit tests run against [`miniredis`](https://github.com/alicebob/miniredis), so no
Redis server is required. The race detector needs cgo:

```sh
CGO_ENABLED=1 go test -race ./...
```

A build-tagged suite exercises the same paths against a real Redis:

```sh
XEYQOR_REDIS_ADDR=localhost:6379 go test -tags integration -count=1 ./...
```

`XEYQOR_REDIS_ADDR` accepts a `host:port` address or a `redis://` URL. Each test
uses a unique queue name and deletes only that queue's keys, so the suite can
run against a shared database; it never flushes one. CI runs this suite against
a Redis service container.

## Roadmap

- Add a runnable example application.
- Publish benchmarks for claim and completion throughput.

## License

MIT — see [`LICENSE`](LICENSE).
