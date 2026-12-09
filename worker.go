package xeyqor

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"strconv"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

// Handler processes one job. Returning nil marks the job complete; an error
// retries or dead-letters it. A panic is treated as a handler error.
type Handler func(ctx context.Context, job Job) error

// JobError reports a failure tied to one job. It is delivered to
// WorkerConfig.OnError and unwraps to the underlying error.
type JobError struct {
	JobID string // job the failure belongs to
	Err   error  // underlying failure
}

func (e *JobError) Error() string {
	return "xeyqor: job " + e.JobID + ": " + e.Err.Error()
}

func (e *JobError) Unwrap() error { return e.Err }

// ErrPermanent marks a handler error that will not succeed on retry. A job that
// fails with it is dead-lettered without using its remaining retries.
var ErrPermanent = errors.New("xeyqor: permanent job error")

type permanentError struct {
	err error
}

func (e *permanentError) Error() string { return e.err.Error() }
func (e *permanentError) Unwrap() error { return e.err }

// Is lets errors.Is(err, ErrPermanent) recognize a helper-wrapped error.
func (e *permanentError) Is(target error) bool { return target == ErrPermanent }

// Permanent marks err as a failure that must not be retried. The job is
// dead-lettered after the current run instead of consuming its remaining
// retries. Permanent(nil) returns nil.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return &permanentError{err: err}
}

// ReaperError reports a background maintenance failure that is not tied to one
// job, such as a failed lease scan or retry promotion. Per-job recovery
// failures are reported as JobError.
type ReaperError struct {
	Err error // underlying maintenance failure
}

func (e *ReaperError) Error() string {
	return "xeyqor: reaper: " + e.Err.Error()
}

func (e *ReaperError) Unwrap() error { return e.Err }

// MetricKind distinguishes a cumulative counter from a current-value gauge.
type MetricKind string

const (
	// MetricCounter is a positive increment: add Value to a running total.
	MetricCounter MetricKind = "counter"
	// MetricGauge is an absolute current value: store Value as-is.
	MetricGauge MetricKind = "gauge"
)

// Metric is one observation reported to OnMetric. A counter is a positive
// increment: add Value to the running total. A gauge is an absolute current
// value: store Value as-is.
type Metric struct {
	Name  string     // metric name
	Kind  MetricKind // counter or gauge
	Value float64    // increment for counters; current value for gauges
}

// Metric names reported to OnMetric.
const (
	// Counters.
	MetricJobsClaimed       = "jobs_claimed"
	MetricJobsCompleted     = "jobs_completed"
	MetricJobsRetried       = "jobs_retried"
	MetricJobsDead          = "jobs_dead"
	MetricJobsReaped        = "jobs_reaped"
	MetricJobsReleased      = "jobs_released"
	MetricJobsOrphaned      = "jobs_orphaned"
	MetricJobsRemoved       = "jobs_removed"
	MetricRetriesPromoted   = "retries_promoted"
	MetricScheduledPromoted = "scheduled_promoted"
	MetricJobsTimedOut      = "jobs_timed_out"
	MetricJobsTimeoutStuck  = "jobs_timeout_stuck"

	// Gauges.
	MetricPendingJobs          = "pending_jobs"
	MetricScheduledJobs        = "scheduled_jobs"
	MetricRunningJobs          = "running_jobs"
	MetricCompletedJobs        = "completed_jobs"
	MetricDeadJobs             = "dead_jobs"
	MetricRetryJobs            = "retry_jobs"
	MetricNotifications        = "notifications"
	MetricMaintenanceLeader    = "maintenance_leader"
	MetricOldestPendingSeconds = "oldest_pending_seconds"
)

// BackoffType selects how RetryPolicy spaces retries.
type BackoffType string

const (
	// BackoffNone retries immediately.
	BackoffNone BackoffType = "none"
	// BackoffConstant waits BaseDelayMs.
	BackoffConstant BackoffType = "constant"
	// BackoffLinear waits BaseDelayMs times the attempt number.
	BackoffLinear BackoffType = "linear"
	// BackoffExponential waits BaseDelayMs times 2^(attempt-1).
	BackoffExponential BackoffType = "exponential"
)

// RetryPolicy controls the delay before a failed job is retried. The zero value
// disables backoff and requeues immediately.
type RetryPolicy struct {
	Backoff     BackoffType
	BaseDelayMs int64 // delay unit in milliseconds
	MaxDelayMs  int64 // upper bound in milliseconds; 0 = no cap
	// Jitter is the fraction of the delay that is randomized, in [0, 1]. 0,
	// the default, keeps delays exact. 0.5 picks between 50% and 100% of the
	// delay; 1 spreads it from zero to the full delay. Jitter only shortens a
	// delay, so MaxDelayMs remains an upper bound.
	Jitter float64
}

const maxDelayMs = int64(1<<63 - 1)

func (p RetryPolicy) validate() error {
	if p.BaseDelayMs < 0 {
		return fmt.Errorf("xeyqor: base delay must not be negative: %d", p.BaseDelayMs)
	}
	if p.MaxDelayMs < 0 {
		return fmt.Errorf("xeyqor: max delay must not be negative: %d", p.MaxDelayMs)
	}
	if p.Jitter < 0 || p.Jitter > 1 {
		return fmt.Errorf("xeyqor: jitter must be between 0 and 1: %g", p.Jitter)
	}

	switch p.Backoff {
	case "", BackoffNone:
		return nil
	case BackoffConstant, BackoffLinear, BackoffExponential:
		if p.BaseDelayMs == 0 {
			return fmt.Errorf("xeyqor: base delay is required for backoff %q", p.Backoff)
		}
		return nil
	default:
		return fmt.Errorf("xeyqor: unknown backoff type %q", p.Backoff)
	}
}

// delay returns the wait before the next run, given the attempt that just
// failed. Attempts below one are treated as the first attempt.
func (p RetryPolicy) delay(attempts int64) int64 {
	if attempts < 1 {
		attempts = 1
	}

	var delay int64
	switch p.Backoff {
	case BackoffConstant:
		delay = p.BaseDelayMs
	case BackoffLinear:
		delay = saturatingMul(p.BaseDelayMs, attempts)
	case BackoffExponential:
		shift := attempts - 1
		if shift >= 63 {
			delay = maxDelayMs
		} else {
			delay = saturatingMul(p.BaseDelayMs, int64(1)<<shift)
		}
	default:
		return 0
	}

	if p.MaxDelayMs > 0 && delay > p.MaxDelayMs {
		delay = p.MaxDelayMs
	}
	if p.Jitter > 0 {
		// Scale by [1-Jitter, 1] so the result never exceeds the capped delay.
		delay = int64(float64(delay) * (1 - p.Jitter + rand.Float64()*p.Jitter))
	}
	return delay
}

func saturatingMul(a, b int64) int64 {
	if a == 0 || b == 0 {
		return 0
	}
	if a > maxDelayMs/b {
		return maxDelayMs
	}
	return a * b
}

const (
	// defaultLeaseDuration is how long a claim stays valid before the reaper
	// may recover it. LeaseRenewal defaults to a third of this.
	defaultLeaseDuration = 30 * time.Second
	// claimWait bounds how long a claim blocks on the notification list.
	// go-redis does not interrupt a blocking read when ctx is cancelled, so a
	// zero timeout would keep Run from stopping while the queue is idle.
	claimWait = time.Second
	// defaultReapInterval is how often a worker scans for expired leases.
	defaultReapInterval = 10 * time.Second
	// defaultReapBatchSize caps how many expired leases one worker recovers per
	// tick, so a mass expiry cannot produce an unbounded burst.
	defaultReapBatchSize = 1000
	// promoteBatchSize caps how many due jobs move from each waiting set to
	// pending per tick.
	promoteBatchSize = 1000
	// retentionBatchSize caps how many completed or dead jobs one worker
	// removes per sweep.
	retentionBatchSize = 1000
)

// leaseConfig fills in the lease defaults and checks that the renewal interval
// leaves enough margin before the lease expires.
func leaseConfig(lease, renewal time.Duration) (time.Duration, time.Duration, error) {
	if lease == 0 {
		lease = defaultLeaseDuration
	}
	if lease < 0 {
		return 0, 0, fmt.Errorf("xeyqor: lease duration must not be negative: %s", lease)
	}
	if renewal == 0 {
		renewal = lease / 3
	}
	if renewal < 0 {
		return 0, 0, fmt.Errorf("xeyqor: lease renewal must not be negative: %s", renewal)
	}
	if renewal <= 0 {
		return 0, 0, errors.New("xeyqor: lease renewal must be positive")
	}
	// A renewal at or above half the lease leaves no room for a slow heartbeat
	// before the reaper can steal a job that is still running.
	if renewal*2 > lease {
		return 0, 0, fmt.Errorf("xeyqor: lease renewal %s must be at most half of lease duration %s", renewal, lease)
	}
	return lease, renewal, nil
}

var claimScript = redis.NewScript(
	`local leases = KEYS[1]
	local pending = KEYS[2]
	local running = KEYS[3]
	local orphaned = KEYS[4]
	local worker_id = ARGV[1]
	local job_prefix = ARGV[2]
	local lease_duration = tonumber(ARGV[3])

	-- Validate the job hash before moving the ID into running. A missing hash
	-- means there is nothing to run. Quarantine the orphan instead of deleting
	-- it so an operator can see what was dropped, then try the next entry.
	local job_id
	local job_key
	local orphans = 0
	while true do
		job_id = redis.call("LINDEX", pending, -1)
		if not job_id then
			if orphans > 0 then
				return {"", 0, orphans}
			end
			return nil
		end

		job_key = job_prefix .. "job:" .. job_id
		if redis.call("EXISTS", job_key) == 1 then
			break
		end

		redis.call("LREM", pending, 1, job_id)
		redis.call("LPUSH", orphaned, job_id)
		orphans = orphans + 1
	end

	redis.call("LMOVE", pending, running, "RIGHT", "LEFT")

	local t = redis.call("TIME")
	local seconds = tonumber(t[1])
	local microseconds = tonumber(t[2])
	local milliseconds = (seconds * 1000) + math.floor(microseconds / 1000)

	local lease_expiry = milliseconds + lease_duration
	redis.call("ZADD", leases, lease_expiry, job_id)

	local fencing_token = redis.call("HINCRBY", job_key, "fencing_token", 1)
	redis.call("HINCRBY", job_key, "attempts", 1)
	redis.call("HSET", job_key, "worker_id", worker_id, "status", "running")

	return {job_id, fencing_token, orphans}
`)

var heartbeatScript = redis.NewScript(
	`local running = KEYS[1]
	local job_key = KEYS[2]
	local leases = KEYS[3]
	local job_id = ARGV[1]
	local worker_id = ARGV[2]
	local fencing_token = ARGV[3]
	local lease_duration = ARGV[4]

	if redis.call("LPOS", running, job_id) == false then
		return 0
	end

	if redis.call("HGET", job_key, "worker_id") ~= worker_id then
		return 0
	end

	if tonumber(redis.call("HGET", job_key, "fencing_token")) ~= tonumber(fencing_token) then
		return 0
	end

	local lease_expiry = redis.call("ZSCORE", leases, job_id)
	
	if not lease_expiry then
		return 0
	end

	local t = redis.call("TIME")
	local seconds = tonumber(t[1])
	local microseconds = tonumber(t[2])
	local milliseconds = (seconds * 1000) + math.floor(microseconds / 1000)

	if tonumber(lease_expiry) <= milliseconds then
		return 0
	end

	local new_lease = milliseconds + tonumber(lease_duration)

	redis.call("ZADD", leases, new_lease, job_id)
	return 1`)

var completeScript = redis.NewScript(
	`local running = KEYS[1]
	local leases = KEYS[2]
	local completed = KEYS[3]
	local job = KEYS[4]

	local job_id = ARGV[1]
	local worker_id = ARGV[2]
	local fencing_token = tonumber(ARGV[3])

	if redis.call("HGET", job, "worker_id") ~= worker_id then
		return 0
	end

	local stored_token = tonumber(redis.call("HGET", job, "fencing_token"))
	if not stored_token or stored_token ~= fencing_token then
		return 0
	end

	if redis.call("LPOS", running, job_id) == false then
		return 0
	end

	local lease_expiry = redis.call("ZSCORE", leases, job_id)
	if not lease_expiry then
		return 0
	end

	local t = redis.call("TIME")
	local milliseconds = (tonumber(t[1]) * 1000) + math.floor(tonumber(t[2]) / 1000)
	if tonumber(lease_expiry) <= milliseconds then
		return 0
	end

	if redis.call("LREM", running, 1, job_id) ~= 1 then
		return 0
	end

	redis.call("ZREM", leases, job_id)
	redis.call("RPUSH", completed, job_id)
	redis.call("HSET", job, "status", "completed", "completed_at", milliseconds)
	return 1`)

var retryScript = redis.NewScript(
	`local running = KEYS[1]
	local leases = KEYS[2]
	local pending = KEYS[3]
	local notifications = KEYS[4]
	local dead = KEYS[5]
	local job_key = KEYS[6]
	local idempotency_key = KEYS[7]
	local retry = KEYS[8]

	local job_id = ARGV[1]
	local worker_id = ARGV[2]
	local fencing_token = tonumber(ARGV[3])
	local raw_idempotency_key = ARGV[4]
	local delay_ms = tonumber(ARGV[5]) or 0
	local force_dead = tonumber(ARGV[6]) or 0

	if redis.call("HGET", job_key, "worker_id") ~= worker_id then
		return 0
	end

	local stored_token = tonumber(redis.call("HGET", job_key, "fencing_token"))
	if not stored_token or stored_token ~= fencing_token then
		return 0
	end

	if redis.call("LPOS", running, job_id) == false then
		return 0
	end

	local lease_expiry = redis.call("ZSCORE", leases, job_id)
	if not lease_expiry then
		return 0
	end

	local t = redis.call("TIME")
	local milliseconds = (tonumber(t[1]) * 1000) + math.floor(tonumber(t[2]) / 1000)
	if tonumber(lease_expiry) <= milliseconds then
		return 0
	end

	if redis.call("LREM", running, 1, job_id) ~= 1 then
		return 0
	end

	redis.call("ZREM", leases, job_id)

	-- attempts is incremented when a job is claimed, so it already counts this run.
	local attempts = tonumber(redis.call("HGET", job_key, "attempts")) or 0
	local max_retries = tonumber(redis.call("HGET", job_key, "max_retries")) or 0

	if force_dead == 1 or attempts > max_retries then
		redis.call("RPUSH", dead, job_id)
		redis.call("HSET", job_key, "status", "dead", "dead_at", milliseconds, "worker_id", "")
		-- A dead job must not keep blocking its idempotency key for the rest of
		-- the TTL, otherwise the same key can never enqueue a fresh job.
		if raw_idempotency_key ~= "" then
			redis.call("DEL", idempotency_key)
		end
		return 2
	end

	redis.call("HSET", job_key, "worker_id", "", "status", "pending")
	if delay_ms > 0 then
		redis.call("ZADD", retry, milliseconds + delay_ms, job_id)
	else
		redis.call("LPUSH", pending, job_id)
		-- One wake-up token is enough; a woken worker drains pending directly.
		if redis.call("LLEN", notifications) == 0 then
			redis.call("LPUSH", notifications, job_id)
		end
	end
	return 1`)

var releaseScript = redis.NewScript(
	`local running = KEYS[1]
	local leases = KEYS[2]
	local pending = KEYS[3]
	local notifications = KEYS[4]
	local job_key = KEYS[5]

	local job_id = ARGV[1]
	local worker_id = ARGV[2]
	local fencing_token = tonumber(ARGV[3])

	if redis.call("HGET", job_key, "worker_id") ~= worker_id then
		return 0
	end

	local stored_token = tonumber(redis.call("HGET", job_key, "fencing_token"))
	if not stored_token or stored_token ~= fencing_token then
		return 0
	end

	local lease_expiry = redis.call("ZSCORE", leases, job_id)
	if not lease_expiry then
		return 0
	end

	local t = redis.call("TIME")
	local milliseconds = (tonumber(t[1]) * 1000) + math.floor(tonumber(t[2]) / 1000)
	if tonumber(lease_expiry) <= milliseconds then
		return 0
	end

	if redis.call("LREM", running, 1, job_id) ~= 1 then
		return 0
	end

	redis.call("ZREM", leases, job_id)

	-- The run was aborted by shutdown, not failed by the job, so give the
	-- attempt back. The counter never goes below zero.
	local attempts = tonumber(redis.call("HGET", job_key, "attempts")) or 0
	if attempts > 0 then
		redis.call("HINCRBY", job_key, "attempts", -1)
	end

	redis.call("HSET", job_key, "worker_id", "", "status", "pending")
	redis.call("LPUSH", pending, job_id)
	-- One wake-up token is enough; a woken worker drains pending directly.
	if redis.call("LLEN", notifications) == 0 then
		redis.call("LPUSH", notifications, job_id)
	end
	return 1`)

var reapScript = redis.NewScript(
	`local running = KEYS[1]
	local leases = KEYS[2]
	local pending = KEYS[3]
	local notifications = KEYS[4]
	local dead = KEYS[5]
	local job_key = KEYS[6]
	local idempotency_key = KEYS[7]
	local retry = KEYS[8]

	local job_id = ARGV[1]
	local raw_idempotency_key = ARGV[2]
	local delay_ms = tonumber(ARGV[3]) or 0

	-- Re-check the lease inside the script: a heartbeat may have renewed it
	-- between the scan and this call.
	local lease_expiry = redis.call("ZSCORE", leases, job_id)
	if not lease_expiry then
		return 0
	end

	local t = redis.call("TIME")
	local milliseconds = (tonumber(t[1]) * 1000) + math.floor(tonumber(t[2]) / 1000)
	if tonumber(lease_expiry) > milliseconds then
		return 0
	end

	-- The lease is stale if the job is no longer in running.
	if redis.call("LPOS", running, job_id) == false then
		redis.call("ZREM", leases, job_id)
		return 0
	end

	if redis.call("LREM", running, 1, job_id) ~= 1 then
		return 0
	end

	redis.call("ZREM", leases, job_id)

	-- A crash consumes the attempt: it was incremented when the job was
	-- claimed. Only a graceful release refunds it.
	local attempts = tonumber(redis.call("HGET", job_key, "attempts")) or 0
	local max_retries = tonumber(redis.call("HGET", job_key, "max_retries")) or 0

	if attempts > max_retries then
		redis.call("RPUSH", dead, job_id)
		redis.call("HSET", job_key, "status", "dead", "dead_at", milliseconds, "worker_id", "")
		if raw_idempotency_key ~= "" then
			redis.call("DEL", idempotency_key)
		end
		return 2
	end

	redis.call("HSET", job_key, "worker_id", "", "status", "pending")
	if delay_ms > 0 then
		redis.call("ZADD", retry, milliseconds + delay_ms, job_id)
	else
		redis.call("LPUSH", pending, job_id)
		-- One wake-up token is enough; a woken worker drains pending directly.
		if redis.call("LLEN", notifications) == 0 then
			redis.call("LPUSH", notifications, job_id)
		end
	end
	return 1`)

var promoteScript = redis.NewScript(
	`local scheduled = KEYS[1]
	local retry = KEYS[2]
	local pending = KEYS[3]
	local notifications = KEYS[4]
	local job_prefix = ARGV[1]
	local limit = tonumber(ARGV[2])

	local t = redis.call("TIME")
	local milliseconds = (tonumber(t[1]) * 1000) + math.floor(tonumber(t[2]) / 1000)

	local scheduled_moved = 0
	local retry_moved = 0
	local last_moved

	-- Each waiting set gets its own batch so a sustained stream of due delayed
	-- jobs cannot starve retries. A missing job hash still moves to pending;
	-- claim quarantines it there, keeping orphan handling in one place.
	while scheduled_moved < limit do
		local entry = redis.call("ZRANGE", scheduled, 0, 0, "WITHSCORES")
		if #entry == 0 then
			break
		end
		if tonumber(entry[2]) > milliseconds then
			break
		end
		redis.call("ZREM", scheduled, entry[1])
		redis.call("LPUSH", pending, entry[1])
		redis.call("HSET", job_prefix .. "job:" .. entry[1], "status", "pending")
		last_moved = entry[1]
		scheduled_moved = scheduled_moved + 1
	end

	while retry_moved < limit do
		local entry = redis.call("ZRANGE", retry, 0, 0, "WITHSCORES")
		if #entry == 0 then
			break
		end
		if tonumber(entry[2]) > milliseconds then
			break
		end
		redis.call("ZREM", retry, entry[1])
		redis.call("LPUSH", pending, entry[1])
		redis.call("HSET", job_prefix .. "job:" .. entry[1], "status", "pending")
		last_moved = entry[1]
		retry_moved = retry_moved + 1
	end

	-- One wake-up token covers every promoted job.
	if scheduled_moved + retry_moved > 0 and redis.call("LLEN", notifications) == 0 then
		redis.call("LPUSH", notifications, last_moved)
	end

	return {scheduled_moved, retry_moved}`)

// maintenanceLockScript acquires the leader lock when it is free and renews it
// when this worker already holds it.
var maintenanceLockScript = redis.NewScript(
	`local lock = KEYS[1]
	local token = ARGV[1]
	local ttl = tonumber(ARGV[2])

	local current = redis.call("GET", lock)
	if not current then
		redis.call("SET", lock, token, "PX", ttl)
		return 1
	end
	if current == token then
		redis.call("PEXPIRE", lock, ttl)
		return 1
	end
	return 0`)

// maintenanceUnlockScript releases the lock only when this worker still holds
// it, so a stale worker cannot delete a newer leader's lock.
var maintenanceUnlockScript = redis.NewScript(
	`if redis.call("GET", KEYS[1]) == ARGV[1] then
		return redis.call("DEL", KEYS[1])
	end
	return 0`)

var cleanupScript = redis.NewScript(
	`local list = KEYS[1]
	local job_prefix = ARGV[1]
	local timestamp_field = ARGV[2]
	local retention_ms = tonumber(ARGV[3])
	local limit = tonumber(ARGV[4])

	local t = redis.call("TIME")
	local now = (tonumber(t[1]) * 1000) + math.floor(tonumber(t[2]) / 1000)
	local cutoff = now - retention_ms

	local removed = 0
	while removed < limit do
		-- Completed and dead jobs are pushed with RPUSH, so the oldest is at 0.
		local job_id = redis.call("LINDEX", list, 0)
		if not job_id then
			break
		end

		local job_key = job_prefix .. "job:" .. job_id
		local timestamp = tonumber(redis.call("HGET", job_key, timestamp_field))
		-- A missing timestamp means the record predates the field; since it is
		-- at the old end of the list, treat it as expired so it cannot block
		-- the sweep forever.
		if timestamp and timestamp > cutoff then
			break
		end

		redis.call("LPOP", list)

		-- The job record is gone, so the idempotency reservation must go with
		-- it. Otherwise a fresh job with the same key resolves to a missing ID.
		local idempotency_key = redis.call("HGET", job_key, "idempotency_key")
		if idempotency_key and idempotency_key ~= "" then
			redis.call("DEL", job_prefix .. "idempotency:" .. idempotency_key)
		end
		redis.call("DEL", job_key)
		removed = removed + 1
	end

	return removed`)

// Worker consumes jobs from one queue. Build it with NewWorker, then call Run.
type Worker struct {
	Name        string // required; must match the queue name
	Concurrency int64  // max jobs in flight
	// LeaseDuration is how long a claim stays valid before the reaper may
	// recover it. 0 = 30s.
	LeaseDuration time.Duration
	// LeaseRenewal is how often a running job extends its lease. It must be
	// positive and at most half of LeaseDuration. 0 = LeaseDuration / 3.
	LeaseRenewal time.Duration
	// JobTimeout bounds how long a handler may run. 0, the default, sets no
	// deadline. A handler that honors its context is cancelled and retried at
	// the deadline; one that ignores it is abandoned to the reaper, which may
	// run the job again while the old handler is still going.
	JobTimeout time.Duration
	// DrainTimeout is how long Run waits for in-flight jobs to finish after its
	// context is cancelled. 0, the default, cancels them immediately.
	DrainTimeout time.Duration
	// MaintenanceJitter is the fraction of ReapInterval that the first
	// maintenance tick is delayed by, in [0, 1]. 0, the default, starts
	// immediately. A non-zero value de-synchronizes workers that start together.
	MaintenanceJitter float64
	// MaintenanceElection makes one worker per queue the maintenance leader.
	// When false, the default, every worker runs recovery, promotion, and
	// retention. Election is opt-in: a single worker gains nothing from it, and
	// a stale lock can delay maintenance after a restart.
	MaintenanceElection bool
	Handler             Handler               // required; processes claimed jobs
	OnError             func(error)           // optional; receives job and reaper failures; must not block
	OnMetric            func(Metric)          // optional; receives counters and gauges; must not block
	Redis               redis.UniversalClient // required
	Retry               RetryPolicy           // optional backoff for failed jobs
	// ReapInterval is how often expired leases are recovered; 0 = 10s.
	ReapInterval  time.Duration
	ReapBatchSize int // max expired jobs recovered per tick; 0 = 1000
	// CompletedRetention and DeadRetention bound how long finished jobs are
	// kept. 0, the default, retains them forever.
	CompletedRetention time.Duration
	DeadRetention      time.Duration
}

// WorkerConfig configures a Worker. Each field documents its zero-value
// default.
type WorkerConfig struct {
	Name        string // required; must match the queue name
	Concurrency int64  // max jobs in flight; 0 means 1
	// LeaseDuration is how long a claim stays valid before the reaper may
	// recover it. 0 = 30s.
	LeaseDuration time.Duration
	// LeaseRenewal is how often a running job extends its lease. It must be
	// positive and at most half of LeaseDuration. 0 = LeaseDuration / 3.
	LeaseRenewal time.Duration
	// JobTimeout bounds how long a handler may run. 0, the default, sets no
	// deadline. A handler that honors its context is cancelled and retried at
	// the deadline; one that ignores it is abandoned to the reaper, which may
	// run the job again while the old handler is still going.
	JobTimeout time.Duration
	// DrainTimeout is how long Run waits for in-flight jobs to finish after its
	// context is cancelled. 0, the default, cancels them immediately.
	DrainTimeout time.Duration
	// MaintenanceJitter is the fraction of ReapInterval that the first
	// maintenance tick is delayed by, in [0, 1]. 0, the default, starts
	// immediately. A non-zero value de-synchronizes workers that start together.
	MaintenanceJitter float64
	// MaintenanceElection makes one worker per queue the maintenance leader.
	// When false, the default, every worker runs recovery, promotion, and
	// retention. Election is opt-in: a single worker gains nothing from it, and
	// a stale lock can delay maintenance after a restart.
	MaintenanceElection bool
	Redis               redis.UniversalClient // required
	Handler             Handler               // required; processes claimed jobs
	OnError             func(error)           // optional; receives job and reaper failures; must not block
	OnMetric            func(Metric)          // optional; receives counters and gauges; must not block
	Retry               RetryPolicy           // optional backoff for failed jobs
	// ReapInterval is how often expired leases are recovered; 0 = 10s.
	ReapInterval  time.Duration
	ReapBatchSize int // max expired jobs recovered per tick; 0 = 1000
	// CompletedRetention and DeadRetention bound how long finished jobs are
	// kept. 0, the default, retains them forever.
	CompletedRetention time.Duration
	DeadRetention      time.Duration
}

// NewWorker validates cfg, applies defaults, and pings Redis. Handler is
// required.
func NewWorker(ctx context.Context, cfg WorkerConfig) (*Worker, error) {

	// confirm the redis client is provided
	if cfg.Redis == nil {
		return nil, errors.New("xeyqor: redis client is required")
	}

	//confirm queue name is provided and usable as a key segment
	if err := validateQueueName(cfg.Name); err != nil {
		return nil, err
	}

	if cfg.Concurrency < 0 {
		return nil, fmt.Errorf("xeyqor: concurrency must not be negative: %d", cfg.Concurrency)
	}

	if cfg.Concurrency == 0 {
		cfg.Concurrency = 1
	}

	if cfg.Handler == nil {
		return nil, errors.New("xeyqor: handler is required")
	}

	if cfg.ReapInterval < 0 {
		return nil, fmt.Errorf("xeyqor: reap interval must not be negative: %s", cfg.ReapInterval)
	}

	if cfg.ReapBatchSize < 0 {
		return nil, fmt.Errorf("xeyqor: reap batch size must not be negative: %d", cfg.ReapBatchSize)
	}

	if cfg.CompletedRetention < 0 {
		return nil, fmt.Errorf("xeyqor: completed retention must not be negative: %s", cfg.CompletedRetention)
	}

	if cfg.DeadRetention < 0 {
		return nil, fmt.Errorf("xeyqor: dead retention must not be negative: %s", cfg.DeadRetention)
	}

	if cfg.JobTimeout < 0 {
		return nil, fmt.Errorf("xeyqor: job timeout must not be negative: %s", cfg.JobTimeout)
	}

	if cfg.DrainTimeout < 0 {
		return nil, fmt.Errorf("xeyqor: drain timeout must not be negative: %s", cfg.DrainTimeout)
	}

	if cfg.MaintenanceJitter < 0 || cfg.MaintenanceJitter > 1 {
		return nil, fmt.Errorf("xeyqor: maintenance jitter must be between 0 and 1: %g", cfg.MaintenanceJitter)
	}

	lease, renewal, err := leaseConfig(cfg.LeaseDuration, cfg.LeaseRenewal)
	if err != nil {
		return nil, err
	}
	cfg.LeaseDuration = lease
	cfg.LeaseRenewal = renewal

	if err := cfg.Retry.validate(); err != nil {
		return nil, err
	}

	// ping redis
	if err := cfg.Redis.Ping(ctx).Err(); err != nil {
		return nil, fmt.Errorf("xeyqor: ping redis %w", err)
	}

	worker := &Worker{
		Name:                cfg.Name,
		Concurrency:         cfg.Concurrency,
		LeaseDuration:       cfg.LeaseDuration,
		LeaseRenewal:        cfg.LeaseRenewal,
		JobTimeout:          cfg.JobTimeout,
		DrainTimeout:        cfg.DrainTimeout,
		MaintenanceJitter:   cfg.MaintenanceJitter,
		MaintenanceElection: cfg.MaintenanceElection,
		Redis:               cfg.Redis,
		Handler:             cfg.Handler,
		OnError:             cfg.OnError,
		OnMetric:            cfg.OnMetric,
		Retry:               cfg.Retry,
		ReapInterval:        cfg.ReapInterval,
		ReapBatchSize:       cfg.ReapBatchSize,
		CompletedRetention:  cfg.CompletedRetention,
		DeadRetention:       cfg.DeadRetention,
	}

	return worker, nil
}

func (w *Worker) claim(ctx context.Context, workerID string) (Job, error) {
	for {
		if err := ctx.Err(); err != nil {
			return Job{}, err
		}

		job, ok, err := w.tryClaim(ctx, workerID)
		if err != nil {
			return Job{}, err
		}
		if ok {
			return job, nil
		}

		// A timeout expiry is not an error: it only means no job arrived, so
		// the loop checks ctx and tries to claim again.
		_, err = w.Redis.BLPop(ctx, claimWait, "xeyqor:{"+w.Name+"}:notifications").Result()
		if err != nil && !errors.Is(err, redis.Nil) {
			return Job{}, err
		}
	}
}

func (w *Worker) tryClaim(ctx context.Context, workerID string) (Job, bool, error) {
	if workerID == "" {
		return Job{}, false, errors.New("xeyqor: worker ID is required")
	}

	prefix := "xeyqor:{" + w.Name + "}:"
	keys := []string{prefix + "leases", prefix + "pending", prefix + "running", prefix + "orphaned"}

	result, err := claimScript.Run(ctx, w.Redis, keys, workerID, prefix, w.LeaseDuration.Milliseconds()).Result()

	if errors.Is(err, redis.Nil) {
		return Job{}, false, nil
	}
	if err != nil {
		return Job{}, false, err
	}
	if result == nil {
		return Job{}, false, nil
	}

	values, ok := result.([]interface{})
	if !ok || len(values) != 3 {
		return Job{}, false, fmt.Errorf("unexpected claim result: %T", result)
	}

	jobID, ok1 := values[0].(string)
	fencingToken, ok2 := values[1].(int64)
	orphans, ok3 := values[2].(int64)
	if !ok1 || !ok2 || !ok3 {
		return Job{}, false, errors.New("unexpected claim result types")
	}

	if orphans > 0 {
		w.emit(MetricJobsOrphaned, MetricCounter, float64(orphans))
	}
	if jobID == "" {
		return Job{}, false, nil
	}

	var job Job
	if err := w.Redis.HGetAll(ctx, prefix+"job:"+jobID).Scan(&job); err != nil {
		return Job{}, false, err
	}
	if job.ID == "" {
		return Job{}, false, fmt.Errorf("job has no data: %s", jobID)
	}

	job.FencingToken = fencingToken
	job.WorkerID = workerID

	w.emit(MetricJobsClaimed, MetricCounter, 1)
	return job, true, nil
}

func (w *Worker) heartbeat(ctx context.Context, jobID string, workerID string, fencingToken int64, leaseDuration time.Duration, ticker *time.Ticker) error {

	if workerID == "" {
		return errors.New("xeyqor: worker ID is required")
	}
	if ticker == nil {
		return errors.New("xeyqor: ticker is required")
	}
	if leaseDuration <= 0 {
		return fmt.Errorf("lease duration cannot be 0 or less")
	}

	prefix := "xeyqor:{" + w.Name + "}:"
	keys := []string{prefix + "running", prefix + "job:" + jobID, prefix + "leases"}

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			count, err := heartbeatScript.Run(ctx, w.Redis, keys, jobID, workerID, fencingToken, leaseDuration.Milliseconds()).Int64()

			if err != nil {
				return err
			}

			switch count {
			case 0:
				return fmt.Errorf("heartbeat rejected: worker ownership of lease validation failed")
			case 1:
				continue
			default:
				return fmt.Errorf("unexpected heartbeat result %T", count)
			}
		}
	}

}

func (w *Worker) complete(ctx context.Context, jobID, workerID string, fencingToken int64) error {
	if jobID == "" {
		return errors.New("xeyqor: job ID is required")
	}
	if workerID == "" {
		return errors.New("xeyqor: worker ID is required")
	}
	if fencingToken <= 0 {
		return errors.New("xeyqor: fencing token must be positive")
	}

	prefix := "xeyqor:{" + w.Name + "}:"
	keys := []string{
		prefix + "running",
		prefix + "leases",
		prefix + "completed",
		prefix + "job:" + jobID,
	}

	count, err := completeScript.Run(ctx, w.Redis, keys, jobID, workerID, fencingToken).Int64()
	if err != nil {
		return err
	}
	if count == 0 {
		return errors.New("xeyqor: job completion rejected: ownership or lease validation failed")
	}
	if count != 1 {
		return fmt.Errorf("xeyqor: unexpected complete result: %d", count)
	}

	w.emit(MetricJobsCompleted, MetricCounter, 1)
	return nil
}

func (w *Worker) retry(ctx context.Context, job Job) error {
	return w.finish(ctx, job, false)
}

// finish records a failed run. A permanent failure is dead-lettered without
// consuming the remaining retries.
func (w *Worker) finish(ctx context.Context, job Job, permanent bool) error {
	if job.ID == "" {
		return errors.New("xeyqor: job ID is required")
	}
	if job.WorkerID == "" {
		return errors.New("xeyqor: job has no worker ID")
	}
	if job.FencingToken <= 0 {
		return errors.New("xeyqor: job has an invalid fencing token")
	}

	prefix := "xeyqor:{" + w.Name + "}:"
	keys := []string{
		prefix + "running",
		prefix + "leases",
		prefix + "pending",
		prefix + "notifications",
		prefix + "dead",
		prefix + "job:" + job.ID,
		prefix + "idempotency:" + job.IdempotencyKey,
		prefix + "retry",
	}

	forceDead := 0
	if permanent {
		forceDead = 1
	}

	delayMs := w.Retry.delay(job.Attempts)
	count, err := retryScript.Run(ctx, w.Redis, keys, job.ID, job.WorkerID, job.FencingToken, job.IdempotencyKey, delayMs, forceDead).Int64()
	if err != nil {
		return err
	}

	switch count {
	case 0:
		return errors.New("xeyqor: job retry rejected: ownership or lease validation failed")
	case 1:
		w.emit(MetricJobsRetried, MetricCounter, 1)
		return nil
	case 2:
		w.emit(MetricJobsDead, MetricCounter, 1)
		return nil
	default:
		return fmt.Errorf("xeyqor: unexpected retry result: %d", count)
	}
}

func (w *Worker) release(ctx context.Context, job Job) error {
	if job.ID == "" {
		return errors.New("xeyqor: job ID is required")
	}
	if job.WorkerID == "" {
		return errors.New("xeyqor: job has no worker ID")
	}
	if job.FencingToken <= 0 {
		return errors.New("xeyqor: job has an invalid fencing token")
	}

	prefix := "xeyqor:{" + w.Name + "}:"
	keys := []string{
		prefix + "running",
		prefix + "leases",
		prefix + "pending",
		prefix + "notifications",
		prefix + "job:" + job.ID,
	}

	count, err := releaseScript.Run(ctx, w.Redis, keys, job.ID, job.WorkerID, job.FencingToken).Int64()
	if err != nil {
		return err
	}

	switch count {
	case 0:
		return errors.New("xeyqor: job release rejected: ownership validation failed")
	case 1:
		w.emit(MetricJobsReleased, MetricCounter, 1)
		return nil
	default:
		return fmt.Errorf("xeyqor: unexpected release result: %d", count)
	}
}

// renewMaintenanceLock acquires the leader lock when it is free and renews it
// when this worker already holds it. It reports whether this worker is leader.
func (w *Worker) renewMaintenanceLock(ctx context.Context, token string, ttl time.Duration) (bool, error) {
	prefix := "xeyqor:{" + w.Name + "}:"
	result, err := maintenanceLockScript.Run(
		ctx,
		w.Redis,
		[]string{prefix + "maintenance_lock"},
		token,
		ttl.Milliseconds(),
	).Int64()
	if err != nil {
		return false, fmt.Errorf("renew maintenance lock: %w", err)
	}
	return result == 1, nil
}

// releaseMaintenanceLock gives up leadership early so another worker can take
// over without waiting for the lock to expire.
func (w *Worker) releaseMaintenanceLock(ctx context.Context, token string) error {
	prefix := "xeyqor:{" + w.Name + "}:"
	if err := maintenanceUnlockScript.Run(
		ctx,
		w.Redis,
		[]string{prefix + "maintenance_lock"},
		token,
	).Err(); err != nil {
		return fmt.Errorf("release maintenance lock: %w", err)
	}
	return nil
}

func (w *Worker) maintenanceLoop(ctx context.Context, reapInterval, promoteInterval time.Duration) {
	var (
		lockToken string
		lockTTL   time.Duration
		leader    bool
	)
	if w.MaintenanceElection {
		lockToken = uuid.NewString()
		// Survive a few missed renewals so a brief pause does not hand over the
		// lock, but recover quickly if the leader stops renewing.
		lockTTL = 3 * reapInterval
		if lockTTL < time.Second {
			lockTTL = time.Second
		}
		defer func() {
			releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
			defer cancel()
			_ = w.releaseMaintenanceLock(releaseCtx, lockToken)
		}()
	}

	// Offset the first tick so workers that start together do not scan in
	// lockstep for their whole lifetime.
	if w.MaintenanceJitter > 0 {
		offset := time.Duration(rand.Float64() * w.MaintenanceJitter * float64(reapInterval))
		if offset > 0 {
			timer := time.NewTimer(offset)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		}
	}

	reapTicker := time.NewTicker(reapInterval)
	defer reapTicker.Stop()

	promoteTicker := time.NewTicker(promoteInterval)
	defer promoteTicker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-reapTicker.C:
			if !w.MaintenanceElection || leader {
				if err := w.reapOnce(ctx); err != nil && ctx.Err() == nil {
					w.report(err)
				}
			}
		case <-promoteTicker.C:
			if w.MaintenanceElection {
				var err error
				leader, err = w.renewMaintenanceLock(ctx, lockToken, lockTTL)
				if err != nil && ctx.Err() == nil {
					w.report(&ReaperError{Err: err})
				}
				leaderValue := 0.0
				if leader {
					leaderValue = 1
				}
				w.emit(MetricMaintenanceLeader, MetricGauge, leaderValue)
			}

			// Gauges are read-only and stay on every worker so each process
			// reports the queue it serves. Only mutations are leader-only.
			if !w.MaintenanceElection || leader {
				if _, err := w.promoteOnce(ctx); err != nil && ctx.Err() == nil {
					w.report(err)
				}
				if err := w.cleanupOnce(ctx); err != nil && ctx.Err() == nil {
					w.report(err)
				}
			}
			w.observeGauges(ctx)
		}
	}
}

// promoteOnce moves at most promoteBatchSize due scheduled jobs and retries
// into pending.
func (w *Worker) promoteOnce(ctx context.Context) (int64, error) {
	prefix := "xeyqor:{" + w.Name + "}:"
	keys := []string{
		prefix + "scheduled",
		prefix + "retry",
		prefix + "pending",
		prefix + "notifications",
	}

	counts, err := promoteScript.Run(ctx, w.Redis, keys, prefix, promoteBatchSize).Int64Slice()
	if err != nil {
		return 0, &ReaperError{Err: fmt.Errorf("promote jobs: %w", err)}
	}
	if len(counts) != 2 {
		return 0, &ReaperError{Err: fmt.Errorf("promote jobs: unexpected result length %d", len(counts))}
	}

	scheduled, retried := counts[0], counts[1]
	if scheduled > 0 {
		w.emit(MetricScheduledPromoted, MetricCounter, float64(scheduled))
	}
	if retried > 0 {
		w.emit(MetricRetriesPromoted, MetricCounter, float64(retried))
	}
	return scheduled + retried, nil
}

// cleanupOnce removes at most retentionBatchSize finished jobs that are past
// their configured retention window. A zero window retains everything, so a
// worker with no retention configured never deletes a job.
func (w *Worker) cleanupOnce(ctx context.Context) error {
	prefix := "xeyqor:{" + w.Name + "}:"

	var errs []error
	if w.CompletedRetention > 0 {
		if err := w.cleanupList(ctx, prefix, "completed", "completed_at", w.CompletedRetention); err != nil {
			errs = append(errs, err)
		}
	}
	if w.DeadRetention > 0 {
		if err := w.cleanupList(ctx, prefix, "dead", "dead_at", w.DeadRetention); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (w *Worker) cleanupList(ctx context.Context, prefix, list, timestampField string, retention time.Duration) error {
	keys := []string{prefix + list}

	removed, err := cleanupScript.Run(ctx, w.Redis, keys, prefix, timestampField, retention.Milliseconds(), retentionBatchSize).Int64()
	if err != nil {
		return &ReaperError{Err: fmt.Errorf("cleanup %s: %w", list, err)}
	}
	if removed > 0 {
		w.emit(MetricJobsRemoved, MetricCounter, float64(removed))
	}
	return nil
}

// reapOnce recovers at most ReapBatchSize expired leases. A lease that is
// renewed between the scan and the script is skipped by the script itself.
func (w *Worker) reapOnce(ctx context.Context) error {
	batch := w.ReapBatchSize
	if batch <= 0 {
		batch = defaultReapBatchSize
	}

	prefix := "xeyqor:{" + w.Name + "}:"

	now, err := w.Redis.Time(ctx).Result()
	if err != nil {
		return &ReaperError{Err: fmt.Errorf("read time: %w", err)}
	}

	ids, err := w.Redis.ZRangeByScore(ctx, prefix+"leases", &redis.ZRangeBy{
		Min:    "-inf",
		Max:    strconv.FormatInt(now.UnixMilli(), 10),
		Offset: 0,
		Count:  int64(batch),
	}).Result()
	if err != nil {
		return &ReaperError{Err: fmt.Errorf("scan leases: %w", err)}
	}

	var errs []error
	for _, id := range ids {
		if ctx.Err() != nil {
			break
		}
		if err := w.reapJob(ctx, prefix, id); err != nil {
			errs = append(errs, err)
		}
	}

	return errors.Join(errs...)
}

func (w *Worker) reapJob(ctx context.Context, prefix, jobID string) error {
	values, err := w.Redis.HMGet(ctx, prefix+"job:"+jobID, "idempotency_key", "attempts").Result()
	if err != nil {
		return &JobError{JobID: jobID, Err: fmt.Errorf("read job: %w", err)}
	}

	idempotencyKey, _ := values[0].(string)
	var attempts int64
	if raw, ok := values[1].(string); ok {
		if parsed, parseErr := strconv.ParseInt(raw, 10, 64); parseErr == nil {
			attempts = parsed
		}
	}
	delayMs := w.Retry.delay(attempts)

	keys := []string{
		prefix + "running",
		prefix + "leases",
		prefix + "pending",
		prefix + "notifications",
		prefix + "dead",
		prefix + "job:" + jobID,
		prefix + "idempotency:" + idempotencyKey,
		prefix + "retry",
	}

	count, err := reapScript.Run(ctx, w.Redis, keys, jobID, idempotencyKey, delayMs).Int64()
	if err != nil {
		return &JobError{JobID: jobID, Err: err}
	}

	switch count {
	case 0:
		return nil
	case 1:
		w.emit(MetricJobsReaped, MetricCounter, 1)
		return nil
	case 2:
		w.emit(MetricJobsReaped, MetricCounter, 1)
		w.emit(MetricJobsDead, MetricCounter, 1)
		return nil
	default:
		return &JobError{JobID: jobID, Err: fmt.Errorf("unexpected reap result: %d", count)}
	}
}

func (w *Worker) process(ctx context.Context, job Job) error {
	if w.Handler == nil {
		return errors.New("xeyqor: worker handler is required")
	}
	if job.WorkerID == "" {
		return errors.New("xeyqor: job has no worker ID")
	}
	if job.FencingToken <= 0 {
		return errors.New("xeyqor: job has an invalid fencing token")
	}

	var (
		handlerCtx  context.Context
		stopHandler context.CancelFunc
	)
	if w.JobTimeout > 0 {
		handlerCtx, stopHandler = context.WithTimeout(ctx, w.JobTimeout)
	} else {
		handlerCtx, stopHandler = context.WithCancel(ctx)
	}
	defer stopHandler()

	heartbeatCtx, stopHeartbeat := context.WithCancel(ctx)
	defer stopHeartbeat()

	ticker := time.NewTicker(w.LeaseRenewal)
	defer ticker.Stop()

	heartbeatDone := make(chan error, 1)
	handlerDone := make(chan error, 1)

	go func() {
		heartbeatDone <- w.heartbeat(
			heartbeatCtx,
			job.ID,
			job.WorkerID,
			job.FencingToken,
			w.LeaseDuration,
			ticker,
		)
	}()

	go func() {
		// A panicking handler must fail the job, not the worker.
		defer func() {
			if r := recover(); r != nil {
				handlerDone <- fmt.Errorf("xeyqor: handler panicked: %v", r)
			}
		}()
		handlerDone <- w.Handler(handlerCtx, job)
	}()

	// A cancelled handler gets a short window to return before it is abandoned.
	// The window scales down with the timeout so small values stay responsive.
	var abandon <-chan time.Time
	if w.JobTimeout > 0 {
		timer := time.NewTimer(w.JobTimeout + min(time.Second, w.JobTimeout))
		defer timer.Stop()
		abandon = timer.C
	}

	var (
		handlerErr       error
		heartbeatErr     error
		heartbeatRunning = true
		abandoned        bool
	)

	// Lease renewal stops only after the outcome has been written.
	stopBeat := func() {
		if !heartbeatRunning {
			return
		}
		heartbeatRunning = false
		stopHeartbeat()
		<-heartbeatDone
	}
	defer stopBeat()

	// Wait for the handler, but never forever once it has been cancelled.
	waitHandler := func() {
		select {
		case handlerErr = <-handlerDone:
		case <-abandon:
			abandoned = true
		}
	}

	select {
	case handlerErr = <-handlerDone:
		// Keep the heartbeat running while the outcome is recorded. A slow
		// completion must not let the lease expire underneath us.

	case heartbeatErr = <-heartbeatDone:
		heartbeatRunning = false
		// Stop the handler and wait, but do not wait forever.
		stopHandler()
		waitHandler()

	case <-abandon:
		abandoned = true
	}

	if abandoned {
		w.emit(MetricJobsTimeoutStuck, MetricCounter, 1)
		stopBeat()
		// The job stays in running with its lease. Stopping the heartbeat lets
		// the lease expire, and the reaper recovers it like a crashed job.
		return fmt.Errorf("xeyqor: job %s exceeded %s and did not return", job.ID, w.JobTimeout)
	}

	// A handler can succeed at the same moment the heartbeat stops. Record that
	// success rather than losing it.
	if handlerErr == nil {
		// Record success even while shutting down; otherwise the job stays in running.
		if err := w.complete(context.WithoutCancel(ctx), job.ID, job.WorkerID, job.FencingToken); err != nil {
			return fmt.Errorf("xeyqor: complete job: %w", err)
		}
		return nil
	}

	err := fmt.Errorf("xeyqor: handler failed: %w", handlerErr)

	// A cancelled handler means shutdown. Hand the job back so it is not stuck
	// in running until the lease expires, and refund the attempt: we aborted
	// the run, the job did not fail.
	if ctx.Err() != nil {
		releaseErr := w.release(context.WithoutCancel(ctx), job)
		if releaseErr != nil {
			return errors.Join(err, fmt.Errorf("xeyqor: release job: %w", releaseErr))
		}
		// The job went back to pending cleanly, so there is nothing to report.
		return nil
	}

	// The handler honored its deadline and returned. This is a normal failure,
	// so it still counts against the retry budget.
	if errors.Is(handlerErr, context.DeadlineExceeded) {
		w.emit(MetricJobsTimedOut, MetricCounter, 1)
	}

	// The heartbeat failing no longer means the job is lost: retry revalidates
	// ownership before requeueing, so it is safe to try either way.
	if heartbeatErr != nil {
		err = errors.Join(err, fmt.Errorf("xeyqor: heartbeat failed: %w", heartbeatErr))
	}
	permanent := errors.Is(handlerErr, ErrPermanent)
	if retryErr := w.finish(ctx, job, permanent); retryErr != nil {
		err = errors.Join(err, fmt.Errorf("xeyqor: retry job: %w", retryErr))
	}
	return err
}

// report hands a job or reaper failure to OnError. Run's own return value stays
// reserved for worker-level failures.
func (w *Worker) report(err error) {
	if w.OnError != nil {
		w.OnError(err)
	}
}

// emit reports one observation. OnMetric must be safe for concurrent calls.
func (w *Worker) emit(name string, kind MetricKind, value float64) {
	if w.OnMetric == nil {
		return
	}
	w.OnMetric(Metric{Name: name, Kind: kind, Value: value})
}

// observeGauges samples the queue's current sizes. It is best effort: a failed
// read is skipped rather than reported, so a Redis hiccup cannot turn into a
// stream of errors.
func (w *Worker) observeGauges(ctx context.Context) {
	if w.OnMetric == nil {
		return
	}

	prefix := "xeyqor:{" + w.Name + "}:"
	gauges := []struct {
		key  string
		name string
		zset bool
	}{
		{key: "pending", name: MetricPendingJobs},
		{key: "scheduled", name: MetricScheduledJobs, zset: true},
		{key: "running", name: MetricRunningJobs},
		{key: "completed", name: MetricCompletedJobs},
		{key: "dead", name: MetricDeadJobs},
		{key: "retry", name: MetricRetryJobs, zset: true},
		{key: "notifications", name: MetricNotifications},
	}

	var pending int64
	for _, g := range gauges {
		var n int64
		var err error
		if g.zset {
			n, err = w.Redis.ZCard(ctx, prefix+g.key).Result()
		} else {
			n, err = w.Redis.LLen(ctx, prefix+g.key).Result()
		}
		if err != nil {
			continue
		}
		if g.name == MetricPendingJobs {
			pending = n
		}
		w.emit(g.name, MetricGauge, float64(n))
	}

	if pending == 0 {
		w.emit(MetricOldestPendingSeconds, MetricGauge, 0)
		return
	}
	// The oldest pending job sits at the tail. Its age, from enqueue, shows
	// starvation that a depth gauge cannot.
	oldestID, err := w.Redis.LIndex(ctx, prefix+"pending", -1).Result()
	if err != nil {
		return
	}
	raw, err := w.Redis.HGet(ctx, prefix+"job:"+oldestID, "enqueued_at").Result()
	if err != nil {
		return
	}
	enqueuedAt, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || enqueuedAt <= 0 {
		return
	}
	now, err := w.Redis.Time(ctx).Result()
	if err != nil {
		return
	}
	age := now.UnixMilli() - enqueuedAt
	if age < 0 {
		age = 0
	}
	w.emit(MetricOldestPendingSeconds, MetricGauge, float64(age)/1000)
}

// Run claims and processes jobs until ctx is cancelled. It returns
// context.Canceled after draining, or a worker-level error.
func (w *Worker) Run(ctx context.Context) error {
	if w.Handler == nil {
		return errors.New("xeyqor: worker handler is required")
	}
	if w.Concurrency < 1 {
		return fmt.Errorf("xeyqor: worker concurrency must be positive: %d", w.Concurrency)
	}

	reapInterval := w.ReapInterval
	if reapInterval == 0 {
		reapInterval = defaultReapInterval
	}
	if reapInterval < 0 {
		return fmt.Errorf("xeyqor: reap interval must not be negative: %s", reapInterval)
	}
	if w.ReapBatchSize < 0 {
		return fmt.Errorf("xeyqor: reap batch size must not be negative: %d", w.ReapBatchSize)
	}
	if w.CompletedRetention < 0 {
		return fmt.Errorf("xeyqor: completed retention must not be negative: %s", w.CompletedRetention)
	}
	if w.DeadRetention < 0 {
		return fmt.Errorf("xeyqor: dead retention must not be negative: %s", w.DeadRetention)
	}

	lease, renewal, err := leaseConfig(w.LeaseDuration, w.LeaseRenewal)
	if err != nil {
		return err
	}
	w.LeaseDuration = lease
	w.LeaseRenewal = renewal

	if w.JobTimeout < 0 {
		return fmt.Errorf("xeyqor: job timeout must not be negative: %s", w.JobTimeout)
	}
	if w.DrainTimeout < 0 {
		return fmt.Errorf("xeyqor: drain timeout must not be negative: %s", w.DrainTimeout)
	}
	if w.MaintenanceJitter < 0 || w.MaintenanceJitter > 1 {
		return fmt.Errorf("xeyqor: maintenance jitter must be between 0 and 1: %g", w.MaintenanceJitter)
	}

	if err := w.Retry.validate(); err != nil {
		return err
	}

	promoteInterval := min(time.Second, reapInterval)

	maintenanceCtx, stopMaintenance := context.WithCancel(ctx)
	maintenanceDone := make(chan struct{})
	go func() {
		defer close(maintenanceDone)
		w.maintenanceLoop(maintenanceCtx, reapInterval, promoteInterval)
	}()
	defer func() {
		stopMaintenance()
		<-maintenanceDone
	}()

	// Handlers run under workCtx so shutdown can stop claiming immediately
	// while letting in-flight jobs finish. Values are kept; cancellation is
	// ours to trigger.
	workCtx, stopWork := context.WithCancel(context.WithoutCancel(ctx))
	defer stopWork()

	workerID := uuid.NewString()

	semaphore := make(chan struct{}, w.Concurrency)
	var wg sync.WaitGroup

	for {
		select {
		case semaphore <- struct{}{}:
		case <-ctx.Done():
			return w.drain(ctx, &wg, stopWork)
		}

		job, err := w.claim(ctx, workerID)
		if err != nil {
			<-semaphore
			if ctx.Err() != nil {
				return w.drain(ctx, &wg, stopWork)
			}
			wg.Wait()
			return err
		}

		wg.Add(1)

		go func(job Job) {
			defer wg.Done()
			defer func() { <-semaphore }()

			if err := w.process(workCtx, job); err != nil {
				w.report(&JobError{JobID: job.ID, Err: err})
			}
		}(job)
	}
}

// drain stops accepting work and waits for in-flight jobs. With DrainTimeout
// zero it cancels them immediately; otherwise it gives them the full window,
// then cancels whatever is left. Handlers must honor their context for the
// hard stop to take effect.
func (w *Worker) drain(ctx context.Context, wg *sync.WaitGroup, stopWork context.CancelFunc) error {
	if w.DrainTimeout <= 0 {
		stopWork()
		wg.Wait()
		return ctx.Err()
	}

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	timer := time.NewTimer(w.DrainTimeout)
	defer timer.Stop()

	select {
	case <-done:
	case <-timer.C:
		// The window closed: cancel the handlers, then wait for them to unwind.
		stopWork()
		<-done
	}
	return ctx.Err()
}
