package xeyqor

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

// ErrNotFound reports that a job does not exist.
var ErrNotFound = errors.New("xeyqor: job not found")

type Job struct {
	ID             string `redis:"id"`
	WorkerID       string `redis:"worker_id"`
	Description    string `redis:"description"`
	FencingToken   int64  `redis:"fencing_token"`
	MaxRetries     int64  `redis:"max_retries"` //maximum additional executions allowed after the initial execution.
	Attempts       int64  `redis:"attempts"`
	Status         string `redis:"status"`       // pending, running, completed, or dead.
	EnqueuedAt     int64  `redis:"enqueued_at"`  // Unix milliseconds.
	CompletedAt    int64  `redis:"completed_at"` // Unix milliseconds.
	DeadAt         int64  `redis:"dead_at"`      // Unix milliseconds.
	IdempotencyKey string `redis:"idempotency_key"`
}

type QueueConfig struct {
	Name  string
	Redis redis.UniversalClient
}

type Queue struct {
	Name   string
	Config QueueConfig
}

var IDEMPOTENCY_KEY_TTL = time.Hour * 24

var enqueueScript = redis.NewScript(
	`local pending = KEYS[1]
	local job = KEYS[2]
	local notifications = KEYS[3]
	local idempotency_key = KEYS[4]
	local job_id = ARGV[1]
	local job_desc = ARGV[2]
	local job_fencing_token = ARGV[3]
	local job_retries = ARGV[4]
	local job_worker_id = ARGV[5]
	local job_attempts = ARGV[6]
	local idempotency_ttl = ARGV[7]
	local job_idempotency_key = ARGV[8]

	-- Serialize idempotency lookup, job creation and key reservation in one
	-- Redis operation so concurrent enqueue attempts cannot both succeed.
	if idempotency_key ~= '' then
		local existing_job_id = redis.call("GET", idempotency_key)
		if existing_job_id then
			-- A retry gets the result of the original enqueue operation.
			return "duplicate:" .. existing_job_id
		end
	end

	if redis.call("EXISTS", job) == 1 then
		return "exists"
	end

	local t = redis.call("TIME")
	local enqueued_at = (tonumber(t[1]) * 1000) + math.floor(tonumber(t[2]) / 1000)

	redis.call("HSET", job, "id", job_id, "description", job_desc, "fencing_token", job_fencing_token, "worker_id", job_worker_id, "attempts", job_attempts, "max_retries", job_retries, "status", "pending", "enqueued_at", enqueued_at, "idempotency_key", job_idempotency_key)

	redis.call("LPUSH", pending, job_id)

	-- A wake-up token only matters when none is waiting: a woken worker drains
	-- pending directly. Push only when the list is empty, and collapse any
	-- backlog left by an older version.
	local wakes = redis.call("LLEN", notifications)
	if wakes == 0 then
		redis.call("LPUSH", notifications, job_id)
	elseif wakes > 1 then
		redis.call("LTRIM", notifications, 0, 0)
	end

	if idempotency_key ~= '' then
		redis.call("SET", idempotency_key, job_id, "EX", idempotency_ttl)
	end

	return "created:" .. job_id
`)

// maxQueueNameLen bounds the queue name, which is embedded in every key.
const maxQueueNameLen = 64

// validateQueueName rejects names that would break the xeyqor:{<name>}: hash
// tag or produce awkward keys. The allowed set is deliberately small: letters,
// digits, '_' and '-'.
func validateQueueName(name string) error {
	if name == "" {
		return errors.New("xeyqor: queue name is required")
	}
	if len(name) > maxQueueNameLen {
		return fmt.Errorf("xeyqor: queue name must be at most %d bytes: %q", maxQueueNameLen, name)
	}
	for _, r := range name {
		switch {
		case r >= 'a' && r <= 'z':
		case r >= 'A' && r <= 'Z':
		case r >= '0' && r <= '9':
		case r == '_', r == '-':
		default:
			return fmt.Errorf("xeyqor: queue name %q contains an invalid character %q; use only letters, digits, '_' and '-'", name, r)
		}
	}
	return nil
}

func NewQueue(ctx context.Context, cfg QueueConfig) (*Queue, error) {

	if err := validateQueueName(cfg.Name); err != nil {
		return nil, err
	}

	if cfg.Redis == nil {
		return nil, errors.New("xeyqor: redis client is required")
	}

	if err := cfg.Redis.Ping(ctx).Err(); err != nil {
		return nil, fmt.Errorf("xeyqor: ping redis %w", err)
	}

	return &Queue{
		Name:   cfg.Name,
		Config: cfg,
	}, nil
}

func (q *Queue) Add(ctx context.Context, job Job) (jobId string, err error) {

	jobID := uuid.NewString()

	if job.Description == "" {
		return "", errors.New("xeyqor: job description is required")
	}

	if job.WorkerID != "" {
		return "", fmt.Errorf("xeyqor: job to enqueue should have no worker id: %s", job.WorkerID)
	}

	if job.FencingToken < 0 {
		return "", fmt.Errorf("xeyqor: invalid fencing token: %d", job.FencingToken)
	}

	if job.MaxRetries < 0 {
		return "", fmt.Errorf("xeyqor: invalid maximum job retries: %d", job.MaxRetries)
	}

	if job.Attempts != 0 {
		return "", fmt.Errorf("xeyqor: new job must start at 0 attempts %d", job.Attempts)
	}

	prefix := q.keyPrefix()

	idempotencyKey := ""
	if job.IdempotencyKey != "" {
		idempotencyKey = prefix + "idempotency:" + job.IdempotencyKey
	}

	keys := []string{
		prefix + "pending",
		prefix + "job:" + jobID,
		prefix + "notifications",
		idempotencyKey,
	}

	result, err := enqueueScript.Run(
		ctx,
		q.Config.Redis,
		keys,
		jobID,
		job.Description,
		job.FencingToken,
		job.MaxRetries,
		job.WorkerID,
		job.Attempts,
		int64(IDEMPOTENCY_KEY_TTL.Seconds()),
		job.IdempotencyKey,
	).Result()

	if err != nil {
		return "", err
	}

	status, ok := result.(string)
	if !ok {
		return "", errors.New("xeyqor: unexpected Lua script result type")
	}

	switch {
	case strings.HasPrefix(status, "created:"):
		return strings.TrimPrefix(status, "created:"), nil
	case strings.HasPrefix(status, "duplicate:"):
		return strings.TrimPrefix(status, "duplicate:"), nil
	case status == "exists":
		return "", errors.New("xeyqor: job already exists in queue")
	default:
		return "", fmt.Errorf("xeyqor: unexpected Lua script result: %q", status)
	}
}

func (q *Queue) keyPrefix() string {
	return "xeyqor:{" + q.Name + "}:"
}

// GetJob returns a job by ID. It returns ErrNotFound if the job does not exist.
func (q *Queue) GetJob(ctx context.Context, id string) (Job, error) {
	if id == "" {
		return Job{}, errors.New("xeyqor: job ID is required")
	}

	var job Job
	if err := q.Config.Redis.HGetAll(ctx, q.keyPrefix()+"job:"+id).Scan(&job); err != nil {
		return Job{}, err
	}
	if job.ID == "" {
		return Job{}, fmt.Errorf("%w: %s", ErrNotFound, id)
	}
	return job, nil
}

// DeadCount returns how many jobs are dead-lettered.
func (q *Queue) DeadCount(ctx context.Context) (int64, error) {
	return q.Config.Redis.LLen(ctx, q.keyPrefix()+"dead").Result()
}

// DeadJobs returns dead-lettered jobs, newest first. limit caps the number
// returned; offset skips that many from the newest.
func (q *Queue) DeadJobs(ctx context.Context, limit, offset int64) ([]Job, error) {
	if offset < 0 {
		return nil, fmt.Errorf("xeyqor: offset must not be negative: %d", offset)
	}
	if limit <= 0 {
		return nil, nil
	}

	prefix := q.keyPrefix()
	total, err := q.Config.Redis.LLen(ctx, prefix+"dead").Result()
	if err != nil {
		return nil, err
	}
	if offset >= total {
		return nil, nil
	}

	// The dead list is RPUSHed, so the newest entry is at the right. Convert
	// the newest-first window to list indices, then reverse the slice.
	end := total - offset
	start := max(end-limit, 0)
	ids, err := q.Config.Redis.LRange(ctx, prefix+"dead", start, end-1).Result()
	if err != nil {
		return nil, err
	}

	jobs := make([]Job, 0, len(ids))
	for i := len(ids) - 1; i >= 0; i-- {
		var job Job
		if err := q.Config.Redis.HGetAll(ctx, prefix+"job:"+ids[i]).Scan(&job); err != nil {
			return nil, err
		}
		if job.ID == "" {
			continue // the hash was removed; skip the stale list entry
		}
		jobs = append(jobs, job)
	}
	return jobs, nil
}

// Stats holds current queue depths by state.
type Stats struct {
	Pending   int64
	Running   int64
	Retry     int64
	Completed int64
	Dead      int64
}

// Stats returns current queue depths by state.
func (q *Queue) Stats(ctx context.Context) (Stats, error) {
	prefix := q.keyPrefix()
	pipe := q.Config.Redis.Pipeline()
	pending := pipe.LLen(ctx, prefix+"pending")
	running := pipe.LLen(ctx, prefix+"running")
	retry := pipe.ZCard(ctx, prefix+"retry")
	completed := pipe.LLen(ctx, prefix+"completed")
	dead := pipe.LLen(ctx, prefix+"dead")
	if _, err := pipe.Exec(ctx); err != nil {
		return Stats{}, err
	}

	return Stats{
		Pending:   pending.Val(),
		Running:   running.Val(),
		Retry:     retry.Val(),
		Completed: completed.Val(),
		Dead:      dead.Val(),
	}, nil
}
