// Package xeyqor implements a Redis-backed job queue for Go.
//
// A Queue enqueues jobs and exposes inspection helpers. A Worker consumes the
// same queue, running jobs with bounded concurrency under a lease. Every state
// transition is a single Lua script, so claiming, completion, retries, and
// crash recovery are atomic.
//
// Delivery is at-least-once. A worker that crashes, or one whose lease renewal
// fails, can cause a job to run again, so handlers should be idempotent. Jobs
// can be delayed, retried with backoff, or dead-lettered after exhausting their
// attempts. Workers drain in-flight jobs on graceful shutdown and can
// optionally elect a single maintenance leader for recovery and retention.
//
// See the repository README for a complete API reference and runnable examples.
package xeyqor
