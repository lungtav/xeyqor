package xeyqor_test

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/lungtav/xeyqor"
	"github.com/redis/go-redis/v9"
)

func TestNewWorker(t *testing.T) {
	mr := miniredis.RunT(t)

	rdb := redis.NewClient(&redis.Options{
		Addr: mr.Addr(),
	})
	t.Cleanup(func() { _ = rdb.Close() })

	workerHandler := func(ctx context.Context, job xeyqor.Job) error {
		return nil
	}

	tests := []struct {
		name              string
		cfg               xeyqor.WorkerConfig
		concurrencyWanted int64
		wantErr           bool
	}{
		{
			name: "empty name string", cfg: xeyqor.WorkerConfig{Name: "", Redis: rdb, Handler: workerHandler, Concurrency: 1}, concurrencyWanted: 0, wantErr: true},
		{
			name: "no handler", cfg: xeyqor.WorkerConfig{Name: "emails", Redis: rdb, Concurrency: 1}, concurrencyWanted: 0, wantErr: true,
		},
		{
			name: "negative concurrency", cfg: xeyqor.WorkerConfig{Name: "emails", Redis: rdb, Handler: workerHandler, Concurrency: -2}, concurrencyWanted: 0, wantErr: true,
		},
		{
			name: "no name", cfg: xeyqor.WorkerConfig{Redis: rdb, Handler: workerHandler, Concurrency: 1}, concurrencyWanted: 0, wantErr: true,
		},
		{
			name: "default concurrency", cfg: xeyqor.WorkerConfig{Name: "emails", Redis: rdb, Handler: workerHandler}, concurrencyWanted: 1, wantErr: false,
		},
		{
			name: "no redis", cfg: xeyqor.WorkerConfig{Name: "no redis", Handler: workerHandler, Concurrency: 1}, concurrencyWanted: 0, wantErr: true,
		},
		{
			name: "configured", cfg: xeyqor.WorkerConfig{Name: "emails", Redis: rdb, Handler: workerHandler, Concurrency: 4}, concurrencyWanted: 4, wantErr: false,
		},
		{
			name: "negative reap interval", cfg: xeyqor.WorkerConfig{Name: "emails", Redis: rdb, Handler: workerHandler, Concurrency: 1, ReapInterval: -time.Second}, concurrencyWanted: 0, wantErr: true,
		},
		{
			name: "negative reap batch size", cfg: xeyqor.WorkerConfig{Name: "emails", Redis: rdb, Handler: workerHandler, Concurrency: 1, ReapBatchSize: -1}, concurrencyWanted: 0, wantErr: true,
		},
		{
			name: "negative completed retention", cfg: xeyqor.WorkerConfig{Name: "emails", Redis: rdb, Handler: workerHandler, Concurrency: 1, CompletedRetention: -time.Second}, concurrencyWanted: 0, wantErr: true,
		},
		{
			name: "negative dead retention", cfg: xeyqor.WorkerConfig{Name: "emails", Redis: rdb, Handler: workerHandler, Concurrency: 1, DeadRetention: -time.Second}, concurrencyWanted: 0, wantErr: true,
		},
		{
			name: "configured retention", cfg: xeyqor.WorkerConfig{Name: "emails", Redis: rdb, Handler: workerHandler, Concurrency: 1, CompletedRetention: time.Hour, DeadRetention: 24 * time.Hour}, concurrencyWanted: 1, wantErr: false,
		},
		{
			name: "unknown backoff type", cfg: xeyqor.WorkerConfig{Name: "emails", Redis: rdb, Handler: workerHandler, Concurrency: 1, Retry: xeyqor.RetryPolicy{Backoff: "warp"}}, concurrencyWanted: 0, wantErr: true,
		},
		{
			name: "backoff without base delay", cfg: xeyqor.WorkerConfig{Name: "emails", Redis: rdb, Handler: workerHandler, Concurrency: 1, Retry: xeyqor.RetryPolicy{Backoff: xeyqor.BackoffLinear}}, concurrencyWanted: 0, wantErr: true,
		},
		{
			name: "negative base delay", cfg: xeyqor.WorkerConfig{Name: "emails", Redis: rdb, Handler: workerHandler, Concurrency: 1, Retry: xeyqor.RetryPolicy{BaseDelayMs: -1}}, concurrencyWanted: 0, wantErr: true,
		},
		{
			name: "negative max delay", cfg: xeyqor.WorkerConfig{Name: "emails", Redis: rdb, Handler: workerHandler, Concurrency: 1, Retry: xeyqor.RetryPolicy{MaxDelayMs: -1}}, concurrencyWanted: 0, wantErr: true,
		},
		{
			name: "configured backoff", cfg: xeyqor.WorkerConfig{Name: "emails", Redis: rdb, Handler: workerHandler, Concurrency: 1, Retry: xeyqor.RetryPolicy{Backoff: xeyqor.BackoffExponential, BaseDelayMs: 500, MaxDelayMs: 60000}}, concurrencyWanted: 1, wantErr: false,
		},
		{
			name: "negative lease duration", cfg: xeyqor.WorkerConfig{Name: "emails", Redis: rdb, Handler: workerHandler, Concurrency: 1, LeaseDuration: -time.Second}, concurrencyWanted: 0, wantErr: true,
		},
		{
			name: "negative lease renewal", cfg: xeyqor.WorkerConfig{Name: "emails", Redis: rdb, Handler: workerHandler, Concurrency: 1, LeaseRenewal: -time.Second}, concurrencyWanted: 0, wantErr: true,
		},
		{
			name: "renewal equals lease", cfg: xeyqor.WorkerConfig{Name: "emails", Redis: rdb, Handler: workerHandler, Concurrency: 1, LeaseDuration: 10 * time.Second, LeaseRenewal: 10 * time.Second}, concurrencyWanted: 0, wantErr: true,
		},
		{
			name: "renewal above half the lease", cfg: xeyqor.WorkerConfig{Name: "emails", Redis: rdb, Handler: workerHandler, Concurrency: 1, LeaseDuration: 10 * time.Second, LeaseRenewal: 6 * time.Second}, concurrencyWanted: 0, wantErr: true,
		},
		{
			name: "configured lease", cfg: xeyqor.WorkerConfig{Name: "emails", Redis: rdb, Handler: workerHandler, Concurrency: 1, LeaseDuration: 5 * time.Second, LeaseRenewal: time.Second}, concurrencyWanted: 1, wantErr: false,
		},
		{
			name: "negative job timeout", cfg: xeyqor.WorkerConfig{Name: "emails", Redis: rdb, Handler: workerHandler, Concurrency: 1, JobTimeout: -time.Second}, concurrencyWanted: 0, wantErr: true,
		},
		{
			name: "configured job timeout", cfg: xeyqor.WorkerConfig{Name: "emails", Redis: rdb, Handler: workerHandler, Concurrency: 1, JobTimeout: time.Minute}, concurrencyWanted: 1, wantErr: false,
		},
		{
			name: "negative drain timeout", cfg: xeyqor.WorkerConfig{Name: "emails", Redis: rdb, Handler: workerHandler, Concurrency: 1, DrainTimeout: -time.Second}, concurrencyWanted: 0, wantErr: true,
		},
		{
			name: "configured drain timeout", cfg: xeyqor.WorkerConfig{Name: "emails", Redis: rdb, Handler: workerHandler, Concurrency: 1, DrainTimeout: 30 * time.Second}, concurrencyWanted: 1, wantErr: false,
		},
		{
			name: "negative maintenance jitter", cfg: xeyqor.WorkerConfig{Name: "emails", Redis: rdb, Handler: workerHandler, Concurrency: 1, MaintenanceJitter: -0.1}, concurrencyWanted: 0, wantErr: true,
		},
		{
			name: "maintenance jitter above one", cfg: xeyqor.WorkerConfig{Name: "emails", Redis: rdb, Handler: workerHandler, Concurrency: 1, MaintenanceJitter: 1.5}, concurrencyWanted: 0, wantErr: true,
		},
		{
			name: "configured maintenance jitter", cfg: xeyqor.WorkerConfig{Name: "emails", Redis: rdb, Handler: workerHandler, Concurrency: 1, MaintenanceJitter: 0.5}, concurrencyWanted: 1, wantErr: false,
		},
		{
			name: "negative retry jitter", cfg: xeyqor.WorkerConfig{Name: "emails", Redis: rdb, Handler: workerHandler, Concurrency: 1, Retry: xeyqor.RetryPolicy{Backoff: xeyqor.BackoffConstant, BaseDelayMs: 1, Jitter: -0.1}}, concurrencyWanted: 0, wantErr: true,
		},
		{
			name: "retry jitter above one", cfg: xeyqor.WorkerConfig{Name: "emails", Redis: rdb, Handler: workerHandler, Concurrency: 1, Retry: xeyqor.RetryPolicy{Backoff: xeyqor.BackoffConstant, BaseDelayMs: 1, Jitter: 1.1}}, concurrencyWanted: 0, wantErr: true,
		},
		{
			name: "configured retry jitter", cfg: xeyqor.WorkerConfig{Name: "emails", Redis: rdb, Handler: workerHandler, Concurrency: 1, Retry: xeyqor.RetryPolicy{Backoff: xeyqor.BackoffConstant, BaseDelayMs: 1, Jitter: 0.5}}, concurrencyWanted: 1, wantErr: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			worker, err := xeyqor.NewWorker(t.Context(), tt.cfg)

			if tt.wantErr {
				if err == nil {
					t.Fatal("expected an error")
				}
				return
			}

			if err != nil {
				t.Fatalf("NewWorker: %v", err)
			}

			if worker.Concurrency != tt.concurrencyWanted {
				t.Fatalf("concurrency wanted %d, concurency got %d", tt.concurrencyWanted, worker.Concurrency)
				return
			}
		})
	}
}

func TestWorkerLeaseDefaults(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })

	worker, err := xeyqor.NewWorker(t.Context(), xeyqor.WorkerConfig{
		Name:    "emails",
		Redis:   rdb,
		Handler: func(context.Context, xeyqor.Job) error { return nil },
	})
	if err != nil {
		t.Fatalf("NewWorker: %v", err)
	}

	if worker.LeaseDuration != 30*time.Second {
		t.Fatalf("lease duration = %s, want 30s", worker.LeaseDuration)
	}
	if worker.LeaseRenewal != 10*time.Second {
		t.Fatalf("lease renewal = %s, want 10s", worker.LeaseRenewal)
	}
	if worker.JobTimeout != 0 {
		t.Fatalf("job timeout = %s, want 0", worker.JobTimeout)
	}
	if worker.DrainTimeout != 0 {
		t.Fatalf("drain timeout = %s, want 0", worker.DrainTimeout)
	}
	if worker.MaintenanceJitter != 0 {
		t.Fatalf("maintenance jitter = %v, want 0", worker.MaintenanceJitter)
	}
}
