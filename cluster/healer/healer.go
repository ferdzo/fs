package healer

import (
	"context"
	"errors"
	"fmt"
	"fs/storage"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultWorkers      = 2
	maxWorkers          = 32
	defaultInterval     = 5 * time.Minute
	defaultStartupDelay = 10 * time.Second
)

// ChunkLister returns the live referenced chunk IDs from this node's local
// replicated metadata database without requiring Raft leadership.
type ChunkLister interface {
	LocalReferencedChunks() ([]string, error)
}

// ShardHealer repairs either this node's local shard slot or all cluster slots
// for a single chunk.
type ShardHealer interface {
	HealLocalSlot(ctx context.Context, chunkID string, localSlot int, verifyLocal bool) (storage.LocalSlotHealStatus, error)
	HealChunk(chunkID string) (storage.HealChunkResult, error)
}

// Config configures the pull-based background node healer.
type Config struct {
	LocalSlot       int
	Interval        time.Duration
	StartupDelay    time.Duration
	Workers         int
	RateLimitPerSec float64
	VerifyLocal     bool
	Logger          *slog.Logger
}

// Report summarizes one completed heal sweep.
type Report struct {
	Scope         string `json:"scope"`
	Checked       int    `json:"checked"`
	Healthy       int    `json:"healthy"`
	Healed        int    `json:"healed"`
	Unrecoverable int    `json:"unrecoverable"`
	Errors        int    `json:"errors"`
	DurationMs    int64  `json:"durationMs"`
}

// Healer periodically pulls missing or corrupt shards for the local node's
// erasure slot from healthy peers, with bounded worker concurrency and rate
// limiting so background repair does not starve live S3 traffic.
type Healer struct {
	lister ChunkLister
	store  ShardHealer
	cfg    Config
	logger *slog.Logger
	runMu  sync.Mutex
}

// New constructs a Healer with validated defaults.
func New(lister ChunkLister, store ShardHealer, cfg Config) (*Healer, error) {
	if lister == nil {
		return nil, errors.New("chunk lister is required")
	}
	if store == nil {
		return nil, errors.New("shard healer is required")
	}
	if cfg.LocalSlot < 0 {
		return nil, fmt.Errorf("invalid local slot %d", cfg.LocalSlot)
	}
	if cfg.Workers <= 0 {
		cfg.Workers = defaultWorkers
	}
	if cfg.Workers > maxWorkers {
		cfg.Workers = maxWorkers
	}
	if cfg.Interval == 0 {
		cfg.Interval = defaultInterval
	}
	if cfg.StartupDelay == 0 {
		cfg.StartupDelay = defaultStartupDelay
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &Healer{
		lister: lister,
		store:  store,
		cfg:    cfg,
		logger: logger,
	}, nil
}

// Run executes an initial heal pass after StartupDelay and then repeats every
// Interval until ctx is canceled.
func (h *Healer) Run(ctx context.Context) {
	if ctx == nil {
		ctx = context.Background()
	}
	if h.cfg.StartupDelay > 0 {
		timer := time.NewTimer(h.cfg.StartupDelay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
	if _, err := h.RunOnce(ctx, h.cfg.VerifyLocal); err != nil && !errors.Is(err, context.Canceled) {
		h.logger.Warn("cluster_node_heal_failed", "slot", h.cfg.LocalSlot, "error", err)
	}

	if h.cfg.Interval <= 0 {
		return
	}
	ticker := time.NewTicker(h.cfg.Interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if _, err := h.RunOnce(ctx, h.cfg.VerifyLocal); err != nil && !errors.Is(err, context.Canceled) {
				h.logger.Warn("cluster_node_heal_failed", "slot", h.cfg.LocalSlot, "error", err)
			}
		}
	}
}

// RunOnce performs a single pull-based heal pass for this node's LocalSlot.
func (h *Healer) RunOnce(ctx context.Context, verifyLocal bool) (*Report, error) {
	return h.runSweep(ctx, "local", func(workCtx context.Context, chunkID string) (storage.LocalSlotHealStatus, error) {
		return h.store.HealLocalSlot(workCtx, chunkID, h.cfg.LocalSlot, verifyLocal)
	})
}

// RunClusterHeal performs a bounded, rate-limited cluster-wide heal pass
// repairing all K+M slots for every referenced chunk.
func (h *Healer) RunClusterHeal(ctx context.Context) (*Report, error) {
	return h.runSweep(ctx, "cluster", func(workCtx context.Context, chunkID string) (storage.LocalSlotHealStatus, error) {
		if workCtx.Err() != nil {
			return "", workCtx.Err()
		}
		res, err := h.store.HealChunk(chunkID)
		if err != nil {
			if res.StatusBefore == "unrecoverable" || res.StatusBefore == "missing" {
				return storage.LocalSlotUnrecoverable, err
			}
			return "", err
		}
		if res.StatusBefore == "healthy" {
			return storage.LocalSlotHealthy, nil
		}
		return storage.LocalSlotHealed, nil
	})
}

func (h *Healer) runSweep(
	ctx context.Context,
	scope string,
	healFn func(context.Context, string) (storage.LocalSlotHealStatus, error),
) (*Report, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	h.runMu.Lock()
	defer h.runMu.Unlock()

	start := time.Now()
	chunkIDs, err := h.lister.LocalReferencedChunks()
	if err != nil {
		return nil, fmt.Errorf("list local referenced chunks: %w", err)
	}

	report := &Report{Scope: scope}
	if len(chunkIDs) == 0 {
		report.DurationMs = time.Since(start).Milliseconds()
		return report, nil
	}

	var (
		checked       atomic.Int64
		healthy       atomic.Int64
		healed        atomic.Int64
		unrecoverable atomic.Int64
		errCount      atomic.Int64
	)

	workCh := make(chan string, h.cfg.Workers)
	var wg sync.WaitGroup
	for range h.cfg.Workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for chunkID := range workCh {
				if ctx.Err() != nil {
					return
				}
				checked.Add(1)
				status, healErr := healFn(ctx, chunkID)
				switch status {
				case storage.LocalSlotHealthy:
					healthy.Add(1)
				case storage.LocalSlotHealed:
					healed.Add(1)
				case storage.LocalSlotUnrecoverable:
					unrecoverable.Add(1)
					h.logger.Warn("cluster_heal_chunk_unrecoverable", "scope", scope, "chunk_id", chunkID, "error", healErr)
				default:
					if healErr != nil && !errors.Is(healErr, context.Canceled) {
						errCount.Add(1)
						h.logger.Warn("cluster_heal_chunk_error", "scope", scope, "chunk_id", chunkID, "error", healErr)
					}
				}
			}
		}()
	}

	var paceTicker *time.Ticker
	if h.cfg.RateLimitPerSec > 0 {
		interval := time.Duration(float64(time.Second) / h.cfg.RateLimitPerSec)
		if interval < time.Nanosecond {
			interval = time.Nanosecond
		}
		paceTicker = time.NewTicker(interval)
		defer paceTicker.Stop()
	}

dispatch:
	for i, chunkID := range chunkIDs {
		if i > 0 && paceTicker != nil {
			select {
			case <-ctx.Done():
				break dispatch
			case <-paceTicker.C:
			}
		}
		select {
		case <-ctx.Done():
			break dispatch
		case workCh <- chunkID:
		}
	}
	close(workCh)
	wg.Wait()

	report.Checked = int(checked.Load())
	report.Healthy = int(healthy.Load())
	report.Healed = int(healed.Load())
	report.Unrecoverable = int(unrecoverable.Load())
	report.Errors = int(errCount.Load())
	report.DurationMs = time.Since(start).Milliseconds()

	if report.Healed > 0 || report.Unrecoverable > 0 || report.Errors > 0 {
		h.logger.Info("cluster_heal_completed",
			"scope", scope,
			"slot", h.cfg.LocalSlot,
			"checked", report.Checked,
			"healthy", report.Healthy,
			"healed", report.Healed,
			"unrecoverable", report.Unrecoverable,
			"errors", report.Errors,
			"duration_ms", report.DurationMs,
		)
	}
	return report, ctx.Err()
}
