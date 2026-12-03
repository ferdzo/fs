package healer

import (
	"bytes"
	"context"
	"fmt"
	"fs/storage"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

type staticChunkLister struct {
	chunks []string
}

func (s staticChunkLister) LocalReferencedChunks() ([]string, error) {
	return s.chunks, nil
}

func shardFilePath(root, chunkID string, slot int) string {
	return filepath.Join(root, "blobs", chunkID[:2], chunkID[2:4], fmt.Sprintf("%s.s%03d", chunkID, slot))
}

func TestHealerPullHealsMissingAndCorruptLocalShards(t *testing.T) {
	roots := []string{t.TempDir(), t.TempDir(), t.TempDir()}
	es, err := storage.NewErasureStore(storage.ErasureConfig{
		Paths:        roots,
		DataShards:   2,
		ParityShards: 1,
		ChunkSize:    4096,
		AutoHeal:     false,
	})
	if err != nil {
		t.Fatalf("NewErasureStore: %v", err)
	}

	chunkIDs := make([]string, 0, 6)
	for i := range 6 {
		data := bytes.Repeat([]byte{byte('a' + i)}, 3000)
		ids, _, _, _, err := es.IngestStreamWithSizes(bytes.NewReader(data), nil)
		if err != nil || len(ids) != 1 {
			t.Fatalf("ingest %d: ids=%v err=%v", i, ids, err)
		}
		chunkIDs = append(chunkIDs, ids[0])
	}

	// Delete slot 1 on chunks 0..2, corrupt slot 1 on chunks 3..4, leave chunk 5 healthy.
	for i := 0; i < 3; i++ {
		if err := os.Remove(shardFilePath(roots[1], chunkIDs[i], 1)); err != nil {
			t.Fatalf("remove shard %d: %v", i, err)
		}
	}
	for i := 3; i < 5; i++ {
		p := shardFilePath(roots[1], chunkIDs[i], 1)
		raw, err := os.ReadFile(p)
		if err != nil {
			t.Fatalf("read shard %d: %v", i, err)
		}
		raw[len(raw)-1] ^= 0xff
		if err := os.WriteFile(p, raw, 0o600); err != nil {
			t.Fatalf("corrupt shard %d: %v", i, err)
		}
	}

	h, err := New(staticChunkLister{chunks: chunkIDs}, es, Config{
		LocalSlot:    1,
		Workers:      2,
		StartupDelay: time.Millisecond,
		Interval:     time.Hour,
		Logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("healer.New: %v", err)
	}

	// Fast pass (verifyLocal=false) repairs the 3 missing shards.
	rep1, err := h.RunOnce(context.Background(), false)
	if err != nil {
		t.Fatalf("RunOnce(verify=false): %v", err)
	}
	if rep1.Checked != 6 || rep1.Healed != 3 || rep1.Healthy != 3 || rep1.Unrecoverable != 0 || rep1.Errors != 0 {
		t.Fatalf("unexpected fast pass report: %+v", rep1)
	}

	// Verify pass (verifyLocal=true) detects & repairs the 2 corrupt shards.
	rep2, err := h.RunOnce(context.Background(), true)
	if err != nil {
		t.Fatalf("RunOnce(verify=true): %v", err)
	}
	if rep2.Checked != 6 || rep2.Healed != 2 || rep2.Healthy != 4 || rep2.Unrecoverable != 0 || rep2.Errors != 0 {
		t.Fatalf("unexpected verify pass report: %+v", rep2)
	}

	// Third pass sees all 6 shards healthy.
	rep3, err := h.RunOnce(context.Background(), true)
	if err != nil {
		t.Fatalf("RunOnce(third): %v", err)
	}
	if rep3.Checked != 6 || rep3.Healed != 0 || rep3.Healthy != 6 {
		t.Fatalf("unexpected clean pass report: %+v", rep3)
	}
}

type fakeShardHealer struct {
	delay       time.Duration
	inFlight    atomic.Int32
	maxInFlight atomic.Int32
	calls       atomic.Int32
}

func (f *fakeShardHealer) HealLocalSlot(ctx context.Context, chunkID string, localSlot int, verifyLocal bool) (storage.LocalSlotHealStatus, error) {
	cur := f.inFlight.Add(1)
	for {
		prev := f.maxInFlight.Load()
		if cur <= prev || f.maxInFlight.CompareAndSwap(prev, cur) {
			break
		}
	}
	defer f.inFlight.Add(-1)
	f.calls.Add(1)

	select {
	case <-time.After(f.delay):
		return storage.LocalSlotHealthy, nil
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

func (f *fakeShardHealer) HealChunk(chunkID string) (storage.HealChunkResult, error) {
	return storage.HealChunkResult{ChunkID: chunkID, StatusBefore: "healthy", StatusAfter: "healthy"}, nil
}

func TestHealerBoundedConcurrencyAndRateLimit(t *testing.T) {
	chunks := make([]string, 8)
	for i := range chunks {
		chunks[i] = fmt.Sprintf("%064x", i+1)
	}

	fake := &fakeShardHealer{delay: 15 * time.Millisecond}
	h, err := New(staticChunkLister{chunks: chunks}, fake, Config{
		LocalSlot:       0,
		Workers:         2,
		RateLimitPerSec: 50, // ~20ms between dispatches -> >= 120ms for 8 items
		Logger:          slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("healer.New: %v", err)
	}

	start := time.Now()
	rep, err := h.RunOnce(context.Background(), false)
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if rep.Checked != 8 || rep.Healthy != 8 {
		t.Fatalf("unexpected report: %+v", rep)
	}
	if fake.maxInFlight.Load() > 2 {
		t.Fatalf("maxInFlight = %d, want <= 2", fake.maxInFlight.Load())
	}
	if elapsed < 100*time.Millisecond {
		t.Fatalf("rate limiter did not pace dispatches: elapsed=%v", elapsed)
	}
}
