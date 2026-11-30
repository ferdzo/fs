package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

var (
	// ErrShardNotFound indicates a requested shard slot does not exist on the target.
	ErrShardNotFound = errors.New("shard not found")
	// ErrSlotMismatch indicates an existing target root is bound to a different
	// erasure slot or (K, M) geometry than configured.
	ErrSlotMismatch = errors.New("erasure slot mismatch")
)

// ShardTarget abstracts where a single erasure slot's framed shards are stored
// (either a local directory via LocalShardTarget or a remote node via
// HTTPPeerTarget).
type ShardTarget interface {
	ID() string
	PrepareSlot(ctx context.Context, slot, dataShards, parityShards int) error
	PutShard(ctx context.Context, chunkID string, slot int, frame []byte) error
	GetShard(ctx context.Context, chunkID string, slot int) ([]byte, error)
	StatShard(ctx context.Context, chunkID string, slot int) (time.Time, bool, error)
	DeleteShard(ctx context.Context, chunkID string, slot int) error
	ListChunks(ctx context.Context) ([]string, error)
	RemoveStaleTempFiles(ctx context.Context, olderThan time.Time) (int, error)
}

// LocalShardTarget implements ShardTarget on a local filesystem directory.
type LocalShardTarget struct {
	root string
}

// NewLocalShardTarget returns a ShardTarget rooted at root after path cleanup.
func NewLocalShardTarget(root string) (*LocalShardTarget, error) {
	cleaned := strings.TrimSpace(root)
	if cleaned == "" {
		return nil, errors.New("shard target path cannot be empty")
	}
	cleaned = filepath.Clean(cleaned)
	if abs, err := filepath.Abs(cleaned); err == nil {
		cleaned = abs
	}
	return &LocalShardTarget{root: cleaned}, nil
}

func (l *LocalShardTarget) ID() string {
	return l.root
}

func (l *LocalShardTarget) PrepareSlot(ctx context.Context, slot, dataShards, parityShards int) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	blobDir := filepath.Join(l.root, blobRoot)
	if err := os.MkdirAll(blobDir, 0o755); err != nil {
		return err
	}
	return verifyOrInitSlotMarker(l.root, slot, dataShards, parityShards)
}

func (l *LocalShardTarget) PutShard(ctx context.Context, chunkID string, slot int, frame []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !isValidChunkID(chunkID) {
		return fmt.Errorf("invalid chunk id: %q", chunkID)
	}
	if slot < 0 || slot > 254 {
		return fmt.Errorf("invalid shard slot %d", slot)
	}
	shardPath := erasureShardPath(l.root, chunkID, slot)
	if info, err := os.Stat(shardPath); err == nil && info.Size() == int64(len(frame)) {
		if existing, readErr := os.ReadFile(shardPath); readErr == nil && bytes.Equal(existing, frame) {
			return nil
		}
	}
	dir := filepath.Dir(shardPath)
	tmpPattern := erasureShardFileName(chunkID, slot) + ".tmp-*"
	return writeFileAtomic(dir, tmpPattern, shardPath, frame)
}

func (l *LocalShardTarget) GetShard(ctx context.Context, chunkID string, slot int) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !isValidChunkID(chunkID) {
		return nil, fmt.Errorf("invalid chunk id: %q", chunkID)
	}
	if slot < 0 || slot > 254 {
		return nil, fmt.Errorf("invalid shard slot %d", slot)
	}
	raw, err := os.ReadFile(erasureShardPath(l.root, chunkID, slot))
	if err != nil {
		if os.IsNotExist(err) {
			return nil, ErrShardNotFound
		}
		return nil, err
	}
	return raw, nil
}

func (l *LocalShardTarget) StatShard(ctx context.Context, chunkID string, slot int) (time.Time, bool, error) {
	if err := ctx.Err(); err != nil {
		return time.Time{}, false, err
	}
	if !isValidChunkID(chunkID) {
		return time.Time{}, false, fmt.Errorf("invalid chunk id: %q", chunkID)
	}
	if slot < 0 || slot > 254 {
		return time.Time{}, false, fmt.Errorf("invalid shard slot %d", slot)
	}
	info, err := os.Stat(erasureShardPath(l.root, chunkID, slot))
	if err != nil {
		if os.IsNotExist(err) {
			return time.Time{}, false, nil
		}
		return time.Time{}, false, err
	}
	return info.ModTime(), true, nil
}

func (l *LocalShardTarget) DeleteShard(ctx context.Context, chunkID string, slot int) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !isValidChunkID(chunkID) {
		return fmt.Errorf("invalid chunk id: %q", chunkID)
	}
	if slot < 0 || slot > 254 {
		return fmt.Errorf("invalid shard slot %d", slot)
	}
	err := os.Remove(erasureShardPath(l.root, chunkID, slot))
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}

func (l *LocalShardTarget) ListChunks(ctx context.Context) ([]string, error) {
	seen := make(map[string]struct{})
	blobDir := filepath.Join(l.root, blobRoot)
	err := filepath.WalkDir(blobDir, func(_ string, entry os.DirEntry, walkErr error) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if walkErr != nil {
			if os.IsNotExist(walkErr) {
				return nil
			}
			return walkErr
		}
		if entry.IsDir() {
			return nil
		}
		if chunkID, _, ok := parseErasureShardFileName(entry.Name()); ok {
			seen[chunkID] = struct{}{}
		}
		return nil
	})
	if err != nil && !os.IsNotExist(err) {
		return nil, err
	}
	out := make([]string, 0, len(seen))
	for id := range seen {
		out = append(out, id)
	}
	sort.Strings(out)
	return out, nil
}

func (l *LocalShardTarget) RemoveStaleTempFiles(ctx context.Context, olderThan time.Time) (int, error) {
	removed := 0
	blobDir := filepath.Join(l.root, blobRoot)
	err := filepath.WalkDir(blobDir, func(path string, entry os.DirEntry, walkErr error) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if walkErr != nil {
			if os.IsNotExist(walkErr) {
				return nil
			}
			return walkErr
		}
		if entry.IsDir() || !entry.Type().IsRegular() || !isErasureTempName(entry.Name()) {
			return nil
		}
		info, err := entry.Info()
		if err != nil {
			return nil
		}
		if !info.ModTime().Before(olderThan) {
			return nil
		}
		if err := os.Remove(path); err == nil {
			removed++
		}
		return nil
	})
	if err != nil && !os.IsNotExist(err) {
		return removed, err
	}
	return removed, nil
}
