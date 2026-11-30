package service

import (
	"bytes"
	"fs/metadata"
	"fs/storage"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

type clusterGCMetadataWrapper struct {
	*metadata.MetadataHandler
	leader             atomic.Bool
	localRefCountCalls atomic.Int32
	cleanupCalls       atomic.Int32
}

func (w *clusterGCMetadataWrapper) IsLeader() bool {
	return w.leader.Load()
}

func (w *clusterGCMetadataWrapper) LocalChunkRefCount(chunkID string) (uint64, error) {
	w.localRefCountCalls.Add(1)
	return w.MetadataHandler.ChunkRefCount(chunkID)
}

func (w *clusterGCMetadataWrapper) CleanupMultipartUploads(retention time.Duration, now time.Time) (int, error) {
	w.cleanupCalls.Add(1)
	return w.MetadataHandler.CleanupMultipartUploads(retention, now)
}

func TestGarbageCollectSkipsFollowerAndUsesLocalRefCountOnLeader(t *testing.T) {
	dir := t.TempDir()
	mh, err := metadata.NewMetadataHandler(filepath.Join(dir, "metadata.db"))
	if err != nil {
		t.Fatalf("NewMetadataHandler: %v", err)
	}
	defer func() { _ = mh.Close() }()

	bs, err := storage.NewBlobStore(dir, 64*1024)
	if err != nil {
		t.Fatalf("NewBlobStore: %v", err)
	}

	wrapped := &clusterGCMetadataWrapper{MetadataHandler: mh}
	svc := NewObjectService(wrapped, bs, time.Hour)
	svc.SetGCGrace(0)

	// Write an orphan chunk directly to disk (refcount == 0).
	ids, _, _, _, err := bs.IngestStreamWithSizes(bytes.NewReader([]byte("orphan-cluster-chunk")), nil)
	if err != nil || len(ids) != 1 {
		t.Fatalf("IngestStreamWithSizes: ids=%v err=%v", ids, err)
	}
	orphanID := ids[0]

	// Follower must skip GC completely without touching metadata writes or disk.
	wrapped.leader.Store(false)
	if err := svc.GarbageCollect(); err != nil {
		t.Fatalf("follower GarbageCollect: %v", err)
	}
	if wrapped.cleanupCalls.Load() != 0 {
		t.Fatalf("follower ran CleanupMultipartUploads (%d times)", wrapped.cleanupCalls.Load())
	}
	if _, ok := bs.StatChunk(orphanID); !ok {
		t.Fatal("follower deleted orphan chunk, want untouched")
	}

	// Leader runs GC, uses LocalChunkRefCount for orphan scan, and deletes orphan.
	wrapped.leader.Store(true)
	if err := svc.GarbageCollect(); err != nil {
		t.Fatalf("leader GarbageCollect: %v", err)
	}
	if wrapped.cleanupCalls.Load() != 1 {
		t.Fatalf("leader cleanupCalls = %d, want 1", wrapped.cleanupCalls.Load())
	}
	if wrapped.localRefCountCalls.Load() == 0 {
		t.Fatal("leader did not use LocalChunkRefCount during orphan scan")
	}
	if _, ok := bs.StatChunk(orphanID); ok {
		t.Fatal("leader did not delete orphan chunk")
	}
}
