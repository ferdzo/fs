package service

import (
	"bytes"
	"errors"
	"fs/metadata"
	"fs/storage"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

type clusterGCMetadataWrapper struct {
	*metadata.MetadataHandler
	leader       atomic.Bool
	cleanupCalls atomic.Int32
}

func (w *clusterGCMetadataWrapper) IsLeader() bool {
	return w.leader.Load()
}

func (w *clusterGCMetadataWrapper) CleanupMultipartUploads(retention time.Duration, now time.Time) (int, error) {
	w.cleanupCalls.Add(1)
	return w.MetadataHandler.CleanupMultipartUploads(retention, now)
}

func TestGarbageCollectDisabledInClusterMode(t *testing.T) {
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

	ids, _, _, _, err := bs.IngestStreamWithSizes(bytes.NewReader([]byte("orphan-cluster-chunk")), nil)
	if err != nil || len(ids) != 1 {
		t.Fatalf("IngestStreamWithSizes: ids=%v err=%v", ids, err)
	}
	orphanID := ids[0]

	for _, isLeader := range []bool{false, true} {
		wrapped.leader.Store(isLeader)
		if err := svc.GarbageCollect(); !errors.Is(err, ErrClusterGCDisabled) {
			t.Fatalf("GarbageCollect(leader=%v) = %v, want ErrClusterGCDisabled", isLeader, err)
		}
		if wrapped.cleanupCalls.Load() != 0 {
			t.Fatalf("cluster GC ran CleanupMultipartUploads (%d times)", wrapped.cleanupCalls.Load())
		}
		if _, ok := bs.StatChunk(orphanID); !ok {
			t.Fatalf("cluster GC deleted chunk when leader=%v, want untouched", isLeader)
		}
	}
}
