package metadata

import (
	"bytes"
	"errors"
	"fs/models"
	"path/filepath"
	"testing"
	"time"
)

func TestRunAtRaftIndexTracksMutationErrorAndNoOp(t *testing.T) {
	dir := t.TempDir()
	h, err := NewMetadataHandler(filepath.Join(dir, "metadata.db"))
	if err != nil {
		t.Fatalf("NewMetadataHandler: %v", err)
	}
	defer func() { _ = h.Close() }()

	if idx, err := h.AppliedRaftIndex(); err != nil || idx != 0 {
		t.Fatalf("initial AppliedRaftIndex = (%d, %v), want (0, nil)", idx, err)
	}

	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)

	// Normal mutation commits bucket creation and applied index in one tx.
	if err := h.RunAtRaftIndex(5, func() error {
		return h.CreateBucket("bkt", now)
	}); err != nil {
		t.Fatalf("RunAtRaftIndex(5): %v", err)
	}
	if idx, err := h.AppliedRaftIndex(); err != nil || idx != 5 {
		t.Fatalf("after create AppliedRaftIndex = (%d, %v), want (5, nil)", idx, err)
	}

	// Domain error rolls back bucket mutation, yet still advances applied index.
	err = h.RunAtRaftIndex(6, func() error {
		return h.CreateBucket("bkt", now)
	})
	if !errors.Is(err, ErrBucketAlreadyExists) {
		t.Fatalf("duplicate CreateBucket err = %v, want ErrBucketAlreadyExists", err)
	}
	if idx, err := h.AppliedRaftIndex(); err != nil || idx != 6 {
		t.Fatalf("after domain error AppliedRaftIndex = (%d, %v), want (6, nil)", idx, err)
	}

	// No-op (validation rejected before transaction or empty write) advances applied index.
	if err := h.RunAtRaftIndex(7, func() error {
		return nil
	}); err != nil {
		t.Fatalf("RunAtRaftIndex(7): %v", err)
	}
	if idx, err := h.AppliedRaftIndex(); err != nil || idx != 7 {
		t.Fatalf("after noop AppliedRaftIndex = (%d, %v), want (7, nil)", idx, err)
	}
}

func TestBeginSnapshotMVCCAndReplaceFromSnapshot(t *testing.T) {
	dir := t.TempDir()
	src, err := NewMetadataHandler(filepath.Join(dir, "src.db"))
	if err != nil {
		t.Fatalf("NewMetadataHandler(src): %v", err)
	}
	defer func() { _ = src.Close() }()

	dst, err := NewMetadataHandler(filepath.Join(dir, "dst.db"))
	if err != nil {
		t.Fatalf("NewMetadataHandler(dst): %v", err)
	}
	defer func() { _ = dst.Close() }()

	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	if err := src.RunAtRaftIndex(10, func() error {
		return src.CreateBucket("photos", now)
	}); err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}
	if err := src.RunAtRaftIndex(11, func() error {
		_, err := src.PutObjectVersionConditional(&models.ObjectManifest{
			Bucket:    "photos",
			Key:       "before.txt",
			Size:      4,
			ETag:      "etag-before",
			Chunks:    []string{"chunk-before"},
			CreatedAt: now.Unix(),
		}, "", "", now)
		return err
	}); err != nil {
		t.Fatalf("PutObjectVersionConditional(before): %v", err)
	}

	// Open an MVCC snapshot, then start a concurrent write from another
	// goroutine while streaming the snapshot.
	snap, err := src.BeginSnapshot()
	if err != nil {
		t.Fatalf("BeginSnapshot: %v", err)
	}
	writeErrCh := make(chan error, 1)
	go func() {
		writeErrCh <- src.RunAtRaftIndex(12, func() error {
			_, err := src.PutObjectVersionConditional(&models.ObjectManifest{
				Bucket:    "photos",
				Key:       "after.txt",
				Size:      5,
				ETag:      "etag-after",
				Chunks:    []string{"chunk-after"},
				CreatedAt: now.Add(time.Second).Unix(),
			}, "", "", now.Add(time.Second))
			return err
		})
	}()

	var buf bytes.Buffer
	if _, err := snap.WriteTo(&buf); err != nil {
		_ = snap.Release()
		t.Fatalf("snap.WriteTo: %v", err)
	}
	if err := snap.Release(); err != nil {
		t.Fatalf("snap.Release: %v", err)
	}
	if err := snap.Release(); err != nil {
		t.Fatalf("second snap.Release: %v", err)
	}
	if err := <-writeErrCh; err != nil {
		t.Fatalf("PutObjectVersionConditional(after): %v", err)
	}
	if m, err := src.GetManifest("photos", "after.txt"); err != nil || m.ETag != "etag-after" {
		t.Fatalf("src GetManifest(after.txt) = (%+v, %v)", m, err)
	}

	// Corrupt snapshot must fail without harming dst's live state.
	if err := dst.CreateBucket("existing", now); err != nil {
		t.Fatalf("dst.CreateBucket: %v", err)
	}
	if err := dst.ReplaceFromSnapshot(bytes.NewReader([]byte("not a valid bbolt database"))); err == nil {
		t.Fatal("ReplaceFromSnapshot with corrupt bytes succeeded, want error")
	}
	if _, err := dst.GetBucketManifest("existing"); err != nil {
		t.Fatalf("live dst corrupted after failed restore: %v", err)
	}

	// Valid snapshot replaces dst with src's exact pre-after.txt state.
	if err := dst.ReplaceFromSnapshot(bytes.NewReader(buf.Bytes())); err != nil {
		t.Fatalf("ReplaceFromSnapshot(valid): %v", err)
	}

	if idx, err := dst.AppliedRaftIndex(); err != nil || idx != 11 {
		t.Fatalf("restored AppliedRaftIndex = (%d, %v), want (11, nil)", idx, err)
	}
	if _, err := dst.GetBucketManifest("existing"); !errors.Is(err, ErrBucketNotFound) {
		t.Fatalf("pre-restore bucket still present: err = %v", err)
	}
	m, err := dst.GetManifest("photos", "before.txt")
	if err != nil {
		t.Fatalf("GetManifest(before.txt): %v", err)
	}
	if m.ETag != "etag-before" {
		t.Fatalf("restored before.txt ETag = %q, want etag-before", m.ETag)
	}
	if _, err := dst.GetManifest("photos", "after.txt"); !errors.Is(err, ErrObjectNotFound) {
		t.Fatalf("after.txt should not be in MVCC snapshot, got err = %v", err)
	}
	refs, err := dst.ChunkRefCount("chunk-before")
	if err != nil || refs != 1 {
		t.Fatalf("restored chunk-before refcount = (%d, %v), want (1, nil)", refs, err)
	}
}
