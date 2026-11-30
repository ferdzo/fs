package metadata

import (
	"bytes"
	"errors"
	"fs/models"
	"os"
	"path/filepath"
	"testing"
	"time"

	"go.etcd.io/bbolt"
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

func captureSnapshotBytes(t *testing.T, h *MetadataHandler) []byte {
	t.Helper()
	snap, err := h.BeginSnapshot()
	if err != nil {
		t.Fatalf("BeginSnapshot: %v", err)
	}
	var buf bytes.Buffer
	if _, err := snap.WriteTo(&buf); err != nil {
		_ = snap.Release()
		t.Fatalf("snap.WriteTo: %v", err)
	}
	if err := snap.Release(); err != nil {
		t.Fatalf("snap.Release: %v", err)
	}
	return buf.Bytes()
}

func TestReplaceFromSnapshotFailureSafety(t *testing.T) {
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)

	dir := t.TempDir()
	src, err := NewMetadataHandler(filepath.Join(dir, "src.db"))
	if err != nil {
		t.Fatalf("NewMetadataHandler(src): %v", err)
	}
	defer func() { _ = src.Close() }()
	if err := src.CreateBucket("from-snap", now); err != nil {
		t.Fatalf("src.CreateBucket: %v", err)
	}
	snapBytes := captureSnapshotBytes(t, src)

	// 1. Rename failure must reopen the original handle so dst stays usable.
	t.Run("rename failure preserves live handle", func(t *testing.T) {
		dst, err := NewMetadataHandler(filepath.Join(t.TempDir(), "dst.db"))
		if err != nil {
			t.Fatalf("NewMetadataHandler(dst): %v", err)
		}
		defer func() { _ = dst.Close() }()
		if err := dst.CreateBucket("keep-me", now); err != nil {
			t.Fatalf("dst.CreateBucket: %v", err)
		}

		origRename := renameFile
		renameFile = func(_, _ string) error { return errors.New("injected rename failure") }
		t.Cleanup(func() { renameFile = origRename })

		if err := dst.ReplaceFromSnapshot(bytes.NewReader(snapBytes)); err == nil {
			t.Fatal("ReplaceFromSnapshot succeeded despite rename failure")
		}
		if !dst.IsAvailable() {
			t.Fatal("dst should have reopened original DB after rename failure")
		}
		if _, err := dst.GetBucketManifest("keep-me"); err != nil {
			t.Fatalf("original bucket unreadable after failed rename: %v", err)
		}
	})

	// 2. Directory sync failure must propagate and leave handler in a clean unavailable state (no panic).
	t.Run("syncDir failure propagates and avoids nil panic", func(t *testing.T) {
		dst, err := NewMetadataHandler(filepath.Join(t.TempDir(), "dst.db"))
		if err != nil {
			t.Fatalf("NewMetadataHandler(dst): %v", err)
		}

		origSyncDir := syncDirFn
		syncErr := errors.New("injected dir sync failure")
		syncDirFn = func(string) error { return syncErr }
		t.Cleanup(func() { syncDirFn = origSyncDir })

		err = dst.ReplaceFromSnapshot(bytes.NewReader(snapBytes))
		if !errors.Is(err, syncErr) {
			t.Fatalf("ReplaceFromSnapshot err = %v, want %v", err, syncErr)
		}
		if dst.IsAvailable() {
			t.Fatal("dst should be unavailable after syncDir failure")
		}
		if _, err := dst.ListBuckets(); !errors.Is(err, ErrDatabaseUnavailable) {
			t.Fatalf("ListBuckets on failed handler = %v, want ErrDatabaseUnavailable", err)
		}
		if err := dst.CreateBucket("after-fail", now); !errors.Is(err, ErrDatabaseUnavailable) {
			t.Fatalf("CreateBucket on failed handler = %v, want ErrDatabaseUnavailable", err)
		}
		if _, err := dst.BeginSnapshot(); !errors.Is(err, ErrDatabaseUnavailable) {
			t.Fatalf("BeginSnapshot on failed handler = %v, want ErrDatabaseUnavailable", err)
		}
		if err := dst.Close(); err != nil {
			t.Fatalf("Close on failed handler = %v, want nil", err)
		}
	})

	// 3. Reopen failure must leave handler in a clean unavailable state (no panic).
	t.Run("reopen failure transitions cleanly to unavailable state", func(t *testing.T) {
		dst, err := NewMetadataHandler(filepath.Join(t.TempDir(), "dst.db"))
		if err != nil {
			t.Fatalf("NewMetadataHandler(dst): %v", err)
		}

		origOpen := openBoltDB
		openErr := errors.New("injected open failure")
		openBoltDB = func(string, os.FileMode, *bbolt.Options) (*bbolt.DB, error) { return nil, openErr }
		t.Cleanup(func() { openBoltDB = origOpen })

		err = dst.ReplaceFromSnapshot(bytes.NewReader(snapBytes))
		if !errors.Is(err, openErr) {
			t.Fatalf("ReplaceFromSnapshot err = %v, want %v", err, openErr)
		}
		if dst.IsAvailable() {
			t.Fatal("dst should be unavailable after reopen failure")
		}
		if _, err := dst.ListBuckets(); !errors.Is(err, ErrDatabaseUnavailable) {
			t.Fatalf("ListBuckets on failed handler = %v, want ErrDatabaseUnavailable", err)
		}
		if err := dst.Close(); err != nil {
			t.Fatalf("Close on failed handler = %v, want nil", err)
		}
	})
}
