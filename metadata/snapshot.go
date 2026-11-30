package metadata

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"go.etcd.io/bbolt"
)

var (
	raftStateIndex      = []byte("__RAFT_STATE__")
	raftAppliedIndexKey = []byte("applied_index")

	// Test hooks for fault injection in ReplaceFromSnapshot.
	renameFile = os.Rename
	syncDirFn  = syncDir
	openBoltDB = bbolt.Open
)

func writeAppliedRaftIndexTx(tx *bbolt.Tx, index uint64) error {
	bucket, err := tx.CreateBucketIfNotExists(raftStateIndex)
	if err != nil {
		return err
	}
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], index)
	return bucket.Put(raftAppliedIndexKey, buf[:])
}

// AppliedRaftIndex returns the highest Raft log index durably committed inside
// the metadata database, or 0 if none has been recorded yet.
func (h *MetadataHandler) AppliedRaftIndex() (uint64, error) {
	var index uint64
	err := h.view(func(tx *bbolt.Tx) error {
		bucket := tx.Bucket(raftStateIndex)
		if bucket == nil {
			return nil
		}
		raw := bucket.Get(raftAppliedIndexKey)
		if len(raw) == 0 {
			return nil
		}
		if len(raw) != 8 {
			return fmt.Errorf("invalid raft applied index length: %d", len(raw))
		}
		index = binary.BigEndian.Uint64(raw)
		return nil
	})
	return index, err
}

// RecordRaftIndex durably updates the stored Raft applied index without any
// state mutation.
func (h *MetadataHandler) RecordRaftIndex(index uint64) error {
	return h.updateDirect(func(tx *bbolt.Tx) error {
		return writeAppliedRaftIndexTx(tx, index)
	})
}

// RunAtRaftIndex executes fn such that any metadata write transaction commits
// the mutation and records index in a single atomic bbolt transaction. If fn
// performs no write transaction (e.g. a no-op or a deterministic rejection),
// RecordRaftIndex advances the recorded index so crash recovery will not
// replay the committed log entry again. If fn fails with a non-deterministic
// storage error, applied_index is NOT advanced and the error is returned as-is.
// Callers must serialize RunAtRaftIndex.
func (h *MetadataHandler) RunAtRaftIndex(index uint64, fn func() error) error {
	if index == 0 {
		return fn()
	}
	h.pendingRaftIndex = index
	h.pendingRaftUsed = false
	fnErr := fn()
	used := h.pendingRaftUsed
	h.pendingRaftIndex = 0
	h.pendingRaftUsed = false

	if fnErr != nil {
		if !IsDeterministicError(fnErr) {
			return fnErr
		}
		if !used {
			if recErr := h.RecordRaftIndex(index); recErr != nil {
				return fmt.Errorf("record raft index %d after rejected command: %w", index, recErr)
			}
		}
		return fnErr
	}

	if !used {
		if recErr := h.RecordRaftIndex(index); recErr != nil {
			return recErr
		}
	}
	return nil
}

// Snapshot holds a consistent point-in-time read transaction on the metadata
// database so callers can stream a full snapshot concurrently with ongoing
// writes via bbolt MVCC.
type Snapshot struct {
	tx      *bbolt.Tx
	once    sync.Once
	release error
}

// BeginSnapshot starts an MVCC read-only transaction for snapshotting the
// entire metadata database. Callers must stream and Release the snapshot
// independently and must not run write transactions on the same goroutine
// while it is open (because bbolt acquires mmaplock.Lock if a write remaps
// the file, which would deadlock if that same goroutine holds the read tx).
func (h *MetadataHandler) BeginSnapshot() (*Snapshot, error) {
	db, err := h.requireDB()
	if err != nil {
		return nil, err
	}
	tx, err := db.Begin(false)
	if err != nil {
		return nil, err
	}
	return &Snapshot{tx: tx}, nil
}

// WriteTo streams the point-in-time snapshot of metadata.db to w.
func (s *Snapshot) WriteTo(w io.Writer) (int64, error) {
	return s.tx.WriteTo(w)
}

// Release closes the underlying read transaction. Safe to call multiple times.
func (s *Snapshot) Release() error {
	s.once.Do(func() {
		s.release = s.tx.Rollback()
	})
	return s.release
}

// ReplaceFromSnapshot atomically replaces the handler's backing bbolt file
// with the snapshot read from r and reopens the database in place. Callers
// must quiesce concurrent readers/writers before calling ReplaceFromSnapshot.
func (h *MetadataHandler) ReplaceFromSnapshot(r io.Reader) error {
	if h.dbPath == "" {
		return errors.New("metadata handler has no backing file path")
	}
	dir := filepath.Dir(h.dbPath)
	tmpFile, err := os.CreateTemp(dir, ".metadata-restore-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmpFile.Name()
	cleanupTmp := true
	defer func() {
		if cleanupTmp {
			_ = os.Remove(tmpPath)
		}
	}()

	if _, err := io.Copy(tmpFile, r); err != nil {
		_ = tmpFile.Close()
		return err
	}
	if err := tmpFile.Sync(); err != nil {
		_ = tmpFile.Close()
		return err
	}
	if err := tmpFile.Close(); err != nil {
		return err
	}

	if err := validateSnapshotDB(tmpPath); err != nil {
		return err
	}

	if h.db != nil {
		if err := h.db.Close(); err != nil {
			h.db = nil
			h.dbErr = err
			return err
		}
		h.db = nil
	}

	if err := renameFile(tmpPath, h.dbPath); err != nil {
		// Rename failed before replacing the live DB file; attempt to reopen
		// the original handle so callers retain a usable database.
		if origDB, reopenErr := openBoltDB(h.dbPath, 0600, &bbolt.Options{Timeout: 2 * time.Second}); reopenErr == nil {
			origDB.MaxBatchDelay = 2 * time.Millisecond
			h.db = origDB
			h.dbErr = nil
			return err
		} else {
			h.dbErr = errors.Join(err, fmt.Errorf("reopen original metadata db: %w", reopenErr))
			return h.dbErr
		}
	}
	cleanupTmp = false
	if err := syncDirFn(dir); err != nil {
		h.dbErr = fmt.Errorf("sync metadata snapshot dir: %w", err)
		return h.dbErr
	}

	db, err := openBoltDB(h.dbPath, 0600, &bbolt.Options{Timeout: 2 * time.Second})
	if err != nil {
		h.dbErr = err
		return err
	}
	db.MaxBatchDelay = 2 * time.Millisecond
	h.db = db
	h.dbErr = nil
	if err := h.initMetadataDB(); err != nil {
		_ = db.Close()
		h.db = nil
		h.dbErr = err
		return err
	}
	return nil
}

func validateSnapshotDB(path string) error {
	db, err := bbolt.Open(path, 0600, &bbolt.Options{
		ReadOnly: true,
		Timeout:  2 * time.Second,
	})
	if err != nil {
		return fmt.Errorf("invalid metadata snapshot: %w", err)
	}
	defer func() { _ = db.Close() }()

	return db.View(func(tx *bbolt.Tx) error {
		if tx.Bucket(systemIndex) == nil {
			return errors.New("invalid metadata snapshot: missing system index")
		}
		return nil
	})
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	syncErr := d.Sync()
	closeErr := d.Close()
	return errors.Join(syncErr, closeErr)
}
