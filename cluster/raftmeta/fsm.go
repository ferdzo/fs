package raftmeta

import (
	"errors"
	"fmt"
	"fs/metadata"
	"fs/models"
	"io"
	"os"
	"sync"
	"sync/atomic"

	"github.com/hashicorp/raft"
)

type applyResponse struct {
	err                error
	versionID          string
	deleteResult       metadata.DeleteResult
	batchDeleteResults []metadata.BatchDeleteResult
	upload             *models.MultipartUpload
	cleaned            int
	identity           *models.AuthIdentity
}

type raftFSM struct {
	mu          sync.RWMutex
	handler     *metadata.MetadataHandler
	snapDir     string
	lastApplied atomic.Uint64
	fault       atomic.Pointer[error]
	onFault     func(error)
}

func newRaftFSM(handler *metadata.MetadataHandler, snapDir string) (*raftFSM, error) {
	idx, err := handler.AppliedRaftIndex()
	if err != nil {
		return nil, err
	}
	f := &raftFSM{
		handler: handler,
		snapDir: snapDir,
	}
	f.lastApplied.Store(idx)
	return f, nil
}

func (f *raftFSM) faultErr() error {
	if p := f.fault.Load(); p != nil {
		return *p
	}
	return nil
}

func (f *raftFSM) recordFault(err error) error {
	wrapped := fmt.Errorf("%w: %w", ErrFSMFaulted, err)
	if f.fault.CompareAndSwap(nil, &wrapped) {
		if f.onFault != nil {
			f.onFault(wrapped)
		}
	}
	return f.faultErr()
}

func (f *raftFSM) Apply(logEntry *raft.Log) any {
	f.mu.RLock()
	defer f.mu.RUnlock()

	if err := f.faultErr(); err != nil {
		return &applyResponse{err: err}
	}

	// Raft replays committed logs starting after the last snapshot upon restart.
	// Skip entries already committed atomically into metadata.db to preserve
	// idempotent refcounts and sequences.
	if logEntry.Index <= f.lastApplied.Load() {
		return &applyResponse{}
	}

	cmd, payload, err := decodeCommandPayload(logEntry.Data)
	if err != nil {
		if recErr := f.handler.RecordRaftIndex(logEntry.Index); recErr != nil {
			return &applyResponse{err: f.recordFault(fmt.Errorf("record raft index %d after decode error: %w", logEntry.Index, recErr))}
		}
		f.lastApplied.Store(logEntry.Index)
		return &applyResponse{err: err}
	}

	resp := &applyResponse{}
	applyErr := f.handler.RunAtRaftIndex(logEntry.Index, func() error {
		return f.applyCommand(cmd.Op, payload, resp)
	})
	if applyErr != nil && !metadata.IsDeterministicError(applyErr) {
		// Local storage failure: do not advance lastApplied and take the
		// replica out of service so it can never serve or be promoted with
		// incomplete state.
		resp.err = f.recordFault(fmt.Errorf("apply raft index %d (%s): %w", logEntry.Index, cmd.Op, applyErr))
		return resp
	}
	resp.err = applyErr
	f.lastApplied.Store(logEntry.Index)
	return resp
}

func (f *raftFSM) applyCommand(op commandOp, payload any, resp *applyResponse) error {
	switch op {
	case opCreateBucket:
		p := payload.(createBucketPayload)
		return f.handler.CreateBucket(p.BucketName, p.CreatedAt.UTC())

	case opDeleteBucket:
		p := payload.(deleteBucketPayload)
		return f.handler.DeleteBucket(p.BucketName)

	case opSetBucketVersioning:
		p := payload.(setBucketVersioningPayload)
		return f.handler.SetBucketVersioning(p.Bucket, p.Status)

	case opPutObjectVersionConditional:
		p := payload.(putObjectVersionConditionalPayload)
		verID, err := f.handler.PutObjectVersionConditional(p.Manifest, p.IfNoneMatch, p.VersionID, p.Now.UTC())
		resp.versionID = verID
		return err

	case opDeleteObject:
		p := payload.(deleteObjectPayload)
		res, err := f.handler.DeleteObject(p.Bucket, p.Key, p.VersionID, p.DeleteMarkerID, p.Now.UTC())
		resp.deleteResult = res
		return err

	case opDeleteObjects:
		p := payload.(deleteObjectsPayload)
		res, err := f.handler.DeleteObjects(p.Bucket, p.Specs, p.Now.UTC())
		resp.batchDeleteResults = res
		return err

	case opCreateMultipartUpload:
		p := payload.(createMultipartUploadPayload)
		up, err := f.handler.CreateMultipartUpload(p.Bucket, p.Key, p.UploadID, p.ContentType, p.CreatedAt.UTC())
		resp.upload = up
		return err

	case opPutMultipartPart:
		p := payload.(putMultipartPartPayload)
		return f.handler.PutMultipartPart(p.UploadID, p.Part, p.Now.UTC())

	case opCompleteMultipartUpload:
		p := payload.(completeMultipartUploadPayload)
		return f.handler.CompleteMultipartUpload(p.UploadID, p.Final, p.VersionID, p.Now.UTC())

	case opAbortMultipartUpload:
		p := payload.(abortMultipartUploadPayload)
		return f.handler.AbortMultipartUpload(p.UploadID, p.Now.UTC())

	case opCleanupMultipartUploads:
		p := payload.(cleanupMultipartUploadsPayload)
		cleaned, err := f.handler.CleanupMultipartUploads(p.Retention, p.Now.UTC())
		resp.cleaned = cleaned
		return err

	case opEnqueueUnreferencedChunks:
		p := payload.(enqueueUnreferencedChunksPayload)
		return f.handler.EnqueueUnreferencedChunks(p.ChunkIDs, p.Now.UTC())

	case opRemoveGCQueueEntries:
		p := payload.(removeGCQueueEntriesPayload)
		return f.handler.RemoveGCQueueEntries(p.ChunkIDs)

	case opPutAuthIdentity:
		p := payload.(authIdentityPayload)
		return f.handler.PutAuthIdentity(p.Identity)

	case opDeleteAuthIdentity:
		p := payload.(authAccessKeyPayload)
		return f.handler.DeleteAuthIdentity(p.AccessKeyID)

	case opPutAuthPolicy:
		p := payload.(authPolicyPayload)
		return f.handler.PutAuthPolicy(p.Policy)

	case opDeleteAuthPolicy:
		p := payload.(authAccessKeyPayload)
		return f.handler.DeleteAuthPolicy(p.AccessKeyID)

	case opCreateAuthUser:
		p := payload.(authUserPayload)
		return f.handler.CreateAuthUser(p.Identity, p.Policy)

	case opUpsertAuthUser:
		p := payload.(authUserPayload)
		return f.handler.UpsertAuthUser(p.Identity, p.Policy)

	case opUpdateAuthUserPolicy:
		p := payload.(updateAuthUserPolicyPayload)
		id, err := f.handler.UpdateAuthUserPolicy(p.AccessKeyID, p.Policy, p.UpdatedAt)
		resp.identity = id
		return err

	case opDeleteAuthUser:
		p := payload.(authAccessKeyPayload)
		return f.handler.DeleteAuthUser(p.AccessKeyID)

	default:
		return fmt.Errorf("unknown raft command op: %s", op)
	}
}

func (f *raftFSM) Snapshot() (raft.FSMSnapshot, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()

	if err := f.faultErr(); err != nil {
		return nil, err
	}

	snap, err := f.handler.BeginSnapshot()
	if err != nil {
		return nil, err
	}

	// Spool the consistent MVCC snapshot to a temporary file and release the
	// bbolt read transaction immediately. Holding a bbolt read tx across a slow
	// Raft SnapshotSink.Write stalls growth-triggering writes (mmaplock.Lock)
	// and subsequent reads behind them.
	tmpFile, err := os.CreateTemp(f.snapDir, ".raft-snap-*.tmp")
	if err != nil {
		_ = snap.Release()
		return nil, err
	}
	tmpPath := tmpFile.Name()

	_, writeErr := snap.WriteTo(tmpFile)
	releaseErr := snap.Release()
	if writeErr != nil || releaseErr != nil {
		_ = tmpFile.Close()
		_ = os.Remove(tmpPath)
		return nil, errors.Join(writeErr, releaseErr)
	}
	if _, err := tmpFile.Seek(0, io.SeekStart); err != nil {
		_ = tmpFile.Close()
		_ = os.Remove(tmpPath)
		return nil, err
	}

	return &fileFSMSnapshot{
		file: tmpFile,
		path: tmpPath,
	}, nil
}

func (f *raftFSM) Restore(rc io.ReadCloser) error {
	defer func() { _ = rc.Close() }()

	f.mu.Lock()
	defer f.mu.Unlock()

	if err := f.faultErr(); err != nil {
		return err
	}

	if err := f.handler.ReplaceFromSnapshot(rc); err != nil {
		if !f.handler.IsAvailable() {
			return f.recordFault(fmt.Errorf("restore metadata snapshot: %w", err))
		}
		return err
	}
	idx, err := f.handler.AppliedRaftIndex()
	if err != nil {
		return f.recordFault(fmt.Errorf("read restored applied index: %w", err))
	}
	f.lastApplied.Store(idx)
	return nil
}

func (f *raftFSM) close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.handler.Close()
}

type fileFSMSnapshot struct {
	file *os.File
	path string
	once sync.Once
}

func (s *fileFSMSnapshot) Persist(sink raft.SnapshotSink) error {
	if _, err := io.Copy(sink, s.file); err != nil {
		_ = sink.Cancel()
		return err
	}
	return sink.Close()
}

func (s *fileFSMSnapshot) Release() {
	s.once.Do(func() {
		if s.file != nil {
			_ = s.file.Close()
		}
		if s.path != "" {
			_ = os.Remove(s.path)
		}
	})
}
