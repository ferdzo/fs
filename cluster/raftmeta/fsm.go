package raftmeta

import (
	"encoding/json"
	"fmt"
	"fs/metadata"
	"fs/models"
	"io"
	"sync"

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
	lastApplied uint64
}

func newRaftFSM(handler *metadata.MetadataHandler) (*raftFSM, error) {
	idx, err := handler.AppliedRaftIndex()
	if err != nil {
		return nil, err
	}
	return &raftFSM{
		handler:     handler,
		lastApplied: idx,
	}, nil
}

func (f *raftFSM) Apply(logEntry *raft.Log) any {
	f.mu.RLock()
	defer f.mu.RUnlock()

	// Raft replays committed logs starting after the last snapshot upon restart.
	// Skip entries already committed atomically into metadata.db to preserve
	// idempotent refcounts and sequences.
	if logEntry.Index <= f.lastApplied {
		return &applyResponse{}
	}

	cmd, err := decodeCommand(logEntry.Data)
	if err != nil {
		_ = f.handler.RecordRaftIndex(logEntry.Index)
		f.lastApplied = logEntry.Index
		return &applyResponse{err: err}
	}

	resp := &applyResponse{}
	resp.err = f.handler.RunAtRaftIndex(logEntry.Index, func() error {
		return f.applyCommand(cmd, resp)
	})
	f.lastApplied = logEntry.Index
	return resp
}

func (f *raftFSM) applyCommand(cmd *command, resp *applyResponse) error {
	switch cmd.Op {
	case opCreateBucket:
		var p createBucketPayload
		if err := json.Unmarshal(cmd.Payload, &p); err != nil {
			return err
		}
		return f.handler.CreateBucket(p.BucketName, p.CreatedAt.UTC())

	case opDeleteBucket:
		var p deleteBucketPayload
		if err := json.Unmarshal(cmd.Payload, &p); err != nil {
			return err
		}
		return f.handler.DeleteBucket(p.BucketName)

	case opSetBucketVersioning:
		var p setBucketVersioningPayload
		if err := json.Unmarshal(cmd.Payload, &p); err != nil {
			return err
		}
		return f.handler.SetBucketVersioning(p.Bucket, p.Status)

	case opPutObjectVersionConditional:
		var p putObjectVersionConditionalPayload
		if err := json.Unmarshal(cmd.Payload, &p); err != nil {
			return err
		}
		verID, err := f.handler.PutObjectVersionConditional(p.Manifest, p.IfNoneMatch, p.VersionID, p.Now.UTC())
		resp.versionID = verID
		return err

	case opDeleteObject:
		var p deleteObjectPayload
		if err := json.Unmarshal(cmd.Payload, &p); err != nil {
			return err
		}
		res, err := f.handler.DeleteObject(p.Bucket, p.Key, p.VersionID, p.DeleteMarkerID, p.Now.UTC())
		resp.deleteResult = res
		return err

	case opDeleteObjects:
		var p deleteObjectsPayload
		if err := json.Unmarshal(cmd.Payload, &p); err != nil {
			return err
		}
		res, err := f.handler.DeleteObjects(p.Bucket, p.Specs, p.Now.UTC())
		resp.batchDeleteResults = res
		return err

	case opCreateMultipartUpload:
		var p createMultipartUploadPayload
		if err := json.Unmarshal(cmd.Payload, &p); err != nil {
			return err
		}
		up, err := f.handler.CreateMultipartUpload(p.Bucket, p.Key, p.UploadID, p.ContentType, p.CreatedAt.UTC())
		resp.upload = up
		return err

	case opPutMultipartPart:
		var p putMultipartPartPayload
		if err := json.Unmarshal(cmd.Payload, &p); err != nil {
			return err
		}
		return f.handler.PutMultipartPart(p.UploadID, p.Part, p.Now.UTC())

	case opCompleteMultipartUpload:
		var p completeMultipartUploadPayload
		if err := json.Unmarshal(cmd.Payload, &p); err != nil {
			return err
		}
		return f.handler.CompleteMultipartUpload(p.UploadID, p.Final, p.VersionID, p.Now.UTC())

	case opAbortMultipartUpload:
		var p abortMultipartUploadPayload
		if err := json.Unmarshal(cmd.Payload, &p); err != nil {
			return err
		}
		return f.handler.AbortMultipartUpload(p.UploadID, p.Now.UTC())

	case opCleanupMultipartUploads:
		var p cleanupMultipartUploadsPayload
		if err := json.Unmarshal(cmd.Payload, &p); err != nil {
			return err
		}
		cleaned, err := f.handler.CleanupMultipartUploads(p.Retention, p.Now.UTC())
		resp.cleaned = cleaned
		return err

	case opEnqueueUnreferencedChunks:
		var p enqueueUnreferencedChunksPayload
		if err := json.Unmarshal(cmd.Payload, &p); err != nil {
			return err
		}
		return f.handler.EnqueueUnreferencedChunks(p.ChunkIDs, p.Now.UTC())

	case opRemoveGCQueueEntries:
		var p removeGCQueueEntriesPayload
		if err := json.Unmarshal(cmd.Payload, &p); err != nil {
			return err
		}
		return f.handler.RemoveGCQueueEntries(p.ChunkIDs)

	case opPutAuthIdentity:
		var p authIdentityPayload
		if err := json.Unmarshal(cmd.Payload, &p); err != nil {
			return err
		}
		return f.handler.PutAuthIdentity(p.Identity)

	case opDeleteAuthIdentity:
		var p authAccessKeyPayload
		if err := json.Unmarshal(cmd.Payload, &p); err != nil {
			return err
		}
		return f.handler.DeleteAuthIdentity(p.AccessKeyID)

	case opPutAuthPolicy:
		var p authPolicyPayload
		if err := json.Unmarshal(cmd.Payload, &p); err != nil {
			return err
		}
		return f.handler.PutAuthPolicy(p.Policy)

	case opDeleteAuthPolicy:
		var p authAccessKeyPayload
		if err := json.Unmarshal(cmd.Payload, &p); err != nil {
			return err
		}
		return f.handler.DeleteAuthPolicy(p.AccessKeyID)

	case opCreateAuthUser:
		var p authUserPayload
		if err := json.Unmarshal(cmd.Payload, &p); err != nil {
			return err
		}
		return f.handler.CreateAuthUser(p.Identity, p.Policy)

	case opUpsertAuthUser:
		var p authUserPayload
		if err := json.Unmarshal(cmd.Payload, &p); err != nil {
			return err
		}
		return f.handler.UpsertAuthUser(p.Identity, p.Policy)

	case opUpdateAuthUserPolicy:
		var p updateAuthUserPolicyPayload
		if err := json.Unmarshal(cmd.Payload, &p); err != nil {
			return err
		}
		id, err := f.handler.UpdateAuthUserPolicy(p.AccessKeyID, p.Policy, p.UpdatedAt)
		resp.identity = id
		return err

	case opDeleteAuthUser:
		var p authAccessKeyPayload
		if err := json.Unmarshal(cmd.Payload, &p); err != nil {
			return err
		}
		return f.handler.DeleteAuthUser(p.AccessKeyID)

	default:
		return fmt.Errorf("unknown raft command op: %s", cmd.Op)
	}
}

func (f *raftFSM) Snapshot() (raft.FSMSnapshot, error) {
	f.mu.RLock()
	snap, err := f.handler.BeginSnapshot()
	if err != nil {
		f.mu.RUnlock()
		return nil, err
	}
	return &bboltFSMSnapshot{
		snap:   snap,
		unlock: f.mu.RUnlock,
	}, nil
}

func (f *raftFSM) Restore(rc io.ReadCloser) error {
	defer func() { _ = rc.Close() }()

	f.mu.Lock()
	defer f.mu.Unlock()

	if err := f.handler.ReplaceFromSnapshot(rc); err != nil {
		return err
	}
	idx, err := f.handler.AppliedRaftIndex()
	if err != nil {
		return err
	}
	f.lastApplied = idx
	return nil
}

func (f *raftFSM) close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.handler.Close()
}

type bboltFSMSnapshot struct {
	snap   *metadata.Snapshot
	unlock func()
	once   sync.Once
}

func (s *bboltFSMSnapshot) Persist(sink raft.SnapshotSink) error {
	if _, err := s.snap.WriteTo(sink); err != nil {
		_ = sink.Cancel()
		return err
	}
	return sink.Close()
}

func (s *bboltFSMSnapshot) Release() {
	s.once.Do(func() {
		_ = s.snap.Release()
		s.unlock()
	})
}
