package raftmeta

import (
	"encoding/json"
	"fmt"
	"fs/metadata"
	"fs/models"
	"time"
)

const commandVersion uint8 = 1

type commandOp string

const (
	opCreateBucket                commandOp = "create_bucket"
	opDeleteBucket                commandOp = "delete_bucket"
	opSetBucketVersioning         commandOp = "set_bucket_versioning"
	opPutObjectVersionConditional commandOp = "put_object_version_conditional"
	opDeleteObject                commandOp = "delete_object"
	opDeleteObjects               commandOp = "delete_objects"
	opCreateMultipartUpload       commandOp = "create_multipart_upload"
	opPutMultipartPart            commandOp = "put_multipart_part"
	opCompleteMultipartUpload     commandOp = "complete_multipart_upload"
	opAbortMultipartUpload        commandOp = "abort_multipart_upload"
	opCleanupMultipartUploads     commandOp = "cleanup_multipart_uploads"
	opEnqueueUnreferencedChunks   commandOp = "enqueue_unreferenced_chunks"
	opRemoveGCQueueEntries        commandOp = "remove_gc_queue_entries"

	opPutAuthIdentity      commandOp = "put_auth_identity"
	opDeleteAuthIdentity   commandOp = "delete_auth_identity"
	opPutAuthPolicy        commandOp = "put_auth_policy"
	opDeleteAuthPolicy     commandOp = "delete_auth_policy"
	opCreateAuthUser       commandOp = "create_auth_user"
	opUpsertAuthUser       commandOp = "upsert_auth_user"
	opUpdateAuthUserPolicy commandOp = "update_auth_user_policy"
	opDeleteAuthUser       commandOp = "delete_auth_user"
)

type command struct {
	Version uint8           `json:"v"`
	Op      commandOp       `json:"op"`
	Payload json.RawMessage `json:"p"`
}

func encodeCommand(op commandOp, payload any) ([]byte, error) {
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	return json.Marshal(command{
		Version: commandVersion,
		Op:      op,
		Payload: raw,
	})
}

func decodeCommand(data []byte) (*command, error) {
	var cmd command
	if err := json.Unmarshal(data, &cmd); err != nil {
		return nil, fmt.Errorf("decode raft command: %w", err)
	}
	if cmd.Version != commandVersion {
		return nil, fmt.Errorf("unsupported raft command version: %d", cmd.Version)
	}
	return &cmd, nil
}

type createBucketPayload struct {
	BucketName string    `json:"bucket_name"`
	CreatedAt  time.Time `json:"created_at"`
}

type deleteBucketPayload struct {
	BucketName string `json:"bucket_name"`
}

type setBucketVersioningPayload struct {
	Bucket string `json:"bucket"`
	Status string `json:"status"`
}

type putObjectVersionConditionalPayload struct {
	Manifest    *models.ObjectManifest `json:"manifest"`
	IfNoneMatch string                 `json:"if_none_match"`
	VersionID   string                 `json:"version_id"`
	Now         time.Time              `json:"now"`
}

type deleteObjectPayload struct {
	Bucket         string    `json:"bucket"`
	Key            string    `json:"key"`
	VersionID      string    `json:"version_id"`
	DeleteMarkerID string    `json:"delete_marker_id"`
	Now            time.Time `json:"now"`
}

type deleteObjectsPayload struct {
	Bucket string                      `json:"bucket"`
	Specs  []metadata.DeleteObjectSpec `json:"specs"`
	Now    time.Time                   `json:"now"`
}

type createMultipartUploadPayload struct {
	Bucket      string    `json:"bucket"`
	Key         string    `json:"key"`
	UploadID    string    `json:"upload_id"`
	ContentType string    `json:"content_type"`
	CreatedAt   time.Time `json:"created_at"`
}

type putMultipartPartPayload struct {
	UploadID string              `json:"upload_id"`
	Part     models.UploadedPart `json:"part"`
	Now      time.Time           `json:"now"`
}

type completeMultipartUploadPayload struct {
	UploadID  string                 `json:"upload_id"`
	Final     *models.ObjectManifest `json:"final"`
	VersionID string                 `json:"version_id"`
	Now       time.Time              `json:"now"`
}

type abortMultipartUploadPayload struct {
	UploadID string    `json:"upload_id"`
	Now      time.Time `json:"now"`
}

type cleanupMultipartUploadsPayload struct {
	Retention time.Duration `json:"retention"`
	Now       time.Time     `json:"now"`
}

type enqueueUnreferencedChunksPayload struct {
	ChunkIDs []string  `json:"chunk_ids"`
	Now      time.Time `json:"now"`
}

type removeGCQueueEntriesPayload struct {
	ChunkIDs []string `json:"chunk_ids"`
}

type authIdentityPayload struct {
	Identity *models.AuthIdentity `json:"identity"`
}

type authPolicyPayload struct {
	Policy *models.AuthPolicy `json:"policy"`
}

type authAccessKeyPayload struct {
	AccessKeyID string `json:"access_key_id"`
}

type authUserPayload struct {
	Identity *models.AuthIdentity `json:"identity"`
	Policy   *models.AuthPolicy   `json:"policy"`
}

type updateAuthUserPolicyPayload struct {
	AccessKeyID string             `json:"access_key_id"`
	Policy      *models.AuthPolicy `json:"policy"`
	UpdatedAt   int64              `json:"updated_at"`
}
