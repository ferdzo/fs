package raftmeta

import (
	"errors"
	"fmt"
	"fs/auth"
	"fs/metadata"
	"fs/models"
	"fs/service"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"
)

var (
	_ service.MetadataStore = (*RaftMetadataStore)(nil)
	_ auth.Store            = (*RaftMetadataStore)(nil)
)

const (
	defaultApplyTimeout   = 10 * time.Second
	defaultSnapshotRetain = 2
	defaultLogCacheSize   = 512
)

// PeerConfig identifies a Raft voter in the initial cluster topology or
// dynamic membership calls.
type PeerConfig struct {
	ID      string
	Address string
}

// Config configures a RaftMetadataStore node.
type Config struct {
	NodeID             string
	BindAddr           string
	AdvertiseAddr      string
	DataDir            string
	Bootstrap          bool
	Peers              []PeerConfig
	ApplyTimeout       time.Duration
	SnapshotInterval   time.Duration
	SnapshotThreshold  uint64
	TrailingLogs       uint64
	HeartbeatTimeout   time.Duration
	ElectionTimeout    time.Duration
	LeaderLeaseTimeout time.Duration
	SnapshotRetain     int
	LogLevel           string
	LogOutput          io.Writer
}

// RaftMetadataStore replicates metadata and auth state across a Raft quorum
// backed by a deterministic metadata.MetadataHandler state machine.
type RaftMetadataStore struct {
	nodeID       string
	applyTimeout time.Duration
	raft         *raft.Raft
	fsm          *raftFSM
	boltStore    *raftboltdb.BoltStore
	transport    *raft.NetworkTransport

	closed          atomic.Bool
	barrierMu       sync.Mutex
	barrieredTerm   uint64
	barrieredCommit uint64
	closeOnce       sync.Once
	closeErr        error
}

// NewRaftMetadataStore opens (or recovers) the Raft log/stable store and
// metadata state machine in cfg.DataDir and joins or bootstraps the cluster.
func NewRaftMetadataStore(cfg Config) (*RaftMetadataStore, error) {
	if cfg.NodeID == "" {
		return nil, errors.New("raft NodeID is required")
	}
	if cfg.BindAddr == "" {
		return nil, errors.New("raft BindAddr is required")
	}
	if cfg.DataDir == "" {
		return nil, errors.New("raft DataDir is required")
	}
	if err := os.MkdirAll(cfg.DataDir, 0700); err != nil {
		return nil, fmt.Errorf("create raft data dir: %w", err)
	}

	applyTimeout := cfg.ApplyTimeout
	if applyTimeout <= 0 {
		applyTimeout = defaultApplyTimeout
	}
	snapshotRetain := cfg.SnapshotRetain
	if snapshotRetain <= 0 {
		snapshotRetain = defaultSnapshotRetain
	}

	handler, err := metadata.NewMetadataHandler(filepath.Join(cfg.DataDir, "metadata.db"))
	if err != nil {
		return nil, fmt.Errorf("open metadata db: %w", err)
	}
	fsm, err := newRaftFSM(handler, cfg.DataDir)
	if err != nil {
		_ = handler.Close()
		return nil, fmt.Errorf("init raft fsm: %w", err)
	}

	logger := newRaftLogger(cfg)
	raftCfg := buildRaftConfig(cfg, logger)

	boltStore, err := raftboltdb.NewBoltStore(filepath.Join(cfg.DataDir, "raft.db"))
	if err != nil {
		_ = fsm.close()
		return nil, fmt.Errorf("open raft bolt store: %w", err)
	}
	logCache, err := raft.NewLogCache(defaultLogCacheSize, boltStore)
	if err != nil {
		_ = boltStore.Close()
		_ = fsm.close()
		return nil, fmt.Errorf("create raft log cache: %w", err)
	}

	snapStore, err := raft.NewFileSnapshotStoreWithLogger(cfg.DataDir, snapshotRetain, logger)
	if err != nil {
		_ = boltStore.Close()
		_ = fsm.close()
		return nil, fmt.Errorf("create raft snapshot store: %w", err)
	}

	hasState, err := raft.HasExistingState(boltStore, boltStore, snapStore)
	if err != nil {
		_ = boltStore.Close()
		_ = fsm.close()
		return nil, fmt.Errorf("check existing raft state: %w", err)
	}
	lastLogIdx, err := boltStore.LastIndex()
	if err != nil {
		_ = boltStore.Close()
		_ = fsm.close()
		return nil, fmt.Errorf("read raft last log index: %w", err)
	}
	snaps, err := snapStore.List()
	if err != nil {
		_ = boltStore.Close()
		_ = fsm.close()
		return nil, fmt.Errorf("list raft snapshots: %w", err)
	}
	var maxSnapIdx uint64
	for _, snap := range snaps {
		if snap.Index > maxSnapIdx {
			maxSnapIdx = snap.Index
		}
	}
	maxRaftIdx := max(lastLogIdx, maxSnapIdx)
	if metaApplied := fsm.lastApplied.Load(); metaApplied > maxRaftIdx {
		_ = boltStore.Close()
		_ = fsm.close()
		return nil, fmt.Errorf("%w: metadata.db applied_index=%d exceeds max raft index %d (last_log=%d, newest_snapshot=%d); explicit recovery required",
			ErrInconsistentRaftState, metaApplied, maxRaftIdx, lastLogIdx, maxSnapIdx)
	}

	var advertise net.Addr
	if cfg.AdvertiseAddr != "" {
		advertise, err = net.ResolveTCPAddr("tcp", cfg.AdvertiseAddr)
		if err != nil {
			_ = boltStore.Close()
			_ = fsm.close()
			return nil, fmt.Errorf("resolve raft advertise address: %w", err)
		}
	}

	transport, err := raft.NewTCPTransportWithLogger(cfg.BindAddr, advertise, 3, applyTimeout, logger)
	if err != nil {
		_ = boltStore.Close()
		_ = fsm.close()
		return nil, fmt.Errorf("create raft tcp transport: %w", err)
	}

	// Bootstrap before starting raft.NewRaft so simultaneous multi-node startup
	// cannot race an incoming AppendEntries against BootstrapCluster.
	if cfg.Bootstrap && !hasState {
		configuration := buildBootstrapConfiguration(cfg, transport.LocalAddr())
		if err := raft.BootstrapCluster(raftCfg, logCache, boltStore, snapStore, transport, configuration); err != nil {
			_ = transport.Close()
			_ = boltStore.Close()
			_ = fsm.close()
			return nil, fmt.Errorf("bootstrap raft cluster: %w", err)
		}
	}

	store := &RaftMetadataStore{
		nodeID:       cfg.NodeID,
		applyTimeout: applyTimeout,
		fsm:          fsm,
		boltStore:    boltStore,
		transport:    transport,
	}
	initDone := make(chan struct{})
	fsm.onFault = func(error) {
		go func() {
			<-initDone
			_ = store.Close()
		}()
	}

	r, err := raft.NewRaft(raftCfg, fsm, logCache, boltStore, snapStore, transport)
	if err != nil {
		close(initDone)
		_ = transport.Close()
		_ = boltStore.Close()
		_ = fsm.close()
		return nil, fmt.Errorf("start raft node: %w", err)
	}
	store.raft = r
	close(initDone)

	return store, nil
}

func newRaftLogger(cfg Config) hclog.Logger {
	output := cfg.LogOutput
	levelStr := cfg.LogLevel
	if output == nil && levelStr == "" {
		output = io.Discard
	} else if output == nil {
		output = os.Stderr
	}
	if levelStr == "" {
		levelStr = "WARN"
	}
	return hclog.New(&hclog.LoggerOptions{
		Name:   "raftmeta." + cfg.NodeID,
		Level:  hclog.LevelFromString(levelStr),
		Output: output,
	})
}

func buildRaftConfig(cfg Config, logger hclog.Logger) *raft.Config {
	rc := raft.DefaultConfig()
	rc.LocalID = raft.ServerID(cfg.NodeID)
	rc.Logger = logger
	if cfg.SnapshotInterval > 0 {
		rc.SnapshotInterval = cfg.SnapshotInterval
	}
	if cfg.SnapshotThreshold > 0 {
		rc.SnapshotThreshold = cfg.SnapshotThreshold
	}
	if cfg.TrailingLogs > 0 {
		rc.TrailingLogs = cfg.TrailingLogs
	}
	if cfg.HeartbeatTimeout > 0 {
		rc.HeartbeatTimeout = cfg.HeartbeatTimeout
	}
	if cfg.ElectionTimeout > 0 {
		rc.ElectionTimeout = cfg.ElectionTimeout
	}
	if cfg.LeaderLeaseTimeout > 0 {
		rc.LeaderLeaseTimeout = cfg.LeaderLeaseTimeout
	}
	return rc
}

func buildBootstrapConfiguration(cfg Config, localAddr raft.ServerAddress) raft.Configuration {
	if len(cfg.Peers) == 0 {
		return raft.Configuration{
			Servers: []raft.Server{
				{
					Suffrage: raft.Voter,
					ID:       raft.ServerID(cfg.NodeID),
					Address:  localAddr,
				},
			},
		}
	}
	servers := make([]raft.Server, 0, len(cfg.Peers))
	for _, peer := range cfg.Peers {
		servers = append(servers, raft.Server{
			Suffrage: raft.Voter,
			ID:       raft.ServerID(peer.ID),
			Address:  raft.ServerAddress(peer.Address),
		})
	}
	return raft.Configuration{Servers: servers}
}

// Close shuts down Raft, closes its network transport, log store, and metadata DB.
func (s *RaftMetadataStore) Close() error {
	s.closeOnce.Do(func() {
		s.closed.Store(true)
		var errs []error
		if s.raft != nil {
			if err := s.raft.Shutdown().Error(); err != nil && !errors.Is(err, raft.ErrRaftShutdown) {
				errs = append(errs, err)
			}
		}
		if err := s.transport.Close(); err != nil {
			errs = append(errs, err)
		}
		if err := s.boltStore.Close(); err != nil {
			errs = append(errs, err)
		}
		if err := s.fsm.close(); err != nil {
			errs = append(errs, err)
		}
		s.closeErr = errors.Join(errs...)
	})
	return s.closeErr
}

// FaultErr returns the fatal FSM storage error if this replica was taken out of
// service, or nil if healthy.
func (s *RaftMetadataStore) FaultErr() error {
	return s.fsm.faultErr()
}

func (s *RaftMetadataStore) checkAvailable() error {
	if err := s.fsm.faultErr(); err != nil {
		return err
	}
	if s.closed.Load() {
		return ErrClosed
	}
	return nil
}

func (s *RaftMetadataStore) wrapRaftErr(err error) error {
	if err == nil {
		return nil
	}
	if faultErr := s.fsm.faultErr(); faultErr != nil {
		return faultErr
	}
	if errors.Is(err, raft.ErrNotLeader) || errors.Is(err, raft.ErrLeadershipLost) {
		id, addr := s.LeaderInfo()
		return &NotLeaderError{LeaderID: id, LeaderAddr: addr}
	}
	if errors.Is(err, raft.ErrRaftShutdown) {
		return ErrClosed
	}
	return err
}

func (s *RaftMetadataStore) apply(op commandOp, payload any) (*applyResponse, error) {
	if err := s.checkAvailable(); err != nil {
		return nil, err
	}
	data, err := encodeCommand(op, payload)
	if err != nil {
		return nil, err
	}
	future := s.raft.Apply(data, s.applyTimeout)
	if err := future.Error(); err != nil {
		return nil, s.wrapRaftErr(err)
	}
	resp, ok := future.Response().(*applyResponse)
	if !ok {
		return nil, fmt.Errorf("unexpected raft apply response type %T", future.Response())
	}
	return resp, nil
}

func (s *RaftMetadataStore) isBarriered(term, commitIdx uint64) bool {
	s.barrierMu.Lock()
	defer s.barrierMu.Unlock()
	return term > 0 && s.barrieredTerm == term && s.barrieredCommit >= commitIdx
}

func (s *RaftMetadataStore) markBarriered(term, commitIdx uint64) {
	if term == 0 {
		return
	}
	s.barrierMu.Lock()
	defer s.barrierMu.Unlock()
	if term > s.barrieredTerm {
		s.barrieredTerm = term
		s.barrieredCommit = commitIdx
		return
	}
	if term == s.barrieredTerm && commitIdx > s.barrieredCommit {
		s.barrieredCommit = commitIdx
	}
}

func (s *RaftMetadataStore) ensureLinearizableRead() error {
	if err := s.checkAvailable(); err != nil {
		return err
	}
	if err := s.raft.VerifyLeader().Error(); err != nil {
		return s.wrapRaftErr(err)
	}
	term := s.raft.CurrentTerm()
	commitIdx := s.raft.CommitIndex()
	if s.raft.AppliedIndex() < commitIdx || !s.isBarriered(term, commitIdx) {
		if err := s.raft.Barrier(s.applyTimeout).Error(); err != nil {
			return s.wrapRaftErr(err)
		}
		if s.raft.CurrentTerm() == term {
			s.markBarriered(term, commitIdx)
		}
	}
	return s.checkAvailable()
}

func (s *RaftMetadataStore) read(fn func(h *metadata.MetadataHandler) error) error {
	if err := s.ensureLinearizableRead(); err != nil {
		return err
	}
	s.fsm.mu.RLock()
	defer s.fsm.mu.RUnlock()
	if err := s.checkAvailable(); err != nil {
		return err
	}
	return fn(s.fsm.handler)
}

// NodeID returns this node's configured Raft server ID.
func (s *RaftMetadataStore) NodeID() string {
	return s.nodeID
}

// LocalAddr returns the bound TCP address advertised by this node's Raft transport.
func (s *RaftMetadataStore) LocalAddr() string {
	return string(s.transport.LocalAddr())
}

// IsLeader reports whether this node currently believes it is the Raft leader.
func (s *RaftMetadataStore) IsLeader() bool {
	return s.raft.State() == raft.Leader
}

// LeaderInfo returns the current Raft leader's ID and address if known.
func (s *RaftMetadataStore) LeaderInfo() (string, string) {
	addr, id := s.raft.LeaderWithID()
	return string(id), string(addr)
}

// State returns the Raft node's current state string ("Leader", "Follower", etc.).
func (s *RaftMetadataStore) State() string {
	return s.raft.State().String()
}

// Stats returns HashiCorp Raft internal diagnostic statistics.
func (s *RaftMetadataStore) Stats() map[string]string {
	return s.raft.Stats()
}

// AppliedIndex returns the highest Raft log index dispatched to the local FSM.
func (s *RaftMetadataStore) AppliedIndex() uint64 {
	return s.raft.AppliedIndex()
}

// FSMAppliedIndex returns the highest Raft log index durably committed by the
// local metadata state machine.
func (s *RaftMetadataStore) FSMAppliedIndex() uint64 {
	return s.fsm.lastApplied.Load()
}

// CommitIndex returns the highest committed Raft log index known to this node.
func (s *RaftMetadataStore) CommitIndex() uint64 {
	return s.raft.CommitIndex()
}

// Barrier blocks until all preceding committed entries have been applied on
// the leader.
func (s *RaftMetadataStore) Barrier(timeout time.Duration) error {
	if timeout <= 0 {
		timeout = s.applyTimeout
	}
	return s.wrapRaftErr(s.raft.Barrier(timeout).Error())
}

// Snapshot triggers an immediate Raft snapshot and log compaction.
func (s *RaftMetadataStore) Snapshot() error {
	return s.wrapRaftErr(s.raft.Snapshot().Error())
}

// AddVoter adds or promotes a voting server in the Raft cluster.
func (s *RaftMetadataStore) AddVoter(id, addr string, timeout time.Duration) error {
	if timeout <= 0 {
		timeout = s.applyTimeout
	}
	return s.wrapRaftErr(s.raft.AddVoter(raft.ServerID(id), raft.ServerAddress(addr), 0, timeout).Error())
}

// RemoveServer removes a server from the Raft cluster configuration.
func (s *RaftMetadataStore) RemoveServer(id string, timeout time.Duration) error {
	if timeout <= 0 {
		timeout = s.applyTimeout
	}
	return s.wrapRaftErr(s.raft.RemoveServer(raft.ServerID(id), 0, timeout).Error())
}

// Peers returns the current committed Raft server configuration.
func (s *RaftMetadataStore) Peers() ([]PeerConfig, error) {
	future := s.raft.GetConfiguration()
	if err := future.Error(); err != nil {
		return nil, s.wrapRaftErr(err)
	}
	cfg := future.Configuration()
	peers := make([]PeerConfig, 0, len(cfg.Servers))
	for _, srv := range cfg.Servers {
		peers = append(peers, PeerConfig{
			ID:      string(srv.ID),
			Address: string(srv.Address),
		})
	}
	return peers, nil
}

// LocalChunkRefCount inspects this node's local metadata state without
// requiring Raft leadership. Intended for background local-sweep GC checks.
func (s *RaftMetadataStore) LocalChunkRefCount(chunkID string) (uint64, error) {
	if err := s.checkAvailable(); err != nil {
		return 0, err
	}
	s.fsm.mu.RLock()
	defer s.fsm.mu.RUnlock()
	if err := s.checkAvailable(); err != nil {
		return 0, err
	}
	return s.fsm.handler.ChunkRefCount(chunkID)
}

// LocalReferencedChunks returns all live referenced chunk IDs from this node's
// local replicated metadata DB without requiring Raft leadership. Intended for
// pull-based background node healing.
func (s *RaftMetadataStore) LocalReferencedChunks() ([]string, error) {
	if err := s.checkAvailable(); err != nil {
		return nil, err
	}
	s.fsm.mu.RLock()
	defer s.fsm.mu.RUnlock()
	if err := s.checkAvailable(); err != nil {
		return nil, err
	}
	return s.fsm.handler.ListReferencedChunks()
}

// --- service.MetadataStore implementation ---

func (s *RaftMetadataStore) CreateBucket(bucketName string, createdAt time.Time) error {
	resp, err := s.apply(opCreateBucket, createBucketPayload{
		BucketName: bucketName,
		CreatedAt:  createdAt.UTC(),
	})
	if err != nil {
		return err
	}
	return resp.err
}

func (s *RaftMetadataStore) DeleteBucket(bucketName string) error {
	resp, err := s.apply(opDeleteBucket, deleteBucketPayload{
		BucketName: bucketName,
	})
	if err != nil {
		return err
	}
	return resp.err
}

func (s *RaftMetadataStore) ListBuckets() ([]string, error) {
	var out []string
	err := s.read(func(h *metadata.MetadataHandler) error {
		var err error
		out, err = h.ListBuckets()
		return err
	})
	return out, err
}

func (s *RaftMetadataStore) GetBucketManifest(bucketName string) (*models.BucketManifest, error) {
	var out *models.BucketManifest
	err := s.read(func(h *metadata.MetadataHandler) error {
		var err error
		out, err = h.GetBucketManifest(bucketName)
		return err
	})
	return out, err
}

func (s *RaftMetadataStore) GetBucketVersioning(bucket string) (string, error) {
	var out string
	err := s.read(func(h *metadata.MetadataHandler) error {
		var err error
		out, err = h.GetBucketVersioning(bucket)
		return err
	})
	return out, err
}

func (s *RaftMetadataStore) SetBucketVersioning(bucket, status string) error {
	resp, err := s.apply(opSetBucketVersioning, setBucketVersioningPayload{
		Bucket: bucket,
		Status: status,
	})
	if err != nil {
		return err
	}
	return resp.err
}

func (s *RaftMetadataStore) GetManifest(bucket, key string) (*models.ObjectManifest, error) {
	var out *models.ObjectManifest
	err := s.read(func(h *metadata.MetadataHandler) error {
		var err error
		out, err = h.GetManifest(bucket, key)
		return err
	})
	return out, err
}

func (s *RaftMetadataStore) GetManifestVersion(bucket, key, versionID string) (*models.ObjectManifest, error) {
	var out *models.ObjectManifest
	err := s.read(func(h *metadata.MetadataHandler) error {
		var err error
		out, err = h.GetManifestVersion(bucket, key, versionID)
		return err
	})
	return out, err
}

func (s *RaftMetadataStore) PutObjectVersionConditional(manifest *models.ObjectManifest, ifNoneMatch, versionID string, now time.Time) (string, error) {
	resp, err := s.apply(opPutObjectVersionConditional, putObjectVersionConditionalPayload{
		Manifest:    manifest,
		IfNoneMatch: ifNoneMatch,
		VersionID:   versionID,
		Now:         now.UTC(),
	})
	if err != nil {
		return "", err
	}
	return resp.versionID, resp.err
}

func (s *RaftMetadataStore) DeleteObject(bucket, key, versionID, deleteMarkerID string, now time.Time) (metadata.DeleteResult, error) {
	resp, err := s.apply(opDeleteObject, deleteObjectPayload{
		Bucket:         bucket,
		Key:            key,
		VersionID:      versionID,
		DeleteMarkerID: deleteMarkerID,
		Now:            now.UTC(),
	})
	if err != nil {
		return metadata.DeleteResult{}, err
	}
	return resp.deleteResult, resp.err
}

func (s *RaftMetadataStore) DeleteObjects(bucket string, specs []metadata.DeleteObjectSpec, now time.Time) ([]metadata.BatchDeleteResult, error) {
	resp, err := s.apply(opDeleteObjects, deleteObjectsPayload{
		Bucket: bucket,
		Specs:  specs,
		Now:    now.UTC(),
	})
	if err != nil {
		return nil, err
	}
	return resp.batchDeleteResults, resp.err
}

func (s *RaftMetadataStore) ListObjects(bucket, prefix string) ([]*models.ObjectManifest, error) {
	var out []*models.ObjectManifest
	err := s.read(func(h *metadata.MetadataHandler) error {
		var err error
		out, err = h.ListObjects(bucket, prefix)
		return err
	})
	return out, err
}

func (s *RaftMetadataStore) ForEachObjectKeyFrom(bucket, startKey string, fn func(key string, decode func() (*models.ObjectManifest, error)) error) error {
	return s.read(func(h *metadata.MetadataHandler) error {
		return h.ForEachObjectKeyFrom(bucket, startKey, fn)
	})
}

func (s *RaftMetadataStore) ListObjectVersions(bucket, prefix, delimiter, keyMarker, versionIDMarker string, maxKeys int) (*metadata.ObjectVersionsPage, error) {
	var out *metadata.ObjectVersionsPage
	err := s.read(func(h *metadata.MetadataHandler) error {
		var err error
		out, err = h.ListObjectVersions(bucket, prefix, delimiter, keyMarker, versionIDMarker, maxKeys)
		return err
	})
	return out, err
}

func (s *RaftMetadataStore) CreateMultipartUpload(bucket, key, uploadID, contentType string, createdAt time.Time) (*models.MultipartUpload, error) {
	resp, err := s.apply(opCreateMultipartUpload, createMultipartUploadPayload{
		Bucket:      bucket,
		Key:         key,
		UploadID:    uploadID,
		ContentType: contentType,
		CreatedAt:   createdAt.UTC(),
	})
	if err != nil {
		return nil, err
	}
	return resp.upload, resp.err
}

func (s *RaftMetadataStore) GetMultipartUpload(uploadID string) (*models.MultipartUpload, error) {
	var out *models.MultipartUpload
	err := s.read(func(h *metadata.MetadataHandler) error {
		var err error
		out, err = h.GetMultipartUpload(uploadID)
		return err
	})
	return out, err
}

func (s *RaftMetadataStore) PutMultipartPart(uploadID string, part models.UploadedPart, now time.Time) error {
	resp, err := s.apply(opPutMultipartPart, putMultipartPartPayload{
		UploadID: uploadID,
		Part:     part,
		Now:      now.UTC(),
	})
	if err != nil {
		return err
	}
	return resp.err
}

func (s *RaftMetadataStore) ListMultipartParts(uploadID string) ([]models.UploadedPart, error) {
	var out []models.UploadedPart
	err := s.read(func(h *metadata.MetadataHandler) error {
		var err error
		out, err = h.ListMultipartParts(uploadID)
		return err
	})
	return out, err
}

func (s *RaftMetadataStore) ListMultipartUploads(bucket, prefix, delimiter, keyMarker, uploadIDMarker string, maxUploads int) (*metadata.MultipartUploadsPage, error) {
	var out *metadata.MultipartUploadsPage
	err := s.read(func(h *metadata.MetadataHandler) error {
		var err error
		out, err = h.ListMultipartUploads(bucket, prefix, delimiter, keyMarker, uploadIDMarker, maxUploads)
		return err
	})
	return out, err
}

func (s *RaftMetadataStore) CompleteMultipartUpload(uploadID string, final *models.ObjectManifest, versionID string, now time.Time) error {
	resp, err := s.apply(opCompleteMultipartUpload, completeMultipartUploadPayload{
		UploadID:  uploadID,
		Final:     final,
		VersionID: versionID,
		Now:       now.UTC(),
	})
	if err != nil {
		return err
	}
	return resp.err
}

func (s *RaftMetadataStore) AbortMultipartUpload(uploadID string, now time.Time) error {
	resp, err := s.apply(opAbortMultipartUpload, abortMultipartUploadPayload{
		UploadID: uploadID,
		Now:      now.UTC(),
	})
	if err != nil {
		return err
	}
	return resp.err
}

func (s *RaftMetadataStore) CleanupMultipartUploads(retention time.Duration, now time.Time) (int, error) {
	resp, err := s.apply(opCleanupMultipartUploads, cleanupMultipartUploadsPayload{
		Retention: retention,
		Now:       now.UTC(),
	})
	if err != nil {
		return 0, err
	}
	return resp.cleaned, resp.err
}

func (s *RaftMetadataStore) ChunkRefCount(chunkID string) (uint64, error) {
	var out uint64
	err := s.read(func(h *metadata.MetadataHandler) error {
		var err error
		out, err = h.ChunkRefCount(chunkID)
		return err
	})
	return out, err
}

func (s *RaftMetadataStore) EnqueueUnreferencedChunks(chunkIDs []string, now time.Time) error {
	resp, err := s.apply(opEnqueueUnreferencedChunks, enqueueUnreferencedChunksPayload{
		ChunkIDs: chunkIDs,
		Now:      now.UTC(),
	})
	if err != nil {
		return err
	}
	return resp.err
}

func (s *RaftMetadataStore) ListGCQueue(limit int) ([]string, error) {
	var out []string
	err := s.read(func(h *metadata.MetadataHandler) error {
		var err error
		out, err = h.ListGCQueue(limit)
		return err
	})
	return out, err
}

func (s *RaftMetadataStore) RemoveGCQueueEntries(chunkIDs []string) error {
	resp, err := s.apply(opRemoveGCQueueEntries, removeGCQueueEntriesPayload{
		ChunkIDs: chunkIDs,
	})
	if err != nil {
		return err
	}
	return resp.err
}

// --- auth.Store implementation ---

func (s *RaftMetadataStore) GetAuthIdentity(accessKeyID string) (*models.AuthIdentity, error) {
	var out *models.AuthIdentity
	err := s.read(func(h *metadata.MetadataHandler) error {
		var err error
		out, err = h.GetAuthIdentity(accessKeyID)
		return err
	})
	return out, err
}

func (s *RaftMetadataStore) PutAuthIdentity(identity *models.AuthIdentity) error {
	resp, err := s.apply(opPutAuthIdentity, authIdentityPayload{
		Identity: identity,
	})
	if err != nil {
		return err
	}
	return resp.err
}

func (s *RaftMetadataStore) DeleteAuthIdentity(accessKeyID string) error {
	resp, err := s.apply(opDeleteAuthIdentity, authAccessKeyPayload{
		AccessKeyID: accessKeyID,
	})
	if err != nil {
		return err
	}
	return resp.err
}

func (s *RaftMetadataStore) ListAuthIdentities(limit int, after string) ([]models.AuthIdentity, string, error) {
	var out []models.AuthIdentity
	var next string
	err := s.read(func(h *metadata.MetadataHandler) error {
		var err error
		out, next, err = h.ListAuthIdentities(limit, after)
		return err
	})
	return out, next, err
}

func (s *RaftMetadataStore) GetAuthPolicy(accessKeyID string) (*models.AuthPolicy, error) {
	var out *models.AuthPolicy
	err := s.read(func(h *metadata.MetadataHandler) error {
		var err error
		out, err = h.GetAuthPolicy(accessKeyID)
		return err
	})
	return out, err
}

func (s *RaftMetadataStore) PutAuthPolicy(policy *models.AuthPolicy) error {
	resp, err := s.apply(opPutAuthPolicy, authPolicyPayload{
		Policy: policy,
	})
	if err != nil {
		return err
	}
	return resp.err
}

func (s *RaftMetadataStore) DeleteAuthPolicy(accessKeyID string) error {
	resp, err := s.apply(opDeleteAuthPolicy, authAccessKeyPayload{
		AccessKeyID: accessKeyID,
	})
	if err != nil {
		return err
	}
	return resp.err
}

func (s *RaftMetadataStore) CreateAuthUser(identity *models.AuthIdentity, policy *models.AuthPolicy) error {
	resp, err := s.apply(opCreateAuthUser, authUserPayload{
		Identity: identity,
		Policy:   policy,
	})
	if err != nil {
		return err
	}
	return resp.err
}

func (s *RaftMetadataStore) UpsertAuthUser(identity *models.AuthIdentity, policy *models.AuthPolicy) error {
	resp, err := s.apply(opUpsertAuthUser, authUserPayload{
		Identity: identity,
		Policy:   policy,
	})
	if err != nil {
		return err
	}
	return resp.err
}

func (s *RaftMetadataStore) UpdateAuthUserPolicy(accessKeyID string, policy *models.AuthPolicy, updatedAt int64) (*models.AuthIdentity, error) {
	resp, err := s.apply(opUpdateAuthUserPolicy, updateAuthUserPolicyPayload{
		AccessKeyID: accessKeyID,
		Policy:      policy,
		UpdatedAt:   updatedAt,
	})
	if err != nil {
		return nil, err
	}
	return resp.identity, resp.err
}

func (s *RaftMetadataStore) DeleteAuthUser(accessKeyID string) error {
	resp, err := s.apply(opDeleteAuthUser, authAccessKeyPayload{
		AccessKeyID: accessKeyID,
	})
	if err != nil {
		return err
	}
	return resp.err
}
