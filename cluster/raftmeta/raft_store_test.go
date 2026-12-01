package raftmeta

import (
	"bytes"
	"errors"
	"fmt"
	"fs/metadata"
	"fs/models"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hashicorp/raft"
)

func reserveLoopbackAddrs(t *testing.T, count int) ([]string, func()) {
	t.Helper()
	listeners := make([]net.Listener, 0, count)
	addrs := make([]string, 0, count)
	release := func() {
		for _, ln := range listeners {
			if ln != nil {
				_ = ln.Close()
			}
		}
		listeners = nil
	}
	for range count {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			release()
			t.Fatalf("net.Listen: %v", err)
		}
		listeners = append(listeners, ln)
		addrs = append(addrs, ln.Addr().String())
	}
	t.Cleanup(release)
	return addrs, release
}

func freeLoopbackAddr(t *testing.T) string {
	t.Helper()
	addrs, release := reserveLoopbackAddrs(t, 1)
	release()
	return addrs[0]
}

func startTestCluster(t *testing.T, count int, snapshotThreshold, trailingLogs uint64) ([]*RaftMetadataStore, []string) {
	t.Helper()
	addrs, releaseAddrs := reserveLoopbackAddrs(t, count)
	ids := make([]string, count)
	peers := make([]PeerConfig, count)
	dirs := make([]string, count)

	for i := range count {
		ids[i] = fmt.Sprintf("node-%d", i+1)
		peers[i] = PeerConfig{ID: ids[i], Address: addrs[i]}
		dirs[i] = filepath.Join(t.TempDir(), ids[i])
	}
	releaseAddrs()

	stores := make([]*RaftMetadataStore, count)
	for i := range count {
		cfg := Config{
			NodeID:             ids[i],
			BindAddr:           addrs[i],
			DataDir:            dirs[i],
			Bootstrap:          true,
			Peers:              peers,
			ApplyTimeout:       5 * time.Second,
			HeartbeatTimeout:   50 * time.Millisecond,
			ElectionTimeout:    50 * time.Millisecond,
			LeaderLeaseTimeout: 40 * time.Millisecond,
			SnapshotThreshold:  snapshotThreshold,
			TrailingLogs:       trailingLogs,
			LogOutput:          io.Discard,
		}
		if snapshotThreshold > 0 {
			cfg.SnapshotInterval = 50 * time.Millisecond
		}
		s, err := NewRaftMetadataStore(cfg)
		if err != nil {
			for j := range i {
				_ = stores[j].Close()
			}
			t.Fatalf("NewRaftMetadataStore(%s): %v", ids[i], err)
		}
		stores[i] = s
	}
	t.Cleanup(func() {
		for _, s := range stores {
			if s != nil {
				_ = s.Close()
			}
		}
	})
	return stores, dirs
}

func waitForLeader(t *testing.T, nodes []*RaftMetadataStore, timeout time.Duration) (*RaftMetadataStore, []*RaftMetadataStore) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		var leader *RaftMetadataStore
		var followers []*RaftMetadataStore
		for _, n := range nodes {
			if n == nil || n.closed.Load() {
				continue
			}
			if n.IsLeader() {
				leader = n
			} else {
				followers = append(followers, n)
			}
		}
		if leader != nil {
			return leader, followers
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("timed out waiting for Raft leader election")
	return nil, nil
}

func waitUntil(t *testing.T, timeout time.Duration, desc string, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func TestRaftThreeNodeFullMetadataAndAuthLifecycle(t *testing.T) {
	nodes, _ := startTestCluster(t, 3, 0, 0)
	leader, followers := waitForLeader(t, nodes, 5*time.Second)
	follower := followers[0]

	// Wait until the follower has observed the leader's heartbeat so
	// LeaderInfo() is populated before asserting the redirect address.
	waitUntil(t, 5*time.Second, "follower to learn leader address", func() bool {
		id, addr := follower.LeaderInfo()
		return id == leader.NodeID() && addr == leader.LocalAddr()
	})

	base := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)

	// Follower must reject writes and linearizable reads with NotLeaderError.
	err := follower.CreateBucket("from-follower", base)
	if !errors.Is(err, ErrNotLeader) {
		t.Fatalf("follower CreateBucket err = %v, want ErrNotLeader", err)
	}
	var nlErr *NotLeaderError
	if !errors.As(err, &nlErr) || nlErr.LeaderAddr != leader.LocalAddr() {
		t.Fatalf("follower NotLeaderError = %#v, want leader addr %q", nlErr, leader.LocalAddr())
	}
	if _, err := follower.ListBuckets(); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("follower ListBuckets err = %v, want ErrNotLeader", err)
	}

	// Buckets + versioning.
	if err := leader.CreateBucket("bkt", base); err != nil {
		t.Fatalf("CreateBucket(bkt): %v", err)
	}
	if err := leader.CreateBucket("empty-bkt", base.Add(time.Second)); err != nil {
		t.Fatalf("CreateBucket(empty-bkt): %v", err)
	}
	if buckets, err := leader.ListBuckets(); err != nil || len(buckets) != 2 {
		t.Fatalf("ListBuckets = (%v, %v), want 2 buckets", buckets, err)
	}
	bm, err := leader.GetBucketManifest("bkt")
	if err != nil || bm.Name != "bkt" {
		t.Fatalf("GetBucketManifest = (%+v, %v)", bm, err)
	}
	if err := leader.SetBucketVersioning("bkt", "Enabled"); err != nil {
		t.Fatalf("SetBucketVersioning: %v", err)
	}
	if st, err := leader.GetBucketVersioning("bkt"); err != nil || st != "Enabled" {
		t.Fatalf("GetBucketVersioning = (%q, %v), want Enabled", st, err)
	}

	// Object conditional write, versioning, listing, batch delete, non-empty bucket guard.
	v1, err := leader.PutObjectVersionConditional(&models.ObjectManifest{
		Bucket:    "bkt",
		Key:       "dir/doc.txt",
		Size:      10,
		ETag:      "etag-1",
		Chunks:    []string{"chunk-a", "chunk-b"},
		CreatedAt: base.Unix(),
	}, "*", "v1", base.Add(2*time.Second))
	if err != nil || v1 != "v1" {
		t.Fatalf("PutObjectVersionConditional(v1) = (%q, %v)", v1, err)
	}
	if _, err := leader.PutObjectVersionConditional(&models.ObjectManifest{
		Bucket:    "bkt",
		Key:       "dir/doc.txt",
		Size:      10,
		ETag:      "etag-2",
		Chunks:    []string{"chunk-c"},
		CreatedAt: base.Unix(),
	}, "*", "v2-fail", base.Add(3*time.Second)); !errors.Is(err, metadata.ErrPreconditionFailed) {
		t.Fatalf("If-None-Match * on existing key err = %v, want ErrPreconditionFailed", err)
	}
	if _, err := leader.PutObjectVersionConditional(&models.ObjectManifest{
		Bucket:    "bkt",
		Key:       "dir/doc.txt",
		Size:      12,
		ETag:      "etag-2",
		Chunks:    []string{"chunk-b", "chunk-c"},
		CreatedAt: base.Add(3 * time.Second).Unix(),
	}, "", "v2", base.Add(3*time.Second)); err != nil {
		t.Fatalf("PutObjectVersionConditional(v2): %v", err)
	}
	if err := leader.DeleteBucket("bkt"); !errors.Is(err, metadata.ErrBucketNotEmpty) {
		t.Fatalf("DeleteBucket(non-empty) = %v, want ErrBucketNotEmpty", err)
	}
	if err := leader.DeleteBucket("empty-bkt"); err != nil {
		t.Fatalf("DeleteBucket(empty-bkt): %v", err)
	}

	if m, err := leader.GetManifest("bkt", "dir/doc.txt"); err != nil || m.VersionID != "v2" {
		t.Fatalf("GetManifest = (%+v, %v), want v2", m, err)
	}
	if m, err := leader.GetManifestVersion("bkt", "dir/doc.txt", "v1"); err != nil || m.ETag != "etag-1" {
		t.Fatalf("GetManifestVersion(v1) = (%+v, %v)", m, err)
	}
	if objs, err := leader.ListObjects("bkt", "dir/"); err != nil || len(objs) != 1 || objs[0].VersionID != "v2" {
		t.Fatalf("ListObjects = (%v, %v)", objs, err)
	}
	var iterated []string
	if err := leader.ForEachObjectKeyFrom("bkt", "", func(key string, _ func() (*models.ObjectManifest, error)) error {
		iterated = append(iterated, key)
		return nil
	}); err != nil || len(iterated) != 1 || iterated[0] != "dir/doc.txt" {
		t.Fatalf("ForEachObjectKeyFrom = (%v, %v)", iterated, err)
	}
	if page, err := leader.ListObjectVersions("bkt", "", "", "", "", 10); err != nil || len(page.Versions) != 2 {
		t.Fatalf("ListObjectVersions = (%+v, %v), want 2 versions", page, err)
	}

	delRes, err := leader.DeleteObject("bkt", "dir/doc.txt", "", "dm-1", base.Add(4*time.Second))
	if err != nil || !delRes.DeleteMarker || delRes.VersionID != "dm-1" {
		t.Fatalf("DeleteObject(delete marker) = (%+v, %v)", delRes, err)
	}
	if _, err := leader.DeleteObjects("bkt", []metadata.DeleteObjectSpec{
		{Key: "dir/doc.txt", VersionID: "v1"},
	}, base.Add(5*time.Second)); err != nil {
		t.Fatalf("DeleteObjects: %v", err)
	}

	// Multipart create / list / complete / abort / cleanup.
	recent := base.Add(90 * time.Minute)
	up, err := leader.CreateMultipartUpload("bkt", "mp/file.bin", "up-1", "application/octet-stream", recent)
	if err != nil || up.UploadID != "up-1" {
		t.Fatalf("CreateMultipartUpload = (%+v, %v)", up, err)
	}
	if got, err := leader.GetMultipartUpload("up-1"); err != nil || got.Key != "mp/file.bin" {
		t.Fatalf("GetMultipartUpload = (%+v, %v)", got, err)
	}
	if err := leader.PutMultipartPart("up-1", models.UploadedPart{
		PartNumber: 1, ETag: "part-1", Size: 6, Chunks: []string{"mp-c1"}, CreatedAt: recent.Unix(),
	}, recent.Add(time.Second)); err != nil {
		t.Fatalf("PutMultipartPart: %v", err)
	}
	if parts, err := leader.ListMultipartParts("up-1"); err != nil || len(parts) != 1 {
		t.Fatalf("ListMultipartParts = (%v, %v)", parts, err)
	}
	if ups, err := leader.ListMultipartUploads("bkt", "", "", "", "", 10); err != nil || len(ups.Uploads) != 1 {
		t.Fatalf("ListMultipartUploads = (%+v, %v)", ups, err)
	}
	if err := leader.CompleteMultipartUpload("up-1", &models.ObjectManifest{
		Size: 6, ContentType: "application/octet-stream", ETag: "mp-final", Chunks: []string{"mp-c1"}, CreatedAt: recent.Unix(),
	}, "mp-v1", recent.Add(2*time.Second)); err != nil {
		t.Fatalf("CompleteMultipartUpload: %v", err)
	}

	if _, err := leader.CreateMultipartUpload("bkt", "mp/aborted", "up-abort", "text/plain", recent.Add(3*time.Second)); err != nil {
		t.Fatalf("CreateMultipartUpload(up-abort): %v", err)
	}
	if err := leader.AbortMultipartUpload("up-abort", recent.Add(4*time.Second)); err != nil {
		t.Fatalf("AbortMultipartUpload: %v", err)
	}
	if _, err := leader.CreateMultipartUpload("bkt", "mp/expired", "up-exp", "text/plain", base); err != nil {
		t.Fatalf("CreateMultipartUpload(up-exp): %v", err)
	}
	if cleaned, err := leader.CleanupMultipartUploads(time.Hour, base.Add(2*time.Hour)); err != nil || cleaned != 1 {
		t.Fatalf("CleanupMultipartUploads = (%d, %v), want 1", cleaned, err)
	}

	// GC queue + LocalChunkRefCount replication to follower.
	if err := leader.EnqueueUnreferencedChunks([]string{"orphan-1", "orphan-2"}, base.Add(2*time.Hour)); err != nil {
		t.Fatalf("EnqueueUnreferencedChunks: %v", err)
	}
	if q, err := leader.ListGCQueue(10); err != nil || len(q) != 3 {
		t.Fatalf("ListGCQueue = (%v, %v), want 3 entries (chunk-a, orphan-1, orphan-2)", q, err)
	}
	if err := leader.RemoveGCQueueEntries([]string{"orphan-1"}); err != nil {
		t.Fatalf("RemoveGCQueueEntries: %v", err)
	}
	if q, err := leader.ListGCQueue(10); err != nil || len(q) != 2 {
		t.Fatalf("ListGCQueue after remove = (%v, %v), want 2 entries", q, err)
	}
	if refs, err := leader.ChunkRefCount("chunk-b"); err != nil || refs != 1 {
		t.Fatalf("leader.ChunkRefCount(chunk-b) = (%d, %v), want 1", refs, err)
	}
	commitIdx := leader.CommitIndex()
	waitUntil(t, 3*time.Second, "follower replicate logs", func() bool {
		return follower.AppliedIndex() >= commitIdx
	})
	if refs, err := follower.LocalChunkRefCount("chunk-b"); err != nil || refs != 1 {
		t.Fatalf("follower.LocalChunkRefCount(chunk-b) = (%d, %v), want 1", refs, err)
	}

	// Auth store methods.
	policy := &models.AuthPolicy{
		Principal:  "alice",
		Statements: []models.AuthPolicyStatement{{Effect: "allow", Actions: []string{"s3:*"}, Bucket: "bkt"}},
	}
	alice := &models.AuthIdentity{
		AccessKeyID: "AKIAALICE1", SecretEnc: "enc", Status: "active", CreatedAt: 100, UpdatedAt: 100,
	}
	if err := leader.CreateAuthUser(alice, policy); err != nil {
		t.Fatalf("CreateAuthUser: %v", err)
	}
	if err := leader.CreateAuthUser(alice, policy); !errors.Is(err, metadata.ErrAuthIdentityAlreadyExists) {
		t.Fatalf("duplicate CreateAuthUser = %v, want ErrAuthIdentityAlreadyExists", err)
	}
	if gotID, err := leader.GetAuthIdentity("AKIAALICE1"); err != nil || gotID.Status != "active" {
		t.Fatalf("GetAuthIdentity = (%+v, %v)", gotID, err)
	}
	if gotPol, err := leader.GetAuthPolicy("AKIAALICE1"); err != nil || len(gotPol.Statements) != 1 {
		t.Fatalf("GetAuthPolicy = (%+v, %v)", gotPol, err)
	}
	updatedID, err := leader.UpdateAuthUserPolicy("AKIAALICE1", &models.AuthPolicy{
		Principal:  "alice",
		Statements: []models.AuthPolicyStatement{{Effect: "deny", Actions: []string{"s3:DeleteBucket"}, Bucket: "bkt"}},
	}, 200)
	if err != nil || updatedID.UpdatedAt != 200 {
		t.Fatalf("UpdateAuthUserPolicy = (%+v, %v)", updatedID, err)
	}
	if err := leader.UpsertAuthUser(&models.AuthIdentity{
		AccessKeyID: "AKIABOB222", SecretEnc: "enc2", Status: "active", CreatedAt: 101, UpdatedAt: 101,
	}, &models.AuthPolicy{Principal: "bob"}); err != nil {
		t.Fatalf("UpsertAuthUser: %v", err)
	}
	if list, _, err := leader.ListAuthIdentities(10, ""); err != nil || len(list) != 2 {
		t.Fatalf("ListAuthIdentities = (%d, %v), want 2", len(list), err)
	}
	if err := leader.PutAuthIdentity(&models.AuthIdentity{
		AccessKeyID: "AKIABOB222", SecretEnc: "enc2b", Status: "disabled", CreatedAt: 101, UpdatedAt: 300,
	}); err != nil {
		t.Fatalf("PutAuthIdentity: %v", err)
	}
	if err := leader.PutAuthPolicy(&models.AuthPolicy{Principal: "AKIABOB222"}); err != nil {
		t.Fatalf("PutAuthPolicy: %v", err)
	}
	if err := leader.DeleteAuthPolicy("AKIABOB222"); err != nil {
		t.Fatalf("DeleteAuthPolicy: %v", err)
	}
	if err := leader.DeleteAuthIdentity("AKIABOB222"); err != nil {
		t.Fatalf("DeleteAuthIdentity: %v", err)
	}
	if err := leader.DeleteAuthUser("AKIAALICE1"); err != nil {
		t.Fatalf("DeleteAuthUser: %v", err)
	}
}

func TestRaftLeaderFailoverAndLinearizableRead(t *testing.T) {
	nodes, dirs := startTestCluster(t, 3, 0, 0)
	leader, followers := waitForLeader(t, nodes, 5*time.Second)

	leaderIdx := -1
	for i, n := range nodes {
		if n == leader {
			leaderIdx = i
			break
		}
	}
	leaderAddr := leader.LocalAddr()
	leaderID := leader.NodeID()
	leaderDir := dirs[leaderIdx]

	now := time.Date(2026, 11, 30, 12, 30, 0, 0, time.UTC)
	if err := leader.CreateBucket("failover", now); err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}
	if _, err := leader.PutObjectVersionConditional(&models.ObjectManifest{
		Bucket:    "failover",
		Key:       "before.bin",
		Size:      100,
		ETag:      "etag-before",
		Chunks:    []string{"chunk-f1", "chunk-f2"},
		CreatedAt: now.Unix(),
	}, "", "", now); err != nil {
		t.Fatalf("PutObjectVersionConditional: %v", err)
	}
	if err := leader.CreateAuthUser(&models.AuthIdentity{
		AccessKeyID: "AKIAFAIL1", SecretEnc: "secret", Status: "active", CreatedAt: 10, UpdatedAt: 10,
	}, &models.AuthPolicy{Principal: "AKIAFAIL1"}); err != nil {
		t.Fatalf("CreateAuthUser: %v", err)
	}

	// Shut down the current leader cleanly.
	if err := leader.Close(); err != nil {
		t.Fatalf("leader.Close: %v", err)
	}
	nodes[leaderIdx] = nil

	newLeader, _ := waitForLeader(t, followers, 5*time.Second)
	if newLeader.NodeID() == leaderID {
		t.Fatal("new leader has same ID as stopped leader")
	}

	// Linearizable read and subsequent write must succeed on new leader.
	m, err := newLeader.GetManifest("failover", "before.bin")
	if err != nil || m.ETag != "etag-before" {
		t.Fatalf("GetManifest on new leader = (%+v, %v)", m, err)
	}
	if id, err := newLeader.GetAuthIdentity("AKIAFAIL1"); err != nil || id.SecretEnc != "secret" {
		t.Fatalf("GetAuthIdentity on new leader = (%+v, %v)", id, err)
	}
	if _, err := newLeader.PutObjectVersionConditional(&models.ObjectManifest{
		Bucket:    "failover",
		Key:       "after.bin",
		Size:      200,
		ETag:      "etag-after",
		Chunks:    []string{"chunk-f2", "chunk-f3"},
		CreatedAt: now.Add(time.Second).Unix(),
	}, "", "", now.Add(time.Second)); err != nil {
		t.Fatalf("PutObjectVersionConditional(after) on new leader: %v", err)
	}

	// Restart the stopped node on its existing DataDir without Bootstrap and verify
	// idempotent startup replay + catch-up (chunk-f2 refcount stays 2, not doubled!).
	restarted, err := NewRaftMetadataStore(Config{
		NodeID:             leaderID,
		BindAddr:           leaderAddr,
		DataDir:            leaderDir,
		Bootstrap:          false,
		ApplyTimeout:       5 * time.Second,
		HeartbeatTimeout:   50 * time.Millisecond,
		ElectionTimeout:    50 * time.Millisecond,
		LeaderLeaseTimeout: 40 * time.Millisecond,
		LogOutput:          io.Discard,
	})
	if err != nil {
		t.Fatalf("restarting old leader: %v", err)
	}
	nodes[leaderIdx] = restarted

	commitIdx := newLeader.CommitIndex()
	waitUntil(t, 5*time.Second, "restarted node catch-up", func() bool {
		return restarted.AppliedIndex() >= commitIdx
	})
	if refs, err := restarted.LocalChunkRefCount("chunk-f2"); err != nil || refs != 2 {
		t.Fatalf("restarted.LocalChunkRefCount(chunk-f2) = (%d, %v), want 2", refs, err)
	}
	if refs, err := restarted.LocalChunkRefCount("chunk-f3"); err != nil || refs != 1 {
		t.Fatalf("restarted.LocalChunkRefCount(chunk-f3) = (%d, %v), want 1", refs, err)
	}
}

func TestRaftSnapshotCompactionAndNewNodeCatchUp(t *testing.T) {
	nodes, _ := startTestCluster(t, 3, 15, 5)
	leader, followers := waitForLeader(t, nodes, 5*time.Second)

	now := time.Date(2026, 11, 30, 13, 0, 0, 0, time.UTC)
	if err := leader.CreateBucket("snap-bkt", now); err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}
	for i := range 35 {
		key := fmt.Sprintf("k-%02d", i)
		chunk := fmt.Sprintf("chunk-%02d", i)
		if _, err := leader.PutObjectVersionConditional(&models.ObjectManifest{
			Bucket:    "snap-bkt",
			Key:       key,
			Size:      int64(i + 1),
			ETag:      fmt.Sprintf("etag-%02d", i),
			Chunks:    []string{chunk},
			CreatedAt: now.Add(time.Duration(i) * time.Second).Unix(),
		}, "", "", now.Add(time.Duration(i)*time.Second)); err != nil {
			t.Fatalf("PutObjectVersionConditional(%s): %v", key, err)
		}
	}
	if err := leader.CreateAuthUser(&models.AuthIdentity{
		AccessKeyID: "AKIASNAP1", SecretEnc: "enc", Status: "active", CreatedAt: 50, UpdatedAt: 50,
	}, &models.AuthPolicy{Principal: "AKIASNAP1"}); err != nil {
		t.Fatalf("CreateAuthUser: %v", err)
	}

	// Force explicit snapshot/compaction so a fresh joiner catches up via snapshot.
	if err := leader.Snapshot(); err != nil {
		t.Fatalf("leader.Snapshot: %v", err)
	}

	node4Addr := freeLoopbackAddr(t)
	node4Dir := filepath.Join(t.TempDir(), "node-4")
	node4, err := NewRaftMetadataStore(Config{
		NodeID:             "node-4",
		BindAddr:           node4Addr,
		DataDir:            node4Dir,
		Bootstrap:          false,
		ApplyTimeout:       5 * time.Second,
		HeartbeatTimeout:   50 * time.Millisecond,
		ElectionTimeout:    50 * time.Millisecond,
		LeaderLeaseTimeout: 40 * time.Millisecond,
		SnapshotInterval:   50 * time.Millisecond,
		SnapshotThreshold:  15,
		TrailingLogs:       5,
		LogOutput:          io.Discard,
	})
	if err != nil {
		t.Fatalf("NewRaftMetadataStore(node-4): %v", err)
	}
	t.Cleanup(func() { _ = node4.Close() })

	if err := leader.AddVoter("node-4", node4Addr, 5*time.Second); err != nil {
		t.Fatalf("AddVoter(node-4): %v", err)
	}

	commitIdx := leader.CommitIndex()
	waitUntil(t, 5*time.Second, "node-4 install snapshot and catch up", func() bool {
		return node4.AppliedIndex() >= commitIdx
	})

	// Shrink cluster from 4 down to {leader, node-4}, then remove original nodes
	// so node-4 becomes sole leader and serves linearizable reads directly.
	if err := leader.RemoveServer(followers[0].NodeID(), 5*time.Second); err != nil {
		t.Fatalf("RemoveServer(follower0): %v", err)
	}
	if err := leader.RemoveServer(followers[1].NodeID(), 5*time.Second); err != nil {
		t.Fatalf("RemoveServer(follower1): %v", err)
	}
	if err := leader.raft.LeadershipTransferToServer(raft.ServerID("node-4"), raft.ServerAddress(node4.LocalAddr())).Error(); err != nil {
		t.Fatalf("LeadershipTransferToServer(node-4): %v", err)
	}
	waitUntil(t, 5*time.Second, "node-4 leadership", func() bool {
		return node4.IsLeader()
	})
	if err := node4.RemoveServer(leader.NodeID(), 5*time.Second); err != nil {
		t.Fatalf("RemoveServer(old leader): %v", err)
	}

	objs, err := node4.ListObjects("snap-bkt", "")
	if err != nil || len(objs) != 35 {
		t.Fatalf("node4.ListObjects = (%d, %v), want 35", len(objs), err)
	}
	if refs, err := node4.ChunkRefCount("chunk-34"); err != nil || refs != 1 {
		t.Fatalf("node4.ChunkRefCount(chunk-34) = (%d, %v), want 1", refs, err)
	}
	if id, err := node4.GetAuthIdentity("AKIASNAP1"); err != nil || id.Status != "active" {
		t.Fatalf("node4.GetAuthIdentity = (%+v, %v)", id, err)
	}
}

func TestRaftConcurrentWrites(t *testing.T) {
	nodes, _ := startTestCluster(t, 3, 0, 0)
	leader, _ := waitForLeader(t, nodes, 5*time.Second)

	now := time.Date(2026, 11, 30, 14, 0, 0, 0, time.UTC)
	if err := leader.CreateBucket("conc", now); err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}

	const workers = 16
	var wg sync.WaitGroup
	var errCount atomic.Int32
	for i := range workers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			key := fmt.Sprintf("obj-%02d", idx)
			if _, err := leader.PutObjectVersionConditional(&models.ObjectManifest{
				Bucket:    "conc",
				Key:       key,
				Size:      int64(idx + 10),
				ETag:      fmt.Sprintf("etag-%02d", idx),
				Chunks:    []string{fmt.Sprintf("c-%02d", idx)},
				CreatedAt: now.Unix(),
			}, "", "", now); err != nil {
				errCount.Add(1)
				return
			}
			if _, err := leader.GetManifest("conc", key); err != nil {
				errCount.Add(1)
			}
		}(i)
	}
	wg.Wait()

	if errCount.Load() != 0 {
		t.Fatalf("concurrent write/read failures: %d", errCount.Load())
	}
	if objs, err := leader.ListObjects("conc", ""); err != nil || len(objs) != workers {
		t.Fatalf("ListObjects = (%d, %v), want %d", len(objs), err, workers)
	}
}

func TestRaftFSMStorageFailureTakesFollowerOutOfService(t *testing.T) {
	nodes, _ := startTestCluster(t, 3, 0, 0)
	leader, followers := waitForLeader(t, nodes, 5*time.Second)
	victim := followers[0]

	now := time.Date(2026, 11, 30, 15, 0, 0, 0, time.UTC)
	if err := leader.CreateBucket("ok-bkt", now); err != nil {
		t.Fatalf("CreateBucket(ok-bkt): %v", err)
	}
	// Deterministic rejection must advance lastApplied and keep all nodes healthy.
	if err := leader.CreateBucket("ok-bkt", now); !errors.Is(err, metadata.ErrBucketAlreadyExists) {
		t.Fatalf("duplicate CreateBucket = %v, want ErrBucketAlreadyExists", err)
	}
	commitIdx := leader.CommitIndex()
	waitUntil(t, 5*time.Second, "victim replicate initial entries", func() bool {
		return victim.AppliedIndex() >= commitIdx && victim.fsm.lastApplied.Load() >= commitIdx
	})
	if victim.FaultErr() != nil {
		t.Fatalf("victim faulted after deterministic rejection: %v", victim.FaultErr())
	}

	lastBeforeFault := victim.fsm.lastApplied.Load()

	// Simulate a local metadata.db storage failure on the follower.
	victim.fsm.mu.Lock()
	_ = victim.fsm.handler.Close()
	victim.fsm.mu.Unlock()

	// Leader commits a new entry with the remaining healthy follower.
	if err := leader.CreateBucket("after-fault", now.Add(time.Second)); err != nil {
		t.Fatalf("CreateBucket(after-fault): %v", err)
	}
	nextCommitIdx := leader.CommitIndex()

	// Victim must fault, shut down out of service, and NOT advance lastApplied.
	waitUntil(t, 5*time.Second, "victim FSM fault", func() bool {
		return victim.FaultErr() != nil && victim.closed.Load()
	})
	if !errors.Is(victim.FaultErr(), ErrFSMFaulted) {
		t.Fatalf("victim.FaultErr() = %v, want ErrFSMFaulted", victim.FaultErr())
	}

	lastAfterFault := victim.fsm.lastApplied.Load()
	if lastAfterFault != lastBeforeFault || lastAfterFault >= nextCommitIdx {
		t.Fatalf("victim lastApplied advanced on storage failure: before=%d after=%d commit=%d",
			lastBeforeFault, lastAfterFault, nextCommitIdx)
	}

	if _, err := victim.LocalChunkRefCount("any"); !errors.Is(err, ErrFSMFaulted) {
		t.Fatalf("victim LocalChunkRefCount err = %v, want ErrFSMFaulted", err)
	}
	if _, err := victim.ListBuckets(); !errors.Is(err, ErrFSMFaulted) {
		t.Fatalf("victim ListBuckets err = %v, want ErrFSMFaulted", err)
	}
	if err := victim.CreateBucket("nope", now); !errors.Is(err, ErrFSMFaulted) {
		t.Fatalf("victim CreateBucket err = %v, want ErrFSMFaulted", err)
	}
}

type blockingSnapshotSink struct {
	id        string
	buf       bytes.Buffer
	started   chan struct{}
	release   chan struct{}
	startOnce sync.Once
	canceled  atomic.Bool
}

func (s *blockingSnapshotSink) ID() string { return s.id }

func (s *blockingSnapshotSink) Write(p []byte) (int, error) {
	n, err := s.buf.Write(p)
	s.startOnce.Do(func() {
		close(s.started)
		<-s.release
	})
	return n, err
}

func (s *blockingSnapshotSink) Close() error { return nil }

func (s *blockingSnapshotSink) Cancel() error {
	s.canceled.Store(true)
	return nil
}

func TestRaftSlowSnapshotSinkDoesNotStallGrowthWriteOrReads(t *testing.T) {
	nodes, _ := startTestCluster(t, 1, 0, 0)
	leader, _ := waitForLeader(t, nodes, 5*time.Second)

	now := time.Date(2026, 11, 30, 16, 0, 0, 0, time.UTC)
	if err := leader.CreateBucket("grow", now); err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}
	if _, err := leader.PutObjectVersionConditional(&models.ObjectManifest{
		Bucket:    "grow",
		Key:       "before-snap",
		Size:      10,
		ETag:      "etag-before",
		Chunks:    []string{"chunk-before"},
		CreatedAt: now.Unix(),
	}, "", "", now); err != nil {
		t.Fatalf("PutObjectVersionConditional(before-snap): %v", err)
	}

	snap, err := leader.fsm.Snapshot()
	if err != nil {
		t.Fatalf("fsm.Snapshot: %v", err)
	}
	defer snap.Release()

	sink := &blockingSnapshotSink{
		id:      "slow-sink-1",
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	persistErrCh := make(chan error, 1)
	go func() {
		persistErrCh <- snap.Persist(sink)
	}()

	select {
	case <-sink.started:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for slow snapshot sink to begin receiving bytes")
	}

	// While Persist(sink) is blocked mid-stream, perform growth-triggering writes
	// (>320 KiB of metadata so bbolt must remap/grow its file) and reads.
	doneCh := make(chan error, 1)
	go func() {
		bigETag := strings.Repeat("x", 8192)
		for i := range 40 {
			key := fmt.Sprintf("grow-%03d", i)
			if _, err := leader.PutObjectVersionConditional(&models.ObjectManifest{
				Bucket:    "grow",
				Key:       key,
				Size:      int64(i + 1),
				ETag:      bigETag,
				Chunks:    []string{fmt.Sprintf("chunk-grow-%03d", i)},
				CreatedAt: now.Add(time.Duration(i+1) * time.Second).Unix(),
			}, "", "", now.Add(time.Duration(i+1)*time.Second)); err != nil {
				doneCh <- fmt.Errorf("growth write %s: %w", key, err)
				return
			}
		}
		objs, err := leader.ListObjects("grow", "")
		if err != nil {
			doneCh <- fmt.Errorf("ListObjects during slow snapshot: %w", err)
			return
		}
		if len(objs) != 41 {
			doneCh <- fmt.Errorf("ListObjects len = %d, want 41", len(objs))
			return
		}
		doneCh <- nil
	}()

	select {
	case err := <-doneCh:
		if err != nil {
			close(sink.release)
			t.Fatalf("growth writes/reads failed while snapshot sink was blocked: %v", err)
		}
	case <-time.After(15 * time.Second):
		close(sink.release)
		t.Fatal("growth-triggering writes or reads stalled while slow snapshot sink was blocked")
	}

	close(sink.release)
	if err := <-persistErrCh; err != nil {
		t.Fatalf("snap.Persist: %v", err)
	}

	// Verify the persisted snapshot captured the exact pre-growth point-in-time state.
	restored, err := metadata.NewMetadataHandler(filepath.Join(t.TempDir(), "restored.db"))
	if err != nil {
		t.Fatalf("NewMetadataHandler(restored): %v", err)
	}
	defer func() { _ = restored.Close() }()
	if err := restored.ReplaceFromSnapshot(bytes.NewReader(sink.buf.Bytes())); err != nil {
		t.Fatalf("ReplaceFromSnapshot: %v", err)
	}
	objs, err := restored.ListObjects("grow", "")
	if err != nil || len(objs) != 1 || objs[0].Key != "before-snap" {
		t.Fatalf("restored objects = (%v, %v), want only before-snap", objs, err)
	}
}

func TestRaftLeadershipTransferLinearizableReadBarrier(t *testing.T) {
	nodes, _ := startTestCluster(t, 3, 0, 0)
	leader, followers := waitForLeader(t, nodes, 5*time.Second)
	target := followers[0]

	now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	for i := range 20 {
		bkt := fmt.Sprintf("xfer-bkt-%02d", i)
		if err := leader.CreateBucket(bkt, now.Add(time.Duration(i)*time.Second)); err != nil {
			t.Fatalf("CreateBucket(%s): %v", bkt, err)
		}
	}

	if err := leader.raft.LeadershipTransferToServer(raft.ServerID(target.NodeID()), raft.ServerAddress(target.LocalAddr())).Error(); err != nil {
		t.Fatalf("LeadershipTransferToServer: %v", err)
	}
	waitUntil(t, 5*time.Second, "target becomes leader", func() bool {
		return target.IsLeader()
	})

	// Immediate read on the new leader must observe the final acknowledged write.
	bm, err := target.GetBucketManifest("xfer-bkt-19")
	if err != nil || bm.Name != "xfer-bkt-19" {
		t.Fatalf("GetBucketManifest(xfer-bkt-19) on new leader = (%+v, %v)", bm, err)
	}

	// A -> B -> A: former leader A wins a newer term after B commits a write;
	// A's read barrier must be re-run for the new term before serving reads.
	termA1 := leader.raft.CurrentTerm()
	if err := target.CreateBucket("from-leader-b", now.Add(time.Minute)); err != nil {
		t.Fatalf("CreateBucket(from-leader-b) on B: %v", err)
	}
	if err := target.raft.LeadershipTransferToServer(raft.ServerID(leader.NodeID()), raft.ServerAddress(leader.LocalAddr())).Error(); err != nil {
		t.Fatalf("LeadershipTransferToServer(B->A): %v", err)
	}
	waitUntil(t, 5*time.Second, "original leader A regains leadership", func() bool {
		return leader.IsLeader() && leader.raft.CurrentTerm() > termA1
	})
	if leader.isBarriered(leader.raft.CurrentTerm(), leader.CommitIndex()) {
		t.Fatal("former leader A must not reuse barrier from earlier term")
	}
	bmB, err := leader.GetBucketManifest("from-leader-b")
	if err != nil || bmB.Name != "from-leader-b" {
		t.Fatalf("GetBucketManifest(from-leader-b) after A->B->A = (%+v, %v)", bmB, err)
	}
}

func TestRaftRejectsInconsistentMetadataWithoutRaftLog(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "node-1")
	addr := freeLoopbackAddr(t)
	s, err := NewRaftMetadataStore(Config{
		NodeID:             "node-1",
		BindAddr:           addr,
		DataDir:            dir,
		Bootstrap:          true,
		ApplyTimeout:       5 * time.Second,
		HeartbeatTimeout:   50 * time.Millisecond,
		ElectionTimeout:    50 * time.Millisecond,
		LeaderLeaseTimeout: 40 * time.Millisecond,
		LogOutput:          io.Discard,
	})
	if err != nil {
		t.Fatalf("NewRaftMetadataStore: %v", err)
	}
	waitUntil(t, 5*time.Second, "single-node leader", func() bool { return s.IsLeader() })
	if err := s.CreateBucket("persisted", time.Now().UTC()); err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Remove raft.db while leaving metadata.db intact (applied_index > 0).
	if err := os.Remove(filepath.Join(dir, "raft.db")); err != nil {
		t.Fatalf("remove raft.db: %v", err)
	}

	_, err = NewRaftMetadataStore(Config{
		NodeID:       "node-1",
		BindAddr:     freeLoopbackAddr(t),
		DataDir:      dir,
		Bootstrap:    true,
		ApplyTimeout: 5 * time.Second,
		LogOutput:    io.Discard,
	})
	if !errors.Is(err, ErrInconsistentRaftState) {
		t.Fatalf("NewRaftMetadataStore with missing raft.db err = %v, want ErrInconsistentRaftState", err)
	}
}

func TestRaftRejectsOlderRaftDBWithNewerMetadata(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "node-1")
	addr := freeLoopbackAddr(t)
	s, err := NewRaftMetadataStore(Config{
		NodeID:             "node-1",
		BindAddr:           addr,
		DataDir:            dir,
		Bootstrap:          true,
		ApplyTimeout:       5 * time.Second,
		HeartbeatTimeout:   50 * time.Millisecond,
		ElectionTimeout:    50 * time.Millisecond,
		LeaderLeaseTimeout: 40 * time.Millisecond,
		LogOutput:          io.Discard,
	})
	if err != nil {
		t.Fatalf("NewRaftMetadataStore: %v", err)
	}
	waitUntil(t, 5*time.Second, "single-node leader", func() bool { return s.IsLeader() })
	if err := s.CreateBucket("bkt-1", time.Now().UTC()); err != nil {
		t.Fatalf("CreateBucket(bkt-1): %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close(1): %v", err)
	}

	// Copy the older (non-empty) raft.db before committing more writes.
	olderRaftBytes, err := os.ReadFile(filepath.Join(dir, "raft.db"))
	if err != nil {
		t.Fatalf("read older raft.db: %v", err)
	}

	// Reopen, commit additional writes so metadata.db advances past older raft.db.
	s2, err := NewRaftMetadataStore(Config{
		NodeID:             "node-1",
		BindAddr:           addr,
		DataDir:            dir,
		Bootstrap:          false,
		ApplyTimeout:       5 * time.Second,
		HeartbeatTimeout:   50 * time.Millisecond,
		ElectionTimeout:    50 * time.Millisecond,
		LeaderLeaseTimeout: 40 * time.Millisecond,
		LogOutput:          io.Discard,
	})
	if err != nil {
		t.Fatalf("NewRaftMetadataStore(reopen): %v", err)
	}
	waitUntil(t, 5*time.Second, "reopened leader", func() bool { return s2.IsLeader() })
	if err := s2.CreateBucket("bkt-2", time.Now().UTC()); err != nil {
		t.Fatalf("CreateBucket(bkt-2): %v", err)
	}
	if err := s2.Close(); err != nil {
		t.Fatalf("Close(2): %v", err)
	}

	// Restore only the older non-empty raft.db alongside newer metadata.db.
	if err := os.WriteFile(filepath.Join(dir, "raft.db"), olderRaftBytes, 0o600); err != nil {
		t.Fatalf("restore older raft.db: %v", err)
	}

	_, err = NewRaftMetadataStore(Config{
		NodeID:       "node-1",
		BindAddr:     freeLoopbackAddr(t),
		DataDir:      dir,
		Bootstrap:    false,
		ApplyTimeout: 5 * time.Second,
		LogOutput:    io.Discard,
	})
	if !errors.Is(err, ErrInconsistentRaftState) {
		t.Fatalf("NewRaftMetadataStore with older raft.db err = %v, want ErrInconsistentRaftState", err)
	}
}
