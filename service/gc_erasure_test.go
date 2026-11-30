package service

import (
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"fs/metadata"
	"fs/storage"
)

type gcPeerNode struct {
	t      *testing.T
	root   string
	addr   string
	secret string
	srv    *http.Server
	ln     net.Listener
}

func startGCPeerNode(t *testing.T, secret string) *gcPeerNode {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	node := &gcPeerNode{
		t:      t,
		root:   t.TempDir(),
		addr:   ln.Addr().String(),
		secret: secret,
	}
	node.serve(ln)
	t.Cleanup(node.Stop)
	return node
}

func (n *gcPeerNode) serve(ln net.Listener) {
	lt, err := storage.NewLocalShardTarget(n.root)
	if err != nil {
		n.t.Fatalf("NewLocalShardTarget: %v", err)
	}
	h, err := storage.NewPeerShardHandler(lt, storage.PeerServerOptions{ClusterSecret: n.secret})
	if err != nil {
		n.t.Fatalf("NewPeerShardHandler: %v", err)
	}
	n.ln = ln
	n.srv = &http.Server{Handler: h}
	go func(srv *http.Server, l net.Listener) {
		_ = srv.Serve(l)
	}(n.srv, ln)
}

func (n *gcPeerNode) Stop() {
	if n.srv != nil {
		_ = n.srv.Close()
		n.srv = nil
	}
	if n.ln != nil {
		_ = n.ln.Close()
		n.ln = nil
	}
}

func (n *gcPeerNode) Restart() {
	n.t.Helper()
	n.Stop()
	ln, err := net.Listen("tcp", n.addr)
	if err != nil {
		n.t.Fatalf("re-listen %s: %v", n.addr, err)
	}
	n.serve(ln)
}

func TestGarbageCollectRetainsQueueEntryDuringPeerOutage(t *testing.T) {
	const secret = "gc-erasure-outage-secret"
	nodes := make([]*gcPeerNode, 6)
	targets := make([]storage.ShardTarget, 6)
	for i := range nodes {
		nodes[i] = startGCPeerNode(t, secret)
		pt, err := storage.NewHTTPPeerTarget("http://"+nodes[i].addr, storage.PeerClientOptions{
			ClusterSecret: secret,
			Timeout:       2 * time.Second,
		})
		if err != nil {
			t.Fatalf("NewHTTPPeerTarget: %v", err)
		}
		targets[i] = pt
	}

	es, err := storage.NewErasureStore(storage.ErasureConfig{
		Targets:        targets,
		DataShards:     4,
		ParityShards:   2,
		ChunkSize:      1024,
		RequestTimeout: 500 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewErasureStore: %v", err)
	}

	md, err := metadata.NewMetadataHandler(filepath.Join(t.TempDir(), "metadata.db"))
	if err != nil {
		t.Fatalf("NewMetadataHandler: %v", err)
	}
	svc := NewObjectService(md, es, time.Hour, 0)
	svc.gcGrace = 0
	t.Cleanup(func() { _ = svc.Close() })

	if err := svc.CreateBucket("bkt"); err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}
	manifest, err := svc.PutObject("bkt", "victim.bin", "text/plain", strings.NewReader("erasure-gc-outage-payload"))
	if err != nil {
		t.Fatalf("PutObject: %v", err)
	}
	chunkID := manifest.Chunks[0]
	if err := svc.DeleteObject("bkt", "victim.bin"); err != nil {
		t.Fatalf("DeleteObject: %v", err)
	}

	// Take 3 (> M) peers offline so StatChunk returns false, and run GC.
	for i := 0; i < 3; i++ {
		nodes[i].Stop()
	}
	if err := svc.GarbageCollect(); err != nil {
		t.Fatalf("GarbageCollect during outage: %v", err)
	}

	// Pending deletion MUST stay queued while peers are unreachable.
	queued, err := md.ListGCQueue(0)
	if err != nil {
		t.Fatalf("ListGCQueue after outage GC: %v", err)
	}
	if len(queued) != 1 || queued[0] != chunkID {
		t.Fatalf("ListGCQueue after outage GC = %v, want [%s]", queued, chunkID)
	}

	// Bring the offline peers back and verify GC now deletes all shards and clears queue.
	for i := 0; i < 3; i++ {
		nodes[i].Restart()
	}
	if err := svc.GarbageCollect(); err != nil {
		t.Fatalf("GarbageCollect after peer recovery: %v", err)
	}
	queuedAfter, err := md.ListGCQueue(0)
	if err != nil {
		t.Fatalf("ListGCQueue after recovery GC: %v", err)
	}
	if len(queuedAfter) != 0 {
		t.Fatalf("ListGCQueue after recovery GC = %v, want empty", queuedAfter)
	}
	listed, err := es.ListChunks()
	if err != nil {
		t.Fatalf("ListChunks after recovery GC: %v", err)
	}
	if len(listed) != 0 {
		t.Fatalf("remaining erasure chunks after recovery GC = %v, want none", listed)
	}
}
