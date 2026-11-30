package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type peerTestNode struct {
	t      *testing.T
	root   string
	addr   string
	secret string
	local  *LocalShardTarget
	srv    *http.Server
	ln     net.Listener
}

func startPeerTestNode(t *testing.T, secret string) *peerTestNode {
	t.Helper()
	root := t.TempDir()
	lt, err := NewLocalShardTarget(root)
	if err != nil {
		t.Fatalf("NewLocalShardTarget: %v", err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	node := &peerTestNode{
		t:      t,
		root:   root,
		addr:   ln.Addr().String(),
		secret: secret,
		local:  lt,
	}
	node.serveOn(ln)
	t.Cleanup(func() {
		node.Stop()
	})
	return node
}

func (n *peerTestNode) baseURL() string {
	return "http://" + n.addr
}

func (n *peerTestNode) serveOn(ln net.Listener) {
	n.ln = ln
	h, err := NewPeerShardHandler(n.local, PeerServerOptions{ClusterSecret: n.secret})
	if err != nil {
		n.t.Fatalf("NewPeerShardHandler: %v", err)
	}
	n.srv = &http.Server{
		Handler: h,
	}
	go func(srv *http.Server, l net.Listener) {
		_ = srv.Serve(l)
	}(n.srv, ln)
}

func (n *peerTestNode) Stop() {
	if n.srv != nil {
		_ = n.srv.Close()
		n.srv = nil
	}
	if n.ln != nil {
		_ = n.ln.Close()
		n.ln = nil
	}
}

func (n *peerTestNode) Restart(wipe bool) {
	n.t.Helper()
	n.Stop()
	if wipe {
		newRoot := n.t.TempDir()
		lt, err := NewLocalShardTarget(newRoot)
		if err != nil {
			n.t.Fatalf("NewLocalShardTarget wipe: %v", err)
		}
		n.root = newRoot
		n.local = lt
	}
	ln, err := net.Listen("tcp", n.addr)
	if err != nil {
		n.t.Fatalf("re-listen on %s: %v", n.addr, err)
	}
	n.serveOn(ln)
}

func buildPeerTargets(t *testing.T, nodes []*peerTestNode, secret string) []ShardTarget {
	t.Helper()
	targets := make([]ShardTarget, len(nodes))
	for i, n := range nodes {
		pt, err := NewHTTPPeerTarget(n.baseURL(), PeerClientOptions{
			ClusterSecret: secret,
			Timeout:       3 * time.Second,
		})
		if err != nil {
			t.Fatalf("NewHTTPPeerTarget(%s): %v", n.baseURL(), err)
		}
		targets[i] = pt
	}
	return targets
}

func TestPeerShardMixedAndAllRemoteRoundTrips(t *testing.T) {
	const secret = "cluster-shared-secret"

	// 1. Mixed: 1 LocalShardTarget (slot 0) + 5 HTTPPeerTargets (slots 1..5).
	nodes := make([]*peerTestNode, 5)
	for i := range nodes {
		nodes[i] = startPeerTestNode(t, secret)
	}
	local0, err := NewLocalShardTarget(t.TempDir())
	if err != nil {
		t.Fatalf("NewLocalShardTarget: %v", err)
	}
	mixedTargets := append([]ShardTarget{local0}, buildPeerTargets(t, nodes, secret)...)
	esMixed, err := NewErasureStore(ErasureConfig{
		Targets:      mixedTargets,
		DataShards:   4,
		ParityShards: 2,
		ChunkSize:    1024,
		AutoHeal:     true,
	})
	if err != nil {
		t.Fatalf("NewErasureStore mixed: %v", err)
	}

	sizes := []int{0, 1, 1023, 1024, 1025, 4099}
	for _, sz := range sizes {
		payload := bytes.Repeat([]byte{byte(sz%251 + 1), 0x5a, 0x00, 0xee}, sz/4+1)[:sz]
		ids, chunkSizes, total, etag, err := esMixed.IngestStreamWithSizes(bytes.NewReader(payload), nil)
		if err != nil {
			t.Fatalf("mixed size=%d ingest: %v", sz, err)
		}
		if total != int64(sz) || len(chunkSizes) != len(ids) {
			t.Fatalf("mixed size=%d bad metadata total=%d", sz, total)
		}
		if sz > 0 && etag == "" {
			t.Fatalf("mixed size=%d empty etag", sz)
		}
		pr, pw := io.Pipe()
		var asmErr error
		go func() {
			asmErr = esMixed.AssembleStream(ids, pw)
			_ = pw.Close()
		}()
		got, err := io.ReadAll(pr)
		if err != nil || asmErr != nil || !bytes.Equal(got, payload) {
			t.Fatalf("mixed size=%d roundtrip mismatch: err=%v asmErr=%v len=%d", sz, err, asmErr, len(got))
		}
	}

	// 2. All-remote: 6 HTTPPeerTargets.
	remoteNodes := make([]*peerTestNode, 6)
	for i := range remoteNodes {
		remoteNodes[i] = startPeerTestNode(t, secret)
	}
	esRemote, err := NewErasureStore(ErasureConfig{
		Targets:      buildPeerTargets(t, remoteNodes, secret),
		DataShards:   4,
		ParityShards: 2,
		ChunkSize:    1024,
		AutoHeal:     true,
	})
	if err != nil {
		t.Fatalf("NewErasureStore all-remote: %v", err)
	}
	payload := bytes.Repeat([]byte("remote-erasure-payload-"), 120)
	ids, _, _, _, err := esRemote.IngestStreamWithSizes(bytes.NewReader(payload), nil)
	if err != nil {
		t.Fatalf("all-remote ingest: %v", err)
	}
	pr, pw := io.Pipe()
	var asmErr error
	go func() {
		asmErr = esRemote.AssembleStream(ids, pw)
		_ = pw.Close()
	}()
	got, err := io.ReadAll(pr)
	if err != nil || asmErr != nil || !bytes.Equal(got, payload) {
		t.Fatalf("all-remote roundtrip mismatch: err=%v asmErr=%v", err, asmErr)
	}
}

func TestPeerShardKillTwoNodesDegradedAndHealAfterRestart(t *testing.T) {
	const secret = "peer-quorum-secret"
	nodes := make([]*peerTestNode, 6)
	for i := range nodes {
		nodes[i] = startPeerTestNode(t, secret)
	}
	targets := buildPeerTargets(t, nodes, secret)
	es, err := NewErasureStore(ErasureConfig{
		Targets:      targets,
		DataShards:   4,
		ParityShards: 2,
		ChunkSize:    1024,
		AutoHeal:     true,
		StrictWrite:  false,
	})
	if err != nil {
		t.Fatalf("NewErasureStore: %v", err)
	}

	payload := bytes.Repeat([]byte("kill-two-peers-test-"), 90)
	ids, _, _, _, err := es.IngestStreamWithSizes(bytes.NewReader(payload), nil)
	if err != nil {
		t.Fatalf("ingest: %v", err)
	}
	cid := ids[0]

	// Kill 2 peers (slots 1 and 4) -> StatChunk stays true, GetBlob & AssembleStream succeed.
	nodes[1].Stop()
	nodes[4].Stop()
	if _, ok := es.StatChunk(cid); !ok {
		t.Fatal("StatChunk = false with only M=2 peers stopped, want true")
	}
	got, err := es.GetBlob(cid)
	if err != nil || !bytes.Equal(got, payload[:len(got)]) {
		t.Fatalf("degraded GetBlob failed: err=%v", err)
	}

	// Non-strict degraded write still succeeds while M=2 peers are down; StrictWrite fails.
	if _, _, _, _, err := es.IngestStreamWithSizes(strings.NewReader("degraded-peer-write"), nil); err != nil {
		t.Fatalf("non-strict degraded write failed: %v", err)
	}
	esStrict, err := NewErasureStore(ErasureConfig{
		Targets:      targets,
		DataShards:   4,
		ParityShards: 2,
		ChunkSize:    1024,
		StrictWrite:  true,
	})
	if err == nil {
		t.Fatalf("expected StrictWrite startup to fail with 2 dead peers, got %+v", esStrict)
	}

	// Kill a 3rd peer (slot 2 -> only 3/4 remaining = M+1 dead) -> GetBlob must fail cleanly.
	nodes[2].Stop()
	if _, ok := es.StatChunk(cid); ok {
		t.Fatal("StatChunk = true with 3 dead peers (M+1), want false")
	}
	if _, err := es.GetBlob(cid); !errors.Is(err, ErrChunkMissing) {
		t.Fatalf("GetBlob with M+1 dead peers err = %v, want ErrChunkMissing", err)
	}

	// Restart node 2 non-wiped (came back after crash) + nodes 1 & 4 with blank
	// replacement disks (4 valid shards survive: 0,2,3,5) -> ScrubAndHeal restores 6/6!
	nodes[1].Restart(true)
	nodes[2].Restart(false)
	nodes[4].Restart(true)
	for _, slot := range []int{1, 2, 4} {
		if err := targets[slot].PrepareSlot(context.Background(), slot, 4, 2); err != nil {
			t.Fatalf("PrepareSlot replacement %d: %v", slot, err)
		}
	}
	report, err := es.ScrubAndHeal(true, []string{cid})
	if err != nil {
		t.Fatalf("ScrubAndHeal after restart+replace: %v", err)
	}
	if report.HealedChunks != 1 || report.HealthyChunks != 1 || report.DegradedChunks != 0 {
		t.Fatalf("unexpected scrub report after recovery: %+v", report)
	}
}

func TestPeerShardTwoWipedPeersHealOverHTTP(t *testing.T) {
	const secret = "heal-secret"
	nodes := make([]*peerTestNode, 6)
	for i := range nodes {
		nodes[i] = startPeerTestNode(t, secret)
	}
	targets := buildPeerTargets(t, nodes, secret)
	es, err := NewErasureStore(ErasureConfig{
		Targets:      targets,
		DataShards:   4,
		ParityShards: 2,
		ChunkSize:    1024,
		AutoHeal:     true,
	})
	if err != nil {
		t.Fatalf("NewErasureStore: %v", err)
	}

	payload := bytes.Repeat([]byte("peer-heal-over-http-"), 80)
	ids, _, _, _, err := es.IngestStreamWithSizes(bytes.NewReader(payload), nil)
	if err != nil {
		t.Fatalf("ingest: %v", err)
	}
	cid := ids[0]

	// Wipe 2 peers (slots 1 and 4) and restart them empty -> AutoHeal & ScrubAndHeal restore 6/6.
	nodes[1].Restart(true)
	nodes[4].Restart(true)

	// Heal cid via GetBlob(AutoHeal=true), then wipe slot 3 AFTER verifying or
	// healing remaining chunks so we never lose > M shards on chunk 2 at once.
	got, err := es.GetBlob(cid)
	if err != nil || !bytes.Equal(got, payload[:len(got)]) {
		t.Fatalf("GetBlob with 2 wiped peers failed: err=%v", err)
	}
	health, err := es.InspectChunk(cid)
	if err != nil || health.Status != "healthy" {
		t.Fatalf("expected healthy after AutoHeal over HTTP, got %+v err=%v", health, err)
	}
	// Restore slot 1 & 4 on any remaining chunks before taking slot 3 offline.
	if report, err := es.ScrubAndHeal(true, nil); err != nil || report.DegradedChunks != 0 {
		t.Fatalf("ScrubAndHeal before slot 3 wipe: report=%+v err=%v", report, err)
	}

	// Wipe slot 3 cleanly (simulating a disk replacement) and let ScrubAndHeal repair all chunks.
	nodes[3].Restart(true)
	if err := targets[3].PrepareSlot(context.Background(), 3, 4, 2); err != nil {
		t.Fatalf("PrepareSlot 3: %v", err)
	}
	report, err := es.ScrubAndHeal(true, nil)
	if err != nil {
		t.Fatalf("ScrubAndHeal: %v", err)
	}
	if report.HealedChunks != len(ids) || report.HealthyChunks != len(ids) || report.DegradedChunks != 0 {
		t.Fatalf("unexpected scrub report: %+v", report)
	}
}

func TestPeerShardCorruptRemoteRepairAndAuthSecurity(t *testing.T) {
	const secret = "top-secret-hmac"
	nodes := make([]*peerTestNode, 6)
	for i := range nodes {
		nodes[i] = startPeerTestNode(t, secret)
	}
	targets := buildPeerTargets(t, nodes, secret)
	es, err := NewErasureStore(ErasureConfig{
		Targets:      targets,
		DataShards:   4,
		ParityShards: 2,
		ChunkSize:    1024,
		AutoHeal:     true,
	})
	if err != nil {
		t.Fatalf("NewErasureStore: %v", err)
	}

	payload := bytes.Repeat([]byte("corrupt-peer-repair-"), 40)
	ids, _, _, _, err := es.IngestStreamWithSizes(bytes.NewReader(payload), nil)
	if err != nil {
		t.Fatalf("ingest: %v", err)
	}
	cid := ids[0]

	// 1. Corrupt slot 2 on disk directly -> GetBlob heals peer 2 via HTTP PUT!
	p2 := erasureShardPath(nodes[2].root, cid, 2)
	raw2, err := os.ReadFile(p2)
	if err != nil {
		t.Fatalf("ReadFile p2: %v", err)
	}
	raw2[len(raw2)-1] ^= 0xff
	if err := os.WriteFile(p2, raw2, 0o644); err != nil {
		t.Fatalf("WriteFile p2: %v", err)
	}

	got, err := es.GetBlob(cid)
	if err != nil || !bytes.Equal(got, payload[:len(got)]) {
		t.Fatalf("GetBlob with corrupted peer 2 failed: err=%v", err)
	}
	health, err := es.InspectChunk(cid)
	if err != nil || health.Status != "healthy" {
		t.Fatalf("peer 2 was not healed over HTTP: %+v err=%v", health, err)
	}

	// 2. Unauthenticated healthz succeeds.
	hResp, err := http.Get(nodes[0].baseURL() + "/_peer/v1/healthz")
	if err != nil || hResp.StatusCode != http.StatusOK {
		t.Fatalf("healthz failed: err=%v resp=%+v", err, hResp)
	}
	_ = hResp.Body.Close()

	// 3. Wrong secret -> 401 Unauthorized.
	badClient, err := NewHTTPPeerTarget(nodes[0].baseURL(), PeerClientOptions{ClusterSecret: "wrong-secret"})
	if err != nil {
		t.Fatalf("NewHTTPPeerTarget bad secret: %v", err)
	}
	if _, err := badClient.GetShard(context.Background(), cid, 0); err == nil || !strings.Contains(err.Error(), "401") {
		t.Fatalf("expected 401 for wrong secret, got %v", err)
	}

	// 4. Stale timestamp (> 5m) -> 401 Unauthorized.
	staleClient, err := NewHTTPPeerTarget(nodes[0].baseURL(), PeerClientOptions{
		ClusterSecret: secret,
		now:           func() time.Time { return time.Now().Add(-10 * time.Minute) },
	})
	if err != nil {
		t.Fatalf("NewHTTPPeerTarget stale: %v", err)
	}
	if _, err := staleClient.GetShard(context.Background(), cid, 0); err == nil || !strings.Contains(err.Error(), "401") {
		t.Fatalf("expected 401 for stale timestamp, got %v", err)
	}

	// 5. Tampered frame uploaded with valid HMAC -> 400 Bad Request, original shard untouched.
	tampered := encodeShardFrame(4, 2, 0, uint64(len(payload[:len(got)])), bytes.Repeat([]byte("a"), 16))
	tampered[len(tampered)-1] ^= 0xff // invalid SHA-256 inside frame
	if err := targets[0].PutShard(context.Background(), cid, 0, tampered); err == nil || !strings.Contains(err.Error(), "400") {
		t.Fatalf("expected 400 rejecting corrupt shard frame, got %v", err)
	}
	wrongSlot := encodeShardFrame(4, 2, 1, 4, []byte("abcd"))
	if err := targets[0].PutShard(context.Background(), cid, 0, wrongSlot); err == nil || !strings.Contains(err.Error(), "400") {
		t.Fatalf("expected 400 rejecting frame/slot mismatch, got %v", err)
	}

	// 6. Swapped peer URLs fail startup immediately with ErrSlotMismatch.
	swapped := []*peerTestNode{nodes[1], nodes[0], nodes[2], nodes[3], nodes[4], nodes[5]}
	_, swapErr := NewErasureStore(ErasureConfig{
		Targets:      buildPeerTargets(t, swapped, secret),
		DataShards:   4,
		ParityShards: 2,
		ChunkSize:    1024,
	})
	if !errors.Is(swapErr, ErrSlotMismatch) {
		t.Fatalf("swapped peer startup err = %v, want ErrSlotMismatch", swapErr)
	}
}

func TestPeerShardDeleteListAndTempCleanup(t *testing.T) {
	const secret = "cleanup-secret"
	nodes := make([]*peerTestNode, 6)
	for i := range nodes {
		nodes[i] = startPeerTestNode(t, secret)
	}
	es, err := NewErasureStore(ErasureConfig{
		Targets:      buildPeerTargets(t, nodes, secret),
		DataShards:   4,
		ParityShards: 2,
		ChunkSize:    512,
	})
	if err != nil {
		t.Fatalf("NewErasureStore: %v", err)
	}

	payload := bytes.Repeat([]byte("list-delete-cleanup-"), 20)
	ids, _, _, _, err := es.IngestStreamWithSizes(bytes.NewReader(payload), nil)
	if err != nil {
		t.Fatalf("ingest: %v", err)
	}
	cid := ids[0]

	listed, err := es.ListChunks()
	if err != nil || len(listed) != len(ids) || listed[0] != cid {
		t.Fatalf("ListChunks = %v err=%v, want %v", listed, err, ids)
	}

	// Create stale temp file on peer 2 and verify remote cleanup removes it without touching live shard.
	shardDir := filepath.Dir(erasureShardPath(nodes[2].root, cid, 2))
	staleTmp := filepath.Join(shardDir, erasureShardFileName(cid, 2)+".tmp-11111")
	if err := os.WriteFile(staleTmp, []byte("orphan"), 0o644); err != nil {
		t.Fatalf("write staleTmp: %v", err)
	}
	oldTime := time.Now().Add(-2 * time.Hour)
	if err := os.Chtimes(staleTmp, oldTime, oldTime); err != nil {
		t.Fatalf("Chtimes: %v", err)
	}

	removed, err := es.RemoveStaleTempFiles(time.Now().Add(-30 * time.Minute))
	if err != nil || removed != 1 {
		t.Fatalf("RemoveStaleTempFiles removed=%d err=%v, want 1/nil", removed, err)
	}
	if _, err := os.Stat(staleTmp); !os.IsNotExist(err) {
		t.Fatalf("staleTmp still exists on peer 2")
	}

	if err := es.DeleteBlob(cid); err != nil {
		t.Fatalf("DeleteBlob: %v", err)
	}
	for i, node := range nodes {
		if _, err := os.Stat(erasureShardPath(node.root, cid, i)); !os.IsNotExist(err) {
			t.Fatalf("shard %d still exists on node %d after remote DeleteBlob", i, i)
		}
	}
	_ = fmt.Sprint("")
}

func TestPeerShardSlowPeerDoesNotExhaustWriteOrReadQuorum(t *testing.T) {
	const secret = "slow-peer-secret"
	nodes := make([]*peerTestNode, 6)
	for i := range nodes {
		nodes[i] = startPeerTestNode(t, secret)
	}

	// Build a separate stalled server wrapping peer 0's handler for HEAD/PUT/GET
	// so POST /_peer/v1/slot succeeds at startup while StatShard/PutShard/GetShard
	// exceed the 200ms per-phase timeout.
	slowLocal, err := NewLocalShardTarget(t.TempDir())
	if err != nil {
		t.Fatalf("NewLocalShardTarget: %v", err)
	}
	innerSlow, err := NewPeerShardHandler(slowLocal, PeerServerOptions{ClusterSecret: secret})
	if err != nil {
		t.Fatalf("NewPeerShardHandler(slow): %v", err)
	}
	nodes[0].Stop()
	slowSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/_peer/v1/slot" && r.URL.Path != "/_peer/v1/healthz" {
			select {
			case <-time.After(1 * time.Second):
			case <-r.Context().Done():
				return
			}
		}
		innerSlow.ServeHTTP(w, r)
	}))
	t.Cleanup(slowSrv.Close)

	targets := make([]ShardTarget, 6)
	pt0, err := NewHTTPPeerTarget(slowSrv.URL, PeerClientOptions{
		ClusterSecret: secret,
		Timeout:       3 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewHTTPPeerTarget(slow): %v", err)
	}
	targets[0] = pt0
	copy(targets[1:], buildPeerTargets(t, nodes[1:], secret))

	es, err := NewErasureStore(ErasureConfig{
		Targets:        targets,
		DataShards:     4,
		ParityShards:   2,
		ChunkSize:      1024,
		AutoHeal:       false,
		RequestTimeout: 200 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewErasureStore: %v", err)
	}

	payload := bytes.Repeat([]byte("slow-peer-phase-isolation-"), 40)
	ids, _, _, _, err := es.IngestStreamWithSizes(bytes.NewReader(payload), nil)
	if err != nil {
		t.Fatalf("IngestStreamWithSizes with stalled peer 0: %v", err)
	}
	got, err := es.GetBlob(ids[0])
	if err != nil {
		t.Fatalf("GetBlob with stalled peer 0: %v", err)
	}
	if !bytes.Equal(got, payload[:1024]) {
		t.Fatal("GetBlob payload mismatch with stalled peer 0")
	}
}

func TestPeerShardSlowPeerMultiChunkLatency(t *testing.T) {
	const (
		secret     = "slow-peer-multichunk-secret"
		chunkSize  = 1024
		chunkCount = 8
	)
	nodes := make([]*peerTestNode, 6)
	for i := range nodes {
		nodes[i] = startPeerTestNode(t, secret)
	}

	slowLocal, err := NewLocalShardTarget(t.TempDir())
	if err != nil {
		t.Fatalf("NewLocalShardTarget: %v", err)
	}
	innerSlow, err := NewPeerShardHandler(slowLocal, PeerServerOptions{ClusterSecret: secret})
	if err != nil {
		t.Fatalf("NewPeerShardHandler(slow): %v", err)
	}
	nodes[0].Stop()
	slowSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/_peer/v1/slot" && r.URL.Path != "/_peer/v1/healthz" {
			select {
			case <-time.After(2 * time.Second):
			case <-r.Context().Done():
				return
			}
		}
		innerSlow.ServeHTTP(w, r)
	}))
	t.Cleanup(slowSrv.Close)

	targets := make([]ShardTarget, 6)
	pt0, err := NewHTTPPeerTarget(slowSrv.URL, PeerClientOptions{
		ClusterSecret: secret,
		Timeout:       3 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewHTTPPeerTarget(slow): %v", err)
	}
	targets[0] = pt0
	copy(targets[1:], buildPeerTargets(t, nodes[1:], secret))

	es, err := NewErasureStore(ErasureConfig{
		Targets:        targets,
		DataShards:     4,
		ParityShards:   2,
		ChunkSize:      chunkSize,
		AutoHeal:       true,
		RequestTimeout: 300 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewErasureStore: %v", err)
	}

	// Each chunk has distinct bytes so every write hits all targets.
	payload := make([]byte, chunkCount*chunkSize)
	for i := range payload {
		payload[i] = byte((i*37 + i/chunkSize*13) & 0xff)
	}

	writeStart := time.Now()
	ids, _, _, _, err := es.IngestStreamWithSizes(bytes.NewReader(payload), nil)
	writeElapsed := time.Since(writeStart)
	if err != nil {
		t.Fatalf("IngestStreamWithSizes (8 chunks): %v", err)
	}
	if len(ids) != chunkCount {
		t.Fatalf("chunk count = %d, want %d", len(ids), chunkCount)
	}
	// Without preflight elimination + tail timeout, 8 chunks * 300ms would take >= 2.4s.
	if writeElapsed >= 1200*time.Millisecond {
		t.Fatalf("8-chunk write took %v with 300ms RequestTimeout (expected well under 1.2s)", writeElapsed)
	}

	pr, pw := io.Pipe()
	errCh := make(chan error, 1)
	readStart := time.Now()
	go func() {
		err := es.AssembleStream(ids, pw)
		if err != nil {
			_ = pw.CloseWithError(err)
		} else {
			_ = pw.Close()
		}
		errCh <- err
	}()
	got, readErr := io.ReadAll(pr)
	assembleErr := <-errCh
	readElapsed := time.Since(readStart)
	if readErr != nil || assembleErr != nil {
		t.Fatalf("AssembleStream (8 chunks) readErr=%v assembleErr=%v", readErr, assembleErr)
	}
	if !bytes.Equal(got, payload) {
		t.Fatal("8-chunk payload mismatch with stalled peer 0")
	}
	if readElapsed >= 1200*time.Millisecond {
		t.Fatalf("8-chunk read took %v with 300ms RequestTimeout (expected well under 1.2s)", readElapsed)
	}
	t.Logf("8-chunk slow-peer latency: write=%v read=%v (AutoHeal=true, RequestTimeout=300ms)", writeElapsed, readElapsed)
}

func TestPeerShardSlowHealthyPeersPreserveRedundancy(t *testing.T) {
	const (
		secret       = "slow-healthy-redundancy-secret"
		slowPutDelay = 250 * time.Millisecond
		chunkSize    = 1024
	)
	nodes := make([]*peerTestNode, 6)
	targets := make([]ShardTarget, 6)
	for i := range nodes {
		nodes[i] = startPeerTestNode(t, secret)
		if i < 4 {
			pt, err := NewHTTPPeerTarget(nodes[i].baseURL(), PeerClientOptions{
				ClusterSecret: secret,
				Timeout:       3 * time.Second,
			})
			if err != nil {
				t.Fatalf("NewHTTPPeerTarget(%d): %v", i, err)
			}
			targets[i] = pt
			continue
		}

		// Parity peers (slots 4 and 5) are healthy but slower than the 75ms tail
		// grace, yet well within the 1s RequestTimeout.
		inner, err := NewPeerShardHandler(nodes[i].local, PeerServerOptions{ClusterSecret: secret})
		if err != nil {
			t.Fatalf("NewPeerShardHandler(%d): %v", i, err)
		}
		nodes[i].Stop()
		slowSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPut && strings.HasPrefix(r.URL.Path, "/_peer/v1/shards/") {
				select {
				case <-time.After(slowPutDelay):
				case <-r.Context().Done():
					return
				}
			}
			inner.ServeHTTP(w, r)
		}))
		t.Cleanup(slowSrv.Close)

		pt, err := NewHTTPPeerTarget(slowSrv.URL, PeerClientOptions{
			ClusterSecret: secret,
			Timeout:       3 * time.Second,
		})
		if err != nil {
			t.Fatalf("NewHTTPPeerTarget(slow parity %d): %v", i, err)
		}
		targets[i] = pt
	}

	es, err := NewErasureStore(ErasureConfig{
		Targets:        targets,
		DataShards:     4,
		ParityShards:   2,
		ChunkSize:      chunkSize,
		AutoHeal:       false,
		StrictWrite:    false,
		RequestTimeout: 1 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewErasureStore: %v", err)
	}

	payload := bytes.Repeat([]byte("preserve-redundancy-on-slow-parity-"), 25)
	start := time.Now()
	ids, _, _, _, err := es.IngestStreamWithSizes(bytes.NewReader(payload), nil)
	writeElapsed := time.Since(start)
	if err != nil {
		t.Fatalf("IngestStreamWithSizes: %v", err)
	}
	cid := ids[0]

	// Caller must return promptly after tailGrace (~75ms) without waiting 250ms.
	if writeElapsed >= slowPutDelay {
		t.Fatalf("write waited %v >= slow parity delay %v", writeElapsed, slowPutDelay)
	}

	// Verify in-flight slow parity writes were NOT cancelled and complete cleanly.
	deadline := time.Now().Add(2 * time.Second)
	var health ChunkHealth
	for time.Now().Before(deadline) {
		health, err = es.InspectChunk(cid)
		if err == nil && health.Status == "healthy" && len(health.PresentShards) == 6 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if health.Status != "healthy" || len(health.PresentShards) != 6 {
		t.Fatalf("expected 6/6 healthy shards after slow parity completion, got %+v err=%v", health, err)
	}

	// Prove full M=2 redundancy works by stopping two fast data peers (slots 0 and 1).
	nodes[0].Stop()
	nodes[1].Stop()
	got, err := es.GetBlob(cid)
	if err != nil {
		t.Fatalf("GetBlob after stopping 2 data peers: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatal("payload mismatch reconstructing from slow parity peers")
	}
}

func TestPeerHTTPEmptyClusterSecretRejected(t *testing.T) {
	lt, err := NewLocalShardTarget(t.TempDir())
	if err != nil {
		t.Fatalf("NewLocalShardTarget: %v", err)
	}
	for _, secret := range []string{"", "   ", "\t\n"} {
		if _, err := NewPeerShardHandler(lt, PeerServerOptions{ClusterSecret: secret}); !errors.Is(err, ErrEmptyClusterSecret) {
			t.Fatalf("NewPeerShardHandler(secret=%q) err = %v, want ErrEmptyClusterSecret", secret, err)
		}
		if _, err := NewHTTPPeerTarget("http://127.0.0.1:9999", PeerClientOptions{ClusterSecret: secret}); !errors.Is(err, ErrEmptyClusterSecret) {
			t.Fatalf("NewHTTPPeerTarget(secret=%q) err = %v, want ErrEmptyClusterSecret", secret, err)
		}
	}
}

func TestPeerHTTPClientRejectsOversizedResponse(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/_peer/v1/slot":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(bytes.Repeat([]byte("A"), int(maxPeerControlRespBytes)+512))
		default:
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(bytes.Repeat([]byte("B"), maxPeerFrameBytes+512))
		}
	}))
	defer srv.Close()

	client, err := NewHTTPPeerTarget(srv.URL, PeerClientOptions{
		ClusterSecret: "oversized-secret",
		Timeout:       2 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewHTTPPeerTarget: %v", err)
	}

	if err := client.PrepareSlot(context.Background(), 0, 4, 2); err == nil || !strings.Contains(err.Error(), "exceeded limit") {
		t.Fatalf("PrepareSlot oversized err = %v, want limit error", err)
	}
	cid := strings.Repeat("a", 64)
	if _, err := client.GetShard(context.Background(), cid, 0); err == nil || !strings.Contains(err.Error(), "exceeded limit") {
		t.Fatalf("GetShard oversized err = %v, want limit error", err)
	}
}

func TestPeerShardStatChunkForGCDistinguishesOutageFromMissing(t *testing.T) {
	const secret = "gc-stat-secret"
	nodes := make([]*peerTestNode, 6)
	for i := range nodes {
		nodes[i] = startPeerTestNode(t, secret)
	}
	es, err := NewErasureStore(ErasureConfig{
		Targets:        buildPeerTargets(t, nodes, secret),
		DataShards:     4,
		ParityShards:   2,
		ChunkSize:      512,
		RequestTimeout: 500 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewErasureStore: %v", err)
	}

	ids, _, _, _, err := es.IngestStreamWithSizes(bytes.NewReader([]byte("gc-stat-check")), nil)
	if err != nil {
		t.Fatalf("ingest: %v", err)
	}
	cid := ids[0]

	// 1. All peers up -> StatChunkForGC sees present chunk with nil error.
	if _, exists, err := es.StatChunkForGC(cid); err != nil || !exists {
		t.Fatalf("all peers up StatChunkForGC = (exists=%v, err=%v), want (true, nil)", exists, err)
	}

	// 2. Kill > M peers (3 down): StatChunk returns false (below K), but
	// StatChunkForGC MUST return an error so GC does not drop queue entries.
	for i := 0; i < 3; i++ {
		nodes[i].Stop()
	}
	if _, ok := es.StatChunk(cid); ok {
		t.Fatal("StatChunk = true with 3/6 peers stopped, want false")
	}
	if _, _, err := es.StatChunkForGC(cid); err == nil {
		t.Fatal("StatChunkForGC returned nil error during 3-peer outage, want error")
	}

	// 3. Restart peers, delete 5 of 6 shards so < K remain: StatChunkForGC
	// still reports exists=true so GC cleans the leftover shard cleanly.
	for i := 0; i < 3; i++ {
		nodes[i].Restart(false)
	}
	for i := 0; i < 5; i++ {
		if err := os.Remove(erasureShardPath(nodes[i].root, cid, i)); err != nil {
			t.Fatalf("remove shard %d: %v", i, err)
		}
	}
	if _, exists, err := es.StatChunkForGC(cid); err != nil || !exists {
		t.Fatalf("1 leftover shard StatChunkForGC = (exists=%v, err=%v), want (true, nil)", exists, err)
	}

	// 4. Delete final shard: all 6 peers confirm missing -> (false, nil).
	if err := es.DeleteBlob(cid); err != nil {
		t.Fatalf("DeleteBlob: %v", err)
	}
	if _, exists, err := es.StatChunkForGC(cid); err != nil || exists {
		t.Fatalf("all deleted StatChunkForGC = (exists=%v, err=%v), want (false, nil)", exists, err)
	}
}
