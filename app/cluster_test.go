package app_test

import (
	"bytes"
	"context"
	"fmt"
	"fs/app"
	"fs/utils"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"
)

// reserveUniqueTCPPorts binds count distinct loopback TCP listeners
// simultaneously so the OS cannot assign the same ephemeral port twice within a
// test. Callers invoke the returned release function immediately before servers
// bind those ports.
func reserveUniqueTCPPorts(t *testing.T, count int) ([]int, func()) {
	t.Helper()
	listeners := make([]net.Listener, 0, count)
	ports := make([]int, 0, count)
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
		ports = append(ports, ln.Addr().(*net.TCPAddr).Port)
	}
	t.Cleanup(release)
	return ports, release
}

func TestThreeNodeClusterBootAndErasureS3(t *testing.T) {
	const secret = "cluster-test-secret"
	allPorts, releasePorts := reserveUniqueTCPPorts(t, 6)
	httpPorts := allPorts[0:3]
	raftPorts := allPorts[3:6]
	peers := make([]utils.ClusterPeer, 3)
	dataDirs := make([]string, 3)
	for i := range 3 {
		peers[i] = utils.ClusterPeer{
			ID:       fmt.Sprintf("node-%d", i+1),
			HTTPAddr: fmt.Sprintf("http://127.0.0.1:%d", httpPorts[i]),
			RaftAddr: fmt.Sprintf("127.0.0.1:%d", raftPorts[i]),
		}
		dataDirs[i] = filepath.Join(t.TempDir(), peers[i].ID)
	}

	releasePorts()
	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 3)
	for i := range 3 {
		cfg := &utils.Config{
			DataPath:                  dataDirs[i],
			Address:                   "127.0.0.1",
			Port:                      httpPorts[i],
			MetricsPort:               0,
			ChunkSize:                 32 * 1024,
			MaxObjectUploadBytes:      64 * 1024 * 1024,
			LogLevel:                  "error",
			LogFormat:                 "text",
			AuditLog:                  false,
			BodyReadTimeoutSeconds:    30,
			GcInterval:                time.Hour,
			GcGrace:                   0,
			GcEnabled:                 true,
			MultipartCleanupRetention: time.Hour,
			AdminAPIEnabled:           false,
			StorageBackend:            "erasure",
			ErasureDataShards:         2,
			ErasureParityShards:       1,
			ErasureAutoHeal:           true,
			ClusterEnabled:            true,
			ClusterNodeID:             peers[i].ID,
			ClusterSecret:             secret,
			ClusterRaftBind:           peers[i].RaftAddr,
			ClusterBootstrap:          true,
			ClusterPeers:              peers,
			ClusterPeerTimeout:        5 * time.Second,
			ClusterRaftApplyTimeout:   5 * time.Second,
		}
		go func(c *utils.Config) {
			errCh <- app.RunServerWithConfig(ctx, c)
		}(cfg)
	}

	t.Cleanup(func() {
		cancel()
		for range 3 {
			select {
			case err := <-errCh:
				if err != nil {
					t.Errorf("cluster node exited with error: %v", err)
				}
			case <-time.After(10 * time.Second):
				t.Error("timed out waiting for cluster node shutdown")
			}
		}
	})

	client := &http.Client{Timeout: 5 * time.Second}

	// All 3 nodes (leader + followers) must report 200 ok on /healthz.
	deadline := time.Now().Add(10 * time.Second)
	for _, peer := range peers {
		for {
			resp, err := client.Get(peer.HTTPAddr + "/healthz")
			if err == nil && resp.StatusCode == http.StatusOK {
				_ = resp.Body.Close()
				break
			}
			if resp != nil {
				_ = resp.Body.Close()
			}
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for %s /healthz", peer.HTTPAddr)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}

	// Find the Raft leader by creating a bucket (PR 3B will add follower forwarding).
	var leaderIdx = -1
	deadline = time.Now().Add(10 * time.Second)
	for leaderIdx == -1 && time.Now().Before(deadline) {
		for i, peer := range peers {
			req, _ := http.NewRequest(http.MethodPut, peer.HTTPAddr+"/cluster-bkt", nil)
			resp, err := client.Do(req)
			if err != nil {
				continue
			}
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				leaderIdx = i
				break
			}
		}
		if leaderIdx == -1 {
			time.Sleep(100 * time.Millisecond)
		}
	}
	if leaderIdx == -1 {
		t.Fatal("failed to find Raft leader accepting PUT /cluster-bkt")
	}
	leaderURL := peers[leaderIdx].HTTPAddr

	// Upload a multi-chunk object (>32 KiB) so shards stripe across all 3 nodes via /_peer/v1/*.
	payload := bytes.Repeat([]byte("cluster-erasure-payload-"), 3000) // ~72 KiB
	putReq, _ := http.NewRequest(http.MethodPut, leaderURL+"/cluster-bkt/data.bin", bytes.NewReader(payload))
	putReq.Header.Set("Content-Length", strconv.Itoa(len(payload)))
	putResp, err := client.Do(putReq)
	if err != nil {
		t.Fatalf("PUT object: %v", err)
	}
	_, _ = io.Copy(io.Discard, putResp.Body)
	_ = putResp.Body.Close()
	if putResp.StatusCode != http.StatusOK {
		t.Fatalf("PUT object status = %d, want 200", putResp.StatusCode)
	}

	// Verify GET returns the exact payload.
	getResp, err := client.Get(leaderURL + "/cluster-bkt/data.bin")
	if err != nil {
		t.Fatalf("GET object: %v", err)
	}
	got, _ := io.ReadAll(getResp.Body)
	_ = getResp.Body.Close()
	if getResp.StatusCode != http.StatusOK || !bytes.Equal(got, payload) {
		t.Fatalf("GET object status=%d len=%d, want 200 len=%d", getResp.StatusCode, len(got), len(payload))
	}

	// Exact-key PUT/GET with repeated slashes (dir//obj.bin) must NOT be 307-redirected by peer routing.
	exactBody := []byte("exact-key-with-double-slash")
	exactPut, _ := http.NewRequest(http.MethodPut, leaderURL+"/cluster-bkt/dir//obj.bin", bytes.NewReader(exactBody))
	exactPut.Header.Set("Content-Length", strconv.Itoa(len(exactBody)))
	noRedirectClient := &http.Client{
		Timeout: 5 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	exactPutResp, err := noRedirectClient.Do(exactPut)
	if err != nil {
		t.Fatalf("PUT dir//obj.bin: %v", err)
	}
	_, _ = io.Copy(io.Discard, exactPutResp.Body)
	_ = exactPutResp.Body.Close()
	if exactPutResp.StatusCode != http.StatusOK {
		t.Fatalf("PUT dir//obj.bin status = %d, want 200 (must not redirect)", exactPutResp.StatusCode)
	}
	exactGetResp, err := noRedirectClient.Get(leaderURL + "/cluster-bkt/dir//obj.bin")
	if err != nil {
		t.Fatalf("GET dir//obj.bin: %v", err)
	}
	exactGot, _ := io.ReadAll(exactGetResp.Body)
	_ = exactGetResp.Body.Close()
	if exactGetResp.StatusCode != http.StatusOK || !bytes.Equal(exactGot, exactBody) {
		t.Fatalf("GET dir//obj.bin status=%d body=%q, want 200 %q", exactGetResp.StatusCode, string(exactGot), string(exactBody))
	}

	// Wipe one follower's shard directory and verify Reed-Solomon K=2,M=1 read still succeeds!
	followerIdx := (leaderIdx + 1) % 3
	if err := os.RemoveAll(filepath.Join(dataDirs[followerIdx], "shards", "blobs")); err != nil {
		t.Fatalf("wipe follower shards: %v", err)
	}
	getResp2, err := client.Get(leaderURL + "/cluster-bkt/data.bin")
	if err != nil {
		t.Fatalf("degraded GET object: %v", err)
	}
	got2, _ := io.ReadAll(getResp2.Body)
	_ = getResp2.Body.Close()
	if getResp2.StatusCode != http.StatusOK || !bytes.Equal(got2, payload) {
		t.Fatalf("degraded GET status=%d len=%d, want 200 len=%d", getResp2.StatusCode, len(got2), len(payload))
	}
}

func TestThreeNodeClusterDedicatedPeerBind(t *testing.T) {
	const secret = "dedicated-peer-secret"
	allPorts, releasePorts := reserveUniqueTCPPorts(t, 9)
	httpPorts := allPorts[0:3]
	raftPorts := allPorts[3:6]
	peerPorts := allPorts[6:9]
	peers := make([]utils.ClusterPeer, 3)
	dataDirs := make([]string, 3)
	for i := range 3 {
		peers[i] = utils.ClusterPeer{
			ID:       fmt.Sprintf("node-%d", i+1),
			HTTPAddr: fmt.Sprintf("http://127.0.0.1:%d", httpPorts[i]),
			RaftAddr: fmt.Sprintf("127.0.0.1:%d", raftPorts[i]),
			PeerAddr: fmt.Sprintf("http://127.0.0.1:%d", peerPorts[i]),
		}
		dataDirs[i] = filepath.Join(t.TempDir(), peers[i].ID)
	}

	releasePorts()
	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 3)
	for i := range 3 {
		cfg := &utils.Config{
			DataPath:                  dataDirs[i],
			Address:                   "127.0.0.1",
			Port:                      httpPorts[i],
			MetricsPort:               0,
			ChunkSize:                 32 * 1024,
			MaxObjectUploadBytes:      64 * 1024 * 1024,
			LogLevel:                  "error",
			LogFormat:                 "text",
			AuditLog:                  false,
			BodyReadTimeoutSeconds:    30,
			GcInterval:                time.Hour,
			GcEnabled:                 false,
			MultipartCleanupRetention: time.Hour,
			AdminAPIEnabled:           false,
			StorageBackend:            "erasure",
			ErasureDataShards:         2,
			ErasureParityShards:       1,
			ErasureAutoHeal:           true,
			ClusterEnabled:            true,
			ClusterNodeID:             peers[i].ID,
			ClusterSecret:             secret,
			ClusterRaftBind:           peers[i].RaftAddr,
			ClusterPeerBind:           fmt.Sprintf("127.0.0.1:%d", peerPorts[i]),
			ClusterBootstrap:          true,
			ClusterPeers:              peers,
			ClusterPeerTimeout:        5 * time.Second,
			ClusterRaftApplyTimeout:   5 * time.Second,
		}
		go func(c *utils.Config) {
			errCh <- app.RunServerWithConfig(ctx, c)
		}(cfg)
	}
	t.Cleanup(func() {
		cancel()
		for range 3 {
			select {
			case err := <-errCh:
				if err != nil {
					t.Errorf("node exited with error: %v", err)
				}
			case <-time.After(10 * time.Second):
				t.Error("timed out waiting for dedicated-peer node shutdown")
			}
		}
	})

	client := &http.Client{Timeout: 5 * time.Second}
	var leaderURL string
	deadline := time.Now().Add(10 * time.Second)
	for leaderURL == "" && time.Now().Before(deadline) {
		for _, peer := range peers {
			req, _ := http.NewRequest(http.MethodPut, peer.HTTPAddr+"/peer-bind-bkt", nil)
			resp, err := client.Do(req)
			if err != nil {
				continue
			}
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				leaderURL = peer.HTTPAddr
				break
			}
		}
		if leaderURL == "" {
			time.Sleep(50 * time.Millisecond)
		}
	}
	if leaderURL == "" {
		t.Fatal("failed to find leader on dedicated-peer-bind cluster")
	}

	payload := bytes.Repeat([]byte("dedicated-peer-listener-"), 2000)
	putReq, _ := http.NewRequest(http.MethodPut, leaderURL+"/peer-bind-bkt/obj.bin", bytes.NewReader(payload))
	putReq.Header.Set("Content-Length", strconv.Itoa(len(payload)))
	putResp, err := client.Do(putReq)
	if err != nil {
		t.Fatalf("PUT: %v", err)
	}
	_, _ = io.Copy(io.Discard, putResp.Body)
	_ = putResp.Body.Close()
	if putResp.StatusCode != http.StatusOK {
		t.Fatalf("PUT status = %d, want 200", putResp.StatusCode)
	}

	getResp, err := client.Get(leaderURL + "/peer-bind-bkt/obj.bin")
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	got, _ := io.ReadAll(getResp.Body)
	_ = getResp.Body.Close()
	if getResp.StatusCode != http.StatusOK || !bytes.Equal(got, payload) {
		t.Fatalf("GET status=%d len=%d, want 200 len=%d", getResp.StatusCode, len(got), len(payload))
	}
}

func TestThreeNodeClusterFollowerForwardingAndLeaderFailover(t *testing.T) {
	const secret = "forward-test-secret"
	httpPorts := []int{freeTCPPort(t), freeTCPPort(t), freeTCPPort(t)}
	raftPorts := []int{freeTCPPort(t), freeTCPPort(t), freeTCPPort(t)}
	peers := make([]utils.ClusterPeer, 3)
	dataDirs := make([]string, 3)
	for i := range 3 {
		peers[i] = utils.ClusterPeer{
			ID:       fmt.Sprintf("node-%d", i+1),
			HTTPAddr: fmt.Sprintf("http://127.0.0.1:%d", httpPorts[i]),
			RaftAddr: fmt.Sprintf("127.0.0.1:%d", raftPorts[i]),
		}
		dataDirs[i] = filepath.Join(t.TempDir(), peers[i].ID)
	}

	nodeCtxs := make([]context.Context, 3)
	nodeCancels := make([]context.CancelFunc, 3)
	errChs := make([]chan error, 3)
	for i := range 3 {
		nodeCtxs[i], nodeCancels[i] = context.WithCancel(context.Background())
		errChs[i] = make(chan error, 1)
		cfg := &utils.Config{
			DataPath:                  dataDirs[i],
			Address:                   "127.0.0.1",
			Port:                      httpPorts[i],
			MetricsPort:               0,
			ChunkSize:                 32 * 1024,
			MaxObjectUploadBytes:      64 * 1024 * 1024,
			LogLevel:                  "error",
			LogFormat:                 "text",
			AuditLog:                  false,
			BodyReadTimeoutSeconds:    30,
			GcInterval:                time.Hour,
			GcGrace:                   0,
			GcEnabled:                 false,
			MultipartCleanupRetention: time.Hour,
			AdminAPIEnabled:           false,
			StorageBackend:            "erasure",
			ErasureDataShards:         2,
			ErasureParityShards:       1,
			ErasureAutoHeal:           true,
			ClusterEnabled:            true,
			ClusterNodeID:             peers[i].ID,
			ClusterSecret:             secret,
			ClusterRaftBind:           peers[i].RaftAddr,
			ClusterBootstrap:          true,
			ClusterPeers:              peers,
			ClusterPeerTimeout:        5 * time.Second,
			ClusterRaftApplyTimeout:   5 * time.Second,
		}
		go func(idx int, c *utils.Config) {
			errChs[idx] <- app.RunServerWithConfig(nodeCtxs[idx], c)
		}(i, cfg)
	}

	stopped := make([]bool, 3)
	t.Cleanup(func() {
		for i := range 3 {
			nodeCancels[i]()
		}
		for i := range 3 {
			if stopped[i] {
				continue
			}
			select {
			case err := <-errChs[i]:
				if err != nil {
					t.Errorf("node-%d exited with error: %v", i+1, err)
				}
			case <-time.After(10 * time.Second):
				t.Errorf("timed out waiting for node-%d shutdown", i+1)
			}
		}
	})

	client := &http.Client{Timeout: 5 * time.Second}

	deadline := time.Now().Add(10 * time.Second)
	for {
		req, _ := http.NewRequest(http.MethodPut, peers[0].HTTPAddr+"/fwd-bkt", nil)
		resp, err := client.Do(req)
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for PUT /fwd-bkt via node-1 to succeed")
		}
		time.Sleep(50 * time.Millisecond)
	}

	payload := bytes.Repeat([]byte("forwarded-cluster-stream-"), 3000)
	putReq, _ := http.NewRequest(http.MethodPut, peers[1].HTTPAddr+"/fwd-bkt/obj.bin", bytes.NewReader(payload))
	putReq.Header.Set("Content-Length", strconv.Itoa(len(payload)))
	putResp, err := client.Do(putReq)
	if err != nil {
		t.Fatalf("PUT via node-2: %v", err)
	}
	_, _ = io.Copy(io.Discard, putResp.Body)
	_ = putResp.Body.Close()
	if putResp.StatusCode != http.StatusOK {
		t.Fatalf("PUT via node-2 status = %d, want 200", putResp.StatusCode)
	}

	getResp, err := client.Get(peers[2].HTTPAddr + "/fwd-bkt/obj.bin")
	if err != nil {
		t.Fatalf("GET via node-3: %v", err)
	}
	got, _ := io.ReadAll(getResp.Body)
	_ = getResp.Body.Close()
	if getResp.StatusCode != http.StatusOK || !bytes.Equal(got, payload) {
		t.Fatalf("GET via node-3 status=%d len=%d, want 200 len=%d", getResp.StatusCode, len(got), len(payload))
	}

	nodeCancels[0]()
	stopped[0] = true
	select {
	case err := <-errChs[0]:
		if err != nil {
			t.Fatalf("node-1 shutdown error: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for node-1 shutdown")
	}

	payload2 := bytes.Repeat([]byte("after-failover-write-"), 2000)
	deadline = time.Now().Add(10 * time.Second)
	for {
		req, _ := http.NewRequest(http.MethodPut, peers[1].HTTPAddr+"/fwd-bkt/after.bin", bytes.NewReader(payload2))
		req.Header.Set("Content-Length", strconv.Itoa(len(payload2)))
		resp, err := client.Do(req)
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for PUT after node-1 failover")
		}
		time.Sleep(100 * time.Millisecond)
	}

	for name, want := range map[string][]byte{
		"obj.bin":   payload,
		"after.bin": payload2,
	} {
		resp, err := client.Get(peers[2].HTTPAddr + "/fwd-bkt/" + name)
		if err != nil {
			t.Fatalf("GET %s via node-3 after failover: %v", name, err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK || !bytes.Equal(body, want) {
			t.Fatalf("GET %s via node-3 status=%d len=%d, want 200 len=%d", name, resp.StatusCode, len(body), len(want))
		}
	}
}
