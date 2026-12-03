package app_test

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"fs/api"
	"fs/app"
	"fs/utils"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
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

func signTestS3Request(req *http.Request, payload []byte, accessKey, secretKey, region string, now time.Time) {
	sum := sha256.Sum256(payload)
	payloadHash := hex.EncodeToString(sum[:])
	amzDate := now.UTC().Format("20060102T150405Z")
	dateStamp := now.UTC().Format("20060102")
	host := req.Host
	if host == "" {
		host = req.URL.Host
	}
	req.Header.Set("X-Amz-Date", amzDate)
	req.Header.Set("X-Amz-Content-Sha256", payloadHash)

	canonicalHeaders := fmt.Sprintf("host:%s\nx-amz-content-sha256:%s\nx-amz-date:%s\n", host, payloadHash, amzDate)
	signedHeaders := "host;x-amz-content-sha256;x-amz-date"
	canonicalReq := strings.Join([]string{
		req.Method,
		req.URL.EscapedPath(),
		req.URL.RawQuery,
		canonicalHeaders,
		signedHeaders,
		payloadHash,
	}, "\n")
	crHash := sha256.Sum256([]byte(canonicalReq))
	scope := fmt.Sprintf("%s/%s/s3/aws4_request", dateStamp, region)
	stringToSign := fmt.Sprintf("AWS4-HMAC-SHA256\n%s\n%s\n%s", amzDate, scope, hex.EncodeToString(crHash[:]))

	hmacSHA := func(key []byte, data string) []byte {
		m := hmac.New(sha256.New, key)
		m.Write([]byte(data))
		return m.Sum(nil)
	}
	kDate := hmacSHA([]byte("AWS4"+secretKey), dateStamp)
	kRegion := hmacSHA(kDate, region)
	kService := hmacSHA(kRegion, "s3")
	kSigning := hmacSHA(kService, "aws4_request")
	sig := hex.EncodeToString(hmacSHA(kSigning, stringToSign))
	req.Header.Set("Authorization", fmt.Sprintf("AWS4-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%s",
		accessKey, scope, signedHeaders, sig))
}

func TestThreeNodeClusterSignedForwardingAndLeaderFailover(t *testing.T) {
	const (
		secret    = "signed-forward-secret"
		accessKey = "ROOTADMINKEY"
		secretKey = "ROOTADMINSECRETKEY123"
		region    = "us-east-1"
	)
	masterKey := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{0x42}, 32))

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
			GcEnabled:                 false,
			MultipartCleanupRetention: time.Hour,
			AuthEnabled:               true,
			AuthRegion:                region,
			AuthSkew:                  5 * time.Minute,
			AuthMaxPresign:            time.Hour,
			AuthMasterKey:             masterKey,
			AuthBootstrapAccessKey:    accessKey,
			AuthBootstrapSecretKey:    secretKey,
			AdminAPIEnabled:           true,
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

	// Wait until leader is elected AND bootstrap auth user is created.
	deadline := time.Now().Add(10 * time.Second)
	for {
		req, _ := http.NewRequest(http.MethodPut, peers[0].HTTPAddr+"/signed-bkt", nil)
		signTestS3Request(req, nil, accessKey, secretKey, region, time.Now())
		resp, err := client.Do(req)
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for signed PUT /signed-bkt via node-1")
		}
		time.Sleep(100 * time.Millisecond)
	}

	// Signed Expect: 100-continue PUT to node-2 (signed for node-2's Host).
	payload := bytes.Repeat([]byte("signed-forwarded-payload-"), 2500)
	putReq, _ := http.NewRequest(http.MethodPut, peers[1].HTTPAddr+"/signed-bkt/doc.bin", bytes.NewReader(payload))
	putReq.Header.Set("Expect", "100-continue")
	signTestS3Request(putReq, payload, accessKey, secretKey, region, time.Now())
	putResp, err := client.Do(putReq)
	if err != nil {
		t.Fatalf("signed PUT via node-2: %v", err)
	}
	_, _ = io.Copy(io.Discard, putResp.Body)
	_ = putResp.Body.Close()
	if putResp.StatusCode != http.StatusOK {
		t.Fatalf("signed PUT via node-2 status = %d, want 200", putResp.StatusCode)
	}

	// Signed GET via node-3 (signed for node-3's Host).
	getReq, _ := http.NewRequest(http.MethodGet, peers[2].HTTPAddr+"/signed-bkt/doc.bin", nil)
	signTestS3Request(getReq, nil, accessKey, secretKey, region, time.Now())
	getResp, err := client.Do(getReq)
	if err != nil {
		t.Fatalf("signed GET via node-3: %v", err)
	}
	got, _ := io.ReadAll(getResp.Body)
	_ = getResp.Body.Close()
	if getResp.StatusCode != http.StatusOK || !bytes.Equal(got, payload) {
		t.Fatalf("signed GET via node-3 status=%d len=%d, want 200 len=%d", getResp.StatusCode, len(got), len(payload))
	}

	// Query GET /_admin/v1/cluster/status through the real router with SigV4
	// auth enabled on EVERY node (including followers via forwarding), and
	// verify unauthenticated access is rejected with 403.
	unauthStatusResp, err := client.Get(peers[1].HTTPAddr + "/_admin/v1/cluster/status")
	if err != nil {
		t.Fatalf("unauth cluster status: %v", err)
	}
	_ = unauthStatusResp.Body.Close()
	if unauthStatusResp.StatusCode != http.StatusForbidden {
		t.Fatalf("unauth cluster status = %d, want 403", unauthStatusResp.StatusCode)
	}
	for _, peer := range peers {
		statusReq, _ := http.NewRequest(http.MethodGet, peer.HTTPAddr+"/_admin/v1/cluster/status", nil)
		signTestS3Request(statusReq, nil, accessKey, secretKey, region, time.Now())
		statusResp, err := client.Do(statusReq)
		if err != nil {
			t.Fatalf("cluster status via %s: %v", peer.ID, err)
		}
		var cs api.ClusterStatusResponse
		decErr := json.NewDecoder(statusResp.Body).Decode(&cs)
		_ = statusResp.Body.Close()
		if statusResp.StatusCode != http.StatusOK || decErr != nil {
			t.Fatalf("cluster status via %s: code=%d err=%v", peer.ID, statusResp.StatusCode, decErr)
		}
		if !cs.Enabled || cs.Scope != "leader" || !cs.IsLeader || cs.FSMAppliedIndex == 0 || len(cs.Peers) != 3 {
			t.Fatalf("unexpected cluster status via %s: %+v", peer.ID, cs)
		}
	}

	// Shut down node-1 and issue signed GETs during failover: must either
	// return 200 or transient 503 ServiceUnavailable — NEVER 403 InvalidAccessKeyId!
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

	deadline = time.Now().Add(10 * time.Second)
	for {
		req, _ := http.NewRequest(http.MethodGet, peers[1].HTTPAddr+"/signed-bkt/doc.bin", nil)
		signTestS3Request(req, nil, accessKey, secretKey, region, time.Now())
		resp, err := client.Do(req)
		if err == nil {
			body, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusForbidden {
				t.Fatalf("signed GET during failover returned 403 instead of 200/503: %s", string(body))
			}
			if resp.StatusCode == http.StatusOK && bytes.Equal(body, payload) {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for signed GET after node-1 failover")
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func countShardFiles(root string) int {
	count := 0
	_ = filepath.WalkDir(filepath.Join(root, "shards", "blobs"), func(_ string, d os.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			count++
		}
		return nil
	})
	return count
}

func TestThreeNodeClusterBackgroundNodeHealAndAdminHeal(t *testing.T) {
	const (
		secret    = "bg-heal-secret"
		accessKey = "HEALADMIN"
		secretKey = "HEALADMINSECRET123"
		region    = "us-east-1"
	)
	masterKey := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{0x33}, 32))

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
			GcEnabled:                 false,
			MultipartCleanupRetention: time.Hour,
			AuthEnabled:               true,
			AuthRegion:                region,
			AuthSkew:                  5 * time.Minute,
			AuthMaxPresign:            time.Hour,
			AuthMasterKey:             masterKey,
			AuthBootstrapAccessKey:    accessKey,
			AuthBootstrapSecretKey:    secretKey,
			AdminAPIEnabled:           true,
			StorageBackend:            "erasure",
			ErasureDataShards:         2,
			ErasureParityShards:       1,
			ErasureAutoHeal:           false, // Verify background healer, NOT GET AutoHeal!
			ClusterEnabled:            true,
			ClusterNodeID:             peers[i].ID,
			ClusterSecret:             secret,
			ClusterRaftBind:           peers[i].RaftAddr,
			ClusterBootstrap:          true,
			ClusterPeers:              peers,
			ClusterPeerTimeout:        5 * time.Second,
			ClusterRaftApplyTimeout:   5 * time.Second,
			ClusterHealEnabled:        true,
			ClusterHealStartupDelay:   50 * time.Millisecond,
			ClusterHealInterval:       150 * time.Millisecond,
			ClusterHealWorkers:        2,
			ClusterHealRateLimit:      0,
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
	deadline := time.Now().Add(10 * time.Second)
	for {
		req, _ := http.NewRequest(http.MethodPut, peers[0].HTTPAddr+"/heal-bkt", nil)
		signTestS3Request(req, nil, accessKey, secretKey, region, time.Now())
		resp, err := client.Do(req)
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for bucket creation")
		}
		time.Sleep(100 * time.Millisecond)
	}

	// Upload 3 multi-chunk objects (each >32 KiB -> 2 chunks each = 6 shards per node).
	for i := range 3 {
		body := bytes.Repeat([]byte{byte('0' + i)}, 40*1024)
		req, _ := http.NewRequest(http.MethodPut, fmt.Sprintf("%s/heal-bkt/obj-%d.bin", peers[1].HTTPAddr, i), bytes.NewReader(body))
		signTestS3Request(req, body, accessKey, secretKey, region, time.Now())
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("PUT obj-%d: %v", i, err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("PUT obj-%d status = %d, want 200", i, resp.StatusCode)
		}
	}

	wantShards := countShardFiles(dataDirs[0])
	if wantShards < 6 {
		t.Fatalf("expected >= 6 shards on node-1, got %d", wantShards)
	}

	// Wipe node-2's shards completely (no S3 GET issued!) and verify node-2's
	// pull-based background healer automatically restores every missing shard.
	if err := os.RemoveAll(filepath.Join(dataDirs[1], "shards", "blobs")); err != nil {
		t.Fatalf("wipe node-2 shards: %v", err)
	}
	if got := countShardFiles(dataDirs[1]); got != 0 {
		t.Fatalf("node-2 shards after wipe = %d, want 0", got)
	}

	healDeadline := time.Now().Add(8 * time.Second)
	for countShardFiles(dataDirs[1]) < wantShards {
		if time.Now().After(healDeadline) {
			t.Fatalf("timed out waiting for node-2 background healer: got %d/%d shards",
				countShardFiles(dataDirs[1]), wantShards)
		}
		time.Sleep(50 * time.Millisecond)
	}

	// Wipe node-3's shards and trigger on-demand POST /_admin/v1/cluster/heal via node-2.
	if err := os.RemoveAll(filepath.Join(dataDirs[2], "shards", "blobs")); err != nil {
		t.Fatalf("wipe node-3 shards: %v", err)
	}
	healReq, _ := http.NewRequest(http.MethodPost, peers[1].HTTPAddr+"/_admin/v1/cluster/heal", nil)
	signTestS3Request(healReq, nil, accessKey, secretKey, region, time.Now())
	healResp, err := client.Do(healReq)
	if err != nil {
		t.Fatalf("POST /_admin/v1/cluster/heal: %v", err)
	}
	var healReport struct {
		Scope   string `json:"scope"`
		Checked int    `json:"checked"`
		Healed  int    `json:"healed"`
	}
	decErr := json.NewDecoder(healResp.Body).Decode(&healReport)
	_ = healResp.Body.Close()
	if healResp.StatusCode != http.StatusOK || decErr != nil {
		t.Fatalf("POST /_admin/v1/cluster/heal: status=%d err=%v", healResp.StatusCode, decErr)
	}
	if healReport.Scope != "cluster" || healReport.Checked < wantShards {
		t.Fatalf("unexpected admin cluster heal report: %+v", healReport)
	}
	if got := countShardFiles(dataDirs[2]); got < wantShards {
		t.Fatalf("node-3 shards after admin heal = %d, want >= %d", got, wantShards)
	}
}
