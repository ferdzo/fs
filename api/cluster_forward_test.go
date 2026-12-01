package api

import (
	"bytes"
	"context"
	"encoding/base64"
	"fs/auth"
	"fs/cluster/raftmeta"
	"fs/logging"
	"fs/models"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
)

type stubLeaderResolver struct {
	nodeID     string
	isLeader   bool
	leaderID   string
	leaderAddr string
}

func (s *stubLeaderResolver) NodeID() string               { return s.nodeID }
func (s *stubLeaderResolver) IsLeader() bool               { return s.isLeader }
func (s *stubLeaderResolver) LeaderInfo() (string, string) { return s.leaderID, s.leaderAddr }

func TestLeaderForwarderProxiesPreservingHostAndAuth(t *testing.T) {
	const secret = "fwd-cluster-secret"
	var gotHost, gotAuth, gotHops, gotBy, gotPath, gotBody, gotRemoteAddr string
	leaderResolver := &stubLeaderResolver{nodeID: "node-1", isLeader: true, leaderID: "node-1"}
	leaderFwd, err := NewLeaderForwarder(leaderResolver, map[string]string{
		"node-1": "http://127.0.0.1:2600",
	}, LeaderForwarderOptions{ClusterSecret: secret})
	if err != nil {
		t.Fatalf("NewLeaderForwarder(leader): %v", err)
	}

	leaderSrv := httptest.NewServer(leaderFwd.RestoreClientIPMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotHost = r.Host
		gotAuth = r.Header.Get("Authorization")
		gotHops = r.Header.Get(clusterForwardedHopsHeader)
		gotBy = r.Header.Get(clusterForwardedByHeader)
		gotPath = r.URL.RequestURI()
		gotRemoteAddr = r.RemoteAddr
		raw, _ := io.ReadAll(r.Body)
		gotBody = string(raw)
		w.Header().Set("ETag", `"abc123"`)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("leader-ok"))
	})))
	defer leaderSrv.Close()

	resolver := &stubLeaderResolver{
		nodeID:   "node-2",
		isLeader: false,
		leaderID: "node-1",
	}
	fwd, err := NewLeaderForwarder(resolver, map[string]string{
		"node-1": leaderSrv.URL,
		"node-2": "http://127.0.0.1:2610",
	}, LeaderForwarderOptions{ClusterSecret: secret})
	if err != nil {
		t.Fatalf("NewLeaderForwarder: %v", err)
	}

	localCalled := false
	handler := fwd.RestoreClientIPMiddleware(fwd.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		localCalled = true
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("local-ok"))
	})))

	// 1. Follower forwards S3 PUT preserving Host, Authorization, query, body, and verified client IP.
	req := httptest.NewRequest(http.MethodPut, "http://s3.example.com/my-bkt/key?partNumber=1", bytes.NewBufferString("hello-stream"))
	req.Host = "s3.example.com"
	req.RemoteAddr = "203.0.113.10:54321"
	req.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=AKIA/20261130/us-east-1/s3/aws4_request")
	// Client-supplied spoofed forwarding header must be ignored in favor of req.RemoteAddr.
	req.Header.Set(clusterClientIPHeader, "198.51.100.99")
	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req)

	if localCalled {
		t.Fatal("follower handled S3 request locally instead of forwarding")
	}
	if rr.Code != http.StatusOK || rr.Body.String() != "leader-ok" || rr.Header().Get("ETag") != `"abc123"` {
		t.Fatalf("unexpected forwarded response: code=%d body=%q etag=%q", rr.Code, rr.Body.String(), rr.Header().Get("ETag"))
	}
	if gotHost != "s3.example.com" {
		t.Fatalf("leader saw Host=%q, want s3.example.com", gotHost)
	}
	if !strings.HasPrefix(gotAuth, "AWS4-HMAC-SHA256") {
		t.Fatalf("leader saw Authorization=%q", gotAuth)
	}
	if gotHops != "1" || gotBy != "node-2" {
		t.Fatalf("forwarding headers = (hops=%q, by=%q), want (1, node-2)", gotHops, gotBy)
	}
	if gotPath != "/my-bkt/key?partNumber=1" || gotBody != "hello-stream" {
		t.Fatalf("leader saw path=%q body=%q", gotPath, gotBody)
	}
	if gotRemoteAddr != "203.0.113.10:0" {
		t.Fatalf("leader saw RemoteAddr=%q, want 203.0.113.10:0 (verified client IP)", gotRemoteAddr)
	}

	// 2. Direct untrusted spoofed X-FS-Client-IP header on the leader must be stripped & ignored.
	spoofReq := httptest.NewRequest(http.MethodGet, leaderSrv.URL+"/check", nil)
	spoofReq.RemoteAddr = "192.0.2.55:12345"
	spoofReq.Header.Set(clusterClientIPHeader, "198.51.100.99")
	spoofReq.Header.Set(clusterForwardTSHeader, "9999999999")
	spoofReq.Header.Set(clusterForwardSigHeader, "deadbeef")
	var spoofSeenAddr, spoofSeenHdr string
	leaderFwd.RestoreClientIPMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		spoofSeenAddr = r.RemoteAddr
		spoofSeenHdr = r.Header.Get(clusterClientIPHeader)
	})).ServeHTTP(httptest.NewRecorder(), spoofReq)
	if spoofSeenAddr != "192.0.2.55:12345" || spoofSeenHdr != "" {
		t.Fatalf("spoofed header not ignored/stripped: addr=%q hdr=%q", spoofSeenAddr, spoofSeenHdr)
	}

	// 3. /healthz is always served locally on a follower.
	rrHealth := httptest.NewRecorder()
	handler.ServeHTTP(rrHealth, httptest.NewRequest(http.MethodGet, "http://127.0.0.1:2610/healthz", nil))
	if !localCalled || rrHealth.Code != http.StatusOK || rrHealth.Body.String() != "local-ok" {
		t.Fatalf("/healthz was not served locally: called=%v code=%d body=%q", localCalled, rrHealth.Code, rrHealth.Body.String())
	}

	// 4. Loop guard rejects already-forwarded requests on a non-leader with 503.
	loopReq := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:2610/my-bkt/key", nil)
	loopReq.Header.Set(clusterForwardedHopsHeader, "1")
	rrLoop := httptest.NewRecorder()
	handler.ServeHTTP(rrLoop, loopReq)
	if rrLoop.Code != http.StatusServiceUnavailable || rrLoop.Header().Get("Retry-After") != "1" {
		t.Fatalf("loop guard response: code=%d retry=%q", rrLoop.Code, rrLoop.Header().Get("Retry-After"))
	}
	if !strings.Contains(rrLoop.Body.String(), "<Code>ServiceUnavailable</Code>") {
		t.Fatalf("expected S3 XML ServiceUnavailable, got %q", rrLoop.Body.String())
	}

	// 5. Admin path returns JSON 503 when no leader is elected.
	resolver.leaderID = ""
	rrAdmin := httptest.NewRecorder()
	handler.ServeHTTP(rrAdmin, httptest.NewRequest(http.MethodGet, "http://127.0.0.1:2610/_admin/v1/users", nil))
	if rrAdmin.Code != http.StatusServiceUnavailable || !strings.Contains(rrAdmin.Header().Get("Content-Type"), "application/json") {
		t.Fatalf("admin 503 response: code=%d ct=%q body=%q", rrAdmin.Code, rrAdmin.Header().Get("Content-Type"), rrAdmin.Body.String())
	}

	// 6. Leader handles requests locally.
	resolver.isLeader = true
	localCalled = false
	rrLeader := httptest.NewRecorder()
	handler.ServeHTTP(rrLeader, httptest.NewRequest(http.MethodGet, "http://127.0.0.1:2610/my-bkt/key", nil))
	if !localCalled || rrLeader.Code != http.StatusOK {
		t.Fatalf("leader did not handle locally: called=%v code=%d", localCalled, rrLeader.Code)
	}
}

func TestLeaderForwarderStalledLeaderReturns503(t *testing.T) {
	unblock := make(chan struct{})
	stalledLeader := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Accept connection, never send response headers until test cleanup.
		<-unblock
	}))
	defer func() {
		close(unblock)
		stalledLeader.Close()
	}()

	fwd, err := NewLeaderForwarder(&stubLeaderResolver{
		nodeID:   "node-2",
		isLeader: false,
		leaderID: "node-1",
	}, map[string]string{
		"node-1": stalledLeader.URL,
	}, LeaderForwarderOptions{
		ClusterSecret:         "secret",
		DialTimeout:           200 * time.Millisecond,
		ResponseHeaderTimeout: 200 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewLeaderForwarder: %v", err)
	}

	start := time.Now()
	rr := httptest.NewRecorder()
	fwd.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Fatal("should not execute locally")
	})).ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "http://127.0.0.1:2610/bkt/obj", nil))

	if rr.Code != http.StatusServiceUnavailable {
		t.Fatalf("stalled leader status = %d, want 503", rr.Code)
	}
	if time.Since(start) > 2*time.Second {
		t.Fatalf("stalled leader took too long: %v", time.Since(start))
	}
}

func TestLeaderForwarderExpect100ContinueStream(t *testing.T) {
	wantPayload := bytes.Repeat([]byte("expect-100-continue-"), 4096)
	leaderSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		if !bytes.Equal(got, wantPayload) {
			http.Error(w, "body mismatch", http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer leaderSrv.Close()

	fwd, err := NewLeaderForwarder(&stubLeaderResolver{
		nodeID:   "node-2",
		isLeader: false,
		leaderID: "node-1",
	}, map[string]string{
		"node-1": leaderSrv.URL,
	}, LeaderForwarderOptions{ClusterSecret: "secret"})
	if err != nil {
		t.Fatalf("NewLeaderForwarder: %v", err)
	}

	followerSrv := httptest.NewServer(fwd.Middleware(http.NotFoundHandler()))
	defer followerSrv.Close()

	req, _ := http.NewRequest(http.MethodPut, followerSrv.URL+"/bkt/stream.bin", bytes.NewReader(wantPayload))
	req.Header.Set("Expect", "100-continue")
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
	if err != nil {
		t.Fatalf("Expect 100-continue PUT failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("Expect 100-continue PUT status = %d, want 200", resp.StatusCode)
	}
}

type failingAuthStore struct {
	err error
}

func (f failingAuthStore) GetAuthIdentity(string) (*models.AuthIdentity, error) { return nil, f.err }
func (f failingAuthStore) PutAuthIdentity(*models.AuthIdentity) error           { return f.err }
func (f failingAuthStore) DeleteAuthIdentity(string) error                      { return f.err }
func (f failingAuthStore) ListAuthIdentities(int, string) ([]models.AuthIdentity, string, error) {
	return nil, "", f.err
}
func (f failingAuthStore) GetAuthPolicy(string) (*models.AuthPolicy, error) { return nil, f.err }
func (f failingAuthStore) PutAuthPolicy(*models.AuthPolicy) error           { return f.err }
func (f failingAuthStore) DeleteAuthPolicy(string) error                    { return f.err }
func (f failingAuthStore) CreateAuthUser(*models.AuthIdentity, *models.AuthPolicy) error {
	return f.err
}
func (f failingAuthStore) UpsertAuthUser(*models.AuthIdentity, *models.AuthPolicy) error {
	return f.err
}
func (f failingAuthStore) UpdateAuthUserPolicy(string, *models.AuthPolicy, int64) (*models.AuthIdentity, error) {
	return nil, f.err
}
func (f failingAuthStore) DeleteAuthUser(string) error { return f.err }

func TestAuthLookupPreservesNotLeaderAs503(t *testing.T) {
	masterKey := base64.StdEncoding.EncodeToString(make([]byte, 32))
	cfg := auth.ConfigFromValues(true, "us-east-1", 0, 0, masterKey, "root", "secret", "", 2)
	svc, err := auth.NewService(cfg, failingAuthStore{err: &raftmeta.NotLeaderError{LeaderID: "node-1"}})
	if err != nil {
		t.Fatalf("auth.NewService: %v", err)
	}

	mw := auth.Middleware(svc, nil, false, writeMappedS3Error)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Fatal("should not reach handler")
	}))

	// Issue more requests than FailureLimitPerMin (2) — must return 503 every time,
	// never 403 InvalidAccessKeyId and never 503 SlowDown rate limit!
	for i := range 5 {
		req := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:2600/bkt", nil)
		req.RemoteAddr = "198.51.100.7:12345"
		now := time.Now().UTC()
		req.Header.Set("X-Amz-Date", now.Format("20060102T150405Z"))
		req.Header.Set("X-Amz-Content-Sha256", "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855")
		req.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=root/"+now.Format("20060102")+"/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature=0000000000000000000000000000000000000000000000000000000000000000")

		rr := httptest.NewRecorder()
		mw.ServeHTTP(rr, req)
		if rr.Code != http.StatusServiceUnavailable {
			t.Fatalf("attempt %d status = %d, want 503 (body=%s)", i, rr.Code, rr.Body.String())
		}
		if !strings.Contains(rr.Body.String(), "<Code>ServiceUnavailable</Code>") {
			t.Fatalf("attempt %d expected ServiceUnavailable, got %s", i, rr.Body.String())
		}
	}
}

func TestBatchDeleteAuthNotLeaderReturnsHTTP503(t *testing.T) {
	masterKey := base64.StdEncoding.EncodeToString(make([]byte, 32))
	cfg := auth.ConfigFromValues(true, "us-east-1", 0, 0, masterKey, "root", "secret", "", 10)
	authSvc, err := auth.NewService(cfg, failingAuthStore{err: &raftmeta.NotLeaderError{LeaderID: "node-1"}})
	if err != nil {
		t.Fatalf("auth.NewService: %v", err)
	}

	h := NewHandler(nil, nil, logging.Config{}, authSvc, false)
	body := `<Delete><Object><Key>a</Key></Object><Object><Key>b</Key></Object></Delete>`
	req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:2600/my-bkt?delete", strings.NewReader(body))
	req = req.WithContext(auth.WithRequestContext(req.Context(), auth.RequestContext{
		Authenticated: true,
		AccessKeyID:   "root",
	}))
	rctx := chi.NewRouteContext()
	rctx.URLParams.Add("bucket", "my-bkt")
	req = req.WithContext(context.WithValue(req.Context(), chi.RouteCtxKey, rctx))
	rr := httptest.NewRecorder()
	h.handlePostBucket(rr, req)

	if rr.Code != http.StatusServiceUnavailable {
		t.Fatalf("batch delete auth NotLeader status = %d, want 503 (body=%s)", rr.Code, rr.Body.String())
	}
	if !strings.Contains(rr.Body.String(), "<Code>ServiceUnavailable</Code>") {
		t.Fatalf("expected S3 XML ServiceUnavailable, got %s", rr.Body.String())
	}
}
