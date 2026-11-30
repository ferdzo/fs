package api

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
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
	var gotHost, gotAuth, gotHops, gotBy, gotPath, gotBody string
	leaderSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotHost = r.Host
		gotAuth = r.Header.Get("Authorization")
		gotHops = r.Header.Get(clusterForwardedHopsHeader)
		gotBy = r.Header.Get(clusterForwardedByHeader)
		gotPath = r.URL.RequestURI()
		raw, _ := io.ReadAll(r.Body)
		gotBody = string(raw)
		w.Header().Set("ETag", `"abc123"`)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("leader-ok"))
	}))
	defer leaderSrv.Close()

	resolver := &stubLeaderResolver{
		nodeID:   "node-2",
		isLeader: false,
		leaderID: "node-1",
	}
	fwd, err := NewLeaderForwarder(resolver, map[string]string{
		"node-1": leaderSrv.URL,
		"node-2": "http://127.0.0.1:2610",
	}, nil)
	if err != nil {
		t.Fatalf("NewLeaderForwarder: %v", err)
	}

	localCalled := false
	handler := fwd.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		localCalled = true
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("local-ok"))
	}))

	// 1. Follower forwards S3 PUT preserving Host, Authorization, query, and body.
	req := httptest.NewRequest(http.MethodPut, "http://s3.example.com/my-bkt/key?partNumber=1", bytes.NewBufferString("hello-stream"))
	req.Host = "s3.example.com"
	req.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=AKIA/20261130/us-east-1/s3/aws4_request")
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

	// 2. /healthz is always served locally on a follower.
	rrHealth := httptest.NewRecorder()
	handler.ServeHTTP(rrHealth, httptest.NewRequest(http.MethodGet, "http://127.0.0.1:2610/healthz", nil))
	if !localCalled || rrHealth.Code != http.StatusOK || rrHealth.Body.String() != "local-ok" {
		t.Fatalf("/healthz was not served locally: called=%v code=%d body=%q", localCalled, rrHealth.Code, rrHealth.Body.String())
	}

	// 3. Loop guard rejects already-forwarded requests on a non-leader with 503.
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

	// 4. Admin path returns JSON 503 when no leader is elected.
	resolver.leaderID = ""
	rrAdmin := httptest.NewRecorder()
	handler.ServeHTTP(rrAdmin, httptest.NewRequest(http.MethodGet, "http://127.0.0.1:2610/_admin/v1/users", nil))
	if rrAdmin.Code != http.StatusServiceUnavailable || !strings.Contains(rrAdmin.Header().Get("Content-Type"), "application/json") {
		t.Fatalf("admin 503 response: code=%d ct=%q body=%q", rrAdmin.Code, rrAdmin.Header().Get("Content-Type"), rrAdmin.Body.String())
	}

	// 5. Leader handles requests locally.
	resolver.isLeader = true
	localCalled = false
	rrLeader := httptest.NewRecorder()
	handler.ServeHTTP(rrLeader, httptest.NewRequest(http.MethodGet, "http://127.0.0.1:2610/my-bkt/key", nil))
	if !localCalled || rrLeader.Code != http.StatusOK {
		t.Fatalf("leader did not handle locally: called=%v code=%d", localCalled, rrLeader.Code)
	}
}
