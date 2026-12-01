package api

import (
	"encoding/base64"
	"encoding/json"
	"fs/auth"
	"fs/logging"
	"fs/metadata"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
)

func TestHandleAdminClusterStatus(t *testing.T) {
	mh, err := metadata.NewMetadataHandler(filepath.Join(t.TempDir(), "metadata.db"))
	if err != nil {
		t.Fatalf("NewMetadataHandler: %v", err)
	}
	defer func() { _ = mh.Close() }()

	masterKey := base64.StdEncoding.EncodeToString(make([]byte, 32))
	cfg := auth.ConfigFromValues(true, "us-east-1", 0, 0, masterKey, "root-admin", "root-secret", "", 0)
	authSvc, err := auth.NewService(cfg, mh)
	if err != nil {
		t.Fatalf("auth.NewService: %v", err)
	}

	h := NewHandler(nil, nil, logging.Config{}, authSvc, true)

	// 1. Unauthenticated request must be rejected with 403.
	rrUnauth := httptest.NewRecorder()
	reqUnauth := httptest.NewRequest(http.MethodGet, "/_admin/v1/cluster/status", nil)
	h.handleAdminClusterStatus(rrUnauth, reqUnauth)
	if rrUnauth.Code != http.StatusForbidden {
		t.Fatalf("unauthenticated status = %d, want 403", rrUnauth.Code)
	}

	// Helper to inject authenticated bootstrap admin context.
	adminReq := func() *http.Request {
		req := httptest.NewRequest(http.MethodGet, "/_admin/v1/cluster/status", nil)
		ctx := auth.WithRequestContext(req.Context(), auth.RequestContext{
			Authenticated: true,
			AccessKeyID:   "root-admin",
		})
		return req.WithContext(ctx)
	}

	// 2. Standalone mode returns enabled: false.
	rrStandalone := httptest.NewRecorder()
	h.handleAdminClusterStatus(rrStandalone, adminReq())
	if rrStandalone.Code != http.StatusOK {
		t.Fatalf("standalone status = %d, want 200", rrStandalone.Code)
	}
	var gotStandalone ClusterStatusResponse
	if err := json.Unmarshal(rrStandalone.Body.Bytes(), &gotStandalone); err != nil {
		t.Fatalf("decode standalone response: %v", err)
	}
	if gotStandalone.Enabled {
		t.Fatalf("standalone Enabled = true, want false")
	}

	// 3. Cluster mode returns full provider snapshot.
	h.SetClusterStatusProvider(func() ClusterStatusResponse {
		return ClusterStatusResponse{
			Enabled:      true,
			NodeID:       "node-1",
			State:        "Leader",
			IsLeader:     true,
			LeaderID:     "node-1",
			LeaderAddr:   "127.0.0.1:2601",
			CommitIndex:  42,
			AppliedIndex: 42,
			DataShards:   2,
			ParityShards: 1,
			Peers: []ClusterPeerStatus{
				{ID: "node-1", HTTPAddr: "http://127.0.0.1:2600", RaftAddr: "127.0.0.1:2601", IsSelf: true, IsLeader: true},
				{ID: "node-2", HTTPAddr: "http://127.0.0.1:2610", RaftAddr: "127.0.0.1:2611"},
				{ID: "node-3", HTTPAddr: "http://127.0.0.1:2620", RaftAddr: "127.0.0.1:2621"},
			},
		}
	})

	rrCluster := httptest.NewRecorder()
	h.handleAdminClusterStatus(rrCluster, adminReq())
	if rrCluster.Code != http.StatusOK {
		t.Fatalf("cluster status = %d, want 200", rrCluster.Code)
	}
	var gotCluster ClusterStatusResponse
	if err := json.Unmarshal(rrCluster.Body.Bytes(), &gotCluster); err != nil {
		t.Fatalf("decode cluster response: %v", err)
	}
	if !gotCluster.Enabled || gotCluster.NodeID != "node-1" || gotCluster.CommitIndex != 42 || len(gotCluster.Peers) != 3 {
		t.Fatalf("unexpected cluster status: %+v", gotCluster)
	}
}
