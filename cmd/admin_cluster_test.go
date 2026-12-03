package cmd

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestAdminClusterStatusCommand(t *testing.T) {
	var respPayload adminClusterStatusResponse
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/_admin/v1/cluster/status" {
			http.NotFound(w, r)
			return
		}
		if !strings.HasPrefix(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256 ") {
			http.Error(w, "missing sigv4", http.StatusForbidden)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(respPayload)
	}))
	defer srv.Close()

	runStatus := func(asJSON bool) string {
		t.Helper()
		opts := &adminOptions{
			Endpoint:  srv.URL,
			Region:    "us-east-1",
			AccessKey: "root",
			SecretKey: "secret",
			JSON:      asJSON,
		}
		cmd := newAdminClusterStatusCommand(opts)
		var out bytes.Buffer
		cmd.SetOut(&out)
		cmd.SetErr(&out)
		if err := cmd.Execute(); err != nil {
			t.Fatalf("Execute(json=%v): %v", asJSON, err)
		}
		return out.String()
	}

	// 1. Standalone disabled output.
	respPayload = adminClusterStatusResponse{Enabled: false}
	if out := runStatus(false); !strings.Contains(out, "standalone mode") {
		t.Fatalf("standalone output = %q, want standalone mode", out)
	}

	// 2. Active 3-node cluster text output.
	respPayload = adminClusterStatusResponse{
		Enabled:         true,
		Scope:           "leader",
		NodeID:          "node-1",
		State:           "Leader",
		IsLeader:        true,
		LeaderID:        "node-1",
		LeaderAddr:      "127.0.0.1:2601",
		CommitIndex:     17,
		AppliedIndex:    17,
		FSMAppliedIndex: 16,
		DataShards:      2,
		ParityShards:    1,
		Peers: []adminClusterPeerStatus{
			{ID: "node-1", HTTPAddr: "http://127.0.0.1:2600", RaftAddr: "127.0.0.1:2601", IsSelf: true, IsLeader: true},
			{ID: "node-2", HTTPAddr: "http://127.0.0.1:2610", RaftAddr: "127.0.0.1:2611"},
			{ID: "node-3", HTTPAddr: "http://127.0.0.1:2620", RaftAddr: "127.0.0.1:2621"},
		},
	}
	textOut := runStatus(false)
	for _, want := range []string{
		"scope: leader (leader-only view; follower requests forward to leader)",
		"node: node-1 (Leader)",
		"leader: node-1 (127.0.0.1:2601)",
		"raft: commit=17 dispatched=17 fsm_applied=16",
		"erasure: K=2 M=1",
		"leader (self)",
		"node-2",
		"node-3",
	} {
		if !strings.Contains(textOut, want) {
			t.Fatalf("text output missing %q:\n%s", want, textOut)
		}
	}

	// 3. JSON output round-trip.
	jsonOut := runStatus(true)
	var decoded adminClusterStatusResponse
	if err := json.Unmarshal([]byte(jsonOut), &decoded); err != nil {
		t.Fatalf("unmarshal --json output: %v\n%s", err, jsonOut)
	}
	if !decoded.Enabled || decoded.LeaderID != "node-1" || len(decoded.Peers) != 3 {
		t.Fatalf("unexpected decoded JSON status: %+v", decoded)
	}
}

func TestAdminClusterHealCommand(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/_admin/v1/cluster/heal" {
			http.NotFound(w, r)
			return
		}
		if !strings.HasPrefix(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256 ") {
			http.Error(w, "missing sigv4", http.StatusForbidden)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(adminClusterHealResponse{
			Scope:      "cluster",
			Checked:    12,
			Healthy:    10,
			Healed:     2,
			DurationMs: 45,
		})
	}))
	defer srv.Close()

	runHeal := func(asJSON bool) string {
		t.Helper()
		opts := &adminOptions{
			Endpoint:  srv.URL,
			Region:    "us-east-1",
			AccessKey: "root",
			SecretKey: "secret",
			JSON:      asJSON,
		}
		cmd := newAdminClusterHealCommand(opts)
		var out bytes.Buffer
		cmd.SetOut(&out)
		cmd.SetErr(&out)
		if err := cmd.Execute(); err != nil {
			t.Fatalf("Execute(json=%v): %v", asJSON, err)
		}
		return out.String()
	}

	textOut := runHeal(false)
	if !strings.Contains(textOut, "heal (cluster): checked=12 healthy=10 healed=2") {
		t.Fatalf("unexpected text output: %q", textOut)
	}

	jsonOut := runHeal(true)
	var decoded adminClusterHealResponse
	if err := json.Unmarshal([]byte(jsonOut), &decoded); err != nil {
		t.Fatalf("unmarshal json output: %v", err)
	}
	if decoded.Scope != "cluster" || decoded.Checked != 12 || decoded.Healed != 2 {
		t.Fatalf("unexpected decoded JSON heal report: %+v", decoded)
	}
}
