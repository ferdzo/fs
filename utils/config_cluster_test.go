package utils

import (
	"strings"
	"testing"
)

func TestParseClusterPeers(t *testing.T) {
	peers, err := ParseClusterPeers("node-1=http://10.0.0.1:2600/@10.0.0.1:2601, node-2=http://10.0.0.2:2600@10.0.0.2:2601@http://10.0.0.2:2602/")
	if err != nil {
		t.Fatalf("ParseClusterPeers: %v", err)
	}
	if len(peers) != 2 {
		t.Fatalf("len(peers) = %d, want 2", len(peers))
	}
	if peers[0].ID != "node-1" || peers[0].HTTPAddr != "http://10.0.0.1:2600" || peers[0].RaftAddr != "10.0.0.1:2601" || peers[0].EffectivePeerAddr() != "http://10.0.0.1:2600" {
		t.Fatalf("unexpected peer[0]: %+v", peers[0])
	}
	if peers[1].ID != "node-2" || peers[1].HTTPAddr != "http://10.0.0.2:2600" || peers[1].RaftAddr != "10.0.0.2:2601" || peers[1].EffectivePeerAddr() != "http://10.0.0.2:2602" {
		t.Fatalf("unexpected peer[1]: %+v", peers[1])
	}

	for _, bad := range []string{
		"missing-equals",
		"=http://10.0.0.1:2600@10.0.0.1:2601",
		"node-1=http://10.0.0.1:2600",
		"node-1=http://10.0.0.1:2600@10.0.0.1:2601@a@b",
	} {
		if _, err := ParseClusterPeers(bad); err == nil {
			t.Fatalf("ParseClusterPeers(%q) succeeded, want error", bad)
		}
	}
}

func TestValidateCluster(t *testing.T) {
	validCfg := func() *Config {
		return &Config{
			StorageBackend:      "erasure",
			ErasureDataShards:   2,
			ErasureParityShards: 1,
			ClusterEnabled:      true,
			ClusterNodeID:       "node-1",
			ClusterSecret:       "super-secret",
			ClusterRaftBind:     "127.0.0.1:2601",
			ClusterBootstrap:    true,
			ClusterPeers: []ClusterPeer{
				{ID: "node-1", HTTPAddr: "http://127.0.0.1:2600", RaftAddr: "127.0.0.1:2601"},
				{ID: "node-2", HTTPAddr: "http://127.0.0.1:2610", RaftAddr: "127.0.0.1:2611"},
				{ID: "node-3", HTTPAddr: "http://127.0.0.1:2620", RaftAddr: "127.0.0.1:2621"},
			},
		}
	}

	if err := (&Config{ClusterEnabled: false}).ValidateCluster(); err != nil {
		t.Fatalf("disabled cluster config returned error: %v", err)
	}
	if err := validCfg().ValidateCluster(); err != nil {
		t.Fatalf("valid cluster config failed: %v", err)
	}

	cases := []struct {
		name   string
		mutate func(*Config)
		want   string
	}{
		{"missing node id", func(c *Config) { c.ClusterNodeID = "" }, "FS_CLUSTER_NODE_ID"},
		{"missing secret", func(c *Config) { c.ClusterSecret = "" }, "FS_CLUSTER_SECRET"},
		{"missing raft bind", func(c *Config) { c.ClusterRaftBind = "" }, "FS_CLUSTER_RAFT_BIND"},
		{"bad raft bind", func(c *Config) { c.ClusterRaftBind = "not-host-port" }, "FS_CLUSTER_RAFT_BIND"},
		{"bad advertise", func(c *Config) { c.ClusterRaftAdvertise = "bad" }, "FS_CLUSTER_RAFT_ADVERTISE"},
		{"bad peer bind", func(c *Config) { c.ClusterPeerBind = "bad" }, "FS_CLUSTER_PEER_BIND"},
		{"peer bind missing advertised peer url", func(c *Config) { c.ClusterPeerBind = "127.0.0.1:2602" }, "explicit peer shard URL"},
		{"disk backend rejected", func(c *Config) { c.StorageBackend = "disk" }, "erasure"},
		{"missing peers", func(c *Config) { c.ClusterPeers = nil }, "FS_CLUSTER_PEERS"},
		{"duplicate peer id", func(c *Config) { c.ClusterPeers[2].ID = "node-1" }, "duplicate"},
		{"self missing", func(c *Config) { c.ClusterNodeID = "node-99" }, "must appear"},
		{"shard geometry mismatch", func(c *Config) { c.ErasureDataShards = 4; c.ErasureParityShards = 2 }, "must equal"},
		{"bad peer http url", func(c *Config) { c.ClusterPeers[1].HTTPAddr = "ftp://127.0.0.1:2610" }, "HTTP address"},
		{"bad peer raft addr", func(c *Config) { c.ClusterPeers[1].RaftAddr = "bad" }, "Raft address"},
		{"bad peer shard url", func(c *Config) { c.ClusterPeers[1].PeerAddr = "not-a-url" }, "peer shard URL"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := validCfg()
			tc.mutate(cfg)
			err := cfg.ValidateCluster()
			if err == nil {
				t.Fatalf("ValidateCluster() = nil, want error containing %q", tc.want)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("ValidateCluster() = %q, want substring %q", err.Error(), tc.want)
			}
		})
	}
}

func TestNewConfigClusterDefaultsToErasure(t *testing.T) {
	t.Setenv("FS_CLUSTER_ENABLED", "true")
	t.Setenv("FS_STORAGE_BACKEND", "")
	cfg := NewConfig()
	if !cfg.ClusterEnabled {
		t.Fatal("ClusterEnabled = false, want true")
	}
	if cfg.StorageBackend != "erasure" {
		t.Fatalf("StorageBackend = %q, want erasure", cfg.StorageBackend)
	}
}
