package api

import "net/http"

// ClusterPeerStatus describes one peer in the Raft cluster configuration.
type ClusterPeerStatus struct {
	ID       string `json:"id"`
	HTTPAddr string `json:"httpAddr,omitempty"`
	RaftAddr string `json:"raftAddr"`
	PeerAddr string `json:"peerAddr,omitempty"`
	IsSelf   bool   `json:"isSelf"`
	IsLeader bool   `json:"isLeader"`
}

// ClusterStatusResponse is returned by GET /_admin/v1/cluster/status.
type ClusterStatusResponse struct {
	Enabled      bool                `json:"enabled"`
	NodeID       string              `json:"nodeId,omitempty"`
	State        string              `json:"state,omitempty"`
	IsLeader     bool                `json:"isLeader"`
	LeaderID     string              `json:"leaderId,omitempty"`
	LeaderAddr   string              `json:"leaderAddr,omitempty"`
	CommitIndex  uint64              `json:"commitIndex"`
	AppliedIndex uint64              `json:"appliedIndex"`
	Fault        string              `json:"fault,omitempty"`
	DataShards   int                 `json:"dataShards,omitempty"`
	ParityShards int                 `json:"parityShards,omitempty"`
	Peers        []ClusterPeerStatus `json:"peers,omitempty"`
}

func (h *Handler) handleAdminClusterStatus(w http.ResponseWriter, r *http.Request) {
	if !h.requireBootstrapAdmin(w, r) {
		return
	}
	if h.clusterStatus == nil {
		writeJSON(w, http.StatusOK, ClusterStatusResponse{Enabled: false})
		return
	}
	writeJSON(w, http.StatusOK, h.clusterStatus())
}
