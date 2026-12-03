package api

import (
	"context"
	"fs/cluster/healer"
	"net/http"
)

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
// In cluster mode this is a leader-scoped view (requests sent to followers are
// forwarded to the Raft leader). AppliedIndex reports Raft's dispatch index,
// while FSMAppliedIndex reports the highest log index durably committed by the
// metadata state machine.
type ClusterStatusResponse struct {
	Enabled         bool                `json:"enabled"`
	Scope           string              `json:"scope,omitempty"`
	NodeID          string              `json:"nodeId,omitempty"`
	State           string              `json:"state,omitempty"`
	IsLeader        bool                `json:"isLeader"`
	LeaderID        string              `json:"leaderId,omitempty"`
	LeaderAddr      string              `json:"leaderAddr,omitempty"`
	CommitIndex     uint64              `json:"commitIndex"`
	AppliedIndex    uint64              `json:"appliedIndex"`
	FSMAppliedIndex uint64              `json:"fsmAppliedIndex"`
	Fault           string              `json:"fault,omitempty"`
	DataShards      int                 `json:"dataShards,omitempty"`
	ParityShards    int                 `json:"parityShards,omitempty"`
	Peers           []ClusterPeerStatus `json:"peers,omitempty"`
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

func (h *Handler) handleAdminClusterHeal(w http.ResponseWriter, r *http.Request) {
	if !h.requireBootstrapAdmin(w, r) {
		return
	}
	if h.clusterHeal == nil {
		writeAdminError(w, r, http.StatusBadRequest, "ClusterNotEnabled", "cluster healing is only available in cluster mode")
		return
	}
	report, err := h.clusterHeal(r.Context())
	if err != nil {
		writeAdminError(w, r, http.StatusInternalServerError, "InternalError", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, report)
}

// ClusterHealRunner triggers a bounded cluster-wide heal pass.
type ClusterHealRunner func(ctx context.Context) (*healer.Report, error)
