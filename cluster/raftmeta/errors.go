package raftmeta

import (
	"errors"
	"fmt"
)

// ErrNotLeader is returned (often wrapped in *NotLeaderError) when a write or
// linearizable read is issued to a Raft follower or candidate.
var ErrNotLeader = errors.New("raft node is not leader")

// ErrClosed is returned when operations are attempted on a closed store.
var ErrClosed = errors.New("raft metadata store is closed")

// NotLeaderError reports that the local node is not currently the Raft leader
// and includes the best-known leader ID and address when available.
type NotLeaderError struct {
	LeaderID   string
	LeaderAddr string
}

func (e *NotLeaderError) Error() string {
	if e.LeaderAddr != "" {
		return fmt.Sprintf("%s (leader=%s addr=%s)", ErrNotLeader, e.LeaderID, e.LeaderAddr)
	}
	return ErrNotLeader.Error()
}

func (e *NotLeaderError) Unwrap() error {
	return ErrNotLeader
}
