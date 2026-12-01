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

// ErrFSMFaulted is returned when the local Raft state machine encountered a
// non-deterministic storage failure and the replica was taken out of service.
var ErrFSMFaulted = errors.New("raft state machine faulted")

// ErrInconsistentRaftState is returned when metadata.db already contains
// applied Raft entries (applied_index > 0) while the Raft log/snapshot store
// is empty, which would cause bootstrap/replay to silently skip writes.
var ErrInconsistentRaftState = errors.New("inconsistent raft state")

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
