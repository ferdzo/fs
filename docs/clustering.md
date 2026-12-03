# Clustering, Raft Metadata, and Distributed Erasure Coding

`fs` supports multi-node clustering by splitting state into two independent planes:

- **Metadata plane (Raft + bbolt):** Replicates buckets, object manifests, versions, multipart uploads, and auth users/policies across all nodes via `hashicorp/raft`. Object bytes never go through Raft.
- **Data plane (Reed-Solomon erasure coding + peer HTTP):** Stripes each object chunk into `K` data + `M` parity shards across all `K + M` nodes over HMAC-authenticated `/_peer/v1/*` endpoints.

---

## How It Works

```mermaid
flowchart LR
    C[S3 / Admin Client] --> N[Any Cluster Node]
    N -->|Follower| F[Reverse Proxy<br/>preserves Host & SigV4<br/>+ signed client IP]
    F --> L[Raft Leader]
    N -->|Leader| L

    L -->|1. Push K+M shards<br/>HMAC /_peer/v1/shards| S1[(Node 1 shards)]
    L -->|1. Push K+M shards| S2[(Node 2 shards)]
    L -->|1. Push K+M shards| S3[(Node 3 shards)]

    L -->|2. Commit manifest<br/>Raft AppendEntries| R1[(Node 1 metadata.db)]
    L -->|2. Commit manifest| R2[(Node 2 metadata.db)]
    L -->|2. Commit manifest| R3[(Node 3 metadata.db)]
```

### Raft Metadata Plane (`cluster/raftmeta`)

- **Deterministic state machine:** Every metadata/auth write is encoded as a versioned command (`v1` JSON) with explicit UTC timestamps and IDs, replicated through Raft, and applied identically to each node's local `bbolt` `metadata.db`.
- **Atomic `applied_index`:** Each state mutation and its Raft log index are committed in a single `bbolt` transaction so restart replay is idempotent (chunk refcounts and version sequences are never double-applied).
- **Linearizable leader reads:** Reads verify leadership and wait on a term-scoped Raft `Barrier` so a newly elected leader (including `A -> B -> A` re-elections) never serves stale state before its FSM catches up.
- **Snapshots:** Raft snapshots spool a consistent MVCC copy of `metadata.db` to a temp file and immediately release the `bbolt` read transaction so slow snapshot sinks never stall writes or reads.
- **Fail-stop storage safety:** Deterministic rejections (e.g. `ErrBucketAlreadyExists`, `ErrPreconditionFailed`) advance `applied_index` identically on every replica. Local storage/I/O failures fault the FSM (`ErrFSMFaulted`) and shut down the replica so it cannot be promoted with incomplete state.
- **Inconsistent state guard:** Startup refuses to boot (`ErrInconsistentRaftState`) if `metadata.db` has an `applied_index` ahead of both the local Raft log and newest snapshot.

### Distributed Erasure Coding (`storage`)

- Each chunk is split into **`K` data shards** and **`M` parity shards** (`K + M == len(FS_CLUSTER_PEERS)`), with one shard per node:
  - **3 nodes (`K=2, M=1`):** 1.5x storage overhead, survives losing any **1** node.
  - **6 nodes (`K=4, M=2`):** 1.5x storage overhead, survives losing any **2** nodes.
- **Reads & auto-heal:** On `GET`, the leader pulls shards in parallel (with hedged parity reads if a peer is slow). If up to `M` shards are missing or corrupt, the chunk is reconstructed in memory and damaged shards are repaired asynchronously when `FS_ERASURE_AUTO_HEAL=true`.
- **Peer authentication:** All `/_peer/v1/*` requests are signed with HMAC-SHA256 using `FS_CLUSTER_SECRET`.

### Transparent Follower Forwarding (`api`)

- Clients can send S3 and `/_admin/v1/*` requests to **any** node.
- Followers stream requests directly to the current Raft leader while preserving `Host`, `Authorization`, and `Expect: 100-continue` headers so AWS SigV4 signatures remain valid.
- The original client IP is forwarded via HMAC-signed peer headers and restored on the leader before logging and failed-auth rate limiting; untrusted client headers are stripped.
- `/healthz` is always answered locally (`200 ok` on healthy leader and followers; `503` if the local FSM faulted).
- During leader election or failover, requests return `503 ServiceUnavailable` with `Retry-After: 1` (never `403`).

---

## Configuration

Setting `FS_CLUSTER_ENABLED=true` automatically defaults `FS_STORAGE_BACKEND` to `erasure`.

| Variable | Required | Default | Description |
| :--- | :--- | :--- | :--- |
| `FS_CLUSTER_ENABLED` | Yes | `false` | Enables multi-node Raft + peer erasure cluster mode. |
| `FS_CLUSTER_NODE_ID` | Yes | — | Unique Raft node ID (must appear in `FS_CLUSTER_PEERS`). |
| `FS_CLUSTER_SECRET` | Yes | — | Shared secret for HMAC-authenticated `/_peer/v1/*` RPCs and forwarded client IP signing. |
| `FS_CLUSTER_RAFT_BIND` | Yes | — | Local `host:port` for Raft TCP transport (e.g. `127.0.0.1:2601`). |
| `FS_CLUSTER_RAFT_ADVERTISE` | No | `FS_CLUSTER_RAFT_BIND` | Advertised Raft `host:port` reachable by peers. |
| `FS_CLUSTER_PEER_BIND` | No | *(shared S3 port)* | Optional dedicated `host:port` for `/_peer/v1/*` shard RPCs. When set, the node's entry in `FS_CLUSTER_PEERS` must include `@peer_url`. |
| `FS_CLUSTER_BOOTSTRAP` | No | `false` | Bootstraps a new cluster before starting network replication when no existing Raft state is present. Safe to leave `true` across restarts. |
| `FS_CLUSTER_PEERS` | Yes | — | Comma-separated peer list: `id=http_url@raft_addr[@peer_url]`. Count must equal `K + M`. |
| `FS_ERASURE_DATA_SHARDS` | Yes* | `4` | Data shards `K` (`2` for a 3-node cluster). |
| `FS_ERASURE_PARITY_SHARDS` | Yes* | `2` | Parity shards `M` (`1` for a 3-node cluster). |
| `FS_CLUSTER_PEER_TIMEOUT_MS` | No | `5000` | Per-shard peer RPC timeout (`100`–`60000` ms). |
| `FS_CLUSTER_RAFT_APPLY_TIMEOUT_MS` | No | `10000` | Raft apply/barrier timeout (`500`–`60000` ms). |
| `FS_CLUSTER_FORWARD_TIMEOUT_SECONDS` | No | `30` | Leader response-header timeout for forwarded requests (`1`–`3600` s; does not bound streaming upload duration). |
| `FS_CLUSTER_HEAL_ENABLED` | No | `true` | Enables pull-based background local shard healing on every node. |
| `FS_CLUSTER_HEAL_INTERVAL_SECONDS` | No | `300` | Interval between background heal sweeps (`1`–`86400` s). |
| `FS_CLUSTER_HEAL_STARTUP_DELAY_SECONDS` | No | `10` | Delay before the initial heal pass on startup (`0`–`3600` s). |
| `FS_CLUSTER_HEAL_WORKERS` | No | `2` | Max concurrent chunk heal workers per node (`1`–`32`). |
| `FS_CLUSTER_HEAL_RATE_LIMIT` | No | `20` | Max chunks checked/healed per second (`0` = unlimited, max `10000`). |
| `FS_CLUSTER_HEAL_VERIFY` | No | `false` | When `true`, reads and CRC-verifies existing local shards during background passes (instead of fast `stat` missing-shard checks). |

---

## Quickstart: 3-Node Local Cluster (`K=2, M=1`)

Use disk-backed paths (such as `/var/tmp`) rather than RAM-backed `/tmp` `tmpfs`:

```bash
go build -o /tmp/fs .
export MASTER_KEY=$(openssl rand -base64 32)
export PEERS="node-1=http://127.0.0.1:2600@127.0.0.1:2601,node-2=http://127.0.0.1:2610@127.0.0.1:2611,node-3=http://127.0.0.1:2620@127.0.0.1:2621"

for i in 1 2 3; do
  HTTP_PORT=$((2590 + i * 10))
  RAFT_PORT=$((2591 + i * 10))
  DATA_PATH=/var/tmp/fs-n$i PORT=$HTTP_PORT METRICS_PORT=0 LOG_LEVEL=info \
    FS_AUTH_ENABLED=true FS_MASTER_KEY="$MASTER_KEY" FS_ROOT_USER=admin FS_ROOT_PASSWORD=supersecret \
    ADMIN_API_ENABLED=true \
    FS_CLUSTER_ENABLED=true FS_CLUSTER_NODE_ID=node-$i FS_CLUSTER_SECRET=dev-cluster-secret \
    FS_CLUSTER_RAFT_BIND=127.0.0.1:$RAFT_PORT FS_CLUSTER_BOOTSTRAP=true FS_CLUSTER_PEERS="$PEERS" \
    FS_ERASURE_DATA_SHARDS=2 FS_ERASURE_PARITY_SHARDS=1 \
    /tmp/fs > /var/tmp/fs-n$i.log 2>&1 &
done
```

Check cluster status or trigger an on-demand cluster-wide heal pass from any node:

```bash
/tmp/fs admin cluster status \
  --endpoint http://127.0.0.1:2610 \
  --access-key admin --secret-key supersecret

/tmp/fs admin cluster heal \
  --endpoint http://127.0.0.1:2610 \
  --access-key admin --secret-key supersecret
```

`GET /_admin/v1/cluster/status` is a **leader-scoped** view (follower requests forward to the leader) and reports `commitIndex`, `appliedIndex` (Raft dispatch), `fsmAppliedIndex` (durable `metadata.db` commit), erasure geometry, and peer membership.

---

## Current Operational Notes

- **Cluster GC:** Background and manual `/_admin/v1/gc` are currently disabled in cluster mode (`ErrClusterGCDisabled`) until term-fenced cluster GC is implemented, preventing an old leader's GC sweep from racing a new leader's writes.
- **Forwarding timeout semantics:** A `503` returned after `FS_CLUSTER_FORWARD_TIMEOUT_SECONDS` or a leader disconnect does not guarantee the leader did not commit the write.
- **Recovery:** If a node's `raft.db` is lost or rolled back behind `metadata.db`, startup fails closed with `ErrInconsistentRaftState` until explicitly recovered.
