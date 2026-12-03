# fs

An experimental Object Storage written in Go that should be partially compatible with S3

## Running

Single binary, two modes:
- `fs` (no subcommand) starts the server (backward compatible)
- `fs server` starts the server explicitly
- `fs admin ...` runs admin CLI commands

Quickstart (single-node):
```bash
go build -o fs .
DATA_PATH=./data PORT=2600 ./fs
```

Docker:
```bash
docker build -t fs .
docker run --rm -p 2600:2600 -v $(pwd)/data:/data fs
```

## Features

Bucket operations:
- `PUT /{bucket}`
- `HEAD /{bucket}`
- `DELETE /{bucket}`
- `GET /` (list buckets)
- `GET /{bucket}` (ListObjectsV1)
- `GET /{bucket}?list-type=2&prefix=...` (ListObjectsV2)
- `GET /{bucket}?location` (bucket location)
- `GET /{bucket}?uploads` (list multipart uploads)
- `GET /{bucket}?versioning` (get versioning status)
- `PUT /{bucket}?versioning` (enable or suspend versioning)
- `GET /{bucket}?versions` (list object versions and delete markers)

Object operations:
- `PUT /{bucket}/{key}` (supports `If-None-Match` precondition, `x-amz-copy-source` with optional `?versionId=...`, and streaming header/trailer checksum verification for `Content-MD5` and `x-amz-checksum-{sha256,sha1,crc32,crc32c}`)
- `GET /{bucket}/{key}` (supports single-range `Range` and `?versionId=...`)
- `HEAD /{bucket}/{key}` (supports `?versionId=...`)
- `DELETE /{bucket}/{key}` (supports `?versionId=...`)

Multipart upload:
- `POST /{bucket}/{key}?uploads` (initiate)
- `PUT /{bucket}/{key}?uploadId=...&partNumber=N` (upload part)
- `GET /{bucket}/{key}?uploadId=...` (list parts)
- `POST /{bucket}/{key}?uploadId=...` (complete)
- `DELETE /{bucket}/{key}?uploadId=...` (abort)

Multi-object delete:
- `POST /{bucket}?delete` with S3-style XML body

AWS SigV4 streaming payload decoding for uploads (`aws-chunked` request bodies)

Authentication:
- AWS SigV4 request verification (header and presigned URL forms)
- Local credential/policy store in bbolt
- Bootstrap access key/secret via environment variables

Storage & Clustering:
- Single-node disk or local multi-disk Reed-Solomon erasure coding (`docs/erasure-coding.md`)
- Multi-node clustering with Raft metadata replication (`hashicorp/raft`), HMAC-authenticated peer shard transport (`/_peer/v1/*`), and transparent follower-to-leader HTTP forwarding (`docs/clustering.md`)

Admin API (JSON):
- `GET /_admin/v1/cluster/status`
- `POST /_admin/v1/cluster/heal`
- `POST /_admin/v1/gc`
- `POST /_admin/v1/users`
- `GET /_admin/v1/users`
- `GET /_admin/v1/users/{accessKeyId}`
- `PUT /_admin/v1/users/{accessKeyId}/policy`
- `PUT /_admin/v1/users/{accessKeyId}/status`
- `DELETE /_admin/v1/users/{accessKeyId}`

Admin API policy examples (SigV4):
```bash
ENDPOINT="http://localhost:2600"
REGION="us-east-1"
ADMIN_ACCESS_KEY="${FS_ROOT_USER}"
ADMIN_SECRET_KEY="${FS_ROOT_PASSWORD}"
SIGV4="aws:amz:${REGION}:s3"
```

Replace user policy with one scoped statement:
```bash
curl --aws-sigv4 "$SIGV4" \
  --user "${ADMIN_ACCESS_KEY}:${ADMIN_SECRET_KEY}" \
  -H "Content-Type: application/json" \
  -X PUT "${ENDPOINT}/_admin/v1/users/test-user/policy" \
  -d '{
    "policy": {
      "statements": [
        {
          "effect": "allow",
          "actions": ["s3:ListBucket", "s3:GetObject", "s3:PutObject", "s3:DeleteObject"],
          "bucket": "backup",
          "prefix": "restic/*"
        }
      ]
    }
  }'
```

Set multiple statements (for multiple buckets):
```bash
curl --aws-sigv4 "$SIGV4" \
  --user "${ADMIN_ACCESS_KEY}:${ADMIN_SECRET_KEY}" \
  -H "Content-Type: application/json" \
  -X PUT "${ENDPOINT}/_admin/v1/users/test-user/policy" \
  -d '{
    "policy": {
      "statements": [
        {
          "effect": "allow",
          "actions": ["s3:ListBucket", "s3:GetObject"],
          "bucket": "test-bucket",
          "prefix": "*"
        },
        {
          "effect": "allow",
          "actions": ["s3:ListBucket", "s3:GetObject", "s3:PutObject", "s3:DeleteObject"],
          "bucket": "test-bucket-2",
          "prefix": "*"
        }
      ]
    }
  }'
```

Admin CLI:
- `fs admin user create --access-key backup-user --role readwrite`
- `fs admin user list`
- `fs admin user get backup-user`
- `fs admin user set-status backup-user --status disabled`
- `fs admin user set-role backup-user --role readonly --bucket backup-bucket --prefix restic/`
- `fs admin user set-role backup-user --role readwrite --bucket backups-2` (appends another statement)
- `fs admin user remove-role backup-user --role readonly --bucket backup-bucket --prefix restic/`
- `fs admin user set-role backup-user --role admin --replace` (replaces all statements)
- `fs admin user delete backup-user`
- `fs admin snapshot create --data-path /var/lib/fs --out /backup/fs-20260311.tar.gz`
- `fs admin snapshot inspect --file /backup/fs-20260311.tar.gz`
- `fs admin snapshot restore --file /backup/fs-20260311.tar.gz --data-path /var/lib/fs --force`
- `fs admin erasure status --paths /mnt/d0,/mnt/d1,... --metadata-db /var/lib/fs/metadata.db`
- `fs admin erasure heal --paths /mnt/d0,/mnt/d1,...`
- `fs admin erasure recover --paths /mnt/d0,/mnt/d4,... --metadata-db /var/lib/fs/metadata.db --bucket <b> --key <k> --out <file>`
- `fs admin cluster status`
- `fs admin cluster heal`
- `fs admin diag health`
- `fs admin diag version`

## Auth Setup

Required when `FS_AUTH_ENABLED=true`:
- `FS_MASTER_KEY` must be base64 for 32 decoded bytes (AES-256 key), e.g. `openssl rand -base64 32`
- `FS_ROOT_USER` and `FS_ROOT_PASSWORD` define initial credentials
- `ADMIN_API_ENABLED=true` enables `/_admin/v1/*` routes (bootstrap key only)

Upload limits & timeouts:
- `FS_MAX_OBJECT_UPLOAD_BYTES` limits object PUT payloads, multipart upload parts, and completed multipart object size (default 5 GiB).
- `FS_BODY_READ_TIMEOUT_SECONDS` sets the idle deadline between request-body reads (default 60s; `0` disables).

Reference: `auth/README.md`

## Cluster Setup

To run a multi-node cluster (`hashicorp/raft` metadata + distributed Reed-Solomon erasure coding + follower-to-leader forwarding), set:
- `FS_CLUSTER_ENABLED=true` (auto-defaults `FS_STORAGE_BACKEND=erasure`)
- `FS_CLUSTER_NODE_ID`, `FS_CLUSTER_SECRET`, `FS_CLUSTER_RAFT_BIND`, `FS_CLUSTER_BOOTSTRAP=true`
- `FS_CLUSTER_PEERS` (`id=http_url@raft_addr[@peer_url],...`, count must equal `FS_ERASURE_DATA_SHARDS + FS_ERASURE_PARITY_SHARDS`)
- `FS_ERASURE_DATA_SHARDS` / `FS_ERASURE_PARITY_SHARDS` (e.g. `2` / `1` for 3 nodes, `4` / `2` for 6 nodes)

Full architecture, env reference, and 3-node quickstart: `docs/clustering.md`

Additional docs:
- Clustering, Raft & distributed erasure guide: `docs/clustering.md`
- Admin OpenAPI spec: `docs/admin-api-openapi.yaml`
- S3 compatibility matrix: `docs/s3-compatibility.md`
- Erasure coding & recovery guide: `docs/erasure-coding.md`

CLI credential/env resolution for `fs admin`:
- Flags: `--access-key`, `--secret-key`, `--endpoint`, `--region`
- Env fallback:
  - `FS_ROOT_USER` / `FS_ROOT_PASSWORD` (same defaults as server bootstrap)
  - `FSCLI_ACCESS_KEY` / `FSCLI_SECRET_KEY`
  - `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY`
  - `FSCLI_ENDPOINT` (fallback to `ADDRESS` + `PORT`, then `http://localhost:2600`)
  - `FSCLI_REGION` (fallback `FS_AUTH_REGION`, default `us-east-1`)

Note:
- `fs admin snapshot ...` commands operate locally on filesystem paths and do not require endpoint or auth credentials.

Health & Metrics:
- `GET /healthz`, `HEAD /healthz` (on the S3 listener, unauthenticated)
- `GET /metrics`, `HEAD /metrics` (Prometheus exposition format on dedicated listener `METRICS_ADDRESS`:`METRICS_PORT`, default `127.0.0.1:9091`; set `METRICS_PORT=0` to disable)

## Limitations

- Not full S3 API coverage.
- No lifecycle policies, replication, object lock, SSE, ACLs, or tagging.
- Cluster garbage collection is currently disabled (`ErrClusterGCDisabled`) until term-fenced cluster GC is implemented.
- Error and edge-case behavior is still being refined for client compatibility.

## License

MIT License
