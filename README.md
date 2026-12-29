# Nodaric

Nodaric is a peer-to-peer object storage cluster written in Rust. Independent
nodes join together into one cluster and make their storage available through
an S3-compatible API. There is no central controller: every node can hold
metadata and data, and a cluster needs at least 3 nodes.

```mermaid
flowchart TB
    subgraph CLUSTER["One cluster — equal peers, no central controller"]
        N1["Node 1<br/>S3 gateway · metadata · chunks · membership"]
        N2["Node 2<br/>S3 gateway · metadata · chunks · membership"]
        N3["Node 3<br/>S3 gateway · metadata · chunks · membership"]
        N1 -- "membership gossip" --- N2
        N2 -- "data + rebuild traffic" --- N3
        N3 -- "requests forwarded" --- N1
    end
    AWS["aws cli"] --> N1
    RC["rclone"] --> N2
    RS["restic · s3fs"] --> N3
```

*Equal peers replace a central server: any node accepts any client, nodes join
with a signed token, gossip keeps membership alive.*

## Features

- S3-compatible API: SigV4 authentication, buckets, object put/get/head/delete/
  copy (with range reads), ListObjectsV2 with prefix and delimiter, multipart
  uploads.
- Strong consistency per object: metadata lives in Raft groups; a write commits
  when a majority confirms, and the client only gets an answer after every copy
  confirmed (all replicas, or all EC shards for object data).
- Ordered keyspace: prefix scans hit one range shard, not the whole cluster.
- Data plane: object data is stored as content-addressed (BLAKE3) chunks of
  16 MiB. Each bucket carries a data-protection mode: EC(2,1) erasure coding
  by default (1.5x overhead — double the usable capacity on a 3-node cluster),
  replication (factor >= 3) as the explicit opt-in.
- Membership gossip (Cyclon peer sampling + T-Man ring topology) with failure
  detection and a dead-node cache.
- Web UI per node behind an admin login: cluster status, bucket management,
  file browser with upload, download and delete.
- Proven with real clients: aws cli, rclone, restic (backup and restore), s3fs.

## Architecture

Every node runs as one process with four duties: the S3 gateway, the metadata
service, the chunk service, and membership. Metadata keys (`<bucket>/<path>`)
live in an ordered keyspace that is cut into range shards; each shard is its
own Raft group with three replicas, and the shard map itself lives in a
separate Raft group so joins and shard cuts only become visible after commit.
Object data is cut into 16-MiB chunks stored as files named by their BLAKE3
hash; the ordered chunk list is itself an immutable manifest chunk, so object
registers stay small even for large objects. Writes answer only after all
replicas fsync-confirmed; with too few reachable nodes, reads stay possible
and writes answer 503 instead of under-replicating.

```mermaid
flowchart LR
    OBJ["Object<br/>photos/holiday.jpg"] --> FRAG["Fragment ≤ 16 MiB"]
    FRAG -- "EC(2,1): split + XOR parity" --- D1["Node 1<br/>data shard 1"]
    FRAG -- "data" --- D2["Node 2<br/>data shard 2"]
    FRAG -- "parity" --- P1["Node 3<br/>parity shard"]
```

*Default protection: 2 data + 1 parity shard on three disjoint nodes — 1.5x
storage, double the usable capacity. Lose any one node and the object stays
readable. Replication (factor >= 3) is the explicit opt-in.*

| Crate | Role |
|---|---|
| `nodaric-core` | Core types: configuration, node identity, join tokens |
| `nodaric-membership` | Peer sampling (Cyclon), ring order (T-Man), failure detection |
| `nodaric-config` | Authoritative members and shard boundaries, its own Raft group |
| `nodaric-raftbase` | Shared openraft base: node ids, log store, HTTP transport |
| `nodaric-store` | Embedded redb storage for the metadata tables |
| `nodaric-meta` | Metadata layer: one Raft group per range shard, object registers, manifests |
| `nodaric-data` | Content layer: BLAKE3 chunks on disk, rebuild pipeline |
| `nodaric-s3` | S3 surface: SigV4, users, buckets, objects, multipart |
| `nodaric-node` | Node composition: HTTP servers, runtime, CLI, UI serving |

## Quickstart

Toolchain: Rust stable (pinned by `rust-toolchain.toml`). Build the node:

```
cargo build -p nodaric-node
```

Start a local 3-node cluster:

```
./scripts/dev-cluster.sh          # state in .dev-cluster/, logs in .dev-cluster/logs/
./scripts/dev-cluster.sh --reset  # delete state and start fresh
```

Ctrl-C stops the cluster; the state stays and is reused on the next start.
Ports: node RPC 9101–9103, web UI 8091–8093, S3 API 9001–9003.

Useful CLI commands (binary: `target/debug/nodaric-node`):

```
# Cluster status (writable, members, shards)
nodaric-node status --addr 127.0.0.1:9101

# Create an S3 user (the secret prints exactly once)
nodaric-node s3-user create --addr 127.0.0.1:9101 --secret <raft-secret>

# Create a bucket
nodaric-node bucket create --addr 127.0.0.1:9101 --secret <raft-secret> --name photos

# Store object metadata and list a bucket
nodaric-node meta put --addr 127.0.0.1:9101 --bucket photos --path a.txt --data-file a.txt
nodaric-node meta list --addr 127.0.0.1:9101 --bucket photos
```

The raft secret is the hex string in `.dev-cluster/raft.secret`. Full
operation guide (join tokens, admin tokens, replica replacement, crash
matrix): `docs/runbook-dev-cluster.md`.

## Client compatibility

Proven by the acceptance suites in `scripts/tests/`, each against a real dev
cluster:

- **aws cli** (`s3_clients.sh`): small file, 50-MiB multipart upload, list, delete.
- **rclone** (`s3_clients.sh`): copy a directory tree, list, bulk delete.
- **s3fs** (`s3_clients.sh`): mount a bucket, list it, write and read back a
  3-MiB file (md5-checked); skipped when FUSE is unavailable.
- **restic** (`restic_e2e.sh`): backup of a home tree (~50,000 small files) and
  a 300-MiB file, restore byte-identical, `restic check`, parallel-lock attempt.

Every client also reads and writes through node-2 and node-3, proving request
forwarding.

## Testing

- Rust workspace: `cargo test --workspace` — 415 tests, including three-node
  E2E in one process (no Docker needed).
- Web UI: `cd ui && npx vitest run` — 32 tests.
- Bash suites (boot a real cluster): `bash scripts/tests/cli_meta_roundtrip.sh`,
  `bash scripts/tests/s3_clients.sh`, `bash scripts/tests/restic_e2e.sh`.

## Limits

- LAN or data centre only: single-digit-millisecond latencies, all nodes
  trusted. No TLS and no IAM in version 1 — documented choices.
- Single region: no multi-region or geo-replication in version 1.
- restic: backup and restore are supported; `prune`, `forget` and lifecycle
  are non-goals.
- Objects up to 16 MiB are stored whole; larger objects are cut into 16-MiB
  chunks.

## License

MIT — see `LICENSE`.

## Documentation map

Current system docs:
- `docs/design.md` — system design: goals, architecture, decisions (EC(2,1) default).
- `docs/design-ec-hybrid.md` — EC(2,1) erasure coding, the default data protection.
- `docs/runbook-dev-cluster.md` — operations runbook for the dev cluster.
- `docs/spec/README.md` — the specification (planned index; no spec docs yet).

Historical wave designs (point-in-time records; status lines say Implemented):
- `docs/design-plan2-metadata.md` — metadata plane.
- `docs/design-plan3-object-s3-rebuild.md` — data plane, S3 surface, rebuild.
- `docs/design-plan4-admin-ui.md` — admin UI write surface.
- `docs/design-plan5-restic-maintenance.md` — restic compatibility + maintenance.
- `docs/design-plan6-english-public.md` — simple English, public preparation.
- `docs/design-user-management.md` — admin UI user management.
- `docs/design-tabler-ui.md` — Tabler UI redesign.
- `docs/design-admin-ui-observability.md` — dashboard, metrics, logs.
- `docs/design-status-indicator.md` — writability status indicator.

Reference and ledger:
- `docs/plan4-backlog.md` — backlog ledger with done pointers.
- `docs/review-2026-12-01.md` — design review snapshot (2026-12-01).
- `docs/publishing.md` — repo publishing / migration guide.
- `docs/references.bib` — bibliographic references cited from `design.md`.
- `docs/todo.md` — deferred ideas.
