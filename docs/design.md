# Nodaric — Design

- **Status:** Current — describes the system as of the EC(2,1) wave
- **Date:** 2026-12-01 (initial) · last updated 2026-12-26
- **Scope:** project (not a small change)

## Purpose and why

Nodaric is a peer-to-peer storage cluster. Independent nodes join together into one
union and make their storage available to users through an S3-compatible API.

The trigger is concrete: from the operator's point of view MinIO is no longer
developed, and Ceph is too complex to operate and scales badly in his experience.
A new, smaller implementation should therefore emerge that takes the P2P approach
seriously: no central controller, no shared-nothing monolith, but a cluster of
equal nodes with clear membership.

The implementation in Rust serves two goals: performance and storage safety.

### Boundary against existing systems

MinIO is archived (GitHub API: `archived: true`, last push 24.04.2026). Ceph is too
complex to operate. Garage is technically the closest, but built for geo-distribution:
eventual consistency and CRDTs instead of consensus. Its documented limits are exactly
the points Nodaric should solve differently:

- Metadata performance collapses at about 10 million objects.
- Large objects create O(n²) metadata paths, because the block list lives per object.
- No conditional writes, no `CreateBucket` serialization.
- One shared replication factor for metadata and data.
- 256 partitions limit distribution to large clusters.

Nodaric does the opposite: ordered range shards, manifest as its own chunk, replicated
consensus per shard, per-bucket data protection (EC or replication), and no fixed partition count.

## Goals

1. S3-compatible API that works with `aws cli`, `rclone`, `restic`, and `s3fs`.
2. Metadata in an ordered DHT so prefix queries (`begins with`) are efficient.
3. Strong consistency per object (linearizable), established via Raft on a
   majority of the replicas.
4. Operation in the same LAN or data centre, cluster from 3 to 1000 nodes.
5. Every node can hold metadata and data; the shares are configurable.
6. A node failure must not stop reads; writes pause deliberately while not all
   replicas are reachable.

## Non-goals

- No open, permissionless network. Without a join token there is no join.
- No Byzantine fault tolerance. A compromised node is an operational failure,
  not a designed-for state.
- No multi-region or geo-replication in version 1.
- No full AWS IAM: no bucket policies, no roles, no STS.
- No object-lock or compliance features in version 1.

## Anti-goals

The project counts as failed if:

- a node failure leads to data loss even though replication was configured correctly;
- a prefix scan over a bucket triggers a full scan over all nodes;
- operation demands more configuration than a comparable MinIO start;
- S3 compatibility only works for `aws cli` and breaks `rclone` or `restic`.

## Constraints

- Network: one LAN or data centre, latencies in the single-digit millisecond range.
- Minimum size: 3 nodes. Below that the cluster does not start.
- Trust: all nodes in the cluster are trusted. Access is checked at join time,
  not during operation.
- Object sizes: mixed. Small objects up to 16 MiB are stored whole, larger ones in
  chunks.
- Language: Rust.

## Architecture overview

```
Users (aws cli, rclone, restic, s3fs)
              |
              v
   S3 gateway on every node (SigV4, XML, streaming)
              |
       +------+--------+
       |                |
       v                v
  Metadata DHT      Data placement
  Keyspace ranges   Chunk key -> token ring
  Multi-Raft/shard  replicas or EC shards (bucket)
       |                |
       +-------+--------+
               |
         Gossip membership
         (T-Man + Cyclon)
```

Every node runs as one process with four duties: S3 gateway, metadata service,
chunk service, and membership. How much capacity each duty gets is controlled by the
node's weight.

### Metadata

The keyspace is sorted and stays sorted. A metadata key looks like this:

```
<bucket>/<path/in/bucket>
```

The sort order is byte-wise. A prefix scan is then a range query over one
connected part of the keyspace.

The keyspace is divided into range shards. Each shard is its own Raft group with three
replicas and one leader. Writes are ordered in the log and committed as soon as a
majority confirms; the reply path waits for completion on all replicas. Reads go
through a leader lease with read index from a majority. The model stays linearizable
per object, without multi-item transactions.

The replication unit uses multi-Raft groups with shared connections between
nodes. That keeps the connection count bounded with many shards.

**Keyspace and node ring are separate orders.** A node owns one token in the
keyspace: `keyspace_token = BLAKE3(cluster_id || public_key)`. A shard is a
half-open interval `[start, end)` over the object keys. The ring of node IDs serves
routing only; it determines no shard boundaries. When placement changes,
boundaries move without the node position depending on them.

If only two nodes are reachable, read requests stay possible and write requests answer
with `503 Service Unavailable`. The cluster deliberately does not enter an
under-replicated write mode.

A prefix scan reads a consistent snapshot of the shard log. Across several
shards the list is not snapshot-consistent.

The shard cut does not live in gossip but in its own Raft group on three
metadata nodes. Gossip distributes only health state and member candidates. A join
becomes valid only when it is committed in this group; that way no node can form a
second leader on a stale shard cut. The group is set up in Plan 1,
because every later placement depends on it.

Buckets are no special case in the path keyspace: a separate bucket register in the
same config area holds name, owner, and creation time.

### Data

The manifest chunk is addressed by its content hash (BLAKE3); fragment
chunks are keyed per object (see below). Placement uses
the same keyspace token ring and the same membership, but its own policy:
chunks go only to nodes with data weight, metadata only to nodes with metadata
weight.

An object under 16 MiB is a single chunk. Above that it is cut into 16-MiB
chunks. The ordered chunk list does not live in the object register; it is itself
an immutable manifest chunk; the object register holds only its hash and length.
That keeps register values small even at 5 TiB.

Chunk keys are formed per object, not globally over the content hash. There is
no cross-object deduplication in version 1: that removes the refcount question, and
deleting an object deletes exactly its chunks. `restic` deduplicates on the
client side anyway.

**The 16 MiB unit is a cap, not an allocation block.** A small object is
stored whole, at its real size; only objects above 16 MiB are cut into 16-MiB
fragments, the unit of data protection, rebuild, and the PUT body bound. A
small-file workload (for example CDN buckets where most objects are under
64 KiB) therefore pays the per-object overhead (chunk file, manifest, r
replicas or k+m EC shards, register entry) — that overhead is independent of the fragment
size, and smaller fragments would not reduce it.

**BLAKE3 roles, and what it does not do.** Object and chunk identity is not
hash-derived: the chunk key is the full (bucket, key, fragment index) in the
register. BLAKE3 serves two purposes: an 8-byte routing token (first 8 bytes
of the digest, big-endian) as the ring start point — a collision only shifts
placement, because owners are recorded in the manifest — and 256-bit
integrity digests (part and manifest hashes). The digest space therefore does
not cap the number of objects per bucket, and the default 256-bit output
(32 bytes) is used, not the 512-bit maximum.

The three owners of a chunk are recorded at placement time in the manifest and
not recomputed from the ring on every access. The ring serves as a hint for
repair and replacement.

### Data protection per bucket

Each bucket carries a data-protection mode in its metadata. **The default is
erasure coding EC(2,1)** (`Erasure { k: 2, m: 1 }`): every fragment is split into
k=2 data shards plus m=1 parity shard (byte-wise XOR single-parity) placed on
k+m=3 disjoint nodes. Storage overhead is (k+m)/k = 1.5x against replication's 3x,
which doubles usable capacity on a 3-node cluster. The write stays all-confirm —
all k+m shards are fsync-confirmed before the register commit and the 200 — so the
invariant holds: a write that answers 200 is readable afterwards, and a degraded
read recovers a missing shard from the survivors. Full design and rationale:
`design-ec-hybrid.md`.

**The m=1 cliff.** One parity shard means the cluster survives the loss of one
node, but a second failure inside the degraded window loses data when no disjoint
rebuild target exists — on a 3-node cluster a dead node leaves the two survivors
both as sources, so there is no target until that node returns with its data intact
or a further node joins. The rebuild surface raises a loud alarm when an EC stripe
is degraded with no rebuild target. Adding a 4th node removes the deadlock: a
disjoint target then always exists.

**Replication is the explicit opt-in** (`Replication { factor }`, the former
default). It applies to chunks; any value from 3 up to the number of nodes with
data weight is allowed; r=2 is rejected (quorum 2, so no single node failure
survives). Replicas of one object sit on disjoint nodes — no node holds two
replicas of the same chunk — and a rack/zone failure-domain rule (one replica per
domain) follows once that information exists. A bucket can be created only if
enough nodes with data weight exist; if the number falls below it, existing objects
stay readable and new writes report an error instead of silently under-replicating.
`PutObject` answers 200 as soon as all r chunks are fsync-confirmed; if one replica
is unreachable the write path answers `503`. Repair runs in the background.

**The metadata plane is unchanged** by the bucket mode: the object register, the
manifest chunk, and the shard Raft groups stay replicated cluster-wide at 3. Only
object data uses EC or replication. Creating a bucket defaults to EC; switching a
bucket between EC and replication is an admin action guarded by validation (EC needs
k>=1, m>=1 and at least k+m nodes with data weight).

A shard split quiescies the area, catches up the log, then switches over. The
area is briefly unwritable during that, in the millisecond range.

### Membership and join

Membership uses two gossip protocols, as described in the XtreemOS report D3.2.7
for Scalaris (see `references.bib`, key `hennig2009d327`): **Cyclon** provides peer
sampling, **T-Man** builds the ring topology from it. Every node keeps a successor
and a predecessor list, half successors and half predecessors, and exchanges them
in shuffle rounds. A failure detector watches the entries; failed nodes land in a
dead-node cache and are rechecked periodically. Start values from the report:
Cyclon 4.9 s, T-Man 10 s, failure timeout 3 s.

This is deliberately not a minimal approach: SWIM would be simpler for small
clusters, but does not scale with an ordered overlay. HyParView heals views
faster, but forms no ring. T-Man + Cyclon therefore stays the choice, also because
the cluster should grow to 1000 nodes.

The ring thus stays repairable after partitions and correlated failures,
as long as Cyclon itself does not split.

Gossip distributes health state, weights, and member candidates. The binding
shard cut still lives in the Raft config group.

A new node starts with a join token. The token is a signed, expiring
JWT (Ed25519) and contains node ID, public key, weights, and validity. Existing nodes
check the signature with the cluster key and confirm the join. Without a valid
token there is no contact with the cluster.

### S3 surface

Version 1 must serve these operations correctly:

- `PutObject`, `GetObject` (incl. range), `HeadObject`, `DeleteObject`
- `CreateBucket`, `DeleteBucket`, `HeadBucket`, `ListBuckets`
- `ListObjectsV2` with `prefix`, `delimiter`, `continuation-token`
- Multipart: `CreateMultipartUpload`, `UploadPart`, `CompleteMultipartUpload`,
  `AbortMultipartUpload`, `ListParts`
- `CopyObject`
- SigV4 authentication with access key and secret

ETag: MD5 for single-part objects, `md5-N` for multipart, as in the S3 standard.

### Operations surface

Every node offers a web interface on its own port, default 8090. It shows the
local view of the cluster:

- members with health, weights, and dead-node cache
- an erasure-coding card: stripe health, read tolerance, storage efficiency
- shard map, leader per shard, replication lags
- buckets with data protection (an EC or replication badge) and object count
  (from shard counters, approximate while repair runs)
- capacity per node and cluster: used, free, chunk count
- repair backlog, rebucket progress, recent errors
- version, uptime, S3 requests and error rates per operation

The page is a React SPA with Tabler, built with Vite. The node serves the built
files as static assets under `/` and the data as JSON under `/api/v1/...`.

Access: the public status area (status and rebuild) is readable from the LAN
without login. Since Plan 4 the rest is a write surface behind an admin login:
admin tokens are managed by the CLI (`nodaric admin-token create|list|revoke`),
and the login sets a session cookie (`nodaric_ui_session`, TTL 12 h with sliding
refresh; revocation kills running sessions at once). The UI offers bucket
management (create with the EC(2,1) default or an explicit replication factor,
change owner, delete — empty or recursive as a job) and a file browser with
upload, download, delete, and folders. Details: spec
`docs/design-plan4-admin-ui.md`, runbook section «Admin UI».

## Considered alternatives

### A) Ordered DHT with range shards — chosen

Metadata is partitioned, prefix scans hit few areas, write load spreads
out. Cost: area boundaries must move on placement changes, and the
range map lives in its own Raft group.

### B) Fully replicated metadata

Every node holds all metadata. Prefix queries are local and trivial, operation is
simpler. Cost: metadata must fit on every node, every write goes to
all, a new node syncs everything. Sensible up to about 10–20 nodes, afterwards a
dead end.

A was chosen because it scales with the goal and maps the prefix requirement
naturally. B would have been faster to finish, but would have forced a later
rebuild.

## Decisions

| # | Decision | Rationale |
|---|---|---|
| 1 | Closed union, join via signed token | All nodes trust each other; protection at join time suffices |
| 2 | Consistency per object, no multi-item transactions | Decided this way by the operator; saves locks and latency |
| 3 | Commit needs majority; reply only after all replicas; reads need majority | Consistency via quorum, reply semantics separate |
| 4 | Ordered keyspace, range shards | Prefix scans without full scan |
| 5 | One keyspace token ring, two placement policies | One membership, separate weights |
| 6 | 16-MiB chunks, below that the whole object | Fits S3 multipart (min. 5 MiB) |
| 7 | T-Man + Cyclon for membership | Proven in Scalaris, repairs the ring after partitions |
| 8 | Rust | Performance and storage safety |
| 9 | Multi-Raft log per shard, leader lease for reads | Proven group logic, snapshots, leader changes |
| 10 | Shard map in its own Raft group, gossip only health | Prevents split-brain on a stale view |
| 11 | Manifest as its own chunk | Small register values, even at 5 TiB |
| 12 | No cross-object dedup in v1 | Avoids distributed refcounting without multi-item txns |
| 13 | Chunk placement recorded in the manifest | Rebalancing must not make chunks unreachable |
| 14 | Reply only after r of r fsync; commit needs majority | No writing into an under-replicated state |
| 15 | Upload and multipart state linearizable | `restic` and `rclone` would otherwise break on resume |
| 16 | `CopyObject` above 5 MiB internally as multipart | No large value in one step |
| 17 | Data protection per bucket: EC(2,1) default, replication factor (>= 3) explicit opt-in | 1.5x overhead doubles usable capacity on 3 nodes; r=2 offers no failure protection |
| 18 | Replicas on disjoint nodes, reads need majority of r | One node failure must not lose an object |
| 19 | Membership via T-Man + Cyclon and dead-node cache | Ring repair after partitions is documented |
| 20 | Minimum size 3 nodes, no dev mode with 1–2 nodes | No feigned durability |
| 21 | Web interface per node on port 8090, plus JSON API — writable behind admin login since Plan 4; public status area read-only | Operational state visible without extra tooling |
| 22 | Surface as React SPA with Tabler | Operator chose the current Tabler dashboard look (2026-12-09); sidebar nav, light/dark |
| 23 | Dependency injection via Shaku | Services swappable, tests without network |
| 24 | With 2 reachable nodes: reads yes, writes 503 | Availability without under-replication |
| 25 | E2E with three node instances, without Docker | Fast tests without container dependency |

## My assumptions

I decided these points so the design is plannable. They are correctable:

1. **User auth:** static access keys per user, created via CLI, secrets in the
   metadata. No IAM.
2. **Transport:** TLS between nodes and to the client. Encryption at rest later.
3. **Cluster size:** target 3–1000 nodes. Beyond that the design is reevaluated.
4. **List consistency:** one `ListObjectsV2` delivers a consistent state per range,
   but no global snapshot over all ranges. That is the usual S3 weakness and
   acceptable for the named clients.
5. **Maximum object size:** 5 TiB, as with S3.
6. **Metadata engine:** embedded KV database per node, the choice stays with the
   builder.

## Test strategy

- **Unit:** per crate, without network. Shaku makes it possible to replace clock,
  RNG, and peer transport.
- **Integration:** three node instances in the same process with port 0, real HTTP
  calls. That is the standard E2E path in `cargo test`; no Docker needed.
- **Process E2E:** three separate binaries via a test runner with `std::process::Command`
  for acceptance and CLI behaviour. Docker Compose and testcontainers are deliberately
  not part of the project.
- **Frontend:** Vitest plus React Testing Library for the status view. No browser E2E
  in version 1.

## First milestone

Three nodes in the LAN, join via join token, then:

1. Create a bucket, write and read an object via `aws cli`.
2. `rclone` copies a directory tree and lists it with prefix.
3. `restic` backs up and restores.
4. `s3fs` mounts a bucket and reads one file via range.
5. One node is killed hard: reads keep running, writes answer `503`.

## What stays up to the builder

- Choice of KV engine and serialization format.
- Internal crate split and module boundaries.
- Concrete gossip algorithm and timing parameters.
- Leader election per shard and lease duration.
- Repair strategy in detail (prioritization, throttling).
- Metric and log format.

## References

Citations use the keys in `references.bib`.

- Schintke, Reinefeld, Haridi, Schütt: *Enhanced Paxos Commit for Transactions on DHTs*.
  ZIB-Report 09-28, 2009 (see `references.bib`, key `schintke2009paxoscommit`).
- Hennig: *Resilience and Scalability of the publish/subscribe system*. XtreemOS
  Deliverable D3.2.7, 2009 (overlay maintenance with T-Man and Cyclon)
  (see `references.bib`, key `hennig2009d327`).
- Jelasity, Babaoglu: *T-Man: Gossip-based Overlay Topology Management*.
- Voulgaris, Gavidia, van Steen: *Cyclon: Inexpensive Membership Management for
  Unstructured P2P Overlays*.
- OpenRaft: multi-Raft, joint consensus, snapshots, linearizable reads.
  https://github.com/databendlabs/openraft
- Garage: design, internals, and documented limits.
  https://garagehq.deuxfleurs.fr/documentation/reference-manual/known-issues/
- MinIO repository: archived, last push 24.04.2026.
  https://api.github.com/repos/minio/minio
