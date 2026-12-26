# Design: EC(2,1) Hybrid for 3-Node Clusters

Date: 2026-12-25. Status: Accepted — implemented (operator chose EC-by-default; landed on main 2026-12-26).
Location note: the repo convention is `docs/design-*.md` (see
`design-status-indicator.md`), so this spec lives there.

## Intent and why

The cluster runs on 3 nodes with replication factor 3. Every node then holds
100% of every object: usable capacity is raw/3 (33%), the worst case. The
operator wants more usable storage from the same 3 nodes. The cluster is not
live yet — it starts empty with the new concept, so there is no data to
migrate.

Erasure coding EC(2,1) — 2 data shards + 1 parity shard per fragment, on 3
distinct nodes — stores each object at 1.5x instead of 3x. That doubles usable
capacity (33% -> 67%) on the same 3 nodes. The cost: with one parity shard
(m=1) the cluster survives the loss of one node, but not a second failure
during the rebuild window (the "m=1 cliff"). The operator accepted this for
backup-style data (path A), with a loud alarm instead of spare hardware
(mitigation i).

## The invariant (pinned by the operator)

**When a write returns 200, a subsequent read must return the data.** This is
non-negotiable and already holds today (`write.rs`: fragments fsync on all r
owners -> manifest fsync -> register commit all-applied -> 200). EC must
preserve it: the write path stays **all-confirm** (all k+m shards fsync before
the register commit and the 200). Quorum-style writes (MinIO's "K of N acks")
are explicitly rejected — they break the invariant under a later node failure.

## Goals

- Double usable capacity on a 3-node cluster (3x -> 1.5x overhead) for object data.
- Preserve the write-ack => read-returns invariant (all-confirm).
- Keep node-loss compensation: one node down must not lose data; reads keep working.
- Loud alarm when an EC stripe is degraded with no rebuild target (the m=1 cliff is live).

## Non-goals

- No migration (the cluster starts empty).
- No change to the metadata plane (register, manifest chunk, shard Raft groups stay as today).
- No wide stripes (EC(4,2)+): those need >= 6 nodes; deferred (path B).
- No small-object special-casing inside an EC bucket (EC(2,1) has the same shard count as RF=3, so no extra per-object overhead).
- No spare node / extra hardware (mitigation i chosen).

## Anti-goals (what would make this a failure)

- A write that returns 200 but whose data a later read cannot return (invariant broken).
- Silent data loss when a second node fails during the degraded window, without the alarm having fired.
- Capacity regression: an EC bucket must store less, not more, than the RF=3 default.

## Constraints

- **3 nodes, k+m=3.** The only EC that fits is EC(2,1) (k=2 data, m=1 parity). EC with m>=2 needs k<=1 (no gain); EC(4,2) needs 6 nodes.
- **all-confirm write.** All 3 shards must fsync before the register commit and the 200 (`design.md:196-197`, `write.rs:357`). No under-replicated writes.
- **Reuse existing machinery.** `place()` (disjoint owners), `replicate_to_owners` / `fetch_chunk` (content-addressed chunks), the rebuild coordinator/queue, the config-plane `BucketInfo.factor`.
- **Manifest stays V1-parseable.** New EC fields are optional (serde default = none = replication), so RF objects and old manifests stay readable.
- **Single parity => XOR is sufficient.** For m=1, byte-wise XOR single-parity recovers any one lost shard and stores 1.5x — functionally identical to RS(2,1) for a single erasure. No erasure library needed.

## Approaches considered

1. **EC(2,1) hybrid, per-bucket, all-confirm — CHOSEN.** Object-data fragments in an EC bucket are encoded into 2 data + 1 parity shards on 3 distinct nodes; the manifest chunk and register stay replicated as today. Write stays all-confirm. Operator picked this (path A) to double capacity on the existing 3 nodes, accepting m=1.
2. **Grow to 6 nodes, EC(4,2).** Cleaner: m=2 (survives two node losses, no cliff regression), Ceph's blessed sweet spot. Rejected for now — needs 3 more nodes; deferred as path B.
3. **RF=2.** Only +50% capacity (2x vs 3x), and `design.md:185` explicitly rejects r=2. Rejected.
4. **LRC / regenerating codes.** LRC needs >= 12-16 fragments (Azure scale); regenerating codes are not a deployed default. Overkill / wrong fit for 3 nodes. Rejected.

**Mitigation decision (operator, (i)):** accept the m=1 cliff + a loud alarm, no
spare hardware. The cliff window equals the node-downtime: on 3 nodes a dead
node leaves no rebuild target (`rebuild.rs` "no job, warn"), so the lost shard
returns only when that node rejoins or a new one joins.

## The design (how)

### Bucket data protection (config plane)

Extend `BucketInfo` (`nodaric-config/src/lib.rs:120`) with a data-protection
field. **Default = EC (operator decision 2026-12-25):**

- `Erasure { k: 2, m: 1 }` — **the default** for new buckets.
- `Replication { factor }` (factor 3) — the explicit alternative, the current RF path.

A new config command (mirroring `SetBucketFactor`) sets it; creation can carry
it. Validation: `Erasure` requires >= k+m nodes with data weight (3 for 2+1);
`Replication` keeps today's rules.

**Consequence of EC-by-default (state plainly):** the m=1 cliff + loud alarm
become the *default* operating posture — every new bucket runs m=1 unless the
operator explicitly chooses `replication:3`. An operator who needs the 2-node-loss
margin (RF=3) must opt in. This flips `design.md` §"Replication factor per bucket"
("default 3"); that section stays true *for replication buckets*, and the plan
updates `design.md` to record EC(2,1) as the new cluster default. (Given the empty
start there is no legacy state to migrate; the builder still keeps the serde field
readable so an older persisted `BucketInfo` without the new field parses.)

### Write path (EC bucket)

Per fragment (<= 16 MiB), in `put_object` (`write.rs:301`):

1. Place the EC group: `place()` picks n=k+m=3 disjoint data nodes for the fragment (same ring/key logic as today, r -> n).
2. Encode: split the fragment into k=2 data shards (pad to equal size), parity shard = XOR of the two data shards. Each shard is a byte string.
3. Store: each shard is content-addressed by its own BLAKE3 hash and POSTed to its owner (`/v1/data/chunk/{shard_hash}`), reusing `replicate_to_owners` per shard. **All 3 shards must fsync-ack** (all-confirm), else `ReplicaUnavailable` (503) — same error semantics as today.
4. The manifest entry records the EC descriptor (below).
5. Manifest chunk + register commit unchanged (manifest stays RF=3-replicated; register all-applied). 200 only after all of it.

### Multipart (same EC — operator scope 2026-12-25)

Multipart uploads use the same EC(2,1) encoding, because large uploads via
standard S3 clients (aws-cli multipart above ~8 MiB) would otherwise stay
RF=3 and miss the capacity win. A part is one fragment:

- `stage_part` (`multipart.rs:410`) EC-encodes the part (2 data + 1 parity
  shard, all-confirm), stores shards content-addressed, and records the EC
  descriptor on `PartMeta` (`uploads.rs:69`, mirroring `ManifestEntry.ec`).
- `complete_upload` (`multipart.rs:593`) builds the manifest from the parts'
  EC descriptors (EC entries), replicates the manifest RF=3, commits the
  register — identical to the single-PUT path.

### Manifest format

`ManifestEntry` (`nodaric-meta/src/object.rs:43`) gains an optional EC descriptor
(serde default = none = a plain replicated fragment, so V1/RF manifests stay
parseable):

- Replicated entry (today): `{ offset, len, hash, owners }` — unchanged.
- EC entry adds: `ec: { k, m, shards: [ { hash, owner } x n ] }`, where `hash`
  stays the BLAKE3 of the *fragment* (integrity after decode) and
  `shards[i].hash` is the BLAKE3 of shard i.

### Read path (EC bucket)

`get_object_stream` (`write.rs:757`) branches on the EC descriptor:

- Replicated entry: `fetch_chunk` as today (one chunk, one owner answers).
- EC entry: fetch the k data shards from their owners (verify each shard's
  BLAKE3), concatenate, trim padding, verify the fragment BLAKE3. If a data
  shard's owner is unreachable, fetch any k shards (data or parity) and decode
  (XOR) to recover the missing one — the degraded read (slower, but correct;
  the invariant holds).

### Rebuild + alarm

- The rebuild coordinator (`rebuild.rs`) detects a missing/dead **shard** owner
  (per shard, not per fragment) and builds a job {shard, missing_owner, sources
  = the other shards, target}. Reconstruct the lost shard by decoding from k
  surviving shards, write it to the target.
- **Owner change is a manifest change (my call).** The manifest is immutable, so
  replacing a shard's owner must record a new manifest version. `Manifest` already
  carries `prev` + `version` for a rebuild owner change (`object.rs:55-64`); EC
  shard rebuilds reuse that mechanism (the builder confirms the exact worker path).
- **On 3 nodes with one dead: no disjoint target exists** (the 2 live nodes are
  both sources) -> "no job, warn" (existing rule). The degraded stripe stays
  degraded until the dead node rejoins (it is the recorded owner,
  `design.md:177`) or a new node joins.
- **Alarm (mitigation i):** when an EC stripe is degraded (a shard owner is
  dead/missing) AND no rebuild target is available, the status/rebuild surface
  raises a loud warning: "EC(2,1) degraded — m=1 cliff — no rebuild target until
  node X returns." This is the operator-visible signal that a second node failure
  would lose data.

### Encoding choice: XOR single-parity

For m=1, byte-wise XOR single-parity (P = D0 XOR D1) recovers any one lost shard
and stores 1.5x — functionally identical to RS(2,1) for a single erasure. It
needs **no dependency** and is trivial to implement and verify. This is the
lazy-correct choice for the 3-node / m=1 decision.

- **Upgrade path:** if the cluster later grows and widens the stripe (RS(4,2)+,
  m>=2), XOR is no longer sufficient and a systematic Reed-Solomon library
  (GF(2^8)) replaces it — same manifest/read structure, different parity
  computation. Not in scope now.

## What's left to the builder (plan)

- Exact `BucketInfo` field/enum shape and the set-command variant (mirror `SetBucketFactor` / `AddBucketWithFactor`).
- Shard padding rule for fragments whose size is not a multiple of k.
- Whether to store per-shard hashes in the manifest (recommended: yes, for per-shard integrity) vs verify only the fragment hash post-decode.
- The alarm surface: which status/rebuild endpoint + UI element carries the "m=1 cliff, no target" warning.
- GC: deleting an EC object deletes its n shards (orphan GC already collects unreferenced chunks).
- Tests: encode/decode round-trip (including single-shard loss recovery), all-confirm write failure -> 503, degraded read with one owner down, rebuild-to-returned-node, alarm fires with no target.

## Verification evidence (from research, 2026-12-25)

- Ceph docs: profile 4+2 / 6+3 "realize double the usable space compared to replication with size=3"; m=1 "strongly discouraged"; k>4 / m>2 only with full understanding. EC(2,1) is the 3-node forced point of the same trade-off.
- Azure LRC paper (USENIX ATC'12): LRC/RS beat 3-replication on both capacity and durability (MTTF 2.6e12 / 6.1e11 vs 3.5e9 years).
- MinIO: Reed-Solomon, write quorum K-of-N + parity upgrade — cited as the contrast the pinned invariant rules out (quorum breaks write-ack => read).
- arXiv 1709.05365: online EC increases served I/O vs 3-replication — reads are not a win; the win is capacity + write volume.