# Ideas and deferred decisions

## Read path: dynamic striping across replicas

- **Status:** deferred (2026-11-30), not in v1
- **Idea:** With r >= 3, chunks live on multiple nodes. Instead of reading all chunks
  locally, the requested node spreads the chunk reads over its local disk and the
  replicas. Latency and throughput are measured continuously; the decision is made per
  object or per time window.
- **Benefit:** higher aggregate bandwidth when the network is faster than the disk
  (10 GbE or more). At 1 GbE it hurts.
- **Prerequisite:** chunks are immutable, every replica is valid. Check integrity via
  BLAKE3.
- **Open:** measurement method, thresholds, behaviour on node failure, interaction with
  repair traffic.
- **Goal:** the cluster optimizes the read path by itself, without configuration.
