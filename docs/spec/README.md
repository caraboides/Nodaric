# Nodaric — Specification

> Nodaric is a peer-to-peer storage cluster: independent nodes join together into one
> cluster and make its capacity available to users through an S3-compatible
> object-storage API.

**Status:** Draft
**Language:** English

## Purpose

This directory holds the normative specification of the project. It describes *what*
Nodaric is and *how* it behaves — protocol, data model, APIs, error handling,
security, and operation. Implementation details that do not affect interoperability
belong in the code or in `docs/`.

## Documents

Planned documents. None of them exists yet; the table is the planned index. IDs are
fixed and never reused.

| ID  | Document                          | Status | Description                                              |
| --- | --------------------------------- | ------ | -------------------------------------------------------- |
| 000 | Vision & Scope                    | Draft  | Problem, goals, non-goals, target audience               |
| 001 | Glossary                          | Draft  | One set of terms for the whole specification             |
| 002 | Architecture                      | Draft  | Node roles, cluster topology, component overview         |
| 003 | Cluster Membership                | Draft  | Join/leave, discovery, failure detection, gossip         |
| 004 | Object Model & Metadata           | Draft  | Buckets, objects, versions, keys, consistency guarantees |
| 005 | Data Placement & Durability       | Draft  | Chunking, erasure coding, replication, repair            |
| 006 | Node Protocol                     | Draft  | Wire protocol between nodes (transport, messages, auth)  |
| 007 | S3 API Surface                    | Draft  | Supported S3 operations and their semantics              |
| 008 | Identity & Security               | Draft  | Node identity, user auth, encryption, access control     |
| 009 | Operations & Observability        | Draft  | CLI, configuration, metrics, upgrades                    |
| 010 | Roadmap                           | Draft  | Milestones and scope per release                         |

Documents are added over time; this table is the only table of contents.

## Conventions

- One topic per document, numbered with a stable ID. IDs are never reused.
- Requirements use the RFC 2119 keywords: **MUST**, **MUST NOT**, **SHOULD**,
  **MAY**.
- Status is one of: `Draft`, `Review`, `Accepted`, `Superseded`.
- Normative statements are testable. Open questions are listed explicitly.

## Document template

```markdown
# NNN — Title

- **Status:** Draft
- **Last updated:** YYYY-MM-DD

## Summary

One paragraph describing the decision or behaviour.

## Motivation

Why this exists; which problem it solves.

## Specification

Normative content.

## Open Questions

- ...
```
