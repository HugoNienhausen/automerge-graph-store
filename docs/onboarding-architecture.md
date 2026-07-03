# Onboarding: crdt-graph (automerge-graph-store)

> NOTE: This document was completely AI-generated to accelerate onboarding. Review carefully for correctness before relying on it for critical decisions.

## Summary

- **What this repo is**: a Rust library (crate name `crdt-graph`) that implements a CRDT-backed coordination graph using [Automerge](https://automerge.org/) (`automerge` 0.10) and [Autosurgeon](https://docs.rs/autosurgeon) (`autosurgeon` 0.12). It models entities (nodes) and relationships (edges) with typed attributes, replicates state to disconnected peers, and reconciles via Automerge CRDT semantics.
- **Where it lives on disk**: this repository root. Main crate sources under `src/`.
- **Primary guarantee provided**: strong eventual consistency + deterministic, non-destructive conflict semantics for replicated coordination graphs.

## Quick start (dev)

- Ensure the Rust toolchain is available in your shell:
  - `source "$HOME/.cargo/env"` (rustup-installed toolchains aren't always on `PATH` by default in every shell).
- Build library: `cargo build`
- Run tests: `cargo test` (the full suite takes ~40s in debug because of the partition-sync measurement test)
- Run example demo: `cargo run --example demo`

## Why this project exists

Coordination state (tasks, assignments, relationships) often must be shared across disconnected participants and converge automatically, with no central authority or coordinator in the write path. Using Automerge + Autosurgeon lets us store typed graph data with:

- commutative/associative/idempotent updates (strong eventual consistency),
- deterministic merges that never discard concurrent values (losers remain inspectable),
- content-addressed, hash-linked change history for verifiability.

## Repository layout (important files & directories)

- **Cargo manifest**:
  - `Cargo.toml` — crate name `crdt-graph`, deps: `automerge = "0.10"`, `autosurgeon = "0.12"`, `thiserror = "2"`.
- **Source** (`src/`):
  - `src/lib.rs` — crate root, re-exports public API.
  - `src/model.rs` — data model types and helpers:
    - `Graph`, `Node`, `Edge`
    - `AttributeValue` enum: `Text`, `Number`, `Flag`, `Count(autosurgeon::Counter)`
    - helpers: `dangling_edges()` and `without_dangling_edges()` (policy decision: public sanitized view vs raw history)
  - `src/replica.rs` — core runtime for a replica:
    - `Replica` struct (wraps `automerge::AutoCommit` and per-peer `automerge::sync::State`)
    - `ReplicaError` (thiserror enum)
    - Public API: `new`, `load`, `save`, `fork`, `graph`, `graph_raw`, `mutate`, `merge`, `generate_sync_message`, `receive_sync_message`, `heads`, `actor_id`, `conflicting_values`
    - Private helpers used by conflict inspection and attribute conversion.
  - `examples/demo.rs` — narrated walkthrough demonstrating the three formal properties.
- **Tests** (`tests/`):
  - `tests/convergence.rs` — multi-replica sync order independence.
  - `tests/idempotency.rs` — re-delivery of same sync message is a no-op.
  - `tests/conflict_resolution.rs` — deterministic winner + actor-attributed conflict listing; `Count` summation semantics.
  - `tests/referential_integrity.rs` — concurrent delete-vs-update semantics & dangling-edge policy.
  - `tests/partition_sync.rs` — measurement harness for delta-sync vs full-snapshot bytes; demonstrates the crossover behavior.
- **Plan & spec**:
  - Approved implementation plan: `~/.plannotator/plans/crdt-backed-graph-store-implem-2026-07-03-approved.md`

## High-level architecture & mental model

- **Single logical object**: each replica owns a full Automerge document representing the whole graph.
- **Two reconciliation mechanisms**:
  1. `merge()` — whole-document merge using Automerge change lists (pull all changes missing in `self` from `other` via `AutoCommit::merge`).
  2. **sync protocol** — efficient incremental pairwise sync via `automerge::sync::State` and `SyncDoc` methods:
     - Message exchange flow: initiator generates a first message, peer receives and replies; loop until both `generate_sync_message` return `None` (no more deltas).
     - Messages are serializable bytes (`sync::Message::encode()` / `Message::decode()`).
- **Typed mapping**: `autosurgeon` provides derive macros `Reconcile` and `Hydrate`:
  - `reconcile(&mut doc, &typed_value)` applies typed Rust value changes into the Automerge doc.
  - `hydrate::<T>(&doc)` constructs a typed Rust value from the Automerge doc (note: hydrate is whole-document and not incremental; re-hydrate after merges).
- **Actor model**:
  - Every replica has an `ActorId`. Concurrent operations from different actors are attributed to actor IDs. Actor is used for deterministic conflict resolution and for attributing conflicting values returned by `conflicting_values`.

## Key design decisions and gotchas (must read)

- **Replica initialization vs shared ancestor**:
  - `Replica::new()` reconciles an empty `Graph::default()` into the fresh document to ensure `nodes`/`edges` container objects exist. Important implication: two independently-created replicas (two `new()` calls) create distinct top-level container objects and will create a genuine object-creation conflict if merged. If you want two replicas that must converge cleanly, use `Replica::fork()` to create them from a common ancestor.
- **`mutate()` cost**: documented O(graph-size) per call because `autosurgeon::hydrate`/`reconcile` operations operate on typed whole-structures. Treat `mutate()` as demo/higher-level API, not a hot path for many frequent single-field updates. Where you must produce many changes, batch them into a single `mutate()` call.
- **Conflict visibility**:
  - `ReadDoc::get` returns the deterministic winner for a key.
  - `ReadDoc::get_all` returns all concurrent candidates; `conflicting_values` in `Replica` uses `get_all` to reconstruct all conflicting variants and their writing actor IDs (`ObjId::Id(_, actor, _)` contains the actor).
  - Autosurgeon hydrates only the winner; `conflicting_values` intentionally drops to the raw `get_all` API to surface losers with actor attribution.
- **Dangling-edge policy**:
  - `graph()` returns a sanitized view with dangling edges filtered out (deliberate design decision — see `without_dangling_edges` & `dangling_edges()` for the raw escape hatch).
  - `graph_raw()` returns the untouched hydrated graph including dangling edges.
- **Signing/integrity seam**:
  - The automerge `Change` struct exposes `actor_id()` and `raw_bytes()` per change. `Replica` documents this as the extension point — you can later wrap outgoing `Change` bytes with signatures or verify incoming change bytes signed by author without changing sync plumbing.
- **Sync protocol vs snapshot tradeoff (empirical finding)**:
  - Delta sync exchanges per-change/op data and handshake bytes; `save()` produces a compressed whole-document snapshot.
  - There is a crossover: when divergence is small relative to a large shared base, delta sync is much cheaper. But for tiny documents or very large divergence relative to the base, the sync protocol overhead can make delta sync MORE expensive than a full snapshot. The tests include a measurement harness (`partition_sync.rs`) that demonstrates this and documents realistic thresholds.
  - Practical implication: choose sync strategy depending on divergence size and bandwidth/latency constraints; the protocol supports both.

## Public API reference (short)

- **Types**:
  - `crdt_graph::Graph`, `Node`, `Edge`, `AttributeValue`
  - `crdt_graph::Replica`, `ReplicaError`
- **Replica methods**:
  - `Replica::new(name: impl Into<String>) -> Replica` — create a fresh replica (self-initializes containers).
  - `Replica::fork(name: impl Into<String>) -> Replica` — create a new replica that shares the same document history but has a distinct actor id (use this to simulate distinct peers that should merge cleanly).
  - `Replica::load(name, bytes)` / `save()` — persist/load full doc bytes (`AutoCommit::save()` / `load()`).
  - `Replica::mutate(|graph| { ... }) -> Result<(), ReplicaError>` — hydrate graph, apply closure, reconcile back; O(graph-size) per call.
  - `Replica::merge(&mut self, other: &mut Replica)` — apply missing changes from `other` into `self` (whole-document merge).
  - `Replica::generate_sync_message(&mut self, peer: &str) -> Option<Vec<u8>>` — produce next sync message to send to `peer` (wraps `sync::State`).
  - `Replica::receive_sync_message(&mut self, peer: &str, msg: &[u8]) -> Result<(), ReplicaError>` — process a sync message from `peer`.
  - `Replica::heads()` — returns content-addressed change hashes.
  - `Replica::actor_id()` — returns this replica's `ActorId`.
  - `Replica::conflicting_values(entity_id, attribute) -> Vec<(AttributeValue, ActorId)>` — inspect all concurrent conflicting values for a specific attribute, each paired with writer `ActorId`.

## Example usage patterns (common)

- **Fork-based concurrent simulation** (recommended for tests/demos):
  - Create one `genesis = Replica::new("genesis")`, then `alice = genesis.fork("alice")`, `bob = genesis.fork("bob")` — now alice/bob share a common ancestor and can independently diverge and re-sync without top-level object-creation races.
- **Sync-to-convergence loop** (must run multi-round):
  - The Automerge sync protocol is a multi-round handshake. Real code should loop:
    ```rust
    loop {
        let mut progressed = false;
        if let Some(msg) = a.generate_sync_message("b") {
            progressed = true;
            b.receive_sync_message("a", &msg)?;
        }
        if let Some(msg) = b.generate_sync_message("a") {
            progressed = true;
            a.receive_sync_message("b", &msg)?;
        }
        if !progressed {
            break;
        }
    }
    ```
  - Do not assume a single `generate_sync_message` call moves all changes; the protocol will typically require at least one reply before sending real changes.
- Batch many inserts into a single `mutate()` closure to avoid O(n²) hydration/reconcile costs in tests or seeding scripts.

## Testing guidance

- Tests are included that exercise the important properties. Running them:
  - `cargo test`
  - Full suite is green. The partition-sync test can be the slowest (~40s). It is valuable; do not remove it.
- If you write new tests that add many nodes, batch operations inside a single `mutate()` closure as tests do to avoid excessive runtime.
- Use `Replica::fork()` when simulating multiple peers that should converge; only use `Replica::new()` when you intentionally want separate history (useful for particular conflict-mode experiments).

## Operational notes for maintainers

- Rust toolchain installed via rustup; run `source "$HOME/.cargo/env"` in new shells to get `cargo` on `PATH`.
- Dependencies compile cleanly with current versions in `Cargo.toml`.
- Autosurgeon caveat: `hydrate` is whole-document and not incremental — code must re-hydrate after merges. This repo embraces that in `mutate()` and documents it.
- `AttributeValue::Number(f64)` is provided for generic numeric storage only — avoid using `f64` for deterministic comparisons or ranking; documented in code comments.
- `autosurgeon::Counter` (wrapped in `AttributeValue::Count`) merges by addition (CRDT counter), not last-writer-wins. Code implements a custom `PartialEq` for `AttributeValue` to compare `Counter` values by `.value()`.

## Where to look for reasoning and design decisions

- Approved implementation plan (complete spec used to implement code): `~/.plannotator/plans/crdt-backed-graph-store-implem-2026-07-03-approved.md`
- Tests demonstrate the formal properties and also record why certain choices were made (e.g., batching in `partition_sync.rs`, `Replica::new()` self-init rationale).

## Practical tips & gotchas

- Always `fork()` when you want two replicas to share common ancestry; otherwise you'll get confusing container-object creation conflicts.
- Batch `mutate()` calls when creating or seeding many nodes.
- When debugging conflicts:
  - Use `replica.conflicting_values(entity, attr)` to see all candidates and the actor that wrote each.
  - `graph()` returns a sanitized view (dangling edges filtered); inspect `graph_raw()` when you need full historical facts.
- If you plan to add signatures or verify author identity, use the `Change::actor_id()` + `Change::raw_bytes()` seam (documented in `replica.rs`) to wrap/verify raw change bytes without changing the sync protocol.
- The sync protocol is transport-agnostic — `generate_sync_message`/`receive_sync_message` exchange bytes that you can send over any transport (UDP, TCP, queue, etc.). Tests and the example pass messages in-process for simplicity.

## No database or cache

This crate is an in-memory CRDT with optional persistence via `AutoCommit::save()` bytes. There is no database, Flyway migrations, or Redis caching here — it is a library/demo project. Persistence is the serialized Automerge change history; storage/backing DB is a consumer decision.

## Resources & next steps

- Run the demo to see the properties in action:
  ```sh
  source "$HOME/.cargo/env"
  cargo run --example demo
  ```
- Explore `src/replica.rs` to see the sync/merge paths and the conflict-inspection implementation.
- Read the measurement test `tests/partition_sync.rs` to understand when delta-sync wins vs. a full snapshot.
- If you want to add signing for changes, implement a wrapper that signs `Change::raw_bytes()` and verifies on receive; place it in `replica.rs` around `receive_sync_message` or as a transport adapter.

## Architecture dashboard link (automated)

Resources dashboard for this repo:
https://architecture.glovoint.com/data/reports/resources_dashboard.html?repo=automerge-graph-store

## Final note

This document is a practical, developer-focused summary intended to get someone productive quickly. The code has in-source doc comments pointing to design rationales (dangling-edge policy, mutate cost, signing seam). If you want a walkthrough session or a small change (e.g., to expose a tombstone endpoint type or add per-change signing), ask and a concrete patch can be provided.
