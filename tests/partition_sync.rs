//! Proves "exchange only deltas, not full state": once alice and bob share a
//! common base, diverging by only a *small* number of independent changes
//! each should cost a *small* delta to reconcile via the sync protocol --
//! unlike `merge()`/`save()`/`load()`, which always moves the whole
//! document. It also measures where that advantage runs out: the cost of
//! delta sync scales with the *size of the divergence*, not with the size
//! of the shared base, so once the divergence itself grows large relative
//! to the base, the delta can end up costing more than a fresh full
//! snapshot would have. Both sides of that story are asserted below, not
//! just the favorable one.
//!
//! Structured as a measurement harness rather than a bare pass/fail check:
//! run `cargo test --test partition_sync -- --nocapture` to see the actual
//! `(divergence_size, round_trips, total_bytes_exchanged)` figures alongside
//! the full `save()` snapshot size, for a few divergence sizes.

use std::collections::HashMap;

use crdt_graph::{AttributeValue, Node, Replica};

#[derive(Debug)]
struct SyncStats {
    divergence_size: usize,
    round_trips: usize,
    total_bytes_exchanged: usize,
}

/// Runs the delta sync protocol to completion, counting round trips and the
/// total bytes carried by every message exchanged in either direction.
fn sync_and_measure(a: &mut Replica, a_label: &str, b: &mut Replica, b_label: &str) -> (usize, usize) {
    let mut round_trips = 0;
    let mut total_bytes = 0;
    loop {
        let mut progressed = false;
        if let Some(msg) = a.generate_sync_message(a_label) {
            total_bytes += msg.len();
            b.receive_sync_message(b_label, &msg).unwrap();
            progressed = true;
        }
        if let Some(msg) = b.generate_sync_message(b_label) {
            total_bytes += msg.len();
            a.receive_sync_message(a_label, &msg).unwrap();
            progressed = true;
        }
        if !progressed {
            break;
        }
        round_trips += 1;
    }
    (round_trips, total_bytes)
}

fn seed_node(i: usize, owner: &str) -> (String, Node) {
    (
        format!("{owner}-{i}"),
        Node {
            kind: "item".into(),
            attributes: HashMap::from([("seq".to_string(), AttributeValue::Number(i as f64))]),
        },
    )
}

/// A shared base large enough to make the "small divergence against a large
/// shared history" case meaningful, but small enough that the whole harness
/// (three divergence sizes, each forking and syncing two replicas) runs in a
/// reasonable time under a plain debug `cargo test` build -- this crate
/// leans on `mutate()`'s hydrate/reconcile pattern, which has a real
/// per-call constant factor in an unoptimized build.
const BASE_SIZE: usize = 600;

/// Builds the whole base in a single `mutate()` call rather than `BASE_SIZE`
/// separate calls. `mutate()` is documented as O(graph size) per call
/// (hydrate-whole-then-reconcile) -- it's demo ergonomics, not a hot-path
/// API -- so calling it once per node would make *this* harness measure
/// `mutate()`'s own O(n^2) overhead instead of the sync protocol's delta
/// cost, which is what this test actually cares about. One call containing
/// a loop is still perfectly idiomatic use of the closure-based API and
/// produces the identical resulting graph.
fn build_shared_base() -> Replica {
    let mut base = Replica::new("base");
    base.mutate(|g| {
        for i in 0..BASE_SIZE {
            let (id, node) = seed_node(i, "base");
            g.nodes.insert(id, node);
        }
    })
    .unwrap();
    base
}

fn run_case(base: &mut Replica, divergence_size: usize) -> (SyncStats, usize) {
    let mut alice = base.fork("alice");
    let mut bob = base.fork("bob");

    // Same reasoning as `build_shared_base`: one batched `mutate()` call per
    // side keeps this harness's own setup cost linear in graph size, so what
    // we measure below is the sync protocol's cost, not `mutate()`'s.
    alice
        .mutate(|g| {
            for i in 0..divergence_size {
                let (id, node) = seed_node(i, "alice");
                g.nodes.insert(id, node);
            }
        })
        .unwrap();
    bob.mutate(|g| {
        for i in 0..divergence_size {
            let (id, node) = seed_node(i, "bob");
            g.nodes.insert(id, node);
        }
    })
    .unwrap();

    let (round_trips, total_bytes_exchanged) =
        sync_and_measure(&mut alice, "bob", &mut bob, "alice");

    let g_alice = alice.graph().unwrap();
    let g_bob = bob.graph().unwrap();
    assert_eq!(
        g_alice, g_bob,
        "divergence_size={divergence_size}: replicas failed to converge"
    );
    assert_eq!(g_alice.nodes.len(), BASE_SIZE + divergence_size * 2);

    let snapshot_size = alice.save().len();

    (
        SyncStats {
            divergence_size,
            round_trips,
            total_bytes_exchanged,
        },
        snapshot_size,
    )
}

#[test]
fn delta_sync_cost_scales_with_divergence_not_total_state_size() {
    let mut base = build_shared_base();
    let base_snapshot_size = base.save().len();
    println!(
        "shared base: {BASE_SIZE} nodes, {base_snapshot_size} bytes (full save() snapshot)"
    );

    let sizes = [5usize, 50, 150];
    let mut results = Vec::new();

    for &size in &sizes {
        let (stats, snapshot_size) = run_case(&mut base, size);
        let ratio = stats.total_bytes_exchanged as f64 / snapshot_size as f64;
        let changed_items = stats.divergence_size * 2;
        let bytes_per_changed_item = stats.total_bytes_exchanged as f64 / changed_items as f64;
        println!(
            "divergence_size={:>4}  round_trips={:>3}  total_bytes_exchanged={:>8}  \
             full_save_bytes={:>8}  ratio={:.3}  bytes_per_changed_item={:.1}",
            stats.divergence_size,
            stats.round_trips,
            stats.total_bytes_exchanged,
            snapshot_size,
            ratio,
            bytes_per_changed_item
        );
        results.push((stats, snapshot_size, ratio, bytes_per_changed_item));
    }

    // The smallest divergence, against the shared base, must be
    // *dramatically* cheaper than shipping the whole document: this is the
    // headline case for "exchange only deltas, not full state" -- the
    // realistic scenario of a replica that was briefly disconnected.
    let (smallest_stats, smallest_snapshot, smallest_ratio, _) = &results[0];
    assert!(
        *smallest_ratio < 0.5,
        "expected a small divergence ({}) to cost far less than the full snapshot \
         ({} bytes exchanged vs {} snapshot bytes, ratio {:.3})",
        smallest_stats.divergence_size,
        smallest_stats.total_bytes_exchanged,
        smallest_snapshot,
        smallest_ratio
    );

    // The formal property this crate actually claims is that sync cost
    // scales with the *size of the divergence*, not with the size of the
    // shared history/base. So the per-changed-item cost should stay within
    // the same rough order of magnitude across all three sizes, even
    // though the base is fixed and the divergence grows 30x from the
    // smallest to the largest case tested.
    let per_item_rates: Vec<f64> = results.iter().map(|(_, _, _, rate)| *rate).collect();
    let max_rate = per_item_rates.iter().cloned().fold(f64::MIN, f64::max);
    let min_rate = per_item_rates.iter().cloned().fold(f64::MAX, f64::min);
    assert!(
        max_rate / min_rate < 4.0,
        "expected bytes-exchanged-per-changed-item to stay roughly constant regardless of \
         divergence size (proving cost tracks the divergence, not the fixed {BASE_SIZE}-node \
         base), got rates {per_item_rates:?} (max/min = {:.2})",
        max_rate / min_rate
    );

    // Delta sync's advantage is bounded: it wins big when the divergence is
    // small relative to the shared base (the common case above), but once
    // the divergence approaches or exceeds the base's own size, sending the
    // raw, per-change op log for that much new data can cost *more* than a
    // full snapshot -- a mature `save()` applies global columnar
    // compression across the *entire* document history, which a single
    // freshly-exchanged change simply cannot match. This crossover is a
    // real and expected property of delta sync, not a bug: it's why long
    // real-world partitions are sometimes better resolved with a full
    // resync rather than replaying the entire missed history. Asserting it
    // here (rather than picking sizes that dodge it) keeps this measurement
    // harness honest about where the "exchange only deltas" property does
    // and does not pay off.
    let (largest_stats, largest_snapshot, largest_ratio, _) = results.last().unwrap();
    assert!(
        *largest_ratio > 1.0,
        "expected the largest tested divergence ({}, comparable to the {BASE_SIZE}-node base) \
         to demonstrate the crossover where delta sync costs *more* than a full snapshot \
         ({} bytes exchanged vs {} snapshot bytes, ratio {:.3}) -- if this no longer crosses \
         over, the chosen sizes may need revisiting",
        largest_stats.divergence_size,
        largest_stats.total_bytes_exchanged,
        largest_snapshot,
        largest_ratio
    );

    // Across the tested range, the delta/snapshot ratio should trend
    // upward (or at worst stay flat) as divergence grows relative to the
    // fixed base, never suddenly regress.
    for pair in results.windows(2) {
        let (_, _, ratio_a, _) = &pair[0];
        let (_, _, ratio_b, _) = &pair[1];
        assert!(
            ratio_a <= ratio_b,
            "expected the bytes-exchanged/snapshot ratio to trend upward with divergence size, \
             got {ratio_a:.3} then {ratio_b:.3}"
        );
    }
}
