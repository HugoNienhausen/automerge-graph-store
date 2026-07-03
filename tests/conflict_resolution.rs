//! Proves concurrent writes merge deterministically, without discarding
//! data: (1) both replicas converge to the identical resolved value for a
//! plain scalar attribute conflict, (2) `conflicting_values()` still exposes
//! every concurrently-written value, each attributed to its writing
//! replica's `ActorId`, and (3) a `Count` attribute merges by summation
//! rather than picking a single winner — merge semantics are per-type, not
//! uniformly last-writer-wins.

use std::collections::HashMap;

use automerge::ActorId;
use autosurgeon::Counter;
use crdt_graph::{AttributeValue, Node, Replica};

fn shared_base() -> Replica {
    let mut alice = Replica::new("alice");
    alice
        .mutate(|g| {
            g.nodes.insert(
                "n1".into(),
                Node {
                    kind: "task".into(),
                    attributes: HashMap::from([
                        ("status".to_string(), AttributeValue::Text("pending".into())),
                        (
                            "score".to_string(),
                            AttributeValue::Count(Counter::with_value(10)),
                        ),
                    ]),
                },
            );
        })
        .unwrap();
    alice
}

#[test]
fn concurrent_scalar_writes_converge_deterministically_without_losing_data() {
    let mut alice = shared_base();
    let mut bob = alice.fork("bob");

    let alice_actor = alice.actor_id();
    let bob_actor = bob.actor_id();

    // Concurrently, both replicas (unaware of each other) set the *same*
    // attribute on the *same* node to *different* values.
    alice
        .mutate(|g| {
            g.nodes
                .get_mut("n1")
                .unwrap()
                .attributes
                .insert("status".into(), AttributeValue::Text("in_progress".into()));
        })
        .unwrap();
    bob.mutate(|g| {
        g.nodes
            .get_mut("n1")
            .unwrap()
            .attributes
            .insert("status".into(), AttributeValue::Text("blocked".into()));
    })
    .unwrap();

    // Reconcile both ways so both replicas end up fully merged.
    alice.merge(&mut bob).unwrap();
    bob.merge(&mut alice).unwrap();

    // (a) Determinism: both replicas resolve the conflict to the identical
    // winning value.
    let g_alice = alice.graph().unwrap();
    let g_bob = bob.graph().unwrap();
    assert_eq!(g_alice, g_bob, "replicas disagree on the resolved graph");

    let resolved = &g_alice.nodes["n1"].attributes["status"];
    assert!(
        matches!(resolved, AttributeValue::Text(s) if s == "in_progress" || s == "blocked"),
        "unexpected resolved value: {resolved:?}"
    );

    // (b) No data loss: both concurrent values are still visible, each
    // attributed to the replica that actually wrote it.
    let conflicts = alice.conflicting_values("n1", "status").unwrap();
    assert_eq!(
        conflicts.len(),
        2,
        "expected both concurrent values to still be visible, got {conflicts:?}"
    );

    let by_actor: HashMap<ActorId, AttributeValue> = conflicts.into_iter().map(|(v, a)| (a, v)).collect();
    assert_eq!(
        by_actor.get(&alice_actor),
        Some(&AttributeValue::Text("in_progress".into())),
        "alice's own written value is missing from the conflict set"
    );
    assert_eq!(
        by_actor.get(&bob_actor),
        Some(&AttributeValue::Text("blocked".into())),
        "bob's own written value is missing from the conflict set"
    );
}

#[test]
fn concurrent_count_increments_merge_by_summation_not_last_writer_wins() {
    let mut alice = shared_base();
    let mut bob = alice.fork("bob");

    // Concurrently increment the same Count attribute on both sides.
    alice
        .mutate(|g| {
            if let Some(AttributeValue::Count(counter)) =
                g.nodes.get_mut("n1").unwrap().attributes.get_mut("score")
            {
                counter.increment(5);
            } else {
                panic!("expected a Count attribute");
            }
        })
        .unwrap();
    bob.mutate(|g| {
        if let Some(AttributeValue::Count(counter)) =
            g.nodes.get_mut("n1").unwrap().attributes.get_mut("score")
        {
            counter.increment(3);
        } else {
            panic!("expected a Count attribute");
        }
    })
    .unwrap();

    alice.merge(&mut bob).unwrap();
    bob.merge(&mut alice).unwrap();

    for (who, replica) in [("alice", &mut alice), ("bob", &mut bob)] {
        let graph = replica.graph().unwrap();
        match &graph.nodes["n1"].attributes["score"] {
            AttributeValue::Count(counter) => assert_eq!(
                counter.value(),
                18, // base 10 + alice's 5 + bob's 3, summed, not last-writer-wins
                "{who}'s merged Count value is not the sum of both concurrent increments"
            ),
            other => panic!("{who}: expected a Count attribute, got {other:?}"),
        }
    }
}
