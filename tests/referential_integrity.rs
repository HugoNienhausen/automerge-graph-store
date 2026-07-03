//! Proves that partitions reconverge without corrupting *state*, not just
//! without corrupting the underlying Automerge document: a concurrent
//! node-delete vs. node-update/edge-add must not leave dangling references
//! in the graph applications actually read.
//!
//! DELIBERATE SCOPE NOTE (see design decision #8 in the approved plan): this
//! test asserts that `graph()` permanently drops edges left dangling by a
//! concurrent node deletion. That is a deliberate, revisitable choice for
//! this pass, not a claim that the historical fact "this edge once pointed
//! at a real node" never matters -- `graph_raw()` is the documented escape
//! hatch for recovering it.

use std::collections::HashMap;

use crdt_graph::{AttributeValue, Edge, Node, Replica};

fn shared_base() -> Replica {
    let mut alice = Replica::new("alice");
    alice
        .mutate(|g| {
            g.nodes.insert(
                "n1".into(),
                Node {
                    kind: "task".into(),
                    attributes: HashMap::new(),
                },
            );
            g.nodes.insert(
                "n2".into(),
                Node {
                    kind: "task".into(),
                    attributes: HashMap::new(),
                },
            );
            g.edges.insert(
                "e1".into(),
                Edge {
                    from: "n1".into(),
                    to: "n2".into(),
                    kind: "depends_on".into(),
                    attributes: HashMap::new(),
                },
            );
        })
        .unwrap();
    alice
}

#[test]
fn concurrent_delete_vs_update_reconverges_without_corrupting_state() {
    let mut alice = shared_base();
    let mut bob = alice.fork("bob");

    // Alice deletes n1 without touching e1.
    alice
        .mutate(|g| {
            g.nodes.remove("n1");
        })
        .unwrap();

    // Bob, unaware of the delete, updates n1 and adds a second edge that
    // also references it.
    bob.mutate(|g| {
        g.nodes
            .get_mut("n1")
            .unwrap()
            .attributes
            .insert("touched".into(), AttributeValue::Flag(true));
        g.edges.insert(
            "e2".into(),
            Edge {
                from: "n1".into(),
                to: "n2".into(),
                kind: "blocks".into(),
                attributes: HashMap::new(),
            },
        );
    })
    .unwrap();

    alice.merge(&mut bob).unwrap();
    bob.merge(&mut alice).unwrap();

    let g_alice = alice.graph().unwrap();
    let g_bob = bob.graph().unwrap();

    // The delete (targets the "nodes" map's "n1" key) and bob's nested write
    // (targets a key inside n1's own "attributes" object) land on different
    // (object, key) pairs -- this isn't even a CRDT conflict. Assert that,
    // don't assume it.
    assert!(
        !g_alice.nodes.contains_key("n1"),
        "n1 should have been deleted"
    );
    assert!(
        !g_bob.nodes.contains_key("n1"),
        "n1 should have been deleted on bob too"
    );
    assert!(g_alice.nodes.contains_key("n2"), "n2 was never touched, must survive");

    // Both e1 (orphaned by the delete) and e2 (added concurrently, pointing
    // at the already-deleted n1) are filtered as dangling by the sanitized
    // view -- on *both* replicas.
    assert!(!g_alice.edges.contains_key("e1"));
    assert!(!g_alice.edges.contains_key("e2"));
    assert!(!g_bob.edges.contains_key("e1"));
    assert!(!g_bob.edges.contains_key("e2"));

    // Nothing was silently destroyed: the raw view still has both edges,
    // just hidden from the sanitized `graph()` view.
    let raw_alice = alice.graph_raw().unwrap();
    let raw_bob = bob.graph_raw().unwrap();
    assert!(raw_alice.edges.contains_key("e1"));
    assert!(raw_alice.edges.contains_key("e2"));
    assert!(raw_bob.edges.contains_key("e1"));
    assert!(raw_bob.edges.contains_key("e2"));

    // Pruning is deterministic: both replicas land on the identical
    // sanitized graph, so filtering dangling edges doesn't itself
    // reintroduce divergence.
    assert_eq!(g_alice, g_bob);
}
