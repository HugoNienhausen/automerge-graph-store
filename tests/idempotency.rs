//! Proves idempotent delivery: re-applying the exact same sync message bytes
//! a second time must not change either the graph or the change history.
//!
//! `bob` is created via `alice.fork("bob")` rather than an independent
//! `Replica::new("bob")`, matching the pattern used throughout this crate's
//! test suite: two replicas can only merge/sync cleanly if they share a
//! common ancestor (see the doc comment on `Replica::new`). An independent
//! `new()` would give bob its own separate, competing `nodes`/`edges`
//! container objects, which is a different scenario (and a real conflict)
//! than the one this test is about.
//!
//! Note the automerge sync protocol is a multi-round handshake, not a
//! single-shot transfer: the first message from a brand new `sync::State`
//! only advertises heads/haves, and actual `Change`s are only sent in a
//! later round once the peer has replied indicating what it's missing. So
//! both tests here run the protocol to full convergence first (capturing
//! every message alice sends bob along the way), then re-deliver the *last*
//! message alice sent bob - the one that actually carried the new node - to
//! test idempotency, rather than assuming a single `generate_sync_message`
//! call is enough to transfer anything on the first round.

use std::collections::HashMap;

use crdt_graph::{AttributeValue, Node, Replica};

/// Runs the sync protocol between `alice` and `bob` to full convergence,
/// returning every message alice sent to bob along the way (in order).
fn sync_to_convergence_capturing_messages_to_bob(
    alice: &mut Replica,
    bob: &mut Replica,
) -> Vec<Vec<u8>> {
    let mut messages_to_bob = Vec::new();
    loop {
        let mut progressed = false;
        if let Some(msg) = alice.generate_sync_message("bob") {
            progressed = true;
            bob.receive_sync_message("alice", &msg).unwrap();
            messages_to_bob.push(msg);
        }
        if let Some(msg) = bob.generate_sync_message("alice") {
            progressed = true;
            alice.receive_sync_message("bob", &msg).unwrap();
        }
        if !progressed {
            break;
        }
    }
    messages_to_bob
}

#[test]
fn re_delivering_the_same_sync_message_does_not_change_state() {
    let mut alice = Replica::new("alice");
    let mut bob = alice.fork("bob");

    alice
        .mutate(|g| {
            g.nodes.insert(
                "n1".into(),
                Node {
                    kind: "task".into(),
                    attributes: HashMap::from([(
                        "title".to_string(),
                        AttributeValue::Text("write report".into()),
                    )]),
                },
            );
        })
        .unwrap();

    // Run the protocol to full convergence, then take the last message alice
    // sent bob - the one guaranteed to have actually carried the new node.
    let messages_to_bob = sync_to_convergence_capturing_messages_to_bob(&mut alice, &mut bob);
    let message = messages_to_bob
        .last()
        .expect("alice has changes bob doesn't, so at least one message must have been sent")
        .clone();

    let graph_after_first = bob.graph().unwrap();
    let mut heads_after_first = bob.heads();
    heads_after_first.sort();

    // Sanity: convergence actually happened (this isn't vacuously true
    // because bob started empty and stayed empty).
    assert_eq!(graph_after_first.nodes.len(), 1);

    // Re-deliver the exact same bytes a second time (e.g. simulating an
    // at-least-once transport that redelivers a message).
    bob.receive_sync_message("alice", &message).unwrap();
    let graph_after_second = bob.graph().unwrap();
    let mut heads_after_second = bob.heads();
    heads_after_second.sort();

    assert_eq!(
        graph_after_first, graph_after_second,
        "re-applying the same sync message changed the graph"
    );
    assert_eq!(
        heads_after_first, heads_after_second,
        "re-applying the same sync message changed the change history heads"
    );
}

#[test]
fn redelivery_is_still_a_no_op_after_a_third_application() {
    // Belt-and-braces: idempotency should hold for any number of repeats, not
    // just exactly two.
    let mut alice = Replica::new("alice");
    let mut bob = alice.fork("bob");

    alice
        .mutate(|g| {
            g.nodes.insert(
                "n1".into(),
                Node {
                    kind: "task".into(),
                    attributes: HashMap::new(),
                },
            );
        })
        .unwrap();

    let messages_to_bob = sync_to_convergence_capturing_messages_to_bob(&mut alice, &mut bob);
    let message = messages_to_bob.last().unwrap().clone();

    // Re-deliver on top of the already-converged state, for any number of
    // repeats.
    for _ in 0..3 {
        bob.receive_sync_message("alice", &message).unwrap();
    }

    let graph = bob.graph().unwrap();
    assert_eq!(graph.nodes.len(), 1);
}
