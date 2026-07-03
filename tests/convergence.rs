//! Proves commutative + associative merge: three independently-mutating
//! replicas reach the exact same graph regardless of the order in which they
//! pairwise sync with one another.

use std::collections::HashMap;

use crdt_graph::{AttributeValue, Edge, Node, Replica};

/// Runs the delta sync protocol between two replicas until both sides report
/// nothing left to send (`generate_sync_message` returns `None` on both sides
/// in the same round). This exercises the "exchange only deltas" path, not
/// the whole-document `merge()` path.
fn sync(a: &mut Replica, a_label: &str, b: &mut Replica, b_label: &str) {
    loop {
        let mut progressed = false;
        if let Some(msg) = a.generate_sync_message(a_label) {
            progressed = true;
            b.receive_sync_message(b_label, &msg).unwrap();
        }
        if let Some(msg) = b.generate_sync_message(b_label) {
            progressed = true;
            a.receive_sync_message(a_label, &msg).unwrap();
        }
        if !progressed {
            break;
        }
    }
}

#[derive(Clone, Copy)]
enum Pair {
    AliceBob,
    BobCarol,
    AliceCarol,
}

/// Syncs alice/bob/carol pairwise in the given order until the whole trio has
/// converged. Because the sync protocol propagates deltas transitively (a
/// replica forwards whatever it has, regardless of who originated it), three
/// pairwise syncs are enough to fully converge a 3-node mesh, in any order.
fn converge_trio(alice: &mut Replica, bob: &mut Replica, carol: &mut Replica, order: [Pair; 3]) {
    for pair in order {
        match pair {
            Pair::AliceBob => sync(alice, "bob", bob, "alice"),
            Pair::BobCarol => sync(bob, "carol", carol, "bob"),
            Pair::AliceCarol => sync(alice, "carol", carol, "alice"),
        }
    }
}

/// Seeds three replicas that each contribute one distinct piece of data.
///
/// Alice, bob and carol all [`Replica::fork`] from one shared genesis rather
/// than each calling `Replica::new` independently. This matters at the CRDT
/// level, not just for convenience: `Replica::new` establishes the
/// `nodes`/`edges` map objects scoped to *its own* history, so three
/// genuinely independent `new()` calls would each create a *different*
/// object for the same "nodes" key. Merging them would then be a real
/// concurrent object-creation conflict at the root, where automerge keeps
/// only one winner - silently dropping the other two replicas' contributions
/// from the typed view. Forking from a shared genesis instead means alice,
/// bob and carol all point at the *same* underlying map objects, so their
/// inserts of different keys ("alice-node" vs "bob-node" vs "carol-node")
/// merge as a clean union, which is what this test is actually meant to
/// exercise.
fn seed_replicas() -> (Replica, Replica, Replica) {
    let mut genesis = Replica::new("genesis");
    let mut alice = genesis.fork("alice");
    let mut bob = genesis.fork("bob");
    let mut carol = genesis.fork("carol");

    alice
        .mutate(|g| {
            g.nodes.insert(
                "alice-node".into(),
                Node {
                    kind: "person".into(),
                    attributes: HashMap::from([(
                        "name".to_string(),
                        AttributeValue::Text("Alice".into()),
                    )]),
                },
            );
        })
        .unwrap();

    bob.mutate(|g| {
        g.nodes.insert(
            "bob-node".into(),
            Node {
                kind: "person".into(),
                attributes: HashMap::from([(
                    "name".to_string(),
                    AttributeValue::Text("Bob".into()),
                )]),
            },
        );
    })
    .unwrap();

    carol
        .mutate(|g| {
            g.nodes.insert(
                "carol-node".into(),
                Node {
                    kind: "person".into(),
                    attributes: HashMap::from([(
                        "name".to_string(),
                        AttributeValue::Text("Carol".into()),
                    )]),
                },
            );
            g.edges.insert(
                "carol-knows-alice".into(),
                Edge {
                    from: "carol-node".into(),
                    to: "alice-node".into(),
                    kind: "knows".into(),
                    attributes: HashMap::new(),
                },
            );
        })
        .unwrap();

    (alice, bob, carol)
}

#[test]
fn three_replicas_converge_regardless_of_sync_order() {
    // Run 1: alice<->bob, then bob<->carol, then alice<->carol.
    let (mut alice1, mut bob1, mut carol1) = seed_replicas();
    converge_trio(
        &mut alice1,
        &mut bob1,
        &mut carol1,
        [Pair::AliceBob, Pair::BobCarol, Pair::AliceCarol],
    );

    let g_alice1 = alice1.graph().unwrap();
    let g_bob1 = bob1.graph().unwrap();
    let g_carol1 = carol1.graph().unwrap();
    assert_eq!(g_alice1, g_bob1, "run 1: alice and bob diverged");
    assert_eq!(g_bob1, g_carol1, "run 1: bob and carol diverged");

    // Run 2: same starting data, different pairing order.
    let (mut alice2, mut bob2, mut carol2) = seed_replicas();
    converge_trio(
        &mut alice2,
        &mut bob2,
        &mut carol2,
        [Pair::BobCarol, Pair::AliceCarol, Pair::AliceBob],
    );

    let g_alice2 = alice2.graph().unwrap();
    let g_bob2 = bob2.graph().unwrap();
    let g_carol2 = carol2.graph().unwrap();
    assert_eq!(g_alice2, g_bob2, "run 2: alice and bob diverged");
    assert_eq!(g_bob2, g_carol2, "run 2: bob and carol diverged");

    // Commutativity + associativity: the exchange order must not affect the
    // final converged state.
    assert_eq!(
        g_alice1, g_alice2,
        "final graph differs depending on sync order"
    );

    // Sanity: all three distinct contributions actually made it into the
    // converged graph (this isn't trivially true of an empty graph).
    assert_eq!(g_alice1.nodes.len(), 3);
    assert_eq!(g_alice1.edges.len(), 1);
}

#[test]
fn converged_replicas_share_the_same_heads() {
    // Hash-linked history: once fully synced, replicas should agree on the
    // set of change hashes at the tip of history, not just on the derived
    // graph value.
    let (mut alice, mut bob, mut carol) = seed_replicas();
    converge_trio(
        &mut alice,
        &mut bob,
        &mut carol,
        [Pair::AliceBob, Pair::BobCarol, Pair::AliceCarol],
    );

    let mut heads_alice = alice.heads();
    let mut heads_bob = bob.heads();
    let mut heads_carol = carol.heads();
    heads_alice.sort();
    heads_bob.sort();
    heads_carol.sort();

    assert_eq!(heads_alice, heads_bob);
    assert_eq!(heads_bob, heads_carol);
    // Three independent, concurrent commits (one per replica) means three
    // heads, not one — nobody's change causally depends on another's.
    assert_eq!(heads_alice.len(), 3);
}
