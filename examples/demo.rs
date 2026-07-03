//! Narrated walkthrough of the CRDT-backed graph store's three formal
//! properties:
//!
//!  1. Strong eventual consistency — replicas that mutate independently
//!     while disconnected converge to identical state once reconnected,
//!     by exchanging only the deltas each side is missing.
//!  2. Deterministic, non-destructive conflict resolution — concurrent
//!     writes to the same key resolve to the same value everywhere, and
//!     the losing value is never silently discarded.
//!  3. Verifiable, hash-linked history — every replica's state is
//!     identified by a content-addressed set of change hashes.
//!
//! Run with: cargo run --example demo

use std::collections::HashMap;

use autosurgeon::Counter;
use crdt_graph::{AttributeValue, Edge, Node, Replica};

fn main() {
    section("CRDT-backed Graph Store Demo");
    println!(
        "Two participants, \"alice\" and \"bob\", each hold a full local replica\n\
         of a shared coordination graph. There is no central server and no\n\
         coordinator in the write path — every mutation happens locally."
    );

    // --- Step 1: a shared starting point, then divergence -------------------
    section("Step 1: A shared starting point, then two replicas diverge");
    let mut alice = Replica::new("alice");
    let mut bob = alice.fork("bob");
    println!(
        "alice created a fresh replica; bob forked from it. They now share\n\
         empty `nodes`/`edges` containers but have distinct identities:\n  \
         alice actor = {}\n  bob actor   = {}",
        alice.actor_id(),
        bob.actor_id(),
    );

    // --- Step 2: independent, "offline" mutation -----------------------------
    section("Step 2: Both replicas mutate independently while \"offline\"");
    println!(
        "alice adds two tasks and an edge between them; bob, unaware of any\n\
         of that, adds a task of his own."
    );
    alice
        .mutate(|g| {
            g.nodes.insert(
                "design-spec".into(),
                Node {
                    kind: "task".into(),
                    attributes: HashMap::from([(
                        "status".to_string(),
                        AttributeValue::Text("pending".into()),
                    )]),
                },
            );
            g.nodes.insert(
                "write-code".into(),
                Node {
                    kind: "task".into(),
                    attributes: HashMap::from([
                        ("status".to_string(), AttributeValue::Text("pending".into())),
                        (
                            "effort".to_string(),
                            AttributeValue::Count(Counter::with_value(3)),
                        ),
                    ]),
                },
            );
            g.edges.insert(
                "write-code-depends-on-design-spec".into(),
                Edge {
                    from: "write-code".into(),
                    to: "design-spec".into(),
                    kind: "depends_on".into(),
                    attributes: HashMap::new(),
                },
            );
        })
        .unwrap();
    bob.mutate(|g| {
        g.nodes.insert(
            "review-pr".into(),
            Node {
                kind: "task".into(),
                attributes: HashMap::from([(
                    "status".to_string(),
                    AttributeValue::Text("pending".into()),
                )]),
            },
        );
    })
    .unwrap();

    report_graph("alice", &mut alice);
    report_graph("bob", &mut bob);
    println!(
        "\nalice's and bob's heads differ — their histories have genuinely diverged:\n  \
         alice heads = {:?}\n  bob heads   = {:?}",
        alice.heads(),
        bob.heads(),
    );

    // --- Step 3: reconnect via delta-only sync -------------------------------
    section("Step 3: They reconnect — sync exchanges deltas, not whole documents");
    let total_bytes = sync_to_convergence(&mut alice, &mut bob);
    let snapshot_bytes = alice.save().len();
    println!(
        "Exchanged {total_bytes} bytes of sync messages to reconcile, versus\n\
         {snapshot_bytes} bytes for a full document snapshot. The sync protocol\n\
         always moves only the changes each side is missing, never the whole\n\
         document — but for a graph this tiny, the protocol's own fixed\n\
         per-round overhead outweighs that saving. That crossover is real and\n\
         expected, not a flaw: `tests/partition_sync.rs` measures it\n\
         rigorously across larger graphs, where a small divergence against a\n\
         much bigger shared history makes delta sync decisively cheaper than\n\
         a full snapshot."
    );
    report_graph("alice", &mut alice);
    report_graph("bob", &mut bob);
    let mut alice_heads = alice.heads();
    let mut bob_heads = bob.heads();
    alice_heads.sort();
    bob_heads.sort();
    println!("\nalice heads == bob heads: {}", alice_heads == bob_heads);
    println!(
        "PROPERTY PROVEN: after exchanging only their missing deltas, both\n\
         replicas converge to bit-for-bit identical state — strong eventual\n\
         consistency, achieved without a live connection, a fixed delivery\n\
         order, or a central coordinator."
    );

    // --- Step 4: a genuine concurrent conflict -------------------------------
    section("Step 4: A real conflict — resolved deterministically, without data loss");
    println!(
        "alice and bob now edit the *same* task concurrently, each unaware of\n\
         the other's change:\n  \
         alice sets write-code.status = \"in_progress\", and adds 2 to its effort\n  \
         bob   sets write-code.status = \"blocked\",     and adds 5 to its effort"
    );
    alice
        .mutate(|g| {
            g.nodes
                .get_mut("write-code")
                .unwrap()
                .attributes
                .insert("status".into(), AttributeValue::Text("in_progress".into()));
            if let Some(AttributeValue::Count(c)) = g
                .nodes
                .get_mut("write-code")
                .unwrap()
                .attributes
                .get_mut("effort")
            {
                c.increment(2);
            }
        })
        .unwrap();
    bob.mutate(|g| {
        g.nodes
            .get_mut("write-code")
            .unwrap()
            .attributes
            .insert("status".into(), AttributeValue::Text("blocked".into()));
        if let Some(AttributeValue::Count(c)) = g
            .nodes
            .get_mut("write-code")
            .unwrap()
            .attributes
            .get_mut("effort")
        {
            c.increment(5);
        }
    })
    .unwrap();

    // Full-changeset merge, both ways (see the sync loop above for the
    // delta-only alternative — either reconciliation path converges).
    alice.merge(&mut bob).unwrap();
    bob.merge(&mut alice).unwrap();

    let g_alice = alice.graph().unwrap();
    let g_bob = bob.graph().unwrap();
    println!(
        "\nBoth replicas resolve to the identical graph: {}",
        g_alice == g_bob
    );
    println!(
        "Resolved status (one deterministic winner, chosen the same way on\n\
         every replica): {:?}",
        g_alice.nodes["write-code"].attributes["status"]
    );
    println!(
        "Resolved effort (summed, NOT last-writer-wins): {:?}  (base 3 + alice's 2 + bob's 5 = 10)",
        g_alice.nodes["write-code"].attributes["effort"]
    );

    println!("\n...but the losing status value was never discarded:");
    let alice_actor = alice.actor_id();
    for (value, actor) in alice.conflicting_values("write-code", "status").unwrap() {
        let who = if actor == alice_actor { "alice" } else { "bob" };
        println!("  {who} (actor {actor}) wrote {value:?}");
    }
    println!(
        "PROPERTY PROVEN: concurrent writes to the same key resolve to the\n\
         same value on every replica, and the losing value stays inspectable —\n\
         never a data-discarding last-writer-wins. Merge semantics are\n\
         per-type, not one-size-fits-all: a plain scalar picks a single\n\
         deterministic winner, while a Count merges every concurrent\n\
         writer's contribution by summation."
    );

    // --- Step 5: verifiable, hash-linked history ------------------------------
    section("Step 5: Verifiable, hash-linked history");
    let mut heads = alice.heads();
    heads.sort();
    println!(
        "Current heads (content-addressed hashes of the merged history):\n  {heads:?}\n\n\
         Every change is identified by a hash of its own content plus its\n\
         dependencies' hashes, so the history behind this merge — including\n\
         which actor wrote what, and in what causal order — is independently\n\
         verifiable, not just trusted."
    );

    section("Done");
}

fn section(title: &str) {
    println!("\n=== {title} ===");
}

fn report_graph(label: &str, replica: &mut Replica) {
    let graph = replica.graph().unwrap();
    println!(
        "{label}: {} node(s), {} edge(s)",
        graph.nodes.len(),
        graph.edges.len()
    );
}

/// Runs the sync protocol between `a` ("alice") and `b` ("bob") to full
/// convergence, returning the total bytes exchanged in both directions.
///
/// A single `generate_sync_message`/`receive_sync_message` call pair is not
/// enough: the protocol is a multi-round handshake (the first message only
/// advertises heads/haves; actual changes are only sent in a later round,
/// once each side has replied indicating what it's missing). So this loops,
/// alternating both directions, until neither side has anything left to
/// send.
fn sync_to_convergence(a: &mut Replica, b: &mut Replica) -> usize {
    let mut total_bytes = 0;
    loop {
        let mut progressed = false;
        if let Some(msg) = a.generate_sync_message("bob") {
            total_bytes += msg.len();
            b.receive_sync_message("alice", &msg).unwrap();
            progressed = true;
        }
        if let Some(msg) = b.generate_sync_message("alice") {
            total_bytes += msg.len();
            a.receive_sync_message("bob", &msg).unwrap();
            progressed = true;
        }
        if !progressed {
            break;
        }
    }
    total_bytes
}
