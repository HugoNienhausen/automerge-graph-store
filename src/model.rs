//! The typed data model reconciled into / hydrated out of an Automerge document.
//!
//! `Graph`, `Node`, `Edge` and `AttributeValue` all derive `autosurgeon::Reconcile`
//! and `autosurgeon::Hydrate`, so a `Graph` value can be written into an Automerge
//! document (`autosurgeon::reconcile`) and read back out (`autosurgeon::hydrate`)
//! without any hand-written mapping code. See `Replica` in `replica.rs` for the
//! document-level wrapper that actually does the reconcile/hydrate calls.

use std::collections::HashMap;

use autosurgeon::{Hydrate, Reconcile};

/// The full replicated graph: entities (`Node`) and relationships (`Edge`), each
/// keyed by a caller-supplied string id.
///
/// Nodes and edges are stored in `HashMap`s rather than `Vec`s deliberately: a
/// `HashMap` key gives autosurgeon a stable identity for each entry for free, which
/// sidesteps the "concurrent insert-at-front vs remove" positional-conflict problem
/// that a plain `Vec<T>` has (autosurgeon's docs recommend a `#[key]` attribute to
/// work around this for lists; keying by map entry avoids needing that entirely).
#[derive(Debug, Clone, PartialEq, Default, Reconcile, Hydrate)]
pub struct Graph {
    pub nodes: HashMap<String, Node>,
    pub edges: HashMap<String, Edge>,
}

/// An entity in the graph.
#[derive(Debug, Clone, PartialEq, Reconcile, Hydrate)]
pub struct Node {
    pub kind: String,
    pub attributes: HashMap<String, AttributeValue>,
}

/// A directed relationship between two nodes, referenced by id.
///
/// `from`/`to` are plain strings, not Automerge object references, so Automerge has
/// no built-in concept of a "foreign key" here: deleting a node does not cascade-delete
/// edges that point to it. `Graph::dangling_edges` / `without_dangling_edges` exist
/// precisely to enforce that integrity at the application level. See the design
/// rationale on those methods below.
#[derive(Debug, Clone, PartialEq, Reconcile, Hydrate)]
pub struct Edge {
    pub from: String,
    pub to: String,
    pub kind: String,
    pub attributes: HashMap<String, AttributeValue>,
}

/// A dynamically-typed attribute value attached to a `Node` or `Edge`.
///
/// autosurgeon's derive represents this as a tagged map in the underlying document
/// (e.g. `{"Text": "hello"}`, `{"Count": 3}`), so adding a new variant is a
/// non-breaking, additive change to the document schema.
///
/// `PartialEq` is hand-implemented rather than derived because
/// `autosurgeon::Counter` (a foreign type) doesn't implement it; see the impl below.
#[derive(Debug, Clone, Reconcile, Hydrate)]
pub enum AttributeValue {
    Text(String),
    /// NOTE: fine as generic scalar storage, but if a numeric attribute ever feeds a
    /// downstream comparison, bid, or ranking calculation, `f64` risks breaking
    /// bit-for-bit convergence checks via rounding or NaN. Anything that will be
    /// *compared* downstream should use an integer or fixed-point type instead; this
    /// variant is kept `f64` here only as generic, non-load-bearing scalar storage.
    Number(f64),
    Flag(bool),
    /// Merges by summation across concurrent increments, not last-writer-wins -
    /// demonstrates that Automerge's conflict resolution is per-type, not uniformly
    /// "pick one writer and discard the rest."
    Count(autosurgeon::Counter),
}

impl PartialEq for AttributeValue {
    /// `autosurgeon::Counter` has no `PartialEq` of its own (it tracks
    /// original/increment state, not just a value), so `Count` variants are
    /// compared by their resolved `.value()` instead.
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (AttributeValue::Text(a), AttributeValue::Text(b)) => a == b,
            (AttributeValue::Number(a), AttributeValue::Number(b)) => a == b,
            (AttributeValue::Flag(a), AttributeValue::Flag(b)) => a == b,
            (AttributeValue::Count(a), AttributeValue::Count(b)) => a.value() == b.value(),
            _ => false,
        }
    }
}

impl Graph {
    /// IDs of edges whose `from` or `to` no longer resolves to an existing node.
    ///
    /// A concurrent "delete node" vs. "update node / add edge referencing it" is
    /// exactly the kind of anomaly map-of-structs CRDTs are known for: Automerge
    /// itself stays perfectly consistent (the delete and the concurrent nested write
    /// target different (object, key) pairs, so they're not even a conflict in
    /// Automerge's terms) but the *materialized* graph can end up with edges that
    /// point nowhere. This method makes that condition inspectable.
    pub fn dangling_edges(&self) -> Vec<String> {
        self.edges
            .iter()
            .filter(|(_, edge)| {
                !self.nodes.contains_key(&edge.from) || !self.nodes.contains_key(&edge.to)
            })
            .map(|(id, _)| id.clone())
            .collect()
    }

    /// Same graph with dangling edges removed.
    ///
    /// Pure function of `self` - it only inspects the already-hydrated struct, never
    /// touches the document - so two replicas with bit-for-bit identical documents
    /// always produce bit-for-bit identical sanitized views: pruning cannot itself
    /// introduce divergence between replicas.
    ///
    /// DELIBERATE SCOPE DECISION, not an accidental default: this drops the edge (and
    /// the historical fact it encoded, e.g. "this task was assigned to that entity
    /// before it was removed") from every caller of `Replica::graph()`. For this pass
    /// that's the simplest and safest behavior for a first foundation layer. Use
    /// `Replica::graph_raw()` / `dangling_edges()` if you need to recover that fact -
    /// they still expose the edge's own id/kind/attributes and which id it pointed
    /// to, though not the deleted node's own data, which is gone from every view once
    /// deleted, by design. If a higher layer later needs dangling references to be a
    /// distinguishable, first-class state rather than something only discoverable via
    /// `dangling_edges()`, the named extension point is to give edge endpoints a
    /// tombstone marker (e.g. `EdgeEndpoint { id: String, deleted: bool }` instead of
    /// a bare `String`) - not built now, just recorded here so it's found, not
    /// rediscovered.
    pub fn without_dangling_edges(&self) -> Graph {
        let dangling = self.dangling_edges();
        Graph {
            nodes: self.nodes.clone(),
            edges: self
                .edges
                .iter()
                .filter(|(id, _)| !dangling.contains(id))
                .map(|(id, edge)| (id.clone(), edge.clone()))
                .collect(),
        }
    }
}
