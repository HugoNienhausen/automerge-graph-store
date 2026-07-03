use std::collections::HashMap;

use automerge::{
    sync::{self, SyncDoc},
    ActorId, AutoCommit, ChangeHash, ObjId, ReadDoc, ROOT,
};
use autosurgeon::{hydrate, reconcile};

use crate::model::{AttributeValue, Graph};

/// Errors produced by [`Replica`] operations.
///
/// Wraps the underlying automerge/autosurgeon error types so callers of this
/// crate never need to depend on those crates directly.
#[derive(Debug, thiserror::Error)]
pub enum ReplicaError {
    #[error("automerge error: {0}")]
    Automerge(#[from] automerge::AutomergeError),

    #[error("failed to reconcile graph into document: {0}")]
    Reconcile(#[from] autosurgeon::ReconcileError),

    #[error("failed to hydrate graph from document: {0}")]
    Hydrate(#[from] autosurgeon::HydrateError),

    #[error("failed to decode sync message: {0}")]
    ReadMessage(#[from] sync::ReadMessageError),

    #[error("unexpected document shape: {0}")]
    UnexpectedShape(String),
}

/// A single local replica of the graph.
///
/// Wraps an [`automerge::AutoCommit`] document together with per-peer sync
/// state. Every participant in the system holds one of these; there is no
/// shared/central replica and no coordinator in the write path.
pub struct Replica {
    pub name: String,
    doc: AutoCommit,
    peers: HashMap<String, sync::State>,
}

impl Replica {
    /// Create a brand new, empty replica with a randomly generated actor id.
    ///
    /// Immediately reconciles an empty [`Graph`] into the fresh document so the
    /// `nodes`/`edges` map objects exist from the start (scoped to this
    /// replica's own history). This matters for more than just avoiding a
    /// hydrate error on an untouched document: if multiple independently
    /// created replicas each established their *own* `nodes`/`edges` object on
    /// first write, that would be a genuine concurrent object-creation
    /// conflict (two different map objects competing for the same key), and
    /// automerge would deterministically pick ONE of them as the winner,
    /// silently discarding the other replica's entire node/edge collection
    /// from the typed view. Establishing the containers once here means
    /// independent replicas that need to converge on a shared collection must
    /// [`Replica::fork`] from a common instance rather than each calling
    /// `new()` — the same requirement any Automerge-backed collection has.
    pub fn new(name: impl Into<String>) -> Self {
        let mut doc = AutoCommit::new();
        reconcile(&mut doc, &Graph::default())
            .expect("reconciling an empty Graph into a fresh document cannot fail");
        doc.commit();
        Self {
            name: name.into(),
            doc,
            peers: HashMap::new(),
        }
    }

    /// Load a replica from previously saved document bytes (see [`Replica::save`]).
    pub fn load(name: impl Into<String>, bytes: &[u8]) -> Result<Self, ReplicaError> {
        let doc = AutoCommit::load(bytes)?;
        Ok(Self {
            name: name.into(),
            doc,
            peers: HashMap::new(),
        })
    }

    /// Serialize the full document to bytes, for persistence or for bootstrapping
    /// a new replica via [`Replica::load`].
    pub fn save(&mut self) -> Vec<u8> {
        self.doc.save()
    }

    /// Fork this replica into a new, independent replica that starts from the
    /// exact same document state but has a distinct actor id.
    ///
    /// This is the standard way to simulate "two participants starting from a
    /// shared base, then going offline and diverging independently," used
    /// throughout this crate's test suite. Distinct actor ids matter: without
    /// them, concurrent writes from what should be two different
    /// participants would be indistinguishable in [`Replica::conflicting_values`]
    /// (automerge also requires any single actor's own changes to be strictly
    /// sequential, so sharing an actor id across independently-diverging
    /// replicas is unsafe, not just cosmetically wrong).
    pub fn fork(&mut self, name: impl Into<String>) -> Replica {
        Replica {
            name: name.into(),
            doc: self.doc.fork().with_actor(ActorId::random()),
            peers: HashMap::new(),
        }
    }

    /// Hydrate the current graph, filtering out any edge whose `from`/`to`
    /// endpoint no longer resolves to an existing node.
    ///
    /// DELIBERATE SCOPE DECISION (see design decision #8 in the plan): a
    /// dangling edge can encode a real historical fact, but for this pass
    /// `graph()` always returns the sanitized view. Use [`Replica::graph_raw`]
    /// if you need to recover dangling edges.
    pub fn graph(&mut self) -> Result<Graph, ReplicaError> {
        Ok(self.graph_raw()?.without_dangling_edges())
    }

    /// Hydrate the current graph without filtering dangling edges. For
    /// debugging/inspection/audit use only — prefer [`Replica::graph`] for
    /// normal reads.
    pub fn graph_raw(&mut self) -> Result<Graph, ReplicaError> {
        let graph: Graph = hydrate(&self.doc)?;
        Ok(graph)
    }

    /// DEMO ERGONOMICS, NOT THE HOT-PATH API: hydrates the *entire* graph,
    /// runs `f`, then reconciles the *entire* struct back against the
    /// document. autosurgeon diffs the whole hydrated value on every call, so
    /// this is O(graph size) per call, not O(1) per attribute write. Fine for
    /// this crate's demo-sized graphs and for proving CRDT properties; a real
    /// high-frequency mutation loop over a large graph should use targeted
    /// raw automerge `put()` calls scoped to a single node/attribute path
    /// instead of this wrapper.
    pub fn mutate(&mut self, f: impl FnOnce(&mut Graph)) -> Result<(), ReplicaError> {
        let mut graph = self.graph_raw()?;
        f(&mut graph);
        reconcile(&mut self.doc, &graph)?;
        self.doc.commit();
        Ok(())
    }

    /// Whole-changeset merge: pulls in every change from `other` that isn't
    /// already present in `self`. Simple bulk convergence; use
    /// [`Replica::generate_sync_message`]/[`Replica::receive_sync_message`]
    /// instead when you want to exchange only the deltas each side is
    /// missing.
    pub fn merge(&mut self, other: &mut Replica) -> Result<Vec<ChangeHash>, ReplicaError> {
        Ok(self.doc.merge(&mut other.doc)?)
    }

    /// Generate the next sync message to send to `peer`, or `None` if there is
    /// nothing left to send (the peer is believed to be up to date).
    ///
    /// This is the delta-only reconciliation path: messages carry just the
    /// changes the remote is missing, not the whole document. Returned as
    /// plain bytes (via `sync::Message::encode`) so this can be carried over
    /// any transport (file, queue, socket) without this crate depending on
    /// one — call this on the sending side and pass the bytes to
    /// [`Replica::receive_sync_message`] on the receiving side, however they
    /// get there.
    ///
    /// Signing seam: each underlying `automerge::Change` exposes
    /// `actor_id()` and `raw_bytes()` (confirmed against automerge 0.10.0), so
    /// a future signature layer could sign/verify per-change, per-actor,
    /// before changes leave a replica or after they arrive — without
    /// reworking this API.
    pub fn generate_sync_message(&mut self, peer: &str) -> Option<Vec<u8>> {
        let state = self
            .peers
            .entry(peer.to_string())
            .or_insert_with(sync::State::new);
        self.doc
            .sync()
            .generate_sync_message(state)
            .map(|msg| msg.encode())
    }

    /// Apply a sync message received from `peer` (see
    /// [`Replica::generate_sync_message`]).
    pub fn receive_sync_message(&mut self, peer: &str, msg: &[u8]) -> Result<(), ReplicaError> {
        let message = sync::Message::decode(msg)?;
        let state = self
            .peers
            .entry(peer.to_string())
            .or_insert_with(sync::State::new);
        self.doc.sync().receive_sync_message(state, message)?;
        Ok(())
    }

    /// Current heads: a content-addressed, hash-linked fingerprint of
    /// history. Two replicas with identical heads have identical state.
    pub fn heads(&mut self) -> Vec<ChangeHash> {
        self.doc.get_heads()
    }

    /// This replica's own actor id — the identity attached to any change it
    /// commits. Exposed mainly so tests/demos can confirm which replica
    /// authored which value in [`Replica::conflicting_values`].
    pub fn actor_id(&self) -> ActorId {
        self.doc.get_actor().clone()
    }

    /// Every concurrently-written value for `attribute` on the node or edge
    /// identified by `entity_id`, each tagged with the actor that wrote it.
    ///
    /// Proves conflicts are resolved deterministically WITHOUT discarding
    /// data: [`Replica::graph`]/[`Replica::mutate`] only ever surface the
    /// single, deterministically-chosen winner (autosurgeon's `Hydrate` uses
    /// automerge's `ReadDoc::get` under the hood, which always picks one
    /// winner). This method drops to the raw document and uses
    /// `ReadDoc::get_all` instead, which returns every value concurrent
    /// writers produced for the same key — the losing values are never
    /// discarded, only hidden from the normal typed view.
    pub fn conflicting_values(
        &self,
        entity_id: &str,
        attribute: &str,
    ) -> Result<Vec<(AttributeValue, ActorId)>, ReplicaError> {
        let entity_obj = self.find_entity(entity_id)?;
        let attributes_obj = self.get_obj(&entity_obj, "attributes")?;

        let top = self.doc.get_all(&attributes_obj, attribute)?;
        if top.is_empty() {
            return Err(ReplicaError::UnexpectedShape(format!(
                "no attribute '{attribute}' on '{entity_id}'"
            )));
        }

        if top.len() > 1 {
            // Concurrent writers produced distinct tagged-map objects for this
            // key (e.g. the enum variant itself changed, or the key was
            // created concurrently on both sides).
            return top
                .into_iter()
                .map(|(_, obj)| {
                    let actor = require_actor(&obj)?;
                    let value = self.hydrate_attribute_object(&obj)?;
                    Ok((value, actor))
                })
                .collect();
        }

        // Exactly one tagged-map object survived at the top level. Both
        // writers kept the same enum variant and updated its inner scalar in
        // place, so a conflict, if any, shows up one level deeper on the tag
        // key itself.
        let (_, tag_obj) = top.into_iter().next().expect("checked len == 1 above");
        let tag = self.variant_tag(&tag_obj)?;
        let inner = self.doc.get_all(&tag_obj, tag.as_str())?;
        inner
            .into_iter()
            .map(|(value, obj)| {
                let actor = require_actor(&obj)?;
                let attr = attribute_value_from_scalar(&tag, value)?;
                Ok((attr, actor))
            })
            .collect()
    }

    fn variant_tag(&self, obj: &ObjId) -> Result<String, ReplicaError> {
        self.doc.keys(obj).next().ok_or_else(|| {
            ReplicaError::UnexpectedShape("attribute object has no variant tag".into())
        })
    }

    fn hydrate_attribute_object(&self, obj: &ObjId) -> Result<AttributeValue, ReplicaError> {
        let tag = self.variant_tag(obj)?;
        let (value, _) = self.doc.get(obj, tag.as_str())?.ok_or_else(|| {
            ReplicaError::UnexpectedShape(format!("variant tag '{tag}' has no value"))
        })?;
        attribute_value_from_scalar(&tag, value)
    }

    fn find_entity(&self, entity_id: &str) -> Result<ObjId, ReplicaError> {
        for collection in ["nodes", "edges"] {
            let coll_obj = self.get_obj(&ROOT, collection)?;
            if let Some((_, obj)) = self.doc.get(&coll_obj, entity_id)? {
                return Ok(obj);
            }
        }
        Err(ReplicaError::UnexpectedShape(format!(
            "no node or edge with id '{entity_id}'"
        )))
    }

    fn get_obj(&self, parent: &ObjId, key: &str) -> Result<ObjId, ReplicaError> {
        self.doc
            .get(parent, key)?
            .map(|(_, obj)| obj)
            .ok_or_else(|| ReplicaError::UnexpectedShape(format!("missing key '{key}'")))
    }
}

fn require_actor(obj: &ObjId) -> Result<ActorId, ReplicaError> {
    actor_of(obj).ok_or_else(|| {
        ReplicaError::UnexpectedShape("conflicting value has no owning actor".into())
    })
}

fn actor_of(obj_id: &ObjId) -> Option<ActorId> {
    match obj_id {
        ObjId::Root => None,
        ObjId::Id(_, actor, _) => Some(actor.clone()),
    }
}

fn attribute_value_from_scalar(
    tag: &str,
    value: automerge::Value<'_>,
) -> Result<AttributeValue, ReplicaError> {
    let scalar = value.to_scalar().ok_or_else(|| {
        ReplicaError::UnexpectedShape(format!("variant '{tag}' does not hold a scalar value"))
    })?;
    match tag {
        "Text" => Ok(AttributeValue::Text(
            scalar
                .to_str()
                .ok_or_else(|| ReplicaError::UnexpectedShape("Text variant is not a string".into()))?
                .to_string(),
        )),
        "Number" => Ok(AttributeValue::Number(scalar.to_f64().ok_or_else(|| {
            ReplicaError::UnexpectedShape("Number variant is not a float".into())
        })?)),
        "Flag" => Ok(AttributeValue::Flag(scalar.to_bool().ok_or_else(|| {
            ReplicaError::UnexpectedShape("Flag variant is not a bool".into())
        })?)),
        "Count" => Ok(AttributeValue::Count(autosurgeon::Counter::with_value(
            scalar
                .to_i64()
                .ok_or_else(|| ReplicaError::UnexpectedShape("Count variant is not an int".into()))?,
        ))),
        other => Err(ReplicaError::UnexpectedShape(format!(
            "unknown attribute variant tag '{other}'"
        ))),
    }
}
