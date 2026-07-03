//! A CRDT-backed graph store: replicated entities (nodes) and relationships
//! (edges) with typed attributes, built on [`automerge`] and [`autosurgeon`].
//!
//! Every participant holds a full local [`Replica`] and mutates it
//! independently — there is no central authority and no coordinator in the
//! write path. Replicas reconcile either via a whole-changeset
//! [`Replica::merge`] or via the delta-only sync protocol
//! ([`Replica::generate_sync_message`]/[`Replica::receive_sync_message`]),
//! exchanging plain bytes so the store stays transport-agnostic.

mod model;
mod replica;

pub use model::{AttributeValue, Edge, Graph, Node};
pub use replica::{Replica, ReplicaError};
