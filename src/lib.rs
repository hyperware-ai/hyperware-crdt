//! Helper utilities for building Hyperware committee applications backed by a Yrs CRDT.
//!
//! The crate centres around [`CommitteeDoc`], which wraps a [`yrs::Doc`] and
//! offers helpers for serialising arbitrary Rust state into the CRDT while
//! maintaining committee metadata (`peers` and `subscribers` lists).
//!
//! The default [`StructCodec`] mirrors your structs into Yrs maps and arrays so that
//! only the fields you touch produce CRDT operations. Updating a single field
//! or appending to a vector therefore emits a small diff instead of rewriting
//! the entire state blob.

mod codec;
mod document;
mod membership;
mod net;
mod query;

pub use codec::{StateCodec, StructCodec};
pub use document::{CommitteeDoc, CommitteeError};
pub use membership::{CommitteeMembership, PeerRole};
pub use net::{
    apply_update_message, decode_inbound_message, prepare_broadcast, CommitteeBroadcast,
    CommitteeInboundMessage, CommitteeOutboundEnvelope, CommitteeUpdate, NetError,
};
pub use query::{ObservationHandle, QueryHandle};

/// Re-export selected yrs types so downstream crates don't need to depend on yrs
/// directly for the common surface area.
pub mod yrs {
    pub use yrs::{
        updates::{decoder::Decode, encoder::Encode},
        Doc, StateVector, Transact, Transaction, TransactionMut, Update,
    };
}
