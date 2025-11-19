use hyperware_process_lib::Address;
use serde::{Serialize, de::DeserializeOwned};
use yrs::{
    Any, Out, ReadTxn, TransactionMut, WriteTxn,
    types::array::{Array, ArrayRef},
};

use crate::{
    codec::StateCodec,
    document::{CommitteeDoc, CommitteeError},
};

/// Role assigned to a participant within the committee.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PeerRole {
    /// Full participants that replicate state and exchange CRDT updates.
    Peer,
    /// Read-only observers that may receive updates but do not contribute writes.
    Subscriber,
}

impl PeerRole {
    fn key(self) -> &'static str {
        match self {
            PeerRole::Peer => super::document::PEERS_KEY,
            PeerRole::Subscriber => super::document::SUBSCRIBERS_KEY,
        }
    }
}

/// Helper facade for manipulating committee membership state.
pub struct CommitteeMembership<'doc, S, C> {
    doc: &'doc CommitteeDoc<S, C>,
}

impl<'doc, S, C> CommitteeMembership<'doc, S, C>
where
    S: Serialize + DeserializeOwned,
    C: StateCodec<S>,
{
    pub(crate) fn new(doc: &'doc CommitteeDoc<S, C>) -> Self {
        Self { doc }
    }

    /// Add an address with the given role. Returns `true` if the address was inserted.
    pub fn add(&self, role: PeerRole, address: &Address) -> Result<bool, CommitteeError> {
        let encoded =
            serde_json::to_string(address).map_err(|err| CommitteeError::Codec(err.into()))?;
        let mut txn = self.doc.transact_mut();
        let array = txn.get_or_insert_array(role.key());
        if contains(&array, &txn, &encoded) {
            return Ok(false);
        }
        array.push_back(&mut txn, encoded);
        Ok(true)
    }

    /// Remove an address with the given role. Returns `true` if an entry was removed.
    pub fn remove(&self, role: PeerRole, address: &Address) -> Result<bool, CommitteeError> {
        let encoded =
            serde_json::to_string(address).map_err(|err| CommitteeError::Codec(err.into()))?;
        let mut txn = self.doc.transact_mut();
        let array = txn.get_or_insert_array(role.key());
        let len = array.len(&txn);
        for idx in 0..len {
            if matches_string(array.get(&txn, idx), encoded.as_str()) {
                array.remove_range(&mut txn, idx, 1);
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Fetch all addresses assigned to the given role.
    pub fn list(&self, role: PeerRole) -> Result<Vec<Address>, CommitteeError> {
        let txn = self.doc.transact();
        if let Some(array) = txn.get_array(role.key()) {
            let len = array.len(&txn);
            let mut out = Vec::with_capacity(len as usize);
            for idx in 0..len {
                if let Some(existing) = string_from_out(array.get(&txn, idx)) {
                    let addr: Address = serde_json::from_str(&existing)
                        .map_err(|err| CommitteeError::Codec(err.into()))?;
                    out.push(addr);
                }
            }
            Ok(out)
        } else {
            Ok(Vec::new())
        }
    }
}

fn contains(array: &ArrayRef, txn: &TransactionMut<'_>, needle: &str) -> bool {
    let len = array.len(txn);
    for idx in 0..len {
        if matches_string(array.get(txn, idx), needle) {
            return true;
        }
    }
    false
}

fn matches_string(value: Option<Out>, needle: &str) -> bool {
    if let Some(Out::Any(Any::String(existing))) = value {
        existing.as_ref() == needle
    } else {
        false
    }
}

fn string_from_out(value: Option<Out>) -> Option<String> {
    match value {
        Some(Out::Any(Any::String(existing))) => Some(existing.as_ref().to_owned()),
        _ => None,
    }
}

impl<S, C> CommitteeDoc<S, C>
where
    S: Serialize + DeserializeOwned,
    C: StateCodec<S>,
{
    /// Obtain a membership helper for ergonomic peer/subscriber updates.
    pub fn membership(&self) -> CommitteeMembership<'_, S, C> {
        CommitteeMembership::new(self)
    }
}
