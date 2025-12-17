use std::marker::PhantomData;

use serde::{Serialize, de::DeserializeOwned};
use thiserror::Error;
use yrs::{
    Doc, ReadTxn, StateVector, Transact, Transaction, TransactionMut, Update, WriteTxn,
    updates::decoder::Decode,
};

use crate::codec::{CodecError, StateCodec, StructCodec};

pub(crate) const PEERS_KEY: &str = "peers";
pub(crate) const SUBSCRIBERS_KEY: &str = "subscribers";

/// Top-level error type for committee document operations.
#[derive(Debug, Error)]
pub enum CommitteeError {
    #[error(transparent)]
    Codec(#[from] CodecError),
    #[error("failed to decode update: {0}")]
    UpdateDecode(#[from] yrs::encoding::read::Error),
    #[error("failed to attach observer: {0}")]
    Observer(String),
}

/// Wrapper struct bundling a [`yrs::Doc`] with state conversion helpers.
pub struct CommitteeDoc<S, C = StructCodec<S>> {
    doc: Doc,
    codec: C,
    id: String,
    _marker: PhantomData<S>,
}

impl<S> CommitteeDoc<S, StructCodec<S>>
where
    S: Serialize + DeserializeOwned,
{
    /// Construct a committee document using the default JSON codec.
    pub fn new(id: impl Into<String>, state: S) -> Result<Self, CommitteeError> {
        CommitteeDoc::with_codec(id, state, StructCodec::default())
    }
}

impl<S, C> CommitteeDoc<S, C>
where
    S: Serialize + DeserializeOwned,
    C: StateCodec<S>,
{
    /// Construct a committee document with a custom codec.
    pub fn with_codec(id: impl Into<String>, state: S, codec: C) -> Result<Self, CommitteeError> {
        let doc = Doc::new();
        {
            let mut txn = doc.transact_mut();
            codec.initialise(&mut txn, &state)?;
            ensure_array(&mut txn, PEERS_KEY);
            ensure_array(&mut txn, SUBSCRIBERS_KEY);
            txn.commit();
        }
        Ok(Self {
            doc,
            codec,
            id: id.into(),
            _marker: PhantomData,
        })
    }

    /// Access the underlying Yrs document.
    pub fn doc(&self) -> &Doc {
        &self.doc
    }

    /// Mutable access to the underlying Yrs document.
    pub fn doc_mut(&mut self) -> &mut Doc {
        &mut self.doc
    }

    /// Replace the committee state with an updated snapshot.
    pub fn write_state(&self, state: &S) -> Result<(), CommitteeError> {
        let mut txn = self.doc.transact_mut();
        self.codec.write(&mut txn, state)?;
        txn.commit();
        Ok(())
    }

    /// Read the current state snapshot.
    pub fn read_state(&self) -> Result<S, CommitteeError> {
        let txn = self.doc.transact();
        let state = self.codec.read(&txn)?;
        Ok(state)
    }

    /// Compute a diff update relative to the provided state vector.
    ///
    /// Passing `None` yields an update containing the entire document.
    pub fn encode_update_since(&self, sv: Option<&StateVector>) -> Vec<u8> {
        let txn = self.doc.transact();
        if let Some(remote_sv) = sv {
            // If the caller's state vector already matches, avoid sending an
            // update that only contains an empty header.
            if txn.state_vector() == *remote_sv {
                return Vec::new();
            }
            txn.encode_state_as_update_v1(remote_sv)
        } else {
            txn.encode_state_as_update_v1(&StateVector::default())
        }
    }

    /// Return the current state vector for incremental sync requests.
    pub fn state_vector(&self) -> StateVector {
        let txn = self.doc.transact();
        txn.state_vector()
    }

    /// Apply an incoming update.
    pub fn apply_update(&self, update_bytes: &[u8]) -> Result<(), CommitteeError> {
        let update = Update::decode_v1(update_bytes)?;
        let mut txn = self.doc.transact_mut();
        txn.apply_update(update);
        txn.commit();
        Ok(())
    }

    /// Access the CRDT array storing committee peers.
    pub fn peers_array(&self) -> yrs::types::array::ArrayRef {
        let mut txn = self.doc.transact_mut();
        txn.get_or_insert_array(PEERS_KEY)
    }

    /// Access the CRDT array storing committee subscribers/readers.
    pub fn subscribers_array(&self) -> yrs::types::array::ArrayRef {
        let mut txn = self.doc.transact_mut();
        txn.get_or_insert_array(SUBSCRIBERS_KEY)
    }

    pub(crate) fn transact_mut(&self) -> TransactionMut<'_> {
        self.doc.transact_mut()
    }

    pub(crate) fn transact(&self) -> Transaction<'_> {
        self.doc.transact()
    }

    pub fn id(&self) -> &str {
        &self.id
    }
}

impl<S> CommitteeDoc<S, StructCodec<S>>
where
    S: Serialize + DeserializeOwned,
{
    /// Construct a committee document without seeding any application state.
    ///
    /// This is primarily useful in tests and in bootstrap flows where a node
    /// will hydrate itself entirely from an incoming snapshot before serving
    /// reads.
    pub fn empty(id: impl Into<String>) -> Result<Self, CommitteeError> {
        let codec = StructCodec::default();
        let doc = Doc::new();
        {
            let mut txn = doc.transact_mut();
            codec.prepare_empty(&mut txn);
            ensure_array(&mut txn, PEERS_KEY);
            ensure_array(&mut txn, SUBSCRIBERS_KEY);
            txn.commit();
        }
        Ok(Self {
            doc,
            codec,
            id: id.into(),
            _marker: PhantomData,
        })
    }
}

fn ensure_array(txn: &mut TransactionMut<'_>, key: &str) {
    txn.get_or_insert_array(key);
}
