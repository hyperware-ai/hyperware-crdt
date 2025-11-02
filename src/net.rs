use hyperware_process_lib::{
    hyperapp::{send_rmp, AppSendError},
    Address, Request,
};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use thiserror::Error;

use crate::{
    codec::StateCodec,
    document::{CommitteeDoc, CommitteeError},
};

/// Message transmitted between committee participants.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum CommitteeInboundMessage {
    /// Request a differential update relative to the supplied state vector.
    SyncRequest {
        doc_id: String,
        state_vector: Vec<u8>,
    },
    /// Carry a CRDT update originating from another peer.
    Update(CommitteeUpdate),
}

/// Envelope for outbound messages targeted at a specific peer.
#[derive(Debug, Clone)]
pub struct CommitteeOutboundEnvelope {
    pub target: Address,
    pub update: CommitteeUpdate,
}

/// Batch of outbound messages ready to be sent to peers.
#[derive(Debug, Clone)]
pub struct CommitteeBroadcast {
    pub doc_id: String,
    pub targets: Vec<Address>,
    pub update: Vec<u8>,
}

impl CommitteeBroadcast {
    /// Expand into per-peer envelopes.
    pub fn into_envelopes(self) -> impl Iterator<Item = CommitteeOutboundEnvelope> {
        let CommitteeBroadcast {
            doc_id,
            targets,
            update,
        } = self;
        targets
            .into_iter()
            .map(move |target| CommitteeOutboundEnvelope {
                target,
                update: CommitteeUpdate {
                    doc_id: doc_id.clone(),
                    update: update.clone(),
                },
            })
    }

    /// Send the broadcast serially to each peer via `send_rmp`.
    ///
    /// Returns the list of peers that successfully accepted the update.
    pub async fn dispatch(self) -> Result<Vec<Address>, NetError> {
        let mut delivered = Vec::new();
        for envelope in self.into_envelopes() {
            let target = envelope.target.clone();
            envelope.send().await?;
            delivered.push(target);
        }
        Ok(delivered)
    }
}

impl CommitteeOutboundEnvelope {
    /// Serialise and send the embedded update to `self.target`.
    pub async fn send(self) -> Result<(), NetError> {
        let body = rmp_serde::to_vec(&self.update).map_err(NetError::Encode)?;
        let request = Request::to(self.target.clone()).body(body);
        send_rmp::<()>(request).await.map_err(NetError::Send)?;
        Ok(())
    }
}

/// Wire representation of a Yrs update.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CommitteeUpdate {
    pub doc_id: String,
    pub update: Vec<u8>,
}

impl CommitteeUpdate {
    pub fn new(doc_id: impl Into<String>, update: Vec<u8>) -> Self {
        Self {
            doc_id: doc_id.into(),
            update,
        }
    }
}

/// Errors emitted by the networking helpers.
#[derive(Debug, Error)]
pub enum NetError {
    #[error("failed to encode message: {0}")]
    Encode(#[from] rmp_serde::encode::Error),
    #[error("failed to decode message: {0}")]
    Decode(#[from] rmp_serde::decode::Error),
    #[error("send error: {0}")]
    Send(AppSendError),
    #[error("committee document error: {0}")]
    Committee(#[from] CommitteeError),
    #[error("received update for unknown document `{0}`")]
    MismatchedDocument(String),
}

impl From<AppSendError> for NetError {
    fn from(err: AppSendError) -> Self {
        NetError::Send(err)
    }
}

/// Prepare a broadcast update using the supplied remote state vectors.
///
/// Each peer can have an independent `StateVector`. If omitted the entire
/// document will be transmitted to that peer.
#[allow(dead_code)]
pub fn prepare_broadcast<S, C>(doc: &CommitteeDoc<S, C>, peers: Vec<Address>) -> CommitteeBroadcast
where
    S: Serialize + DeserializeOwned,
    C: StateCodec<S>,
{
    // For now we fall back to full update for every peer. Incremental updates
    // per peer can be added by extending CommitteeBroadcast to carry a map.
    CommitteeBroadcast {
        doc_id: doc.id().to_owned(),
        targets: peers,
        update: doc.encode_update_since(None),
    }
}

/// Decode a `CommitteeInboundMessage` from MessagePack bytes.
#[allow(dead_code)]
pub fn decode_inbound_message(bytes: &[u8]) -> Result<CommitteeInboundMessage, NetError> {
    rmp_serde::from_slice(bytes).map_err(NetError::Decode)
}

/// Apply an inbound update to the provided committee document,
/// returning an error if the document identifiers do not match.
#[allow(dead_code)]
pub fn apply_update_message<S, C>(
    doc: &CommitteeDoc<S, C>,
    update: &CommitteeUpdate,
) -> Result<(), NetError>
where
    S: Serialize + DeserializeOwned,
    C: StateCodec<S>,
{
    if doc.id() != update.doc_id.as_str() {
        return Err(NetError::MismatchedDocument(update.doc_id.clone()));
    }
    doc.apply_update(&update.update)?;
    Ok(())
}
