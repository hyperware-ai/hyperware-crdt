use std::sync::{Arc, Mutex};

use serde::{Serialize, de::DeserializeOwned};
use yrs::Subscription;

use crate::{
    codec::StateCodec,
    document::{CommitteeDoc, CommitteeError},
};

/// Lightweight accessor for issuing queries against a committee document.
pub struct QueryHandle<'doc, S, C> {
    doc: &'doc CommitteeDoc<S, C>,
}

impl<'doc, S, C> QueryHandle<'doc, S, C>
where
    S: Serialize + DeserializeOwned,
    C: StateCodec<S>,
{
    pub(crate) fn new(doc: &'doc CommitteeDoc<S, C>) -> Self {
        Self { doc }
    }

    /// Materialise the full state snapshot.
    pub fn snapshot(&self) -> Result<S, CommitteeError> {
        self.doc.read_state()
    }

    /// Register a callback that receives raw Yrs update payloads whenever the local
    /// document changes. Returns an [`ObservationHandle`] that removes the observer on drop.
    pub fn observe_updates<F>(&self, callback: F) -> Result<ObservationHandle, CommitteeError>
    where
        F: FnMut(&[u8]) + 'static + Send,
    {
        let doc_handle = self.doc.doc().clone();
        let shared = Arc::new(Mutex::new(callback));
        let subscription = doc_handle
            .observe_update_v1({
                let shared = Arc::clone(&shared);
                move |_, update| {
                    if let Ok(mut callback) = shared.lock() {
                        callback(&update.update);
                    }
                }
            })
            .map_err(|err| CommitteeError::Observer(format!("{err:?}")))?;
        Ok(ObservationHandle { subscription })
    }
}

/// Drop guard returned from [`QueryHandle::observe_updates`].
pub struct ObservationHandle {
    #[allow(dead_code)]
    subscription: Subscription,
}

impl<S, C> CommitteeDoc<S, C>
where
    S: Serialize + DeserializeOwned,
    C: StateCodec<S>,
{
    /// Create a query helper bound to this document.
    pub fn query(&self) -> QueryHandle<'_, S, C> {
        QueryHandle::new(self)
    }
}
