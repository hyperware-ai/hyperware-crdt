use hyperware_crdt::{
    CommitteeDoc, CommitteeError, PeerRole, apply_update_message, prepare_broadcast,
};
use hyperware_process_lib::Address;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
struct Metadata {
    owner: String,
    region: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
struct CommitteeState {
    counter: u64,
    tags: Vec<String>,
    metadata: Metadata,
}

fn sample_state() -> CommitteeState {
    CommitteeState {
        counter: 1,
        tags: vec![
            "alpha".into(),
            "beta".into(),
            "gamma".into(),
            "delta".into(),
            "epsilon".into(),
            "zeta".into(),
            "eta".into(),
            "theta".into(),
        ],
        metadata: Metadata {
            owner: "team-hyperware".into(),
            region: "us-west".into(),
        },
    }
}

#[test]
fn committee_state_roundtrip() {
    let doc = CommitteeDoc::new("docs", sample_state()).expect("construct committee doc");
    let snapshot = doc.read_state().expect("read committee state");
    assert_eq!(snapshot.metadata.region, "us-west");
    assert_eq!(snapshot.tags.len(), 8);
}

#[test]
fn membership_management_updates_crdt_arrays() {
    let doc = CommitteeDoc::new("docs", sample_state()).unwrap();
    let peer = Address::new("node-1", ("process", "pkg", "publisher"));
    let subscriber = Address::new("node-2", ("observer", "pkg", "publisher"));

    let membership = doc.membership();
    assert!(membership.add(PeerRole::Peer, &peer).unwrap());
    assert!(membership.add(PeerRole::Subscriber, &subscriber).unwrap());
    assert!(!membership.add(PeerRole::Peer, &peer).unwrap());

    let peers = membership.list(PeerRole::Peer).unwrap();
    assert_eq!(peers, vec![peer.clone()]);

    assert!(membership.remove(PeerRole::Peer, &peer).unwrap());
    assert!(!membership.remove(PeerRole::Peer, &peer).unwrap());
}

#[test]
fn incremental_updates_are_smaller_than_full_sync() {
    let doc_a = CommitteeDoc::new("docs", sample_state()).unwrap();
    let doc_b: CommitteeDoc<CommitteeState> = CommitteeDoc::empty("docs").unwrap();
    let bootstrap = doc_a.encode_update_since(None);
    doc_b.apply_update(&bootstrap).unwrap();

    let mut updated_state = doc_a.read_state().unwrap();
    updated_state.counter += 1;
    updated_state.tags.push("iota".into());
    assert_eq!(updated_state.counter, 2);
    doc_a.write_state(&updated_state).unwrap();
    let snapshot = doc_a.read_state().unwrap();
    assert_eq!(snapshot, updated_state);

    let full_update = doc_a.encode_update_since(None);
    let sv = doc_b.state_vector();
    let incremental = doc_a.encode_update_since(Some(&sv));
    assert!(
        !incremental.is_empty(),
        "expected incremental update to contain operations"
    );

    assert!(
        incremental.len() <= full_update.len(),
        "expected incremental update ({}) not to exceed full ({})",
        incremental.len(),
        full_update.len()
    );

    doc_b.apply_update(&full_update).unwrap();
    assert_eq!(doc_b.read_state().unwrap(), updated_state);
}

#[test]
fn network_envelopes_apply_to_remote_docs() {
    let initial = sample_state();
    let doc_a = CommitteeDoc::new("docs", initial.clone()).unwrap();
    let doc_b: CommitteeDoc<CommitteeState> = CommitteeDoc::empty("docs").unwrap();
    let bootstrap = doc_a.encode_update_since(None);
    doc_b.apply_update(&bootstrap).unwrap();

    let mut next = doc_a.read_state().unwrap();
    next.tags.push("kappa".into());
    doc_a.write_state(&next).unwrap();
    assert_eq!(doc_a.read_state().unwrap(), next);

    let target = Address::new("node-a", ("process", "pkg", "publisher"));
    let broadcast = prepare_broadcast(&doc_a, vec![target]);
    assert_eq!(broadcast.doc_id, doc_a.id());
    assert!(
        !broadcast.update.is_empty(),
        "expected broadcast to carry state payload"
    );
    for envelope in broadcast.into_envelopes() {
        apply_update_message(&doc_b, &envelope.update).unwrap();
    }
    let replicated = doc_b.read_state().unwrap();
    assert_eq!(replicated, next);
}

#[test]
fn bootstrap_new_peer_requires_snapshot_then_diffs() {
    let doc_a = CommitteeDoc::new("docs", sample_state()).unwrap();
    let doc_b: CommitteeDoc<CommitteeState> = CommitteeDoc::empty("docs").unwrap();

    let snapshot = doc_a.encode_update_since(None);
    doc_b.apply_update(&snapshot).unwrap();
    assert_eq!(doc_b.read_state().unwrap(), doc_a.read_state().unwrap());

    let checkpoint = doc_b.state_vector();

    let mut next = doc_a.read_state().unwrap();
    next.tags.push("lambda".into());
    doc_a.write_state(&next).unwrap();

    next.tags.push("mu".into());
    doc_a.write_state(&next).unwrap();

    let catch_up = doc_a.encode_update_since(Some(&checkpoint));
    assert!(
        !catch_up.is_empty(),
        "expected catch-up update to contain operations"
    );
    doc_b.apply_update(&catch_up).unwrap();
    assert_eq!(doc_b.read_state().unwrap(), next);
}

#[test]
fn empty_payload_when_vectors_match() {
    let doc = CommitteeDoc::new("docs", sample_state()).unwrap();
    let sv = doc.state_vector();

    let full = doc.encode_update_since(None);
    assert!(!full.is_empty(), "full snapshot must carry data");

    let diff = doc.encode_update_since(Some(&sv));
    assert!(diff.is_empty(), "expected empty payload when already in sync");
}

#[test]
fn rejects_integers_larger_than_safe_range() {
    let doc = CommitteeDoc::new("docs", sample_state()).unwrap();
    let mut state = doc.read_state().unwrap();
    state.counter = 1u64 << 54;
    let err = doc.write_state(&state).unwrap_err();
    match err {
        CommitteeError::Codec(inner) => {
            assert!(
                inner.to_string().contains("exceeds maximum safe range"),
                "unexpected error: {inner:?}"
            );
        }
        other => panic!("unexpected error: {other:?}"),
    }
}
