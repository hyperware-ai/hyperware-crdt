use hyperware_crdt::{apply_update_message, prepare_broadcast, CommitteeDoc, PeerRole};
use hyperware_process_lib::Address;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
struct Metadata {
    owner: String,
    region: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
struct AppState {
    counter: u64,
    tags: Vec<String>,
    metadata: Metadata,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let initial = AppState {
        counter: 1,
        tags: vec!["alpha".into(), "beta".into()],
        metadata: Metadata {
            owner: "hyperware".into(),
            region: "us-west".into(),
        },
    };

    let doc_a = CommitteeDoc::<AppState>::new("example-committee", initial.clone())?;
    let doc_b = CommitteeDoc::<AppState>::new("example-committee", initial)?;

    // Register members.
    let peer_addr = Address::new("node-a", ("example-process", "pkg", "publisher"));
    let subscriber_addr = Address::new("node-b", ("observer", "pkg", "publisher"));
    doc_a.membership().add(PeerRole::Peer, &peer_addr)?;
    doc_a
        .membership()
        .add(PeerRole::Subscriber, &subscriber_addr)?;

    println!("Initial state: {:?}", doc_a.read_state()?);

    // Update the application state.
    let mut updated = doc_a.read_state()?;
    updated.counter += 1;
    updated.tags.push("gamma".into());
    doc_a.write_state(&updated)?;

    // Prepare outbound updates. In production you would send the envelopes with
    // hyperware_process_lib::hyperapp::send_rmp().
    let broadcast = prepare_broadcast(&doc_a, vec![peer_addr.clone()]);
    for envelope in broadcast.into_envelopes() {
        println!(
            "Would send {} bytes to {}",
            envelope.update.update.len(),
            envelope.target
        );
        apply_update_message(&doc_b, &envelope.update)?;
    }

    println!("Replicated state: {:?}", doc_b.read_state()?);
    Ok(())
}
