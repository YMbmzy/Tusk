// Copyright(C) Facebook, Inc. and its affiliates.
use super::*;
use crate::common::{committee, keys};
use tokio::sync::mpsc::channel;

#[tokio::test]
async fn propose_empty() {
    let (name, secret) = keys().pop().unwrap();
    let signature_service = SignatureService::new(secret);

    let (_tx_parents, rx_parents) = channel(1);
    let (_tx_our_digests, rx_our_digests) = channel(1);
    let (tx_headers, mut rx_headers) = channel(1);

    // Spawn the proposer.
    Proposer::spawn(
        name,
        &committee(),
        signature_service,
        /* header_size */ 1_000,
        /* max_header_delay */ 20,
        /* rx_core */ rx_parents,
        /* rx_workers */ rx_our_digests,
        /* tx_core */ tx_headers,
    );

    // Ensure the proposer makes a correct empty header.
    let header = rx_headers.recv().await.unwrap();
    assert_eq!(header.round, 1);
    assert!(header.payload.is_empty());
    assert!(header.verify(&committee()).is_ok());
}

#[tokio::test]
async fn propose_payload() {
    let (name, secret) = keys().pop().unwrap();
    let signature_service = SignatureService::new(secret);

    let (_tx_parents, rx_parents) = channel(1);
    let (tx_our_digests, rx_our_digests) = channel(1);
    let (tx_headers, mut rx_headers) = channel(1);

    // Spawn the proposer.
    Proposer::spawn(
        name,
        &committee(),
        signature_service,
        /* header_size */ 1_000,
        /* max_header_delay */ 1_000_000, // Ensure it is not triggered.
        /* rx_core */ rx_parents,
        /* rx_workers */ rx_our_digests,
        /* tx_core */ tx_headers,
    );

    // Send enough digests for the header payload.
    let digest = Digest(name.0);
    let worker_id = 0;
    tx_our_digests
        .send((digest.clone(), worker_id, 1_000))
        .await
        .unwrap();

    // Ensure the proposer makes a correct header from the provided payload.
    let header = rx_headers.recv().await.unwrap();
    assert_eq!(header.round, 1);
    assert_eq!(header.payload.get(&digest), Some(&worker_id));
    assert!(header.verify(&committee()).is_ok());
}

#[tokio::test]
async fn propose_payload_up_to_header_size() {
    let (name, secret) = keys().pop().unwrap();
    let signature_service = SignatureService::new(secret);

    let (tx_parents, rx_parents) = channel(1);
    let (tx_our_digests, rx_our_digests) = channel(5);
    let (tx_headers, mut rx_headers) = channel(1);

    // Spawn the proposer.
    Proposer::spawn(
        name,
        &committee(),
        signature_service,
        /* header_size */ 1_000,
        /* max_header_delay */ 1_000_000, // Ensure it is not triggered.
        /* rx_core */ rx_parents,
        /* rx_workers */ rx_our_digests,
        /* tx_core */ tx_headers,
    );

    // The first header uses the genesis as parents and takes the first (full) batch.
    let worker_id = 0;
    let digests: Vec<_> = (0..5).map(|i| Digest([i; 32])).collect();
    let sizes = [1_000, 400, 400, 400, 1_500];
    tx_our_digests
        .send((digests[0].clone(), worker_id, sizes[0]))
        .await
        .unwrap();
    let header = rx_headers.recv().await.unwrap();
    assert_eq!(header.round, 1);
    assert_eq!(header.payload.keys().collect::<Vec<_>>(), vec![&digests[0]]);

    // Without parents, the next batches wait in the proposer.
    for (digest, size) in digests.iter().zip(sizes.iter()).skip(1) {
        tx_our_digests
            .send((digest.clone(), worker_id, *size))
            .await
            .unwrap();
    }
    sleep(Duration::from_millis(50)).await;

    // Each next header takes the oldest batches whose transactions fit in `header_size`: two
    // small batches share a header, and a batch larger than `header_size` goes alone.
    let expected = [&digests[1..3], &digests[3..4], &digests[4..5]];
    for (round, batches) in (1..).zip(expected.iter()) {
        tx_parents.send((vec![Digest::default()], round)).await.unwrap();
        let header = rx_headers.recv().await.unwrap();
        assert_eq!(header.round, round + 1);
        assert_eq!(header.payload.keys().collect::<Vec<_>>(), batches.iter().collect::<Vec<_>>());
        assert!(header.verify(&committee()).is_ok());
    }
}
