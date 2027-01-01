// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;

fn binding(nonce: u8) -> Binding {
    Binding {
        nonce: [nonce; 16],
        scope: [1; 32],
        server_name: "localhost".into(),
        ad: Advertisement {
            address: "127.0.0.1:8123".parse().unwrap(),
            certificate: [4; 32],
            bundle: [5; 32],
            verified_by: [5; 32],
        },
    }
}

fn lease(binding: &Binding, expires_ms: u64) -> NodeLeaseWire {
    NodeLeaseWire {
        profile: None,
        node: "alpha".into(),
        addr: "127.0.0.1:3456".into(),
        lineage: "a".repeat(32),
        peer_protocol: crate::peer_auth::PROTOCOL_VERSION,
        generation: "bc".repeat(32),
        probe_public_key: "bc".repeat(32),
        paced_handoff: true,
        expires_ms,
        log: None,
        load: Default::default(),
        discovery: Some(serde_json::value::to_raw_value(binding).unwrap()),
    }
}

#[test]
fn malformed_discovery_does_not_poison_ordinary_lease_reads() {
    let mut record = lease(&binding(2), 3000);
    for extension in [
        r#"{"nonce":[1,2]}"#.to_owned(),
        format!(r#""{}""#, "x".repeat(4096)),
    ] {
        record.discovery = Some(RawValue::from_string(extension).unwrap());
        let raw = serde_json::to_vec(&record).unwrap();
        let parsed: NodeLeaseWire = serde_json::from_slice(&raw).unwrap();
        assert!(Binding::read(&parsed).is_none());
        let routed = parsed.into_record("v1".into());
        assert_eq!(routed.node, record.node);
        assert_eq!(routed.expires_ms, record.expires_ms);
    }
}

#[tokio::test]
async fn fleet_binding_is_specific_to_the_endpoint_and_both_deadlines() -> Result<()> {
    let domain = asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(async {
            let now = ownership_store::now_ms();
            let ad = binding(2);
            let original = lease(&ad, now + 3000);
            let before = Entry::from_lease(original.clone(), ad.clone())?;
            assert!(before.peer.service_only);
            assert!(before.valid(before.until - 1, before.expires - 1));
            assert!(!before.valid(before.until, now));
            assert!(!before.valid(before.until - 1, before.expires));
            assert!(Entry::from_lease(lease(&ad, now), ad.clone()).is_err());
            assert!(Entry::from_lease(original.clone(), binding(3)).is_err());
            let mut wrong = original.clone();
            wrong.probe_public_key = "ed".repeat(32);
            assert!(Entry::from_lease(wrong, ad.clone()).is_err());
            let mut wrong = original.clone();
            wrong.addr.push_str("/other");
            assert!(Entry::from_lease(wrong, ad.clone()).is_err());
            let mut draining = original;
            draining.load.draining = Some(true);
            assert!(Entry::from_lease(draining, ad.clone()).is_err());
            let renewed = Entry::from_lease(lease(&ad, now + 6000), ad.clone())?;
            assert!(before.same_boot(&renewed));
            let mut reissued = ad.clone();
            reissued.ad.certificate = [7; 32];
            let mut moved = ad.clone();
            moved.ad.address.set_port(8222);
            let mut foreign = ad;
            foreign.scope = [6; 32];
            for replacement in [binding(3), reissued, moved, foreign] {
                let after = Entry::from_lease(lease(&replacement, now + 6000), replacement)?;
                assert!(!before.same_boot(&after));
                assert_ne!(before.peer.node, after.peer.node);
            }
            Ok::<_, anyhow::Error>(())
        })
        .await;
    domain.shutdown().await;
    result?
}

#[tokio::test]
async fn capacity_candidates_reject_old_samples_wrong_scopes_and_overflow() -> Result<()> {
    let domain = asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    domain
        .run(async {
            let now = ownership_store::now_ms();
            let local = binding(1);
            let (candidates, names) = watch::channel(Arc::new(Candidates::default()));
            let offer = LeaseOffer {
                wire: serde_json::value::to_raw_value(&local).unwrap(),
                binding: local,
                candidates,
            };
            let peer = lease(&binding(2), now + 3000);
            let mut foreign = binding(4);
            foreign.scope = [9; 32];
            offer.observe(
                now - 3,
                &[lease(&foreign, now + 3000), lease(&binding(3), now)],
            );
            assert!(names.borrow().names.is_empty());
            offer.observe(now - 2, std::slice::from_ref(&peer));
            offer.observe(now - 3, &[]);
            assert_eq!(names.borrow().names["alpha"].nonce, [2; 16]);
            let many: Vec<_> = (0..=MAX_PEERS)
                .map(|i| NodeLeaseWire {
                    node: format!("node-{i}"),
                    ..peer.clone()
                })
                .collect();
            offer.observe(now - 1, &many[..MAX_PEERS]);
            assert_eq!(names.borrow().names.len(), MAX_PEERS);
            offer.observe(now, &many);
            assert!(names.borrow().names.is_empty());
        })
        .await?;
    domain.shutdown().await;
    Ok(())
}
