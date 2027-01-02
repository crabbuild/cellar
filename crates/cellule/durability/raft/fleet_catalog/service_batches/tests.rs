// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
use super::*;

fn batch() -> Batch {
    Batch {
        catalog: [1; 32],
        policy: NonZeroU64::MIN,
        shard: 0,
        writer: NonZeroU64::new(2).unwrap(),
        owner: [2; 16],
        revision: 1,
        rows: Vec::new(),
    }
}

#[test]
fn confirmation_sees_only_provisioned_writers_appended_during_submission() -> anyhow::Result<()> {
    use crate::raft::discovery::FleetHeartbeatCredentials;
    use rcgen::{BasicConstraints, CertificateParams, CertifiedIssuer, IsCa, KeyPair};
    use rustls::pki_types::PrivatePkcs8KeyDer;

    let mut params = CertificateParams::new(Vec::<String>::new())?;
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let ca = CertifiedIssuer::self_signed(params, KeyPair::generate()?)?;
    let key = KeyPair::generate()?;
    let cert = CertificateParams::new(vec!["localhost".into()])?.signed_by(&key, &ca)?;
    let client = FleetHeartbeatCredentials::new(
        vec![ca.der().clone()],
        vec![cert.der().clone()],
        PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
    )?;
    let candidate = |id: u8, epoch| {
        FleetHeartbeatRoute::new(
            ([127, 0, 0, 1], 1000 + u16::from(id)).into(),
            "localhost".to_owned(),
            [id; 32],
            client.clone(),
        )?
        .at_epoch(NonZeroU64::new(epoch).unwrap())
    };
    let route = parking_lot::RwLock::new(candidate(1, 1)?.with_standby(candidate(2, 2)?)?);
    let submission = route.read().clone();
    assert_eq!(confirmation_route(&route, NonZeroU64::new(4)), (2, None));
    route.write().append(candidate(3, 4)?)?;
    assert_eq!(submission.candidates().count(), 2);
    assert_eq!(confirmation_route(&route, NonZeroU64::new(4)), (3, Some(2)));
    assert_eq!(confirmation_route(&route, NonZeroU64::new(2)), (3, Some(1)));
    assert_eq!(confirmation_route(&route, NonZeroU64::new(3)), (3, None));
    assert_eq!(confirmation_route(&route, None), (3, None));
    Ok(())
}

#[test]
fn only_acknowledged_opted_in_renewals_share_confirmation() {
    let mut status = FleetServiceReadStatus {
        generation: 7,
        ..Default::default()
    };
    assert_eq!(confirmation_generation(true, 2, true, status), Some(7));
    assert_eq!(confirmation_generation(false, 2, true, status), None);
    assert_eq!(confirmation_generation(true, 1, true, status), None);
    assert_eq!(confirmation_generation(true, 2, false, status), None);
    for mode in [FleetServiceReadMode::Shadow, FleetServiceReadMode::Direct] {
        status.mode = mode;
        assert_eq!(confirmation_generation(true, 2, true, status), None);
    }
}

#[tokio::test]
async fn readback_is_bound_to_one_pending_rpc_and_owner() {
    let domain = asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let other = asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let owner = domain.services().domain_token().unwrap();
    let foreign = other.services().domain_token().unwrap();
    let io = confirmation::Confirmations::default();
    let enroll = || io.enroll(&owner, b"signed", [1; 32], 7).unwrap();
    let claim = || io.claim(&owner, b"signed", [1; 32], 7);
    let proof = Arc::new(confirmation::Proof {
        committed: Committed {
            batch: Arc::new(batch()),
            token: "token".into(),
            version: "version".into(),
            modified: 10_000,
        },
        head: Head::new(
            [1; 16],
            [2; 16],
            FleetReplicaSeparation::Nodes,
            std::num::NonZeroU16::MIN,
        ),
    });
    assert!(claim().is_none());
    let first = enroll();
    assert!(io.enroll(&owner, b"signed", [1; 32], 7).is_none());
    assert!(io.claim(&foreign, b"signed", [1; 32], 7).is_none());
    assert!(io.claim(&owner, b"changed", [1; 32], 7).is_none());
    assert!(io.claim(&owner, b"signed", [2; 32], 7).is_none());
    assert!(io.claim(&owner, b"signed", [1; 32], 8).is_none());
    let delayed = claim().unwrap();
    assert!(claim().is_none());
    drop(first);
    let next = enroll();
    assert!(delayed.send(proof.clone()).is_err());
    assert!(next.finish(Some(7)).is_none());
    for generation in [None, Some(8), Some(7)] {
        let submitted = enroll();
        assert!(claim().unwrap().send(proof.clone()).is_ok());
        let received = submitted.finish(generation);
        assert_eq!(received.is_some(), generation == Some(7));
        if let Some(received) = received {
            assert!(Arc::ptr_eq(&proof, &received));
        }
        assert!(claim().is_none());
    }
    domain.shutdown().await;
    other.shutdown().await;
}

#[tokio::test]
async fn batch_reads_enter_the_catalog_clock_and_refuse_a_closed_owner() -> anyhow::Result<()> {
    let domain = asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let directory = tempfile::tempdir()?;
    let bucket = domain
        .run(async { Bucket::open_dev(&directory.path().join("heartbeat.sqlite")) })
        .await??;
    let catalog = FleetCatalog::new(
        &domain,
        bucket,
        ClusterId::new([1; 16])?,
        IncarnationId::new([2; 16])?,
        "test/",
    )?;
    let grant = publication().0.batch.unwrap();
    // Neither public writer preview nor standby selection requires the
    // caller to install a global executor. Even an absent shard takes a sample.
    assert!(catalog.read_batch(grant, None).await?.is_none());
    domain.shutdown().await;
    let other = asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = other.run(catalog.read_batch(grant, None)).await?;
    other.shutdown().await;
    assert!(matches!(result, Err(FleetCatalogError::Closed)));
    Ok(())
}

#[tokio::test]
async fn publisher_reads_are_isolated_from_status_and_other_shards() {
    let domain = asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let owner = domain.services().domain_token().unwrap();
    let io = HeartbeatIo::default();
    let group = service_observations::Group {
        phase: crate::bucket::CatalogPurpose::Heartbeat,
        generation: 1,
    };
    domain
        .run(async {
            let read = |queue: &service_observations::Queue<Option<Arc<ShardRead>>>,
                        version: &'static str| {
                queue
                    .enqueue(&owner, group, Some(NonZeroU64::MIN), async move {
                        Ok(Some(ShardRead::new(Committed {
                            batch: Arc::new(batch()),
                            token: "token".into(),
                            version: version.into(),
                            modified: 10_000,
                        })))
                    })
                    .unwrap()
            };
            let a = read(&io.confirmations[0], "first");
            let b = read(&io.confirmations[0], "joined");
            let status = read(&io.shards[0], "status");
            let other = read(&io.confirmations[1], "other");
            let first = a.await.unwrap().unwrap();
            assert_eq!(first.current.version, "first");
            assert!(Arc::ptr_eq(&first, &b.await.unwrap().unwrap()));
            let next = read(&io.confirmations[0], "new");
            for (future, expected) in [(other, "other"), (status, "status"), (next, "new")] {
                let separate = future.await.unwrap().unwrap();
                assert_eq!(separate.current.version, expected);
                assert!(!Arc::ptr_eq(&first, &separate));
            }
        })
        .await
        .unwrap();
    domain.shutdown().await;
}

#[test]
fn writer_identity_and_epoch_fence_predecessors() {
    let current = batch();
    assert!(!current.allows(NonZeroU64::MIN, current.owner));
    assert!(!current.allows(current.writer, [3; 16]));
    assert!(current.allows(current.writer, current.owner));
    assert!(current.allows(NonZeroU64::new(3).unwrap(), [3; 16]));
}

#[test]
fn shard_placement_is_bounded_and_renewals_align() {
    let mut tiers = [0; SHARDS];
    for n in 20_001u128..=20_996 {
        let node = NodeId::new(n.to_be_bytes()).unwrap();
        let slot = usize::from(shard(node));
        tiers[slot] += 1;
        for now in [10_000, 10_003, 12_501, 14_987] {
            let delay = renewal_delay(node, now, 5000);
            assert!((2500..7500).contains(&delay));
            assert_eq!((now + delay) % 5000, slot as u64 * 5000 / SHARDS as u64);
        }
    }
    assert!(tiers.iter().all(|n| (1..=ROWS).contains(n)));
    // Keep room for I/O even when a writer waits the full duration of
    // both cuts. A fifth staggered cohort can exhaust the RPC slots.
    let interval = cellule_logic::service_availability::LIFETIME_MS / 3;
    let four_slots = 4 * interval / SHARDS as u64;
    let collection = SHARD_COLLECT_MS + 2 * SERVICE_COLLECT_MS;
    assert!(collection < four_slots);
}

fn publication() -> (FleetServiceEndpoint, SigningKey) {
    use cellule_logic::consensus::{ProcessGeneration, ProposalId};
    let node = NodeId::new([1; 16]).unwrap();
    let signer = SigningKey::from_bytes(&[4; 32]);
    let grant = Grant {
        policy: NonZeroU64::MIN,
        shard: shard(node),
        publisher: signer.verifying_key().to_bytes(),
    };
    let endpoint = FleetServiceEndpoint {
        catalog: [1; 32],
        revision: 2,
        partition: 0,
        node,
        boot: ProposalId::new([2; 16]).unwrap(),
        process: ProcessGeneration::new([3; 16]).unwrap(),
        address: "127.0.0.1:4242".parse().unwrap(),
        server_name: "localhost".into(),
        capability_digest: [1; 32],
        discovery_certificate: [2; 32],
        application_certificate: None,
        batch: Some(grant),
    };
    (endpoint, signer)
}

#[tokio::test]
async fn direct_receipts_expire_when_monotonic_time_pauses() -> anyhow::Result<()> {
    use cellule_logic::service_availability::{LIFETIME_MS, OFFSET_MS};
    use std::sync::atomic::AtomicI64;

    let wall = Arc::new(AtomicI64::new(0));
    let clock = wall.clone();
    let domain = asyncrt::ExecutionDomain::with_wall_clock(
        tokio::runtime::Handle::current(),
        Arc::new(move || clock.load(Ordering::SeqCst)),
    );
    domain
        .run(async {
            let issued = 1_000_000;
            for batched in [false, true] {
                let (mut endpoint, _) = publication();
                if !batched {
                    endpoint.batch = None;
                }
                let receipt = Receipt {
                    body: Heartbeat {
                        catalog: endpoint.catalog,
                        node: endpoint.node.bytes(),
                        boot: endpoint.boot.bytes(),
                        process: endpoint.process.bytes(),
                        sequence: 1,
                        issued,
                        predecessor_expiry: 0,
                    },
                    token: "token".into(),
                    modified: issued,
                    writer: batched.then_some(NonZeroU64::MIN),
                };
                wall.store(issued as i64, Ordering::SeqCst);
                let status =
                    FleetServiceStatus::from_receipt(endpoint, Some(receipt), sample()).unwrap();
                let expires_at_ms = issued + LIFETIME_MS;
                assert_eq!(
                    status.availability,
                    FleetServiceAvailability::Live {
                        sequence: 1,
                        expires_at_ms
                    }
                );
                let cutoff = (expires_at_ms - OFFSET_MS) as i64;
                wall.store(cutoff - 1, Ordering::SeqCst);
                let deadline = status.live_deadline().unwrap();
                wall.store(cutoff, Ordering::SeqCst);
                assert!(sample().mono < deadline);
                assert_eq!(status.live_deadline(), None);
            }
        })
        .await?;
    domain.shutdown().await;
    Ok(())
}

#[test]
fn only_the_exact_head_can_reuse_verified_publications() {
    let (endpoint, _) = publication();
    let mut head = Head::new(
        [1; 16],
        [2; 16],
        FleetReplicaSeparation::PhysicalHosts,
        NonZeroU16::MIN,
    );
    head.revision = endpoint.revision;
    let mut cache = Publications::default();
    cache.insert(&head, &endpoint);
    assert_eq!(cache.get(&head, endpoint.node).as_ref(), Some(&endpoint));
    let mut revoked = head.clone();
    revoked.discovery_denials = Some([3; 32]);
    assert!(cache.get(&revoked, endpoint.node).is_none());
    let mut next = head.clone();
    next.services = Some([4; 32]);
    assert!(cache.get(&next, endpoint.node).is_none());
    next.revision += 1;
    let mut replacement = endpoint.clone();
    replacement.revision = next.revision;
    cache.insert(&next, &replacement);
    cache.insert(&head, &endpoint);
    assert!(cache.get(&head, endpoint.node).is_none());
    assert_eq!(cache.get(&next, endpoint.node), Some(replacement));
}

#[test]
fn signed_pulses_bind_the_precise_publication_and_predecessor() {
    use cellule_logic::consensus::ProcessGeneration;
    let (endpoint, signer) = publication();
    let grant = endpoint.batch.unwrap();
    let node = endpoint.node;
    let op = Operation {
        policy: grant.policy,
        shard: grant.shard,
        body: Heartbeat {
            catalog: endpoint.catalog,
            node: node.bytes(),
            boot: endpoint.boot.bytes(),
            process: endpoint.process.bytes(),
            sequence: 2,
            issued: 10_000,
            predecessor_expiry: 20_000,
        },
        predecessor: Some(hex::encode([1; 32])),
    };
    let signature = hex::encode(signer.sign(&op.id().unwrap()).to_bytes());
    let pulse = Pulse { op, signature };
    pulse.verify(&endpoint, grant).unwrap();
    let mut changed = pulse.clone();
    changed.op.predecessor = Some(hex::encode([2; 32]));
    assert!(changed.verify(&endpoint, grant).is_err());
    let mut changed = endpoint;
    changed.process = ProcessGeneration::new([5; 16]).unwrap();
    assert!(pulse.verify(&changed, grant).is_err());
    let mut batch = batch();
    batch.shard = grant.shard;
    batch.rows.push(Row {
        pulse,
        origin: None,
    });
    batch
        .validate(batch.catalog, batch.policy, batch.shard)
        .unwrap();
    batch.rows[0].origin = Some("null".into());
    assert!(batch
        .validate(batch.catalog, batch.policy, batch.shard)
        .is_err());
    batch.rows[0].origin = None;
    batch.rows.push(batch.rows[0].clone());
    assert!(batch
        .validate(batch.catalog, batch.policy, batch.shard)
        .is_err());
}

fn pending(n: u8, deadline: u64) -> (Pending, oneshot::Receiver<Result<Receipt>>) {
    let (reply, rx) = oneshot::channel();
    let grant = Grant {
        policy: NonZeroU64::MIN,
        shard: 0,
        publisher: [2; 32],
    };
    let pulse = Pulse {
        op: Operation {
            policy: grant.policy,
            shard: grant.shard,
            predecessor: None,
            body: Heartbeat {
                catalog: [1; 32],
                node: [n; 16],
                boot: [3; 16],
                process: [4; 16],
                issued: 1,
                predecessor_expiry: 0,
                sequence: 1,
            },
        },
        signature: "a".repeat(128),
    };
    (
        Pending {
            pulse,
            grant,
            deadline,
            confirmation: None,
            reply,
        },
        rx,
    )
}

#[test]
fn only_exact_live_successors_can_skip_the_preflight_get() -> anyhow::Result<()> {
    use cellule_logic::service_availability::Sample;
    let (endpoint, key) = publication();
    let grant = endpoint.batch.unwrap();
    let first = Heartbeat {
        catalog: endpoint.catalog,
        node: endpoint.node.bytes(),
        boot: endpoint.boot.bytes(),
        process: endpoint.process.bytes(),
        issued: 100_000,
        sequence: 1,
        predecessor_expiry: 0,
    };
    let pulse = Pulse::signed(first.clone(), None, grant, &key)?;
    let previous = hex::encode(pulse.op.id()?);
    let mut batch = batch();
    batch.shard = grant.shard;
    batch.rows.push(Row {
        pulse: pulse.clone(),
        origin: None,
    });
    let mut base = RenewalBase {
        committed: Committed {
            batch: Arc::new(batch),
            modified: first.issued,
            version: "v1".into(),
            token: "etag1".into(),
        },
        start: Sample {
            wall: first.issued,
            mono: 10,
        },
    };
    let (mut p, _rx) = pending(1, u64::MAX);
    p.grant = grant;
    let now = Sample {
        wall: first.issued + 5_000,
        mono: 5_010,
    };
    let next = Heartbeat {
        issued: now.wall,
        sequence: 2,
        predecessor_expiry: first.window().expiry().unwrap(),
        ..first
    };
    let renewal = Pulse::signed(next, Some(previous), grant, &key)?;
    p.pulse = renewal.clone();
    let covers = |p: &Pending, now| base.covers(std::slice::from_ref(p), now);
    assert!(covers(&p, now));
    assert!(!covers(
        &p,
        Sample {
            wall: now.wall + 9_500,
            ..now
        }
    ));
    assert!(!covers(&p, Sample { mono: 9, ..now }));
    p.pulse.op.body.boot = [9; 16];
    assert!(!covers(&p, now));
    p.pulse = renewal.clone();
    p.pulse.op.predecessor = Some("wrong".into());
    assert!(!covers(&p, now));
    p.pulse = pulse;
    assert!(!covers(&p, now));
    p.pulse = renewal;
    let (other, _rx) = pending(2, u64::MAX);
    let cohort = [p, other];
    assert!(!base.covers(&cohort, now));
    Arc::make_mut(&mut base.committed.batch).rows[0].origin = Some("old".into());
    assert!(!base.covers(&cohort[..1], now));
    Ok(())
}

#[test]
fn standby_attempts_respect_holds_and_concurrent_promotions() {
    let lane = Lane::default();
    assert_eq!(lane.standby(None, 0, 3), None);
    let retry = Some(WriterRetry { active: 0, next: 2 });
    assert_eq!(lane.standby(retry, 0, 2), Some(1));
    assert_eq!(lane.standby(retry, 0, 3), Some(2));
    assert_eq!(lane.active.load(Ordering::Acquire), 0);
    lane.held.store(true, Ordering::Release);
    assert_eq!(lane.standby(retry, 0, 3), None);
    lane.held.store(false, Ordering::Release);
    lane.active.store(1, Ordering::Release);
    assert_eq!(lane.standby(retry, 0, 3), None);
    assert_eq!(lane.standby(retry, 1, 3), None);
    let newer = Some(WriterRetry { active: 1, next: 2 });
    assert_eq!(lane.standby(newer, 1, 2), None);
    assert_eq!(lane.standby(newer, 1, 3), Some(2));
}

#[test]
fn writer_timeout_is_retryable_only_for_valid_heartbeat_windows() {
    let (mut request, _rx) = pending(1, 10);
    request.check_admission(9).unwrap();
    assert!(matches!(
        request.check_admission(10),
        Err(FleetCatalogError::Unconfirmed)
    ));
    request.pulse.op.body.issued = 0;
    for now in [9, 10] {
        assert!(matches!(
            request.check_admission(now),
            Err(FleetCatalogError::Conflict)
        ));
    }
}

#[test]
fn duplicate_submissions_reconcile_without_admitting_two_rows() {
    let (original, mut live) = pending(1, 10);
    let (retry, mut ambiguous) = pending(1, 20);
    let (mut distinct, mut refused) = pending(1, 20);
    distinct.pulse.op.body.issued += 1;
    let (neighbor, _other) = pending(2, 10);
    let mut checked = Vec::new();
    for p in [original, retry, distinct, neighbor] {
        p.stage(&mut checked);
    }
    assert!(matches!(
        ambiguous.try_recv(),
        Ok(Err(FleetCatalogError::Unconfirmed))
    ));
    assert!(matches!(
        refused.try_recv(),
        Ok(Err(FleetCatalogError::Conflict))
    ));
    let (result, _, admitted) = prepare_batch(&batch(), checked, || 9).unwrap().unwrap();
    assert_eq!(result.rows.len(), 2);
    assert_eq!(admitted.len(), 2);
    assert_eq!(admitted[0].deadline, 10);
    assert!(matches!(
        live.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
}

#[test]
fn completed_or_abandoned_turn_cannot_flush_the_next_cohort() {
    let lane = Lane::default();
    let _guard = lane.flush.try_lock().unwrap();
    let (done, mut completed) = pending(1, 10);
    let (aborted, mut abandoned) = pending(2, 10);
    assert!(done.reply.send(Err(FleetCatalogError::Conflict)).is_ok());
    drop(aborted);

    let (next, mut fresh) = pending(3, 20);
    let (cancelled, gone) = pending(4, 20);
    let (neighbor, _live) = pending(5, 20);
    drop(gone);
    lane.pending.lock().extend([next, cancelled, neighbor]);
    assert!(matches!(
        lane.begin_flush(&mut completed),
        FlushTurn::Finished(Err(FleetCatalogError::Conflict))
    ));
    assert!(matches!(
        lane.begin_flush(&mut abandoned),
        FlushTurn::Finished(Err(FleetCatalogError::Unconfirmed))
    ));
    assert_eq!(lane.pending.lock().len(), 3);
    let FlushTurn::Dispatch(entries) = lane.begin_flush(&mut fresh) else {
        panic!("fresh caller lost its turn");
    };
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0].pulse.op.body.node, [3; 16]);
    assert_eq!(entries[1].pulse.op.body.node, [5; 16]);
    assert!(lane.pending.lock().is_empty());
}

#[test]
fn deadline_during_encoding_preserves_old_receipt_and_healthy_neighbors() {
    let mut initial = batch();
    let (late, mut lost) = pending(1, 10);
    let (valid, _live) = pending(2, 30);
    let mut old = late.pulse.clone();
    old.op.body.boot = [9; 16];
    initial.rows.push(Row {
        pulse: old,
        origin: Some("unchanged".into()),
    });
    let clock = std::cell::Cell::new(8);
    let (result, wire, admitted) = prepare_batch(&initial, vec![late, valid], || {
        let next = clock.get() + 1;
        clock.set(next);
        next
    })
    .unwrap()
    .unwrap();
    assert!(matches!(
        lost.try_recv(),
        Ok(Err(FleetCatalogError::Unconfirmed))
    ));
    assert_eq!(result.rows.len(), 2);
    assert!(result.rows[0] == initial.rows[0]);
    assert_eq!(admitted.len(), 1);
    assert_eq!(admitted[0].pulse.op.body.node, [2; 16]);
    assert_eq!(wire, encode(SHARD, &result, BYTES).unwrap());
}

#[test]
fn shard_overflow_and_cancelled_publishers_do_not_abort_renewals() {
    let mut initial = batch();
    for i in 1..=ROWS as u8 {
        initial.rows.push(Row {
            pulse: pending(i, 42).0.pulse,
            origin: Some("v".into()),
        });
    }
    let (new, mut refused) = pending(200, 42);
    let (renew, _reply) = pending(2, 42);
    let (cancelled, rx) = pending(3, 42);
    drop(rx);
    let (result, _, admitted) = prepare_batch(&initial, vec![new, cancelled, renew], || 1)
        .unwrap()
        .unwrap();
    assert!(matches!(
        refused.try_recv(),
        Ok(Err(FleetCatalogError::Limit))
    ));
    assert_eq!(result.rows.len(), ROWS);
    assert_eq!(admitted.len(), 1);
    assert_eq!(admitted[0].pulse.op.body.node, [2; 16]);
    assert!(result.rows[2] == initial.rows[2]);
}

#[test]
fn preview_and_writer_reserve_the_same_bytes_for_carried_versions() {
    let mut base = batch();
    base.catalog = [255; 32];
    base.policy = NonZeroU64::MAX;
    let mut size = base.reserved_size().unwrap();
    for id in 128..128 + ROWS as u8 {
        // Long decimal fields and the maximum origin make bytes the
        // limiting resource even when there is a free row.
        let (mut renewal, mut response) = pending(id, 42);
        let op = &mut renewal.pulse.op;
        op.policy = base.policy;
        op.predecessor = Some(hex::encode([id; 32]));
        op.body.catalog = base.catalog;
        op.body.boot = [254; 16];
        op.body.process = [253; 16];
        op.body.sequence = u64::MAX - 1;
        op.body.issued = u64::MAX - 60_000;
        op.body.predecessor_expiry = op.body.issued + 10_000;
        let mut preview = base.clone();
        let projected = preview.place(&renewal.pulse, size);
        let actual = prepare_batch(&base, vec![renewal], || 1).unwrap();
        if let Some((mut written, wire, _)) = actual {
            size = projected.unwrap();
            assert_eq!(size, wire.len() + ORIGIN_GROWTH);
            assert!(written == preview);
            written.rows.last_mut().unwrap().origin = Some("v".repeat(256));
            assert_eq!(size, encode(SHARD, &written, BYTES).unwrap().len());
            base = written;
        } else {
            assert!(!base.rows.is_empty() && base.rows.len() < ROWS);
            assert!(matches!(projected, Err(FleetCatalogError::Limit)));
            assert!(matches!(
                response.try_recv(),
                Ok(Err(FleetCatalogError::Limit))
            ));
            assert!(preview == base);
            return;
        }
    }
    panic!("maximum carried rows should hit the byte limit first");
}

#[test]
fn decoded_shards_require_identical_bytes_policy_and_catalog() {
    let io = HeartbeatIo::default();
    let mut value = batch();
    let grant = Grant {
        policy: value.policy,
        shard: value.shard,
        publisher: [1; 32],
    };
    let bytes: bytes::Bytes = encode(SHARD, &value, BYTES).unwrap().into();
    let first = io
        .decode(bytes.clone(), value.catalog, grant, false)
        .unwrap();
    let same = io
        .decode(bytes.clone(), value.catalog, grant, false)
        .unwrap();
    assert!(Arc::ptr_eq(&first, &same));
    assert!(!Arc::ptr_eq(
        &first,
        &io.decode(bytes.clone(), value.catalog, grant, true)
            .unwrap()
    ));
    assert!(io.decode(bytes.clone(), [7; 32], grant, false).is_err());
    assert!(io
        .decode(
            bytes,
            value.catalog,
            Grant {
                policy: value.writer,
                ..grant
            },
            false
        )
        .is_err());
    value.revision += 1;
    let next = io
        .decode(
            encode(SHARD, &value, BYTES).unwrap().into(),
            value.catalog,
            grant,
            false,
        )
        .unwrap();
    assert_eq!(next.revision, 2);
    assert_eq!(first.revision, 1);
}

#[test]
fn only_exact_version_metadata_can_reuse_a_batch_body() {
    let batch = batch();
    let grant = Grant {
        policy: batch.policy,
        shard: batch.shard,
        publisher: [7; 32],
    };
    let entry = Observed {
        size: 128,
        value: Committed {
            batch: Arc::new(batch.clone()),
            token: "same-etag".to_owned(),
            version: "first".to_owned(),
            modified: 10_000,
        },
    };
    let exact = RevisionHead {
        token: entry.value.token.clone(),
        size: entry.size,
        version: Some(entry.value.version.clone()),
        modified: 10_000,
    };
    assert!(entry.matches_key(batch.catalog, grant));
    assert!(!entry.matches_key([2; 32], grant));
    assert!(!entry.matches_key(batch.catalog, Grant { shard: 1, ..grant }));
    assert!(!entry.matches_key(
        batch.catalog,
        Grant {
            policy: batch.writer,
            ..grant
        }
    ));
    let observed = entry.revalidate(&exact).unwrap().unwrap();
    assert!(Arc::ptr_eq(&entry.value.batch, &observed.batch));
    // A replacement may have exactly the same tag, size and commit second.
    let replacement = RevisionHead {
        version: Some("next".into()),
        ..exact.clone()
    };
    assert!(entry.revalidate(&replacement).unwrap().is_none());
    for head in [
        RevisionHead {
            version: None,
            ..exact.clone()
        },
        RevisionHead {
            version: Some("null".into()),
            ..exact.clone()
        },
        RevisionHead {
            modified: 11_000,
            ..exact.clone()
        },
        RevisionHead {
            size: 127,
            ..exact.clone()
        },
        RevisionHead {
            token: "different".into(),
            ..exact
        },
    ] {
        assert!(entry.revalidate(&head).is_err());
    }
}

#[tokio::test]
async fn original_proofs_are_scoped_to_one_read_and_version() {
    let scope = Origins::default();
    let load = |version: &'static str| async move {
        Ok(Some(Committed {
            batch: Arc::new(batch()),
            token: "token".into(),
            version: version.into(),
            modified: 10_000,
        }))
    };
    {
        let cancelled = scope.get("first", std::future::pending());
        tokio::pin!(cancelled);
        assert!(futures_util::poll!(&mut cancelled).is_pending());
    }
    let first = scope.get("first", load("first")).await.unwrap().unwrap();
    let intervening = scope.get("other", load("other")).await.unwrap().unwrap();
    assert_eq!(intervening.version, "other");
    let second = scope
        .get("first", async { panic!("duplicate I/O") })
        .await
        .unwrap()
        .unwrap();
    assert!(Arc::ptr_eq(&first.batch, &second.batch));
    assert!(scope
        .get("missing", async { Ok(None) })
        .await
        .unwrap()
        .is_none());
    assert!(scope
        .get("missing", load("missing"))
        .await
        .unwrap()
        .is_none());
    for _ in 0..2 {
        assert!(matches!(
            scope
                .get("broken", async {
                    Err(FleetCatalogError::Corrupt("original heartbeat receipt"))
                })
                .await,
            Err(FleetCatalogError::Corrupt("original heartbeat receipt"))
        ));
    }
    assert!(Origins::default()
        .get("first", async { Ok(None) })
        .await
        .unwrap()
        .is_none());
}

impl FleetCatalog {
    // Exercise the production version selector even when the normal
    // workload happens to renew every row in a single writer turn.
    pub(crate) async fn test_carried_heartbeat(&self) -> anyhow::Result<()> {
        let (mut endpoint, signer) = publication();
        endpoint.catalog = self.catalog_id()?;
        let grant = endpoint.batch.unwrap();
        let mut original = batch();
        original.catalog = endpoint.catalog;
        original.shard = grant.shard;
        let pulse = Pulse::signed(
            Heartbeat {
                catalog: endpoint.catalog,
                node: endpoint.node.bytes(),
                boot: endpoint.boot.bytes(),
                process: endpoint.process.bytes(),
                sequence: 1,
                issued: sample().wall,
                predecessor_expiry: 0,
            },
            None,
            grant,
            &signer,
        )?;
        original.rows.push(Row {
            pulse,
            origin: None,
        });
        let key = self.batch_key(grant);
        let put = |batch: &Batch| {
            self.inner
                .bucket
                .put(&key, encode(SHARD, batch, BYTES).unwrap())
        };
        put(&original).await?;
        let first = self.read_batch(grant, None).await?.unwrap();
        let mut current = original;
        current.revision += 1;
        current.rows[0].origin = Some(first.version.clone());
        put(&current).await?;
        let group = service_observations::Group {
            phase: crate::bucket::CatalogPurpose::ClientResolve,
            generation: 1,
        };
        let read = || {
            self.batch_receipt(
                &endpoint,
                grant,
                service_availability::ReadPurpose::Shared(group),
            )
        };
        let before = self.object_traffic().batches;
        for _ in 0..2 {
            let (a, b) = tokio::try_join!(read(), read())?;
            for result in [a, b] {
                assert_eq!(result.unwrap().modified, first.modified);
            }
        }
        let after = self.object_traffic().batches;
        assert_eq!(after.historical_gets - before.historical_gets, 1);
        assert_eq!(after.historical_heads - before.historical_heads, 1);
        // A grant can use the exact version just observed, including
        // its own clock samples. A carried revision supplies neither.
        let slot = &self.inner.heartbeat_io.originals[usize::from(grant.shard)];
        let observed = slot.lock().as_ref().unwrap().start;
        for _ in 0..2 {
            let (receipt, start) = self.granted_receipt(&endpoint, grant).await?;
            assert_eq!(receipt.unwrap().modified, first.modified);
            assert_eq!(observed, start);
        }
        let warm = self.object_traffic().batches;
        assert_eq!((warm.heads, warm.gets), (after.heads, after.gets));
        // A clock sample outside the original window forces a fresh
        // current and original check even when the version IDs match.
        slot.lock().as_mut().unwrap().start.wall = u64::MAX;
        let (receipt, _) = self.granted_receipt(&endpoint, grant).await?;
        assert_eq!(receipt.unwrap().modified, first.modified);
        let refreshed = self.object_traffic().batches;
        assert_eq!(refreshed.heads - warm.heads, 2);
        assert_eq!(refreshed.historical_heads - warm.historical_heads, 1);
        // A direct check cannot substitute that HEAD for a full proof GET.
        self.batch_receipt(&endpoint, grant, service_availability::ReadPurpose::Observe)
            .await?
            .unwrap();
        assert_eq!(
            self.object_traffic().batches.historical_gets,
            after.historical_gets + 1
        );
        // An acknowledged publisher cohort gets its own full proof even
        // when status readers and another cohort have read the same row.
        let confirm = || {
            self.batch_receipt(
                &endpoint,
                grant,
                service_availability::ReadPurpose::Confirm(Some(1)),
            )
        };
        let before = self.object_traffic().batches;
        for _ in 0..2 {
            let (a, b) = tokio::try_join!(confirm(), confirm())?;
            for result in [a, b] {
                assert_eq!(result.unwrap().modified, first.modified);
            }
        }
        let after = self.object_traffic().batches;
        assert_eq!(after.gets - before.gets, 4);
        assert_eq!(after.historical_gets - before.historical_gets, 2);
        assert_eq!(after.heads, before.heads);
        // Duplicate submissions always require a full GET on each turn.
        // Duplicate operations still verify their own signature and token.
        let (reply, _receiver) = oneshot::channel();
        let retry = Pending {
            pulse: current.rows[0].pulse.clone(),
            grant,
            deadline: u64::MAX,
            confirmation: None,
            reply,
        };
        let before = self.object_traffic().batches;
        for _ in 0..2 {
            let observed = self.read_batch(grant, None).await?.unwrap();
            let origins = Origins::default();
            for _ in 0..2 {
                let receipt = self
                    .check_pulse(Ok(endpoint.clone()), Some(&observed), &origins, &retry)
                    .await?
                    .unwrap();
                assert_eq!(receipt.modified, first.modified);
                assert_eq!(receipt.token, hex::encode(retry.pulse.op.id()?));
            }
        }
        let after = self.object_traffic().batches;
        assert_eq!(after.gets - before.gets, 4);
        assert_eq!(after.historical_gets - before.historical_gets, 2);
        assert_eq!(after.heads, before.heads);
        // A new origin must prove the very same signed pulse. It cannot
        // borrow a previously verified version, even for an identical key.
        let carried = self.read_batch(grant, None).await?.unwrap();
        current.revision += 1;
        current.rows[0].origin = Some(carried.version);
        put(&current).await?;
        assert!(matches!(
            read().await,
            Err(FleetCatalogError::Corrupt("original heartbeat receipt"))
        ));
        // Even with both slots warm a carried version cannot act as
        // another carried row's original proof.
        assert!(self.granted_original(&endpoint, grant).is_none());
        assert!(matches!(
            self.granted_receipt(&endpoint, grant).await,
            Err(FleetCatalogError::Corrupt("original heartbeat receipt"))
        ));
        Ok(())
    }
}
