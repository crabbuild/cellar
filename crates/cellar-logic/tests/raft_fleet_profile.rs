// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Pure decision-core cases. No catalog, deployed fleet or performance
//! qualification is implied.

use cellar_logic::consensus::EngineInstanceId;
use cellar_logic::raft_fleet::*;

const GIB: u64 = 1 << 30;

fn engine(byte: u8) -> EngineInstanceId {
    EngineInstanceId::new([byte; 16]).unwrap()
}

fn limits(engine_slots: u64, durable_gib: u64, memory_gib: u64) -> Resources {
    Resources {
        engine_slots,
        durable_bytes: durable_gib * GIB,
        memory_bytes: memory_gib * GIB,
    }
}

fn profile(revision: u64, digest: u8, cpu_millicores: u64, limits: Resources) -> NodeProfile {
    NodeProfile {
        revision,
        config_digest: [digest; 32],
        cpu_millicores,
        limits,
    }
}

/// The qualification node: one vCPU, 3 GiB, 400 engine slots, 20 GiB disk.
fn small() -> NodeProfile {
    profile(1, 1, 1_000, limits(400, 20, 3))
}

fn record() -> ProfileRecord {
    ProfileRecord::new(engine(7), small()).unwrap()
}

fn fit(record: &ProfileRecord, occupancy: Resources) -> RetainedFit {
    RetainedFit {
        epoch: record.epoch,
        occupancy,
        reserve: limits(10, 1, 0),
        joined: true,
    }
}

fn boot(generation: u64, target: NodeProfile, effective: Resources) -> BootObservation {
    BootObservation {
        engine: engine(7),
        process_generation: generation,
        config_digest: target.config_digest,
        cpu_millicores: target.cpu_millicores,
        effective,
        validated: true,
    }
}

/// Admit `target` and stop the original process at generation 10.
fn stopped(target: NodeProfile, occupancy: Resources) -> ProfileRecord {
    let record = record();
    let admitted = record.admit(target, fit(&record, occupancy)).unwrap();
    admitted.stopped(10, fit(&admitted, occupancy)).unwrap()
}

#[test]
fn fleet_capacity_profile_before_observation() {
    let record = record();
    let large = profile(2, 2, 2_000, limits(800, 40, 6));
    let occupancy = limits(300, 10, 2);
    let admitted = record.admit(large, fit(&record, occupancy)).unwrap();

    // A larger request grants nothing and excludes new work while pending.
    assert_eq!(admitted.ceiling(), small().limits);
    assert_eq!(
        admitted.admit_work(admitted.epoch, limits(1, 0, 0)),
        Err(ProfileError::Excluded)
    );

    // The boot reports the target digest, but the platform kept the old
    // limits: the descriptor is not proof of the applied limit.
    let stopped = admitted.stopped(10, fit(&admitted, occupancy)).unwrap();
    let (unapplied, outcome) = stopped
        .observe_boot(boot(11, large, small().limits), fit(&stopped, occupancy))
        .unwrap();
    assert_eq!(outcome, BootOutcome::Excluded { failed_boots: 1 });
    assert_eq!(unapplied.effective, small());
    assert_eq!(unapplied.ceiling(), small().limits);

    // Only the observed target limits make the larger profile effective.
    let (accepted, outcome) = unapplied
        .observe_boot(boot(12, large, large.limits), fit(&unapplied, occupancy))
        .unwrap();
    assert_eq!(outcome, BootOutcome::Accepted);
    assert_eq!(accepted.effective, large);
    assert_eq!(accepted.pending, None);
    assert_eq!(
        accepted.admit_work(accepted.epoch, limits(700, 30, 5)),
        Ok(())
    );
}

#[test]
fn fleet_capacity_heterogeneous_profile() {
    // Doubling declared CPU does not raise any hard limit.
    let faster = profile(2, 2, 2_000, small().limits);
    let occupancy = limits(300, 10, 2);
    let stopped = stopped(faster, occupancy);
    let mut generous = boot(11, faster, limits(1_600, 80, 12));
    generous.cpu_millicores = 4_000;
    let (accepted, outcome) = stopped
        .observe_boot(generous, fit(&stopped, occupancy))
        .unwrap();
    assert_eq!(outcome, BootOutcome::Accepted);
    // Larger observed limits never exceed the accepted declaration.
    assert_eq!(accepted.ceiling(), small().limits);
    assert_eq!(
        accepted.admit_work(accepted.epoch, limits(401, 0, 0)),
        Err(ProfileError::CapacityExceeded(ResourceKind::EngineSlots))
    );
}

#[test]
fn fleet_capacity_vertical_reduction_retained() {
    let record = record();
    let reduced = profile(2, 3, 1_000, limits(400, 20, 2));

    // Retained histories and fixed pools hold 2.5 GiB even when few groups
    // are live, so the 2 GiB profile is refused and limits stay unchanged.
    let retained = Resources {
        engine_slots: 50,
        durable_bytes: 5 * GIB,
        memory_bytes: 5 * GIB / 2,
    };
    assert_eq!(
        record.admit(reduced, fit(&record, retained)),
        Err(ProfileError::RetainedStateCapacity(
            ResourceKind::MemoryBytes
        ))
    );

    // A fitting reduction lowers the ceiling before the stop.
    let fitting = limits(50, 5, 1);
    let admitted = record.admit(reduced, fit(&record, fitting)).unwrap();
    assert_eq!(admitted.ceiling(), reduced.limits);

    // An admission computed before the resize cannot bypass the ceiling.
    assert_eq!(
        admitted.admit_work(record.epoch, limits(1, 0, 0)),
        Err(ProfileError::StaleEpoch)
    );

    // Persistent fit is rechecked after the owned stop joins old work.
    let mut unjoined = fit(&admitted, fitting);
    unjoined.joined = false;
    assert_eq!(admitted.stopped(10, unjoined), Err(ProfileError::NotJoined));
    assert_eq!(
        admitted.stopped(10, fit(&record, fitting)),
        Err(ProfileError::StaleEpoch)
    );
    assert_eq!(
        admitted.stopped(10, fit(&admitted, retained)),
        Err(ProfileError::RetainedStateCapacity(
            ResourceKind::MemoryBytes
        ))
    );
    let stopped = admitted.stopped(10, fit(&admitted, fitting)).unwrap();
    let (accepted, outcome) = stopped
        .observe_boot(boot(11, reduced, reduced.limits), fit(&stopped, fitting))
        .unwrap();
    assert_eq!(outcome, BootOutcome::Accepted);
    assert_eq!(accepted.effective, reduced);
}

#[test]
fn fleet_capacity_resize_failed_boot() {
    let large = profile(2, 2, 2_000, limits(800, 40, 6));
    let occupancy = limits(300, 10, 2);
    let stopped = stopped(large, occupancy);

    // After the stop the platform may have changed: cancellation needs an
    // observed boot.
    assert_eq!(stopped.cancel(), Err(ProfileError::ObservationRequired));

    // A different engine is not an intact resize.
    let mut replaced = boot(11, large, large.limits);
    replaced.engine = engine(8);
    assert_eq!(
        stopped.observe_boot(replaced, fit(&stopped, occupancy)),
        Err(ProfileError::IdentityChanged)
    );

    // A failed boot stays excluded and each retry needs a new generation.
    let mut failed = boot(11, large, large.limits);
    failed.validated = false;
    let (excluded, outcome) = stopped
        .observe_boot(failed, fit(&stopped, occupancy))
        .unwrap();
    assert_eq!(outcome, BootOutcome::Excluded { failed_boots: 1 });
    assert_eq!(
        excluded.observe_boot(failed, fit(&excluded, occupancy)),
        Err(ProfileError::InvalidObservation)
    );
    let mut mismatched = boot(12, large, large.limits);
    mismatched.config_digest = [9; 32];
    let (excluded, outcome) = excluded
        .observe_boot(mismatched, fit(&excluded, occupancy))
        .unwrap();
    assert_eq!(outcome, BootOutcome::Excluded { failed_boots: 2 });
    assert_eq!(
        excluded.admit_work(excluded.epoch, limits(1, 0, 0)),
        Err(ProfileError::Excluded)
    );

    // Reconciling the prior known profile keeps identity and capacity.
    let (reverted, outcome) = excluded
        .observe_boot(boot(13, small(), small().limits), fit(&excluded, occupancy))
        .unwrap();
    assert_eq!(outcome, BootOutcome::Reverted);
    assert_eq!(reverted.engine, engine(7));
    assert_eq!(reverted.effective, small());
    assert_eq!(reverted.pending, None);
    assert_eq!(
        reverted.admit_work(reverted.epoch, limits(400, 20, 3)),
        Ok(())
    );
}

#[test]
fn fleet_capacity_one_resize_at_a_time() {
    let record = record();
    let occupancy = limits(300, 10, 2);
    let large = profile(2, 2, 2_000, limits(800, 40, 6));
    assert_eq!(
        record.admit(profile(1, 2, 2_000, large.limits), fit(&record, occupancy)),
        Err(ProfileError::StaleRevision)
    );
    assert_eq!(
        record.admit(profile(2, 0, 2_000, large.limits), fit(&record, occupancy)),
        Err(ProfileError::InvalidProfile)
    );
    let admitted = record.admit(large, fit(&record, occupancy)).unwrap();
    let other = profile(3, 3, 2_000, large.limits);
    assert_eq!(
        admitted.admit(other, fit(&admitted, occupancy)),
        Err(ProfileError::ResizePending)
    );

    // Cancelling before the stop restores admission at a new epoch.
    let cancelled = admitted.cancel().unwrap();
    assert_eq!(cancelled.pending, None);
    assert!(cancelled.epoch > admitted.epoch);
    assert_eq!(
        cancelled.admit_work(admitted.epoch, limits(1, 0, 0)),
        Err(ProfileError::StaleEpoch)
    );
    assert_eq!(
        cancelled.admit_work(cancelled.epoch, limits(1, 0, 0)),
        Ok(())
    );
}
