// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use crate::controller::volume::manifest::CheckpointScope;

const NOW: u64 = 1_000_000;

fn limits() -> CustodyLimits {
    CustodyLimits {
        max_leases: 2,
        max_mounts: 2,
        max_checkpoints: 2,
        max_retired: 2,
        ..CustodyLimits::default()
    }
}

fn state() -> State {
    State::new([7; 16], [9; 32])
}

fn scope(history: &str) -> CheckpointScope {
    CheckpointScope {
        history: history.into(),
        binding: "workspace".into(),
        generation: 1,
        create_request: "create-1".into(),
        resource: "resource-1".into(),
        controller: "ab".repeat(32),
        durability: "quorum".into(),
    }
}

fn request(operation: u8, instance: [u8; 32]) -> CheckpointRequest {
    CheckpointRequest {
        operation: [operation; 16],
        volume: "vol".into(),
        instance,
        scope: scope("history-1"),
        profile: [3; 32],
        expires_unix_ms: NOW + 60_000,
    }
}

fn created(state: &mut State) -> [u8; 32] {
    state
        .create_volume(&limits(), "vol", [1; 16], [2; 32])
        .unwrap()
}

fn failure(error: anyhow::Error) -> Option<CustodyFailure> {
    super::super::failure_of(&error)
}

#[test]
fn creation_is_idempotent_only_for_the_original_token() {
    let mut state = state();
    let instance = created(&mut state);
    assert_eq!(
        state
            .create_volume(&limits(), "vol", [1; 16], [4; 32])
            .unwrap(),
        instance
    );
    assert_eq!(
        failure(
            state
                .create_volume(&limits(), "vol", [5; 16], [4; 32])
                .unwrap_err()
        ),
        Some(CustodyFailure::Conflict)
    );
}

#[test]
fn the_engine_sees_a_name_until_it_removes_the_name() {
    let mut state = state();
    let instance = created(&mut state);
    assert_eq!(
        failure(state.present(&limits(), "vol", [4; 32]).unwrap_err()),
        Some(CustodyFailure::InstanceChanged)
    );
    assert_eq!(
        failure(state.present(&limits(), "other", instance).unwrap_err()),
        Some(CustodyFailure::UnknownVolume)
    );
    state.present(&limits(), "vol", instance).unwrap();
    let position = state.sequence;
    state.present(&limits(), "vol", instance).unwrap();
    assert_eq!(state.sequence, position);
    assert!(state.presented.contains("vol"));
    // The Engine cannot forget a name whose instance is retained.
    assert!(state.withdraw("vol").is_err());
    // A replacement under the same name stays visible to the Engine, whose
    // controller then refuses the changed instance.
    state.remove_volume(&limits(), "vol", instance).unwrap();
    state
        .create_volume(&limits(), "vol", [5; 16], [6; 32])
        .unwrap();
    assert!(state.presented.contains("vol"));
    state.remove_volume(&limits(), "vol", [6; 32]).unwrap();
    state.withdraw("vol").unwrap();
    assert!(!state.presented.contains("vol"));
    state.validate(&limits()).unwrap();
}

#[test]
fn presented_names_left_by_interrupted_deletions_yield_to_live_ones() {
    let limits = CustodyLimits {
        max_volumes: 2,
        ..limits()
    };
    let mut state = state();
    for (name, candidate) in [("a-vol", [2; 32]), ("b-vol", [3; 32])] {
        let instance = state
            .create_volume(&limits, name, [1; 16], candidate)
            .unwrap();
        state.present(&limits, name, instance).unwrap();
    }
    // The Engine forgot one name without removing it through the driver.
    state.remove_volume(&limits, "a-vol", [2; 32]).unwrap();
    let instance = state
        .create_volume(&limits, "c-vol", [1; 16], [4; 32])
        .unwrap();
    state.present(&limits, "c-vol", instance).unwrap();
    assert_eq!(
        state
            .presented
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>(),
        ["b-vol", "c-vol"]
    );
    state.validate(&limits).unwrap();
}

#[test]
fn attachments_require_a_live_lease_and_count_refusals() {
    let mut state = state();
    let instance = created(&mut state);
    let refused = state
        .mount(&limits(), "vol", "m1", NOW, Some(instance))
        .unwrap();
    assert!(matches!(refused, MountDecision::Refused(_)));
    assert_eq!(state.volumes["vol"].refusals, 1);
    state
        .arm(
            &limits(),
            "vol",
            instance,
            "start",
            [8; 16],
            NOW,
            NOW + 1_000,
        )
        .unwrap();
    // An expired lease admits nothing.
    let expired = state
        .mount(&limits(), "vol", "m1", NOW + 1_000, Some(instance))
        .unwrap();
    assert!(matches!(expired, MountDecision::Refused(_)));
    assert_eq!(state.disarm("vol", [8; 16]).unwrap(), LeaseOutcome::Absent);
    state
        .arm(
            &limits(),
            "vol",
            instance,
            "start",
            [9; 16],
            NOW,
            NOW + 1_000,
        )
        .unwrap();
    assert_eq!(
        state
            .mount(&limits(), "vol", "m1", NOW, Some(instance))
            .unwrap(),
        MountDecision::Admitted { instance }
    );
    assert_eq!(
        state.disarm("vol", [9; 16]).unwrap(),
        LeaseOutcome::Consumed
    );
    // The single-use lease is gone: a second attachment refuses.
    assert!(matches!(
        state
            .mount(&limits(), "vol", "m2", NOW, Some(instance))
            .unwrap(),
        MountDecision::Refused(_)
    ));
    // Unverified storage refuses even the active attachment's re-entry.
    assert!(matches!(
        state.mount(&limits(), "vol", "m1", NOW, None).unwrap(),
        MountDecision::Refused(_)
    ));
    assert_eq!(state.volumes["vol"].refusals, 4);
}

#[test]
fn an_active_attachment_counts_reentries_until_its_last_unmount() {
    let mut state = state();
    let instance = created(&mut state);
    state
        .arm(
            &limits(),
            "vol",
            instance,
            "start",
            [8; 16],
            NOW,
            NOW + 1_000,
        )
        .unwrap();
    state
        .mount(&limits(), "vol", "m1", NOW, Some(instance))
        .unwrap();
    state
        .close(&limits(), &request(1, instance), [6; 32], NOW)
        .unwrap();
    // Docker re-enters the running container's volume for an archive call.
    assert_eq!(
        state
            .mount(&limits(), "vol", "m1", NOW, Some(instance))
            .unwrap(),
        MountDecision::Admitted { instance }
    );
    assert!(state.unmount("vol", "m1").unwrap());
    assert_eq!(
        failure(state.seal(&[1; 16], NOW).unwrap_err()),
        Some(CustodyFailure::Attached)
    );
    assert!(state.unmount("vol", "m1").unwrap());
    assert!(!state.unmount("vol", "m1").unwrap());
    state.seal(&[1; 16], NOW).unwrap();
}

#[test]
fn a_checkpoint_closes_admission_until_release_or_abandonment() {
    let mut state = state();
    let instance = created(&mut state);
    state
        .arm(
            &limits(),
            "vol",
            instance,
            "start",
            [8; 16],
            NOW,
            NOW + 1_000,
        )
        .unwrap();
    let request = request(1, instance);
    state.close(&limits(), &request, [6; 32], NOW).unwrap();
    // Closing clears unconsumed leases and refuses new ones.
    assert!(state.volumes["vol"].leases.is_empty());
    assert_eq!(
        failure(
            state
                .arm(
                    &limits(),
                    "vol",
                    instance,
                    "start",
                    [9; 16],
                    NOW,
                    NOW + 1_000
                )
                .unwrap_err()
        ),
        Some(CustodyFailure::AdmissionClosed)
    );
    // The same operation with other bytes refuses; a second one is busy.
    assert_eq!(
        failure(state.close(&limits(), &request, [7; 32], NOW).unwrap_err()),
        Some(CustodyFailure::Conflict)
    );
    assert_eq!(
        failure(
            state
                .close(&limits(), &self::request(2, instance), [6; 32], NOW)
                .unwrap_err()
        ),
        Some(CustodyFailure::Busy)
    );
    assert_eq!(
        failure(state.release(&[1; 16], "cut-1").unwrap_err()),
        Some(CustodyFailure::Pending)
    );
    let sealed = state.seal(&[1; 16], NOW).unwrap();
    let receipt = CheckpointReceipt {
        operation: [1; 16],
        request: [6; 32],
        authority: [7; 16],
        volume: "vol".into(),
        instance,
        sealed,
        scope: self::request(1, instance).scope,
        manifest: super::super::ManifestReference {
            sha256: [5; 32],
            length: 100,
        },
        entries: 0,
        chunks: 0,
        total_bytes: 0,
    };
    state.captured(&receipt).unwrap();
    state.captured(&receipt).unwrap();
    assert_eq!(state.release(&[1; 16], "cut-1").unwrap(), receipt);
    assert_eq!(state.release(&[1; 16], "cut-1").unwrap(), receipt);
    assert_eq!(
        failure(state.release(&[1; 16], "cut-2").unwrap_err()),
        Some(CustodyFailure::Conflict)
    );
    assert_eq!(state.volumes["vol"].admission, Admission::Open);
    assert_eq!(
        failure(state.abandon(&[1; 16]).unwrap_err()),
        Some(CustodyFailure::Completed)
    );
    // A new checkpoint after release; abandonment reopens too.
    state
        .close(&limits(), &self::request(2, instance), [6; 32], NOW)
        .unwrap();
    state.abandon(&[2; 16]).unwrap();
    assert_eq!(state.volumes["vol"].admission, Admission::Open);
    state.validate(&limits()).unwrap();
}

#[test]
fn expired_operations_refuse_physical_entry() {
    let mut state = state();
    let instance = created(&mut state);
    let mut late = request(1, instance);
    late.expires_unix_ms = NOW;
    assert_eq!(
        failure(state.close(&limits(), &late, [6; 32], NOW).unwrap_err()),
        Some(CustodyFailure::Expired)
    );
    // Closed before the deadline, but not sealed by it.
    state
        .close(&limits(), &request(2, instance), [6; 32], NOW)
        .unwrap();
    assert_eq!(
        failure(state.seal(&[2; 16], NOW + 60_000).unwrap_err()),
        Some(CustodyFailure::Expired)
    );
}

#[test]
fn removal_retires_the_instance_and_its_operations() {
    let mut state = state();
    let instance = created(&mut state);
    state
        .close(&limits(), &request(1, instance), [6; 32], NOW)
        .unwrap();
    assert_eq!(
        failure(state.remove_volume(&limits(), "vol", instance).unwrap_err()),
        Some(CustodyFailure::Busy)
    );
    state.abandon(&[1; 16]).unwrap();
    state.remove_volume(&limits(), "vol", instance).unwrap();
    assert_eq!(
        failure(state.checkpoint(&[1; 16]).unwrap_err()),
        Some(CustodyFailure::Retired)
    );
    // A recreated volume can never reuse the retired identity or operation.
    assert!(state
        .create_volume(&limits(), "vol", [1; 16], instance)
        .is_err());
    let fresh = state
        .create_volume(&limits(), "vol", [1; 16], [4; 32])
        .unwrap();
    assert_eq!(
        failure(
            state
                .close(&limits(), &request(1, fresh), [6; 32], NOW)
                .unwrap_err()
        ),
        Some(CustodyFailure::Conflict)
    );
}

fn restore_request(operation: u8) -> RestoreRequest {
    RestoreRequest {
        operation: [operation; 16],
        volume: "restored".into(),
        token: [5; 16],
        manifest: super::super::ManifestReference {
            sha256: [6; 32],
            length: 10,
        },
        checkpoint: [1; 16],
        source: scope("history-1"),
        destination: scope("history-2"),
        expires_unix_ms: NOW + 60_000,
    }
}

fn installed_receipt(request: &RestoreRequest, instance: [u8; 32]) -> RestoreReceipt {
    RestoreReceipt {
        operation: request.operation,
        request: [8; 32],
        authority: [7; 16],
        volume: request.volume.clone(),
        instance,
        manifest: request.manifest,
        entries: 0,
        total_bytes: 0,
        installed: 0,
    }
}

#[test]
fn a_restore_stays_closed_until_activation() {
    let mut state = state();
    let request = restore_request(4);
    let reserved = state
        .reserve_restore(&limits(), &request, [8; 32], [9; 32], NOW)
        .unwrap();
    // A lost reply reconciles the same reservation, never a second instance.
    assert_eq!(
        state
            .reserve_restore(&limits(), &request, [8; 32], [10; 32], NOW)
            .unwrap(),
        reserved
    );
    assert_eq!(
        failure(
            state
                .reserve_restore(&limits(), &request, [7; 32], [10; 32], NOW)
                .unwrap_err()
        ),
        Some(CustodyFailure::Conflict)
    );
    // Docker's own create cannot claim the reserved name meanwhile.
    assert_eq!(
        failure(
            state
                .create_volume(&limits(), "restored", [5; 16], [11; 32])
                .unwrap_err()
        ),
        Some(CustodyFailure::Busy)
    );
    assert_eq!(
        failure(state.activate_restore(&[4; 16]).unwrap_err()),
        Some(CustodyFailure::Pending)
    );
    let receipt = installed_receipt(&request, [9; 32]);
    let installed = state.install_restore(&receipt).unwrap();
    assert_eq!(state.install_restore(&receipt).unwrap(), installed);
    assert!(matches!(
        state
            .mount(&limits(), "restored", "m1", NOW, Some([9; 32]))
            .unwrap(),
        MountDecision::Refused(_)
    ));
    assert_eq!(state.activate_restore(&[4; 16]).unwrap(), installed);
    assert_eq!(state.volumes["restored"].admission, Admission::Open);
    // An activated restore is a live volume that only its controller deletes.
    assert_eq!(
        failure(state.abandon_restore(&[4; 16]).unwrap_err()),
        Some(CustodyFailure::Completed)
    );
    state.validate(&limits()).unwrap();
}

#[test]
fn an_unactivated_restore_is_discarded_whole() {
    let mut state = state();
    let request = restore_request(4);
    state
        .reserve_restore(&limits(), &request, [8; 32], [9; 32], NOW)
        .unwrap();
    state
        .install_restore(&installed_receipt(&request, [9; 32]))
        .unwrap();
    assert_eq!(state.abandon_restore(&[4; 16]).unwrap(), [9; 32]);
    assert!(!state.volumes.contains_key("restored"));
    assert_eq!(state.abandon_restore(&[4; 16]).unwrap(), [9; 32]);
    assert_eq!(
        failure(state.activate_restore(&[4; 16]).unwrap_err()),
        Some(CustodyFailure::Abandoned)
    );
    // The original operation keeps answering, and its identity never returns.
    assert!(matches!(
        state
            .reserve_restore(&limits(), &request, [8; 32], [10; 32], NOW)
            .unwrap()
            .phase,
        RestorePhase::Abandoned { .. }
    ));
    assert!(state
        .create_volume(&limits(), "restored", [5; 16], [9; 32])
        .is_err());
    state
        .create_volume(&limits(), "restored", [5; 16], [11; 32])
        .unwrap();
    state.validate(&limits()).unwrap();
}

#[test]
fn bounded_inventories_refuse_with_typed_capacity() {
    let mut state = state();
    let instance = created(&mut state);
    for lease in 1..=2u8 {
        state
            .arm(
                &limits(),
                "vol",
                instance,
                "start",
                [lease; 16],
                NOW,
                NOW + 1_000,
            )
            .unwrap();
    }
    assert_eq!(
        failure(
            state
                .arm(
                    &limits(),
                    "vol",
                    instance,
                    "start",
                    [3; 16],
                    NOW,
                    NOW + 1_000
                )
                .unwrap_err()
        ),
        Some(CustodyFailure::Capacity)
    );
    assert!(state
        .arm(
            &limits(),
            "vol",
            instance,
            "start",
            [4; 16],
            NOW,
            NOW + 600_000
        )
        .is_err());
    for operation in 1..=2u8 {
        state
            .close(&limits(), &request(operation, instance), [6; 32], NOW)
            .unwrap();
        state.abandon(&[operation; 16]).unwrap();
    }
    assert_eq!(
        failure(
            state
                .close(&limits(), &request(3, instance), [6; 32], NOW)
                .unwrap_err()
        ),
        Some(CustodyFailure::Capacity)
    );
    // Once the original deadlines pass, the oldest finished record yields.
    // A replay of it refuses as expired rather than running again.
    let later = NOW + 60_000;
    let third = CheckpointRequest {
        expires_unix_ms: later + 60_000,
        ..request(3, instance)
    };
    state.close(&limits(), &third, [6; 32], later).unwrap();
    assert!(!state.volumes["vol"]
        .checkpoints
        .contains_key(&hex::encode([1u8; 16])));
    assert_eq!(
        failure(
            state
                .close(&limits(), &request(1, instance), [6; 32], later)
                .unwrap_err()
        ),
        Some(CustodyFailure::Expired)
    );
    // Records still within their original deadlines never yield.
    state.abandon(&[3; 16]).unwrap();
    let fourth = CheckpointRequest {
        expires_unix_ms: later + 60_000,
        ..request(4, instance)
    };
    state.close(&limits(), &fourth, [6; 32], later).unwrap();
    state.abandon(&[4; 16]).unwrap();
    let fifth = CheckpointRequest {
        expires_unix_ms: later + 60_000,
        ..request(5, instance)
    };
    assert_eq!(
        failure(state.close(&limits(), &fifth, [6; 32], later).unwrap_err()),
        Some(CustodyFailure::Capacity)
    );
    state.validate(&limits()).unwrap();
}

#[test]
fn detaching_forgets_only_named_active_mounts() {
    let mut state = state();
    let instance = created(&mut state);
    state
        .arm(
            &limits(),
            "vol",
            instance,
            "start",
            [8; 16],
            NOW,
            NOW + 1_000,
        )
        .unwrap();
    state
        .mount(&limits(), "vol", "m1", NOW, Some(instance))
        .unwrap();
    assert_eq!(
        failure(
            state
                .detach("vol", instance, &["m2".to_owned()])
                .unwrap_err()
        ),
        Some(CustodyFailure::Conflict)
    );
    assert_eq!(
        failure(
            state
                .detach("vol", [3; 32], &["m1".to_owned()])
                .unwrap_err()
        ),
        Some(CustodyFailure::InstanceChanged)
    );
    state.detach("vol", instance, &["m1".to_owned()]).unwrap();
    assert!(state.volumes["vol"].mounts.is_empty());
}
