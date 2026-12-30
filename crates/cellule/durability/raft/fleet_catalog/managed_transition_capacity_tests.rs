// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Admission only; byte ownership supplies no physical inventory or authority.
use super::*;
use crate::raft::{budget::Budget, physical_inventory::RESPONSE_BYTES};

#[tokio::test]
async fn seal_inventory_reacquires_only_the_missing_read_with_remaining_time() {
    let domain = crate::asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let token = domain.services().domain_token().unwrap();
    let mut remaining = [90, 85, 70, 65, 32].into_iter();
    let mut attempts = Vec::new();
    let bank = Budget::new(RESPONSE_BYTES, 1);
    let response = read_seal_inventory(
        &token,
        || Ok(Duration::from_millis(remaining.next().unwrap())),
        |timeout| {
            attempts.push(timeout.as_millis());
            let permit = bank.acquire(RESPONSE_BYTES).expect("no leaked failed read");
            std::future::ready(if attempts.len() < 3 {
                Err(InspectionError::Unavailable)
            } else {
                Ok(permit)
            })
        },
    )
    .await
    .unwrap();
    assert_eq!(attempts, [90, 70, 32]);
    assert_eq!(bank.usage(), (RESPONSE_BYTES, 1));
    drop(response);
    assert_eq!(bank.usage(), (0, 0));
    domain.shutdown().await;
}

#[tokio::test]
async fn seal_inventory_stops_on_refusal_pressure_stale_identity_or_exhaustion() {
    let domain = crate::asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let token = domain.services().domain_token().unwrap();
    for (error, millis, expected) in [
        (InspectionError::Unavailable, 100, 3),
        (InspectionError::Unavailable, 10, 1),
        (InspectionError::Unavailable, 25, 2),
        (InspectionError::Overloaded, 100, 1),
        (InspectionError::Refused, 100, 1),
        (InspectionError::StalePeer, 100, 1),
        (InspectionError::Unreachable, 100, 1),
    ] {
        let mut attempts = 0;
        let result = read_seal_inventory(
            &token,
            || Ok(Duration::from_millis(millis)),
            |_| {
                attempts += 1;
                std::future::ready(Err::<(), _>(error.clone()))
            },
        )
        .await;
        assert!(matches!(result, Err(FleetCatalogError::Observation(actual)) if actual == error));
        assert_eq!(attempts, expected);
    }
    domain.shutdown().await;
}

#[test]
fn inventory_collection_leaves_room_for_fresh_trust_at_every_target() -> anyhow::Result<()> {
    let bank = Budget::new(16 * RESPONSE_BYTES, 16);
    let directory = bank.acquire(FleetTrustReader::RESERVATION_BYTES).unwrap();
    let service = bank.acquire(4096).unwrap();
    let baseline = bank.usage();
    let collection = reserve_inventory_collection(&bank)?;
    let mut retained = Vec::new();
    for _ in 0..MAX_TARGETS {
        let response = bank
            .acquire(RESPONSE_BYTES)
            .ok_or_else(|| anyhow::anyhow!("physical response could not enter"))?;
        let refresh = bank
            .acquire(FleetTrustReader::RESERVATION_BYTES)
            .ok_or_else(|| anyhow::anyhow!("collection blocked required fresh trust"))?;
        drop(refresh);
        retained.push(response.retain_bytes(RESPONSE_BYTES).unwrap());
        // Completed immutable outputs keep bytes, not active work slots.
        assert_eq!(bank.usage().1, baseline.1 + 1);
    }
    drop(collection);
    assert_eq!(
        bank.usage(),
        (baseline.0 + MAX_TARGETS * RESPONSE_BYTES, baseline.1)
    );
    drop(retained);
    assert_eq!(bank.usage(), baseline);
    drop((directory, service));
    assert_eq!(bank.usage(), (0, 0));
    Ok(())
}

#[test]
fn inventory_collection_preserves_full_intrinsic_fit_refusal() {
    let bank = Budget::new(MAX_TARGETS * RESPONSE_BYTES, 16);
    assert!(matches!(
        reserve_inventory_collection(&bank),
        Err(FleetCatalogError::Overloaded)
    ));
    assert_eq!(bank.usage(), (0, 0));
}
