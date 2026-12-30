// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use serde_json::json;

#[test]
fn queue_inspection_never_accepts_mutating_operations_or_another_resource() -> Result<()> {
    let scope = crate::engine_api::queue_cell_scope("jobs");
    for operation in [
        "info", "peek", "pause", "resume", "purge", "redrive", "unknown",
    ] {
        let args = RpcData::Json(json!([{"op":operation,"limit":10}]).to_string());
        let read = matches!(operation, "info" | "peek");
        assert_eq!(is_metadata(&args)?, read);
        let encoded = encode(&scope, Some("jobs"), &args, 4096);
        if read {
            let encoded = encoded?;
            assert_eq!(decode(&scope, &encoded)?["op"], operation);
            assert!(decode(&crate::engine_api::queue_cell_scope("other"), &encoded).is_err());
            for end in 0..encoded.len() {
                assert!(decode(&scope, &encoded[..end]).is_err());
            }
        } else {
            assert!(encoded.is_err());
            // A forged private prefix cannot turn a stateful RPC into a read.
            let mut forged = MAGIC.to_vec();
            forged.extend(native_rpc::encode_request(Some("jobs"), &args, 4096)?);
            assert!(decode(&scope, &forged).is_err());
        }
    }
    assert!(is_metadata(&RpcData::Json("not-json".into())).is_err());
    assert!(is_metadata(&RpcData::Json("{}".into())).is_err());
    Ok(())
}

#[test]
fn queue_inspection_keeps_wire_and_identity_bounds() -> Result<()> {
    let scope = crate::engine_api::queue_cell_scope("jobs");
    let args = RpcData::Json(json!([{"op":"info"}]).to_string());
    let wire = encode(&scope, Some("jobs"), &args, 4096)?;
    assert!(encode(&scope, None, &args, 4096).is_err());
    assert!(encode(&scope, Some("other"), &args, 4096).is_err());
    assert!(encode(&scope, Some("jobs"), &args, wire.len() - 1).is_err());
    assert_eq!(encode(&scope, Some("jobs"), &args, wire.len())?, wire);
    assert!(native_rpc::decode_request(&wire).is_err());
    Ok(())
}

#[test]
fn queue_inspection_requires_its_private_class_admission() -> Result<()> {
    let class = super::super::RaftClass::queue_service()?
        .cell_rpc(crate::application::queue::OPERATOR, [1; 32])?;
    let contract = contract();
    assert!(class.contract(&contract.operation).is_none());
    assert!(class
        .validate_query_admission(&contract, super::super::QueryAdmission::Public)
        .is_err());
    assert!(class
        .validate_query_admission(
            &contract,
            super::super::QueryAdmission::Event(super::super::Durability::Quorum)
        )
        .is_err());
    for minimum in [
        super::super::Durability::Quorum,
        super::super::Durability::S3,
    ] {
        class.validate_query_admission(
            &contract,
            super::super::QueryAdmission::QueueOperator(minimum),
        )?;
    }
    Ok(())
}

#[test]
fn redrive_relationship_comes_from_the_exact_consumer_declaration() -> Result<()> {
    use super::super::{native_services, AdmittedCellConfiguration, NativeCellConfiguration};
    use crate::engine_api::queue_cell_scope;
    use std::sync::Arc;

    let mut consumer = NativeCellConfiguration::default().options("consumer");
    for (queue, dead_letter_queue) in [
        ("jobs", Some("dead")),
        ("other-jobs", Some("other-dead")),
        ("irrelevant", None),
    ] {
        consumer
            .queue_consumers
            .push(crate::protocol::QueueConsumerConfig {
                queue: queue.into(),
                max_batch_size: 1,
                max_batch_timeout: 0,
                max_retries: 1,
                dead_letter_queue: dead_letter_queue.map(str::to_owned),
                max_concurrency: None,
                retry_delay: None,
            });
    }
    let mut storage = NativeCellConfiguration::default().options("storage");
    storage
        .queue_bindings
        .push(crate::engine_api::QueueBinding {
            environment: "DLQ".into(),
            queue: "dead".into(),
            delivery_delay: 0,
        });
    let variant = |options| {
        native_services::queue_service(
            &AdmittedCellConfiguration::from_options(options)?,
            Arc::new(|_, _| Box::pin(async { Ok(crate::application::Output::Done) })),
        )
    };
    let consumer = variant(&consumer)?;
    let storage = variant(&storage)?;
    let jobs = queue_cell_scope("jobs");
    let dead = queue_cell_scope("dead");
    assert_eq!(storage.queue_ownership(&dead), Some(true));
    assert!(!storage.allows_cell_binding(&jobs));
    assert!(consumer.queue_redrives_from(&jobs, &dead));
    assert!(!consumer.queue_redrives_from(&queue_cell_scope("other-jobs"), &dead));
    assert!(!consumer.queue_redrives_from(&queue_cell_scope("irrelevant"), &dead));
    assert!(!consumer.queue_redrives_from(&jobs, &queue_cell_scope("other-dead")));
    assert!(!storage.queue_redrives_from(&jobs, &dead));
    Ok(())
}
