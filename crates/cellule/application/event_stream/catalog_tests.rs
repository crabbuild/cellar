// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use cellule_logic::work::Reason;
use rusqlite::{params, Connection};
use std::sync::atomic::Ordering;

#[test]
fn coalesced_catalog_work_keeps_monotonic_retry_and_operation_fences() -> Result<()> {
    let db = Connection::open_in_memory()?;
    db.execute_batch(include_str!("catalog.sql"))?;
    let id = "1".repeat(32);
    let first = "a".repeat(32);
    let second = "b".repeat(32);
    db.execute("INSERT INTO __sys_event_catalog(id,name,lifecycle,tenant,application,family,operation,digest,operation_authority,pending_definition,pending_authority,desired_revision,retry_at_ms) VALUES(?,'events','creating','team','app','events',?,'digest','authority','definition','authority',1,1000)", params![id, first])?;
    let retry = || {
        db.query_row(
            "SELECT retry_at_ms FROM __sys_event_catalog WHERE id=?",
            [&id],
            |row| row.get::<_, i64>(0),
        )
    };
    assert_eq!(
        db.execute(REARM_RECONCILIATION, params![500, id, first])?,
        1
    );
    assert_eq!(retry()?, 1000);
    assert_eq!(
        db.execute(REARM_RECONCILIATION, params![2500, id, first])?,
        1
    );
    assert_eq!(retry()?, 2500);
    db.execute(
        "UPDATE __sys_event_catalog SET operation=?,retry_at_ms=4000 WHERE id=?",
        params![second, id],
    )?;
    assert_eq!(
        db.execute(REARM_RECONCILIATION, params![9000, id, first])?,
        0
    );
    assert_eq!(retry()?, 4000);
    db.execute(
        "UPDATE __sys_event_catalog SET pending_definition=NULL,lifecycle='active' WHERE id=?",
        [&id],
    )?;
    assert_eq!(
        db.execute(REARM_RECONCILIATION, params![9000, id, second])?,
        0
    );
    assert_eq!(retry()?, 4000);
    db.execute("UPDATE __sys_event_catalog SET pending_retirement='request',lifecycle='retiring' WHERE id=?", [&id])?;
    assert_eq!(
        db.execute(REARM_RECONCILIATION, params![5500, id, second])?,
        1
    );
    assert_eq!(retry()?, 5500);
    Ok(())
}

#[test]
fn duplicate_and_stale_catalog_completions_preserve_accepted_metadata() -> Result<()> {
    let db = Connection::open_in_memory()?;
    db.execute_batch(include_str!("catalog.sql"))?;
    let id = "1".repeat(32);
    let first = "a".repeat(32);
    let second = "b".repeat(32);
    db.execute(
            "INSERT INTO __sys_event_catalog(id,name,lifecycle,tenant,application,family,operation,digest,operation_authority,pending_definition,pending_authority,desired_revision,retry_at_ms) VALUES(?,'events','creating','team','app','changed',?,'digest','authority','definition-v1','authority',1,0)",
            params![id, first],
        )?;
    assert_eq!(db.execute(ACCEPT_CONFIGURATION, params![id, first])?, 1);
    assert_eq!(db.execute(ACCEPT_CONFIGURATION, params![id, first])?, 0);
    assert_eq!(
        db.execute(RECORD_FAILURE, params!["late failure", id, first])?,
        0
    );
    let state = || {
        db.query_row(
                "SELECT definition,accepted_revision,pending_definition,desired_revision,last_error FROM __sys_event_catalog WHERE id=?",
                [&id],
                |row| {
                    Ok((
                        row.get::<_, Option<String>>(0)?,
                        row.get::<_, Option<i64>>(1)?,
                        row.get::<_, Option<String>>(2)?,
                        row.get::<_, Option<i64>>(3)?,
                        row.get::<_, Option<String>>(4)?,
                    ))
                },
            )
    };
    assert_eq!(
        state()?,
        (Some("definition-v1".into()), Some(1), None, None, None)
    );
    db.execute(
            "UPDATE __sys_event_catalog SET lifecycle='updating',operation=?,pending_definition='definition-v2',pending_authority='authority',desired_revision=2 WHERE id=?",
            params![second, id],
        )?;
    assert_eq!(db.execute(ACCEPT_CONFIGURATION, params![id, first])?, 0);
    assert_eq!(
        db.execute(RECORD_FAILURE, params!["old operation", id, first])?,
        0
    );
    assert_eq!(
        state()?,
        (
            Some("definition-v1".into()),
            Some(1),
            Some("definition-v2".into()),
            Some(2),
            None
        )
    );
    assert_eq!(
        db.execute(RECORD_FAILURE, params!["pending retry", id, second])?,
        1
    );
    assert_eq!(db.execute(ACCEPT_CONFIGURATION, params![id, second])?, 1);
    assert_eq!(db.execute(ACCEPT_CONFIGURATION, params![id, second])?, 0);
    assert_eq!(
        db.execute(RECORD_FAILURE, params!["late retry", id, second])?,
        0
    );
    assert_eq!(
        state()?,
        (Some("definition-v2".into()), Some(2), None, None, None)
    );
    Ok(())
}

#[tokio::test]
async fn recreated_name_preserves_terminal_catalog_identity() -> Result<()> {
    let domain = crate::asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(async {
            let first = Definition {
                resource: Resource {
                    tenant: "team".into(),
                    application: "app".into(),
                    id: "f".repeat(32),
                    name: "events".into(),
                    family: "changed".into(),
                },
                revision: 1,
                retention: super::super::Retention::Bounded,
                max_bytes: 4096,
                max_records: 10,
                max_age_ms: 1000,
                grants: vec![super::super::Grant {
                    id: "owner".into(),
                    principal: "app".into(),
                    publish: true,
                    read: true,
                    subscriptions: Vec::new(),
                    administer: true,
                }],
                subscriptions: Vec::new(),
            };
            let mut replacement = first.clone();
            replacement.resource.id = "1".repeat(32);
            let successor = Successor {
                predecessor: first.resource.clone(),
                definition: replacement.clone(),
            };
            let first_caller = Authority::deployment("app", &first)?;
            let caller = Authority::deployment("app", &replacement)?;
            let first_operation = super::super::raft::operation("app", &first)?;
            let create = super::super::raft::operation("app", &replacement)?;
            let retire = "a".repeat(32);
            let retirement_digest = "b".repeat(64);
            let directory = tempfile::tempdir()?;
            let path = directory.path().join("catalog.sqlite");
            let inputs = crate::storage::CommandInputs {
                now_unix_millis: 1234,
                random: [9; 32],
            };
            let catalog_storage = |tx: &crate::storage::CommandTransaction<'_>| -> Result<Storage> {
                let db = tx.storage()?;
                db.raft_command_authority()?
                    .resources
                    .durable_callbacks
                    .store(true, Ordering::Release);
                Ok(db)
            };
            let mut database = crate::storage::CommandDatabase::open(&path, None, 4 << 20)?;
            let (terminal, original_work) = database.transaction(inputs, |tx| {
                let db = catalog_storage(tx)?;
                open(&db)?;
                let refused = require_successor(&db, &caller, &replacement, &successor)
                    .expect_err("a successor must have a retained predecessor");
                assert_eq!(
                    refused.downcast_ref::<super::super::DeliveryError>().unwrap().code,
                    ErrorCode::NotInitialized
                );
                provision_storage(&db, &first_caller, &first, &first_operation, 1234)?;
                let original_work = db
                    .work_installation(Reason::ResourceReconciliation)?
                    .expect("first catalog intent installs reconciliation");
                assert_eq!(original_work.at_ms, 1234);
                db.system_sql(
                    ACCEPT_CONFIGURATION,
                    &[first.resource.id.clone().into(), first_operation.clone().into()],
                )?;
                finish_receipt(&db, &first.resource.id, &first_operation, None)?;
                db.system_sql(
                    "UPDATE __sys_event_catalog SET lifecycle='retiring',operation=?,digest=? WHERE id=?",
                    &[retire.clone().into(), retirement_digest.clone().into(), first.resource.id.clone().into()],
                )?;
                insert_receipt(&db, &first_caller, &retire, "retire", &retirement_digest)?;
                let refused = require_successor(&db, &caller, &replacement, &successor)
                    .expect_err("a retiring predecessor cannot authorize a successor");
                assert_eq!(
                    refused.downcast_ref::<super::super::DeliveryError>().unwrap().code,
                    ErrorCode::PendingDelivery
                );
                let before = db.system_sql_read("SELECT * FROM __sys_event_catalog_receipts", &[])?;
                let refused = provision_storage(&db, &caller, &replacement, &create, 1234)
                    .expect_err("retiring incarnation must hold its name");
                assert_eq!(
                    refused.downcast_ref::<super::super::DeliveryError>().unwrap().code,
                    ErrorCode::ConfigConflict
                );
                assert_eq!(
                    db.system_sql_read("SELECT * FROM __sys_event_catalog_receipts", &[])?,
                    before
                );
                db.system_sql(
                    "UPDATE __sys_event_catalog SET lifecycle='deleted' WHERE id=?",
                    &[first.resource.id.clone().into()],
                )?;
                let refused = provision_storage(&db, &caller, &replacement, &create, 1234)
                    .expect_err("a deleted marker without a terminal result cannot release its name");
                assert_eq!(
                    refused.downcast_ref::<super::super::DeliveryError>().unwrap().code,
                    ErrorCode::UnsupportedProtocol
                );
                finish_receipt(
                    &db,
                    &first.resource.id,
                    &retire,
                    Some(&json!({"operator":null,"affected":null,"records":"0","bytes":"0"})),
                )?;
                let terminal = operation_result(&db, &first.resource.id, &retire)?;
                db.system_sql(
                    "UPDATE __sys_event_catalog_receipts SET result=json_set(result,'$.resource',?) WHERE operation=?",
                    &["2".repeat(32).into(), retire.clone().into()],
                )?;
                let refused = provision_storage(&db, &caller, &replacement, &create, 1234)
                    .expect_err("another incarnation's terminal receipt cannot release its name");
                assert_eq!(
                    refused.downcast_ref::<super::super::DeliveryError>().unwrap().code,
                    ErrorCode::UnsupportedProtocol
                );
                db.system_sql(
                    "UPDATE __sys_event_catalog_receipts SET result=? WHERE operation=?",
                    &[serde_json::to_string(&terminal)?.into(), retire.clone().into()],
                )?;
                assert_eq!(
                    db.system_sql_read("SELECT count(*) AS n FROM __sys_event_catalog WHERE id=?", &[replacement.resource.id.clone().into()])?[0]["n"],
                    SqlValue::Integer(0)
                );
                schedule(&db)?;
                assert!(db.work_installation(Reason::ResourceReconciliation)?.is_none());
                Ok::<_, anyhow::Error>((terminal, original_work))
            })?;
            assert_eq!(terminal["state"], "deleted");
            drop(database);

            let mut database = crate::storage::CommandDatabase::open(&path, None, 4 << 20)?;
            database.transaction(inputs, |tx| {
                let db = catalog_storage(tx)?;
                assert!(db.work_installation(Reason::ResourceReconciliation)?.is_none());
                let mut modified = replacement.clone();
                modified.max_bytes += 1;
                let refused = require_successor(&db, &caller, &modified, &successor)
                    .expect_err("only the exact compiled successor can claim the name");
                assert_eq!(
                    refused.downcast_ref::<super::super::DeliveryError>().unwrap().code,
                    ErrorCode::ConfigConflict
                );
                require_successor(&db, &caller, &replacement, &successor)?;
                provision_storage(&db, &caller, &replacement, &create, 2345)?;
                let replacement_work = db
                    .work_installation(Reason::ResourceReconciliation)?
                    .expect("replacement intent installs reconciliation");
                assert_eq!(replacement_work.at_ms, 2345);
                assert!(replacement_work.generation > original_work.generation);
                assert!(!db.clear_work(original_work)?);
                let mut binding = super::super::BindingConfig::from(super::super::Binding {
                    environment: "EVENTS".into(),
                    resource: replacement.resource.clone(),
                    principal: "app".into(),
                    grant: "owner".into(),
                    publish: true,
                    read: true,
                    subscriptions: Vec::new(),
                    administer: true,
                });
                binding.resource.id = None;
                let name = super::super::name_resolution::NameAuthority::new(&binding)?;
                let scope = super::super::catalog_scope(&replacement.resource)?;
                let request = json!({
                    "declaration":base64::engine::general_purpose::STANDARD.encode(serde_json::to_vec(&binding)?)
                });
                let resolve = || {
                    super::super::name_resolution::resolve_read(&db, &scope, &name, &request)
                };
                let error = resolve().expect_err("pending replacement cannot resolve");
                assert_eq!(
                    error.downcast_ref::<super::super::DeliveryError>().unwrap().code,
                    ErrorCode::Unavailable
                );
                db.system_sql(
                    ACCEPT_CONFIGURATION,
                    &[replacement.resource.id.clone().into(), create.clone().into()],
                )?;
                finish_receipt(&db, &replacement.resource.id, &create, None)?;
                schedule(&db)?;
                assert!(db.work_installation(Reason::ResourceReconciliation)?.is_none());
                assert_eq!(resolve()?["resource"]["id"], replacement.resource.id);
                let retired = configuration_resource(&db, &first.resource)?
                    .expect("exact retired catalog row");
                assert_eq!(store::text(&retired, "lifecycle")?, "deleted");
                assert_eq!(store::text(&retired, "id")?, first.resource.id);
                provision_storage(&db, &first_caller, &first, &first_operation, 1234)?;
                assert_eq!(operation_result(&db, &first.resource.id, &retire)?, terminal);
                assert_eq!(resolve()?["resource"]["id"], replacement.resource.id);
                Ok::<_, anyhow::Error>(())
            })?;
            Ok::<_, anyhow::Error>(())
        })
        .await;
    domain.shutdown().await;
    result?
}
