// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

// The built app, its configuration and the console process are outside every cell.
#![allow(clippy::disallowed_methods)]

use axum::{
    body::Body,
    http::{Request, StatusCode},
    Router,
};
use cellule_admin::{AuditStore, Console, Fleet, FleetInfo, Permission, Principal};
use http_body_util::BodyExt;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use tower::ServiceExt;

const TOKEN: &str = "test-console-token-with-32-or-more-bytes";
const CONFIGURE_TOKEN: &str = "configure-test-token-with-32-or-more-bytes";
const KEEPER_TOKEN: &str = "keeper-test-token-with-32-or-more-bytes";

#[tokio::test]
async fn filesystem_metrics_require_data_read_and_preserve_unavailability() {
    let (_dir, app, domain) = fixture().await;
    let endpoint = "/api/v1/fleets/alpha/cells/Customer:one/filesystem";
    for (token, path, expected) in [
        (None, endpoint, StatusCode::UNAUTHORIZED),
        (Some(TOKEN), endpoint, StatusCode::FORBIDDEN),
        (Some(CONFIGURE_TOKEN), endpoint, StatusCode::FORBIDDEN),
        (
            Some("write-only-test-token-with-32-or-more-bytes"),
            endpoint,
            StatusCode::FORBIDDEN,
        ),
        (
            Some("editor-test-token-with-32-or-more-bytes"),
            "/api/v1/fleets/beta/cells/Customer:one/filesystem",
            StatusCode::FORBIDDEN,
        ),
        (
            Some("editor-test-token-with-32-or-more-bytes"),
            "/api/v1/fleets/alpha/cells/Customer/filesystem",
            StatusCode::BAD_REQUEST,
        ),
        (
            Some("editor-test-token-with-32-or-more-bytes"),
            endpoint,
            StatusCode::SERVICE_UNAVAILABLE,
        ),
    ] {
        let mut request = Request::builder().uri(path);
        if let Some(token) = token {
            request = request.header("authorization", format!("Bearer {token}"));
        }
        let reply = app
            .clone()
            .oneshot(request.body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(reply.status(), expected);
        if expected == StatusCode::SERVICE_UNAVAILABLE {
            let bytes = reply.into_body().collect().await.unwrap().to_bytes();
            let value: Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(value, json!({"error":"Filesystem observation unavailable"}));
        }
    }
    domain.shutdown().await;
}

async fn fixture() -> (
    tempfile::TempDir,
    Router,
    std::sync::Arc<cellule::sdk::ExecutionDomain>,
) {
    fixture_with_cells(5).await
}

async fn fixture_with_cells(
    cell_count: usize,
) -> (
    tempfile::TempDir,
    Router,
    std::sync::Arc<cellule::sdk::ExecutionDomain>,
) {
    let domain = std::sync::Arc::new(cellule::sdk::ExecutionDomain::new(
        tokio::runtime::Handle::current(),
    ));
    let (dir, router) = domain
        .run(async {
            let dir = tempfile::tempdir().unwrap();
            let mut fleets = BTreeMap::new();
            for id in ["alpha", "beta"] {
                let store =
                    cellule::dev::open_local_bucket(&dir.path().join(format!("{id}.sqlite")))
                        .unwrap();
                for index in 0..if id == "alpha" { cell_count } else { 5 } {
                    store
                        .put(
                            &format!("cells/Customer:{index}/own.json"),
                            serde_json::to_vec(&json!({"node":format!("{id}-node"),"epoch":2}))
                                .unwrap(),
                        )
                        .await
                        .unwrap();
                }
                fleets.insert(
                    id.into(),
                    Fleet {
                        info: FleetInfo {
                            id: id.into(),
                            name: id.into(),
                            environment: "test".into(),
                        },
                        client: cellule::fleet::management::FleetClient::new(store, false),
                    },
                );
            }
            let principal = Principal::new(
                "viewer".into(),
                TOKEN,
                BTreeMap::from([("alpha".into(), vec![Permission::MetadataRead])]),
            )
            .unwrap();
            let router = cellule_admin::router(Console {
                domain: domain.clone(),
                fleets,
                principals: vec![
                    principal,
                    Principal::new(
                        "operator".into(),
                        "operator-test-token-with-32-or-more-bytes",
                        BTreeMap::from([(
                            "alpha".into(),
                            vec![
                                Permission::MetadataRead,
                                Permission::DataRead,
                                Permission::Operate,
                            ],
                        )]),
                    )
                    .unwrap(),
                    Principal::new(
                        "editor".into(),
                        "editor-test-token-with-32-or-more-bytes",
                        BTreeMap::from([(
                            "alpha".into(),
                            vec![Permission::DataRead, Permission::DataWrite],
                        )]),
                    )
                    .unwrap(),
                    Principal::new(
                        "keeper".into(),
                        KEEPER_TOKEN,
                        BTreeMap::from([(
                            "alpha".into(),
                            vec![
                                Permission::DataRead,
                                Permission::DataWrite,
                                Permission::Operate,
                                Permission::FleetCancel,
                                Permission::FleetRetire,
                            ],
                        )]),
                    )
                    .unwrap(),
                    Principal::new(
                        "configurer".into(),
                        CONFIGURE_TOKEN,
                        BTreeMap::from([("alpha".into(), vec![Permission::Configure])]),
                    )
                    .unwrap(),
                    Principal::new(
                        "writer".into(),
                        "write-only-test-token-with-32-or-more-bytes",
                        BTreeMap::from([("alpha".into(), vec![Permission::DataWrite])]),
                    )
                    .unwrap(),
                ],
                audit: AuditStore::open(&dir.path().join("audit.sqlite")).unwrap(),
                assets: dir.path().join("assets"),
                origins: vec!["http://localhost:4174".into()],
            })
            .unwrap();
            (dir, router)
        })
        .await
        .unwrap();
    (dir, router, domain)
}

async fn get(app: &Router, path: &str) -> (StatusCode, Value) {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(path)
                .header("authorization", format!("Bearer {TOKEN}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let body = response.into_body().collect().await.unwrap().to_bytes();
    (status, serde_json::from_slice(&body).unwrap())
}

#[tokio::test]
async fn inventory_is_paged_and_fleet_permissions_apply_before_lookup() {
    let (_dir, app, domain) = fixture().await;
    let (status, reports) = get(&app, "/api/v1/fleets/alpha/services").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(reports["items"], serde_json::json!([]));
    assert_eq!(
        get(&app, "/api/v1/fleets/beta/services").await.0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        get(&app, "/api/v1/fleets/alpha/services?cursor=../")
            .await
            .0,
        StatusCode::BAD_REQUEST
    );
    let (status, page) = get(&app, "/api/v1/fleets/alpha/cells?limit=2").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(page["items"].as_array().unwrap().len(), 2);
    assert_eq!(page["items"][0]["owner"], "alpha-node");
    assert_eq!(page["coverage"], "partial");
    assert!(page["next_cursor"].is_string());
    let mut count = 2;
    let mut cursor = page["next_cursor"].as_str().map(str::to_string);
    while let Some(token) = cursor {
        // The local provider token is an integer offset, not a cell scope.
        let (_, page) = get(
            &app,
            &format!("/api/v1/fleets/alpha/cells?limit=2&cursor={token}"),
        )
        .await;
        count += page["items"].as_array().unwrap().len();
        cursor = page["next_cursor"].as_str().map(str::to_string);
    }
    assert_eq!(count, 5);
    assert_eq!(
        get(&app, "/api/v1/fleets/beta/cells").await.0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        get(&app, "/api/v1/fleets/unknown/cells").await.0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        get(&app, "/api/v1/fleets/alpha/cells?limit=100000").await.0,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        get(&app, "/api/v1/fleets/alpha/cells?prefix=../").await.0,
        StatusCode::BAD_REQUEST
    );
    domain.shutdown().await;
}

#[tokio::test]
async fn authentication_origin_and_data_permissions_are_independent() {
    let (_dir, app, domain) = fixture().await;
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/session")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/session")
                .header("authorization", format!("Bearer {TOKEN}"))
                .header("origin", "https://untrusted.example")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    let (_, session) = get(&app, "/api/v1/session").await;
    assert_eq!(session["fleets"].as_array().unwrap().len(), 1);
    assert!(!session.to_string().contains(TOKEN));
    let request = json!({"application":"app","binding":"DB","operation_id":"read-1","command":{"action":"sql","sql":"SELECT 1"}});
    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/v1/fleets/alpha/resources/action")
                .header("authorization", format!("Bearer {TOKEN}"))
                .header("content-type", "application/json")
                .body(Body::from(request.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    domain.shutdown().await;
}

#[test]
fn audit_intent_survives_restart_and_is_scoped_to_actor_and_fleet() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("audit.sqlite");
    {
        let store = AuditStore::open(&path).unwrap();
        store
            .begin("request-1", "alpha", "builder", "app/DB", "sql", "hash-a")
            .unwrap();
    }
    let store = AuditStore::open(&path).unwrap();
    assert_eq!(store.list("alpha").unwrap()[0].status, "outcome_unknown");
    store
        .begin("request-1", "alpha", "builder", "app/DB", "sql", "hash-a")
        .unwrap();
    assert_eq!(store.list("alpha").unwrap().len(), 1);
    assert!(store
        .begin(
            "request-1",
            "alpha",
            "builder",
            "app/OTHER",
            "sql",
            "hash-a"
        )
        .is_err());
    assert!(store
        .begin(
            "request-1",
            "alpha",
            "builder",
            "app/DB",
            "delete",
            "hash-a"
        )
        .is_err());
    assert!(store
        .begin("request-1", "alpha", "builder", "app/DB", "sql", "hash-b")
        .is_err());
    store
        .begin("request-1", "beta", "builder", "app/DB", "sql", "hash-b")
        .unwrap();
    assert_eq!(store.list("beta").unwrap().len(), 1);
}

#[tokio::test]
async fn cron_preview_uses_the_cellule_dialect_and_does_not_accept_invalid_weekdays() {
    let (_dir, app, domain) = fixture().await;
    for (expression, expected, satisfiable) in [
        ("*/5 * * * *", StatusCode::OK, Some(true)),
        ("0 0 30 2 *", StatusCode::OK, Some(false)),
        ("0 0 * * 0", StatusCode::BAD_REQUEST, None),
    ] {
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/fleets/alpha/cron/preview")
                    .header("authorization", format!("Bearer {TOKEN}"))
                    .header("content-type", "application/json")
                    .body(Body::from(json!({"expression":expression}).to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), expected);
        let value: Value =
            serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes())
                .unwrap();
        if let Some(satisfiable) = satisfiable {
            assert_eq!(value["satisfiable"], satisfiable);
            let occurrences = value["occurrences"].as_array().unwrap();
            assert_eq!(occurrences.len(), if satisfiable { 5 } else { 0 });
            if satisfiable {
                assert!(occurrences[0].as_u64().unwrap() > value["after"].as_u64().unwrap());
            }
        }
    }
    domain.shutdown().await;
    assert_eq!(
        get(&app, "/api/v1/session").await.0,
        StatusCode::SERVICE_UNAVAILABLE
    );
}

#[tokio::test]
async fn ten_thousand_cells_use_bounded_continuations() {
    let (_dir, app, domain) = fixture_with_cells(10_000).await;
    let started = domain
        .run(async { cellule::asyncrt::mono_ms() })
        .await
        .unwrap();
    let (status, first) = get(&app, "/api/v1/fleets/alpha/cells?limit=100").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(first["items"].as_array().unwrap().len(), 100);
    assert!(serde_json::to_vec(&first).unwrap().len() < 64 * 1024);
    eprintln!(
        "10,000-cell inventory: first page returned in {} ms",
        domain
            .run(async { cellule::asyncrt::mono_ms() })
            .await
            .unwrap()
            .saturating_sub(started)
    );
    let mut scopes = std::collections::BTreeSet::new();
    let mut page = first;
    let mut pages = 0;
    loop {
        pages += 1;
        assert!(pages <= 100, "continuation loop did not advance");
        let items = page["items"].as_array().unwrap();
        assert!(!items.is_empty() && items.len() <= 100);
        for item in items {
            assert!(
                scopes.insert(item["scope"].as_str().unwrap().to_string()),
                "duplicate cell across pages"
            );
        }
        let Some(cursor) = page["next_cursor"].as_str() else {
            break;
        };
        let (status, next) = get(
            &app,
            &format!("/api/v1/fleets/alpha/cells?limit=100&cursor={cursor}"),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        page = next;
    }
    assert_eq!(scopes.len(), 10_000);
    assert_eq!(pages, 100);
    domain.shutdown().await;
}

#[tokio::test]
async fn writable_sql_also_requires_data_read_permission() {
    let (_dir, app, domain) = fixture().await;
    let response=app.oneshot(Request::builder().method("POST").uri("/api/v1/fleets/alpha/resources/action").header("authorization","Bearer write-only-test-token-with-32-or-more-bytes").header("content-type","application/json").body(Body::from(json!({"application":"app","binding":"DB","operation_id":"write-only","command":{"action":"sql","sql":"SELECT * FROM private","readonly":false}}).to_string())).unwrap()).await.unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    domain.shutdown().await;
}

#[tokio::test]
async fn cron_writes_require_configuration_permission_before_application_lookup() {
    let (_dir, app, domain) = fixture().await;
    let response = app.oneshot(Request::builder().method("POST")
        .uri("/api/v1/fleets/alpha/applications/missing/cron")
        .header("authorization", format!("Bearer {TOKEN}"))
        .header("content-type", "application/json")
        .body(Body::from(json!({"operation_id":"cron-1","deployment_revision":"missing","expected_revision":null,"expressions":[]}).to_string())).unwrap()).await.unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    domain.shutdown().await;
}

#[tokio::test]
async fn cron_api_persists_acceptance_and_deduplicates_without_repeating_the_write() {
    let (dir, app, domain) = fixture().await;
    domain.run(publish_scheduler(&dir)).await.unwrap();
    let path = "/api/v1/fleets/alpha/applications/scheduler/cron";
    let (_, before) = get(&app, path).await;
    let mut body = json!({"operation_id":"save-cron","deployment_revision":before["deployment_revision"],"expected_revision":null,"expressions":[]});
    for replayed in [false, true] {
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(path)
                    .header("authorization", format!("Bearer {CONFIGURE_TOKEN}"))
                    .header("content-type", "application/json")
                    .body(Body::from(body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let result: Value =
            serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes())
                .unwrap();
        assert_eq!(result["operation"]["status"], "accepted");
        assert_eq!(result["replayed"] == true, replayed);
        if !replayed {
            assert_eq!(result["propagation"], "pending");
        }
    }
    let (_, after) = get(&app, path).await;
    assert_eq!(after["expressions"], json!([]));
    assert!(after["revision"].is_string());
    body["operation_id"] = json!("stale-cron");
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(path)
                .header("authorization", format!("Bearer {CONFIGURE_TOKEN}"))
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let rejected: Value =
        serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert!(rejected["error"]
        .as_str()
        .unwrap()
        .contains("configuration changed"));
    assert_eq!(rejected["operation"]["status"], "not_submitted");
    assert_eq!(get(&app, path).await.1["revision"], after["revision"]);
    let (_, operations) = get(&app, "/api/v1/fleets/alpha/operations").await;
    assert_eq!(operations["items"].as_array().unwrap().len(), 2);
    // An error of the bucket does not tell whether it made the write.
    rusqlite::Connection::open(dir.path().join("alpha.sqlite"))
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER fail_write BEFORE INSERT ON __sys_local_objects
             BEGIN SELECT RAISE(ABORT, 'injected'); END;",
        )
        .unwrap();
    body["operation_id"] = json!("failed-cron");
    body["expected_revision"] = after["revision"].clone();
    let (_, failed) = event_request(&app, path, CONFIGURE_TOKEN, body).await;
    assert_eq!(failed["operation"]["status"], "outcome_unknown", "{failed}");
    domain.shutdown().await;
}

#[tokio::test]
async fn a_change_whose_result_cannot_be_recorded_is_never_reported_as_refused() {
    let (dir, app, domain) = fixture().await;
    domain.run(publish_scheduler(&dir)).await.unwrap();
    let path = "/api/v1/fleets/alpha/applications/scheduler/cron";
    let (_, before) = get(&app, path).await;
    // The console can still record what it is about to do, but not what came of it.
    rusqlite::Connection::open(dir.path().join("audit.sqlite"))
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER full BEFORE UPDATE ON operations
            BEGIN SELECT RAISE(ABORT, 'the disk is full'); END",
        )
        .unwrap();
    let mut change = json!({"operation_id":"save-cron","deployment_revision":before["deployment_revision"],
        "expected_revision":null,"expressions":["30 * * * *"]});
    let (status, reply) = event_request(&app, path, CONFIGURE_TOKEN, change.clone()).await;
    assert_eq!(status, StatusCode::OK, "{reply}");
    let error = reply["error"].as_str().unwrap();
    assert!(error.contains("The change was sent"), "{error}");
    assert!(error.contains("the disk is full"), "{error}");
    assert_eq!(reply["operation"]["status"], "outcome_unknown");
    // It did happen, and the log leads the operator to it.
    assert_eq!(
        get(&app, path).await.1["expressions"],
        json!(["30 * * * *"])
    );
    let (_, log) = get(&app, "/api/v1/fleets/alpha/operations").await;
    assert_eq!(log["items"][0]["status"], "outcome_unknown");
    // A change that failed by itself, here on a stale revision, keeps its own reason.
    change["operation_id"] = json!("stale-cron");
    let (_, reply) = event_request(&app, path, CONFIGURE_TOKEN, change).await;
    let error = reply["error"].as_str().unwrap();
    assert!(error.contains("configuration changed"), "{error}");
    assert!(error.contains("the disk is full"), "{error}");
    domain.shutdown().await;
}

#[tokio::test]
async fn an_event_change_that_cannot_be_kept_leaves_no_record() {
    let (dir, app, domain) = fixture().await;
    rusqlite::Connection::open(dir.path().join("audit.sqlite"))
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER full BEFORE INSERT ON event_intents
            BEGIN SELECT RAISE(ABORT, 'the disk is full'); END",
        )
        .unwrap();
    let destroy = destruction(&"1".repeat(32), false);
    let (status, reply) = event_request(&app, OUTBOX, KEEPER_TOKEN, destroy).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(reply, json!({"error":"the disk is full"}));
    let (_, log) = get(&app, "/api/v1/fleets/alpha/operations").await;
    assert_eq!(log["items"], json!([]));
    domain.shutdown().await;
}

#[tokio::test]
async fn stop_receipt_reconciles_only_its_actor_target_and_joined_proof() {
    use cellule::fleet::management::{StopMode, StopProof, StopReceipt};
    use sha2::{Digest, Sha256};
    let (dir, app, domain) = fixture().await;
    let audit = AuditStore::open(&dir.path().join("audit.sqlite")).unwrap();
    audit
        .begin(
            "stop-1",
            "alpha",
            "viewer",
            "node/node-1@generation-1",
            "stop",
            "request",
        )
        .unwrap();
    let mut operation = audit.list("alpha").unwrap().remove(0);
    audit
        .begin(
            "stop-1",
            "alpha",
            "another-actor",
            "node/node-1@generation-1",
            "stop",
            "request",
        )
        .unwrap();
    audit
        .begin(
            "stop-2",
            "alpha",
            "viewer",
            "node/node-2@generation-1",
            "stop",
            "request",
        )
        .unwrap();
    let receipt_id = format!("{:x}", Sha256::digest(b"alpha\0viewer\0stop-1"));
    let key = format!("management/stops/node-1/generation-1/{receipt_id}.json");
    let mut receipt = StopReceipt {
        version: 1,
        node: "node-1".into(),
        generation: "generation-1".into(),
        operation_id: receipt_id,
        requested_mode: StopMode::Handoff,
        phase: "joining_domain".into(),
        sequence: 2,
        requested_at: 1,
        observed_at: 2,
        domain_joined: false,
        error: None,
        proof: Some(StopProof {
            raft: cellule::fleet::management::RaftStopProof::NotRegistered,
            mode: StopMode::Handoff,
            ingress_drained: true,
            application_work_drained: true,
            pending_application_events: 0,
            cells_drained: true,
            pending_dispatches: 0,
            log_quiesced: true,
            local_durability_closed: true,
            clean_reload_prepared: false,
            drain_timed_out: false,
            deadline_elapsed: false,
        }),
    };
    let bucket = domain
        .run(async { cellule::dev::open_local_bucket(&dir.path().join("alpha.sqlite")).unwrap() })
        .await
        .unwrap();
    domain
        .run(bucket.put(&key, serde_json::to_vec(&receipt).unwrap()))
        .await
        .unwrap()
        .unwrap();
    let path = "/api/v1/fleets/alpha/nodes/node-1/stops/generation-1/viewer/stop-1";
    assert_eq!(get(&app, path).await.0, StatusCode::OK);
    assert_eq!(
        audit
            .list("alpha")
            .unwrap()
            .iter()
            .find(|op| op.actor == "viewer" && op.id == "stop-1")
            .unwrap()
            .status,
        "outcome_unknown"
    );
    assert_eq!(
        get(
            &app,
            "/api/v1/fleets/alpha/nodes/node-1/stops/generation-1/another-actor/stop-1"
        )
        .await
        .1["receipt"],
        Value::Null
    );
    assert_eq!(
        get(
            &app,
            "/api/v1/fleets/beta/nodes/node-1/stops/generation-1/viewer/stop-1"
        )
        .await
        .0,
        StatusCode::FORBIDDEN
    );
    receipt.domain_joined = true;
    receipt.phase = "complete".into();
    receipt.sequence = u64::MAX;
    domain
        .run(bucket.put(&key, serde_json::to_vec(&receipt).unwrap()))
        .await
        .unwrap()
        .unwrap();
    let (status, result) = get(&app, path).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(result["receipt"]["domain_joined"], true);
    // Late HTTP acceptance cannot overwrite proof in the row or response.
    audit.finish(&mut operation, "accepted").unwrap();
    assert_eq!(operation.status, "succeeded");
    let entries = audit.list("alpha").unwrap();
    assert_eq!(
        entries.iter().filter(|op| op.status == "succeeded").count(),
        1
    );
    assert_eq!(
        entries
            .iter()
            .filter(|op| op.status == "outcome_unknown")
            .count(),
        2
    );
    // An inconsistent terminal document cannot be used to manufacture proof.
    receipt.proof.as_mut().unwrap().application_work_drained = false;
    domain
        .run(bucket.put(&key, serde_json::to_vec(&receipt).unwrap()))
        .await
        .unwrap()
        .unwrap();
    assert_ne!(get(&app, path).await.0, StatusCode::OK);
    domain.shutdown().await;
}

#[tokio::test]
async fn conditional_kv_edits_require_read_and_write_permissions_before_lookup() {
    let (_dir, app, domain) = fixture().await;
    for command in [
        json!({"action":"kv_edit","key":"key","edit":{"value_base64":"AA==","tag":"bytes","metadata":null,"expiration":{"mode":"preserve"},"condition":{"revision":"1"}}}),
        json!({"action":"kv_delete_if","key":"key","condition":{"revision":"1"}}),
    ] {
        for token in [TOKEN, "write-only-test-token-with-32-or-more-bytes"] {
            let response = app.clone().oneshot(Request::builder().method("POST")
                .uri("/api/v1/fleets/alpha/resources/action")
                .header("authorization", format!("Bearer {token}"))
                .header("content-type", "application/json")
                .body(Body::from(json!({"application":"missing","binding":"KV","operation_id":"conditional","command":command}).to_string())).unwrap()).await.unwrap();
            assert_eq!(response.status(), StatusCode::FORBIDDEN);
        }
    }
    domain.shutdown().await;
}

#[tokio::test]
async fn invalid_conditional_kv_inputs_are_rejected_before_dispatch_or_audit() {
    let (_dir, app, domain) = fixture().await;
    let edit = json!({"value_base64":"AA==","tag":"bytes","metadata":null,"expiration":{"mode":"preserve"},"condition":{"revision":"1"}});
    let mut invalid_metadata = edit.clone();
    invalid_metadata["metadata"] = json!("not JSON");
    let mut invalid_bytes = edit.clone();
    invalid_bytes["value_base64"] = json!("!invalid!");
    for command in [
        json!({"action":"kv_edit","key":"","edit":edit}),
        json!({"action":"kv_edit","key":"key","edit":invalid_metadata}),
        json!({"action":"kv_edit","key":"key","edit":invalid_bytes}),
        json!({"action":"kv_delete_if","key":"key","condition":{"revision":"01"}}),
        json!({"action":"kv_delete_if","key":"","condition":{"revision":"1"}}),
    ] {
        let response=app.clone().oneshot(Request::builder().method("POST").uri("/api/v1/fleets/alpha/resources/action")
            .header("authorization","Bearer editor-test-token-with-32-or-more-bytes")
            .header("content-type","application/json")
            .body(Body::from(json!({"application":"missing","binding":"KV","operation_id":"invalid-edit","expected_identity":"namespace-a","command":command}).to_string())).unwrap()).await.unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }
    let (_, operations) = get(&app, "/api/v1/fleets/alpha/operations").await;
    assert_eq!(operations["items"], json!([]));
    domain.shutdown().await;
}

/// Publishes `scheduler`, which runs hourly, as the primary application of `alpha`.
async fn publish_scheduler(dir: &tempfile::TempDir) {
    let store = cellule::dev::open_local_bucket(&dir.path().join("alpha.sqlite")).unwrap();
    let config: cellule::native_deploy::ApplicationConfig = serde_json::from_value(
        json!({"script_name":"scheduler","application_version":"v1","crons":["0 * * * *"]}),
    )
    .unwrap();
    let artifact = cellule::protocol::NativeArtifact {
        target: cellule::native_deploy::current_target().into(),
        sha256: "a".repeat(64),
        bytes: 1,
    };
    let manifest = config.manifest(vec![artifact]).unwrap();
    let prefix = format!("deploy/scheduler/{}", manifest.version);
    let pointer = json!({"script_name":"scheduler","version":manifest.version,"prefix":prefix,"rollout":{"percent":100}});
    let manifest = serde_json::to_vec(&manifest).unwrap();
    store
        .put(&format!("{prefix}/manifest.json"), manifest)
        .await
        .unwrap();
    for key in ["deploy/scheduler/current.json", "deploy/current.json"] {
        store
            .put(key, serde_json::to_vec(&pointer).unwrap())
            .await
            .unwrap();
    }
}

/// Publishes the application `app` to the fleet `alpha`. No node runs it, so a change
/// is recorded and then finds nobody to make it.
async fn publish(dir: &tempfile::TempDir, bindings: Value) {
    let store = cellule::dev::open_local_bucket(&dir.path().join("alpha.sqlite")).unwrap();
    let config: cellule::native_deploy::ApplicationConfig = serde_json::from_value(
        json!({"script_name":"app", "application_version":"v1", "bindings":bindings}),
    )
    .unwrap();
    let artifact = cellule::protocol::NativeArtifact {
        target: cellule::native_deploy::current_target().into(),
        sha256: "a".repeat(64),
        bytes: 1,
    };
    let manifest = config.manifest(vec![artifact]).unwrap();
    let prefix = format!("deploy/app/{}", manifest.version);
    let current = json!({"script_name":"app","version":manifest.version,"prefix":prefix,"rollout":{"percent":100}});
    for (path, body) in [
        (
            format!("{prefix}/manifest.json"),
            serde_json::to_vec(&manifest),
        ),
        (
            "deploy/app/current.json".into(),
            serde_json::to_vec(&current),
        ),
    ] {
        store.put(&path, body.unwrap()).await.unwrap();
    }
}

#[tokio::test]
async fn conditional_kv_drafts_cannot_cross_a_rebound_namespace() {
    let (dir, app, domain) = fixture().await;
    let bindings = json!([{"type":"kv","name":"KV","id":"namespace-b"}]);
    domain.run(publish(&dir, bindings)).await.unwrap();
    for command in [
        json!({"action":"kv_get","key":"key"}),
        json!({"action":"kv_edit","key":"key","edit":{"value_base64":"AA==","tag":"bytes","metadata":null,"expiration":{"mode":"never"},"condition":{"revision":"1"}}}),
        json!({"action":"kv_delete_if","key":"key","condition":{"revision":"1"}}),
    ] {
        let response=app.clone().oneshot(Request::builder().method("POST").uri("/api/v1/fleets/alpha/resources/action")
            .header("authorization","Bearer editor-test-token-with-32-or-more-bytes")
            .header("content-type","application/json")
            .body(Body::from(json!({"application":"app","binding":"KV","operation_id":"rebound","expected_identity":"namespace-a","command":command}).to_string())).unwrap()).await.unwrap();
        assert_eq!(response.status(), StatusCode::CONFLICT);
        let body = response.into_body().collect().await.unwrap().to_bytes();
        assert!(serde_json::from_slice::<Value>(&body).unwrap()["error"]
            .as_str()
            .unwrap()
            .contains("another resource"));
    }
    let (_, operations) = get(&app, "/api/v1/fleets/alpha/operations").await;
    assert_eq!(operations["items"], json!([]));
    domain.shutdown().await;
}

#[tokio::test]
async fn execution_inspection_requires_data_read_before_lookup() {
    let (_dir, app, domain) = fixture().await;
    for fleet in ["alpha", "beta", "missing"] {
        let (status, _) = get(
            &app,
            &format!("/api/v1/fleets/{fleet}/applications/missing/cron/executions"),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);
    }
    let body = json!({"application":"missing","binding":"WF","operation_id":"search","command":{"action":"workflow","instance":"run","command":{"operation":"history_search","query":"step","cursor":0}}});
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/v1/fleets/alpha/resources/action")
                .header("authorization", format!("Bearer {TOKEN}"))
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    // Write-only operators cannot use history search to read step inputs.
    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/v1/fleets/alpha/resources/action")
                .header(
                    "authorization",
                    "Bearer write-only-test-token-with-32-or-more-bytes",
                )
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    domain.shutdown().await;
}

async fn event_request(app: &Router, path: &str, token: &str, body: Value) -> (StatusCode, Value) {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(path)
                .header("authorization", format!("Bearer {token}"))
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    // Axum's extractor rejections are plain text; handler responses are JSON.
    let body = serde_json::from_slice(&bytes)
        .unwrap_or_else(|_| json!({"error": String::from_utf8_lossy(&bytes)}));
    (status, body)
}

#[tokio::test]
async fn event_permissions_and_bounds_apply_before_dispatch() {
    let (_dir, app, domain) = fixture().await;
    let operation = "a".repeat(32);
    let outbox = "/api/v1/fleets/alpha/cells/Customer:one/outbox";
    let stream = "/api/v1/fleets/alpha/streams/missing/EVENTS/action";
    let inspect =
        json!({"operation_id":operation,"action":{"kind":"inspect","limit":25,"cursor":null}});
    assert_eq!(
        event_request(&app, outbox, TOKEN, inspect.clone()).await.0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        event_request(
            &app,
            outbox,
            "editor-test-token-with-32-or-more-bytes",
            json!({"operation_id":operation,"action":{"kind":"inspect","limit":101,"cursor":null}})
        )
        .await
        .0,
        StatusCode::BAD_REQUEST
    );
    let expected = json!({"resource":"b".repeat(32),"name":"projection","id":"c".repeat(32),"generation":"d".repeat(32)});
    let change = json!({"operation_id":operation,"resource_id":"b".repeat(32),"action":{"kind":"change","expected":expected,"action":{"kind":"pause"},"reason":"pause for maintenance"}});
    assert_eq!(
        event_request(
            &app,
            stream,
            "editor-test-token-with-32-or-more-bytes",
            change.clone()
        )
        .await
        .0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        event_request(
            &app,
            "/api/v1/fleets/beta/streams/missing/EVENTS/action",
            "operator-test-token-with-32-or-more-bytes",
            change.clone()
        )
        .await
        .0,
        StatusCode::FORBIDDEN
    );
    // A browser may never submit a delegated grant or choose its signed operator.
    let mut forged = change.clone();
    forged["operator"] = json!("administrator");
    assert_eq!(
        event_request(
            &app,
            stream,
            "operator-test-token-with-32-or-more-bytes",
            forged
        )
        .await
        .0,
        StatusCode::UNPROCESSABLE_ENTITY
    );
    let mut reset = change.clone();
    reset["action"]["action"] =
        json!({"kind":"reset","cursor":{"resource":"b".repeat(32),"partition":0,"next":"1"}});
    assert_eq!(
        event_request(
            &app,
            stream,
            "operator-test-token-with-32-or-more-bytes",
            reset
        )
        .await
        .0,
        StatusCode::FORBIDDEN
    );
    // Valid pause intent is persisted before a missing deployment is looked up.
    let (status, first) = event_request(
        &app,
        stream,
        "operator-test-token-with-32-or-more-bytes",
        change.clone(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(first["operation"]["status"], "not_submitted");
    assert!(first["failure"]
        .as_str()
        .unwrap()
        .contains("application not found"));
    let (_, repeated) = event_request(
        &app,
        stream,
        "operator-test-token-with-32-or-more-bytes",
        change.clone(),
    )
    .await;
    assert_eq!(repeated["replayed"], true);
    assert!(repeated.get("failure").is_none());
    let mut changed = change;
    changed["action"]["reason"] = json!("different request");
    assert_eq!(
        event_request(
            &app,
            stream,
            "operator-test-token-with-32-or-more-bytes",
            changed
        )
        .await
        .0,
        StatusCode::BAD_REQUEST
    );
    domain.shutdown().await;
}

#[tokio::test]
async fn event_state_and_host_metrics_require_data_read_before_lookup() {
    let (_dir, app, domain) = fixture().await;
    for path in [
        "/api/v1/fleets/alpha/cells/missing:one/event-state",
        "/api/v1/fleets/alpha/nodes/missing/event-metrics?generation=old",
        "/api/v1/fleets/alpha/streams/missing/EVENTS/resources?limit=50",
    ] {
        assert_eq!(get(&app, path).await.0, StatusCode::FORBIDDEN);
    }
    domain.shutdown().await;
}

#[tokio::test]
async fn event_lifecycle_requires_both_operate_and_data_write() {
    let (_dir, app, domain) = fixture().await;
    let id = "a".repeat(32);
    let actions = [
        (
            "/api/v1/fleets/alpha/cells/Customer:one/outbox",
            json!({"operation_id":id,"action":{"kind":"destroy","incarnation":"b".repeat(32),"reason":"remove test source","data_loss_acknowledgment":"discard test data"}}),
        ),
        (
            "/api/v1/fleets/alpha/cells/Customer:one/outbox",
            json!({"operation_id":id,"action":{"kind":"recreate","incarnation":"b".repeat(32),"reason":"start empty"}}),
        ),
        (
            "/api/v1/fleets/alpha/streams/missing/EVENTS/action",
            json!({"operation_id":id,"resource_id":"b".repeat(32),"action":{"kind":"retire","revision":"1","reason":"retire test stream","mode":{"mode":"coordinated","procedure":"producers stopped"}}}),
        ),
    ];
    for (path, body) in actions {
        for token in [
            "operator-test-token-with-32-or-more-bytes",
            "editor-test-token-with-32-or-more-bytes",
        ] {
            assert_eq!(
                event_request(&app, path, token, body.clone()).await.0,
                StatusCode::FORBIDDEN
            );
        }
    }
    assert_eq!(
        get(&app, "/api/v1/fleets/alpha/events/inventory?limit=25")
            .await
            .0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        event_request(
            &app,
            "/api/v1/fleets/alpha/cells/Customer:one/event-inventory",
            TOKEN,
            json!({"op":"history","limit":25,"cursor":null})
        )
        .await
        .0,
        StatusCode::FORBIDDEN
    );
    domain.shutdown().await;
}

#[test]
fn a_recorded_raft_change_cannot_be_downgraded_by_a_late_failure() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("audit.sqlite");
    // Every action that a Raft route records, with what a success writes.
    for (index, (action, success)) in [
        ("raft_topology", "accepted"),
        ("raft_topology_cancel", "accepted"),
        ("raft_node_register", "accepted"),
        ("raft_node_qualify", "accepted"),
        ("raft_node_activate", "accepted"),
        ("raft_node_evacuate", "verifying"),
        ("raft_node_prepare_removal", "accepted"),
        ("raft_node_stop", "accepted"),
        ("raft_node_remove", "accepted"),
        ("raft_node_cancel", "accepted"),
        ("raft_maintenance_prepare", "accepted"),
        ("raft_maintenance_stop", "accepted"),
        ("raft_maintenance_return", "accepted"),
        ("raft_maintenance_resume", "accepted"),
        ("raft_maintenance_cancel", "accepted"),
        ("raft_first_group_reserve", "accepted"),
        ("raft_first_group_publish", "accepted"),
        ("raft_first_group_archive", "accepted"),
        ("raft_group_park", "accepted"),
        ("raft_group_park", "superseded"),
        ("raft_group_wake", "accepted"),
        ("raft_transition_admit", "admitted"),
        ("raft_transition_prepare", "prepared"),
        ("raft_transition_authorize_seal", "seal_authorized"),
        ("raft_transition_seal_source", "accepted"),
        ("raft_transition_retire_source", "accepted"),
        ("raft_transition_capture_source", "source_captured"),
        ("raft_transition_setup_child", "accepted"),
        ("raft_transition_verify_archive", "archive_verified"),
        ("raft_transition_verify_child_archives", "archive_verified"),
        ("raft_transition_publish", "published"),
        ("raft_transition_activate", "applied"),
        ("raft_transition_resume", "completed"),
        ("raft_transition_cancel", "accepted"),
    ]
    .into_iter()
    .enumerate()
    {
        let store = AuditStore::open(&path).unwrap();
        let id = format!("raft-{index}");
        store
            .begin(&id, "alpha", "deployer", "raft/test", action, "fingerprint")
            .unwrap();
        let mut operation = store
            .list("alpha")
            .unwrap()
            .into_iter()
            .find(|op| op.id == id)
            .unwrap();
        store.finish(&mut operation, success).unwrap();
        // A retry of the same request can fail: the reply of the first try was lost.
        store.finish(&mut operation, "outcome_unknown").unwrap();
        assert_eq!(operation.status, success, "{action}");
        store.finish(&mut operation, "not_submitted").unwrap();
        assert_eq!(operation.status, success, "{action}");
        drop(store);
        let reopened = AuditStore::open(&path).unwrap();
        let kept = reopened.list("alpha").unwrap();
        let kept = kept.iter().find(|op| op.id == id).unwrap();
        assert_eq!(kept.status, success, "{action}");
    }
}

#[tokio::test]
async fn protected_fleet_retirement_needs_a_separate_grant() {
    let (_dir, app, domain) = fixture().await;
    let endpoint = "/api/v1/fleets/alpha/nodes/alpha-node/retirement";
    for action in ["begin", "resume"] {
        let body = json!({
            "action":action, "operation_id":"retire", "disk":"a".repeat(32),
            "generation":"old", "expected_revision":1
        });
        let (status, _) = event_request(&app, endpoint, TOKEN, body).await;
        assert_eq!(status, StatusCode::FORBIDDEN);
    }
    let (status, _) =
        event_request(&app, endpoint, CONFIGURE_TOKEN, json!({"action":"status"})).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    // A retirement that failed can have taken its first steps.
    let begin = json!({
        "action":"begin", "operation_id":"retire", "disk":"a".repeat(32),
        "generation":"old", "expected_revision":1
    });
    let (status, reply) = event_request(&app, endpoint, KEEPER_TOKEN, begin).await;
    assert_eq!(status, StatusCode::OK, "{reply}");
    assert!(reply["error"].is_string(), "{reply}");
    assert_eq!(reply["operation"]["action"], "fleet_retire");
    assert_eq!(reply["operation"]["status"], "outcome_unknown");
    domain.shutdown().await;
}

#[tokio::test]
async fn the_log_names_the_exact_queue_and_workflow_change() {
    let (dir, app, domain) = fixture().await;
    let bindings = json!([
        {"type":"queue","name":"JOBS","queue":"jobs"},
        {"type":"workflow","name":"REPORTS","workflow_name":"reports","class_name":"Report"}
    ]);
    domain.run(publish(&dir, bindings)).await.unwrap();
    let act = async |id: &str, binding: &str, command: Value| {
        event_request(
            &app,
            "/api/v1/fleets/alpha/resources/action",
            "editor-test-token-with-32-or-more-bytes",
            json!({"application":"app","binding":binding,"operation_id":id,"command":command}),
        )
        .await
    };
    let workflow = |instance: &str| {
        json!({"action":"workflow","instance":instance,"expected_generation":"run-1",
            "command":{"operation":"terminate","rollback":true}})
    };
    let purge = json!({"action":"queue","operation":"purge","limit":100});
    for (id, binding, command, action, target) in [
        ("purge-1", "JOBS", purge, "queue_purge", "app/JOBS"),
        (
            "end-1",
            "REPORTS",
            workflow("order-42"),
            "workflow_terminate",
            "app/REPORTS/order-42",
        ),
    ] {
        let (status, reply) = act(id, binding, command).await;
        assert_eq!(status, StatusCode::OK, "{reply}");
        assert!(reply["error"].is_string());
        assert_eq!(reply["operation"]["action"], action);
        assert_eq!(reply["operation"]["target"], target);
        assert_eq!(reply["operation"]["status"], "not_submitted");
    }
    // A read leaves no record, and neither does an ID that no instance can have.
    let read = json!({"action":"queue","operation":"info","limit":100});
    assert_eq!(
        act("read-1", "JOBS", read).await.1["operation"],
        json!(null)
    );
    for instance in ["", "a/b", "two words", &"a".repeat(257)] {
        let (status, _) = act("end-2", "REPORTS", workflow(instance)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }
    let (_, log) = get(&app, "/api/v1/fleets/alpha/operations").await;
    assert_eq!(log["items"].as_array().unwrap().len(), 2);
    domain.shutdown().await;
}

/// What the only node of a fleet does with the changes that reach it, in this order.
type Replies = Vec<Option<(u16, Value)>>;

/// Lets a node join the fleet `alpha`. It hangs up on a change that has no reply here.
async fn join(dir: &tempfile::TempDir, replies: Replies) {
    let listener = lease(dir).await;
    tokio::spawn(async move {
        for reply in replies {
            let stream = receive(&listener).await;
            if let Some((status, body)) = reply {
                answer(stream, status, body).await;
            }
        }
    });
}

/// Gives the fleet `alpha` a node, and returns where that node listens.
async fn lease(dir: &tempfile::TempDir) -> tokio::net::TcpListener {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let lease = json!({
        "node":"node-1","generation":"generation-1","lineage":"0".repeat(31) + "1",
        "addr":listener.local_addr().unwrap().to_string(),"probe_public_key":"",
        "peer_protocol":cellule::peer_auth::PROTOCOL_VERSION,"paced_handoff":true,
        "expires_ms":u64::MAX,
    });
    let store = cellule::dev::open_local_bucket(&dir.path().join("alpha.sqlite")).unwrap();
    for (key, body) in [
        (
            "fleet/peer-auth.json",
            json!({"version":1,"key":"0b".repeat(32)}),
        ),
        ("nodes/node-1.json", lease),
    ] {
        store
            .put(key, serde_json::to_vec(&body).unwrap())
            .await
            .unwrap();
    }
    listener
}

/// Takes the next change, whose caller now waits for an answer.
async fn receive(listener: &tokio::net::TcpListener) -> tokio::net::TcpStream {
    use tokio::io::AsyncReadExt;
    let (mut stream, _) = listener.accept().await.unwrap();
    let mut request = Vec::new();
    while !arrived(&request) {
        assert_ne!(stream.read_buf(&mut request).await.unwrap(), 0);
    }
    stream
}

async fn answer(mut stream: tokio::net::TcpStream, status: u16, body: Value) {
    use tokio::io::AsyncWriteExt;
    let body = body.to_string();
    let length = body.len();
    let reply = format!(
        "HTTP/1.1 {status} Test\r\nconnection: close\r\ncontent-length: {length}\r\n\r\n{body}"
    );
    stream.write_all(reply.as_bytes()).await.unwrap();
}

/// Whether a request is here with its whole JSON body.
fn arrived(request: &[u8]) -> bool {
    let head = request.windows(4).position(|end| end == b"\r\n\r\n");
    head.is_some_and(|end| serde_json::from_slice::<Value>(&request[end + 4..]).is_ok())
}

#[tokio::test]
async fn only_a_refusal_with_proof_is_recorded_as_rejected() {
    let (dir, app, domain) = fixture().await;
    let bindings = json!([
        {"type":"queue","name":"JOBS","queue":"jobs"},
        {"type":"kv","name":"KV","id":"namespace"}
    ]);
    domain.run(publish(&dir, bindings)).await.unwrap();
    let full = json!({"error":"the queue is full"});
    let mut refused = full.clone();
    refused["outcome"] = json!("not_committed");
    let replies = vec![
        Some((400, refused)),
        Some((400, full)),
        None,
        Some((200, json!({"result":{"deleted":3}}))),
    ];
    domain.run(join(&dir, replies)).await.unwrap();
    let purge = json!({"action":"queue","operation":"purge","limit":100});
    let garbled = json!({"action":"kv_put","key":"key","value_base64":"!"});
    for (id, binding, command, status, reason) in [
        // The console never sends this one, so the node still has all its replies.
        ("garbled", "KV", &garbled, "not_submitted", "valid base64"),
        ("refused", "JOBS", &purge, "rejected", "the queue is full"),
        // A commit that failed, or a node from before the proof.
        (
            "open",
            "JOBS",
            &purge,
            "outcome_unknown",
            "the queue is full",
        ),
        (
            "lost",
            "JOBS",
            &purge,
            "outcome_unknown",
            "the connection broke",
        ),
        ("done", "JOBS", &purge, "succeeded", ""),
    ] {
        let change =
            json!({"application":"app","binding":binding,"operation_id":id,"command":command});
        let path = "/api/v1/fleets/alpha/resources/action";
        let editor = "editor-test-token-with-32-or-more-bytes";
        let (_, reply) = event_request(&app, path, editor, change).await;
        assert_eq!(reply["operation"]["status"], status, "{reply}");
        let error = reply["error"].as_str().unwrap_or_default();
        assert!(error.contains(reason), "{error}");
        // A cause can name more than the operator should see.
        assert!(!error.contains("error sending request"), "{error}");
    }
    let (_, log) = get(&app, "/api/v1/fleets/alpha/operations").await;
    assert_eq!(
        log["counts"],
        json!({"not_submitted":1,"rejected":1,"outcome_unknown":2,"succeeded":1})
    );
    domain.shutdown().await;
}

const OUTBOX: &str = "/api/v1/fleets/alpha/cells/Customer:one/outbox";

/// Destroys the outbox. `resume` continues what an earlier attempt began.
fn destruction(id: &str, resume: bool) -> Value {
    json!({"operation_id":id,"resume":resume,"action":{
        "kind":"destroy","incarnation":"b".repeat(32),"reason":"remove test source",
        "data_loss_acknowledgment":"discard test data",
    }})
}

/// The refusal of a cell that can prove it.
fn proven_refusal() -> Value {
    json!({
        "error":{"code":"ConfigConflict","message":"the source is closing"},
        "outcome":"not_committed",
    })
}

#[tokio::test]
async fn a_continued_destruction_is_never_recorded_as_refused() {
    let (dir, app, domain) = fixture().await;
    let refused = Some((409, proven_refusal()));
    let replies = vec![None, refused.clone(), refused];
    domain.run(join(&dir, replies)).await.unwrap();
    let (first, second) = ("1".repeat(32), "2".repeat(32));
    for (id, resume, status) in [
        // The answer is lost, so the destruction may go on.
        (&first, false, "outcome_unknown"),
        // This refusal speaks for the second request, not for the first one.
        (&first, true, "outcome_unknown"),
        (&second, false, "rejected"),
    ] {
        let change = destruction(id, resume);
        let (_, reply) = event_request(&app, OUTBOX, KEEPER_TOKEN, change).await;
        assert_eq!(reply["operation"]["status"], status, "{reply}");
        assert!(reply["failure"].is_string(), "{reply}");
    }
    domain.shutdown().await;
}

/// The receipt of a destruction that goes on.
fn accepted_destruction(id: &str) -> Value {
    use sha2::{Digest, Sha256};
    json!({"result":{
        "operation":id,"operator":format!("dashboard-{:x}", Sha256::digest(b"alpha:keeper")),
        "source":"Customer:one","incarnation":"b".repeat(32),"generation":"1",
        "reason":"remove test source","data_loss_acknowledgment":"discard test data",
        "state":"checking","captured_rows":"0","captured_bytes":"0",
        "discarded_rows":"0","discarded_bytes":"0",
    }})
}

#[tokio::test]
async fn a_refusal_does_not_settle_a_destruction_that_two_requests_ask_for() {
    use tokio::sync::oneshot;
    let (dir, app, domain) = fixture().await;
    let listener = domain.run(lease(&dir)).await.unwrap();
    // The second request gets its answer while the first one still waits. One of
    // them is refused, and the other one makes the change.
    for (id, first_refused, after_second) in [
        ("1".repeat(32), true, "accepted"),
        ("2".repeat(32), false, "outcome_unknown"),
    ] {
        let reply_to = async |stream, refused| {
            if refused {
                answer(stream, 409, proven_refusal()).await;
            } else {
                answer(stream, 200, accepted_destruction(&id)).await;
            }
        };
        let (begun, first_begun) = oneshot::channel();
        let (recorded, second_recorded) = oneshot::channel();
        let node = async {
            let first = receive(&listener).await;
            begun.send(()).unwrap();
            reply_to(receive(&listener).await, !first_refused).await;
            second_recorded.await.unwrap();
            reply_to(first, first_refused).await;
        };
        let second = async {
            first_begun.await.unwrap();
            let change = destruction(&id, true);
            let (_, reply) = event_request(&app, OUTBOX, KEEPER_TOKEN, change).await;
            assert_eq!(reply["operation"]["status"], after_second, "{reply}");
            recorded.send(()).unwrap();
        };
        let first = event_request(&app, OUTBOX, KEEPER_TOKEN, destruction(&id, false));
        let ((_, reply), (), ()) = tokio::join!(first, second, node);
        assert_eq!(reply["failure"].is_string(), first_refused, "{reply}");
        assert_eq!(reply["operation"]["status"], "accepted", "{reply}");
    }
    domain.shutdown().await;
}

#[tokio::test]
async fn a_refused_raft_body_says_what_the_parser_could_not_read() {
    let (_dir, app, domain) = fixture().await;
    let path = format!(
        "/api/v1/fleets/alpha/raft/operations/{}/cancel",
        "1".repeat(32)
    );
    // The revision under the name that another request gives it.
    let body = json!({"catalog_id":"a".repeat(64),"request_id":"2".repeat(32),
        "expected_fleet_revision":1});
    let (status, reply) = event_request(&app, &path, KEEPER_TOKEN, body).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let message = reply["error"]["message"].as_str().unwrap();
    assert!(
        message.starts_with("invalid cancellation request: ")
            && message.contains("unknown field `expected_fleet_revision`"),
        "{message}"
    );
    domain.shutdown().await;
}

#[tokio::test]
async fn cancelling_a_split_needs_the_cancel_grant() {
    let (_dir, app, domain) = fixture().await;
    let id = "1".repeat(32);
    let path = format!("/api/v1/fleets/alpha/raft/namespaces/{id}/transitions/{id}/cancel");
    let body = json!({"catalog_id":"a".repeat(64),"namespace_id":id,"operation_id":id,
        "request_id":"2".repeat(32),"expected_revision":1,"plan_digest":"b".repeat(64)});
    let operator = "operator-test-token-with-32-or-more-bytes";
    let (status, _) = event_request(&app, &path, operator, body.clone()).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    // This console has no Raft connection, so the request goes no further.
    let (_, reply) = event_request(&app, &path, KEEPER_TOKEN, body).await;
    assert_eq!(reply["error"]["outcome"], "not_submitted", "{reply}");
    domain.shutdown().await;
}

#[tokio::test]
async fn a_refused_repeat_does_not_settle_a_raft_request() {
    let (dir, app, domain) = fixture().await;
    let path = format!(
        "/api/v1/fleets/alpha/raft/operations/{}/cancel",
        "1".repeat(32)
    );
    let cancel =
        json!({"catalog_id":"a".repeat(64),"request_id":"2".repeat(32),"expected_revision":1});
    // This console has no Raft connection, so it never sends the request.
    let refuse = async || {
        let (_, reply) = event_request(&app, &path, KEEPER_TOKEN, cancel.clone()).await;
        assert_eq!(reply["error"]["outcome"], "not_submitted", "{reply}");
        let store = AuditStore::open(&dir.path().join("audit.sqlite")).unwrap();
        (store.list("alpha").unwrap().remove(0), store)
    };
    let first = refuse().await.0;
    assert_eq!(first.status, "not_submitted");
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    let (mut operation, store) = refuse().await;
    assert_eq!(operation.status, "not_submitted");
    assert!(
        operation.finished_at > first.finished_at,
        "the record speaks for the last attempt"
    );
    // Suppose that it did send one of them, and that the answer got lost.
    store.finish(&mut operation, "outcome_unknown").unwrap();
    assert_eq!(refuse().await.0.status, "outcome_unknown");
    domain.shutdown().await;
}

#[tokio::test]
async fn the_operation_log_is_paged_filtered_and_kept_inside_the_fleet() {
    let (dir, app, domain) = fixture().await;
    let audit = AuditStore::open(&dir.path().join("audit.sqlite")).unwrap();
    for index in 0..120 {
        let id = format!("change-{index:03}");
        let target = format!("app/JOBS/{index:03}");
        audit
            .begin(&id, "alpha", "editor", &target, "queue_purge", "hash")
            .unwrap();
    }
    audit
        .begin("hidden", "beta", "editor", "app/DB", "sql", "hash")
        .unwrap();
    let log = "/api/v1/fleets/alpha/operations";
    let (status, first) = get(&app, log).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(first["items"].as_array().unwrap().len(), 100);
    assert_eq!(first["coverage"], "partial");
    assert_eq!(first["counts"], json!({"outcome_unknown": 120}));
    assert!(first["observed_at"].is_u64());
    let cursor = first["next_cursor"].as_str().unwrap();
    let (_, last) = get(&app, &format!("{log}?cursor={cursor}")).await;
    assert_eq!(last["items"].as_array().unwrap().len(), 20);
    assert_eq!(last["next_cursor"], json!(null));
    let ids: std::collections::BTreeSet<_> = [&first, &last]
        .into_iter()
        .flat_map(|page| page["items"].as_array().unwrap())
        .map(|item| item["id"].as_str().unwrap())
        .collect();
    assert_eq!(ids.len(), 120);
    assert!(!ids.contains("hidden"));

    let (_, found) = get(&app, &format!("{log}?search=JOBS/007&limit=5")).await;
    assert_eq!(found["items"][0]["id"], "change-007");
    assert_eq!(found["coverage"], "complete");
    let (_, none) = get(&app, &format!("{log}?status=succeeded,failed")).await;
    assert_eq!(none["items"], json!([]));
    assert_eq!(none["counts"], json!({"outcome_unknown": 120}));

    for refused in ["limit=0", "limit=101", "cursor=nowhere", "within_ms=-1"] {
        let (status, _) = get_as(&app, &format!("{log}?{refused}"), TOKEN).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{refused}");
    }
    for path in [log, "/api/v1/fleets/beta/operations"] {
        let editor = "editor-test-token-with-32-or-more-bytes";
        assert_eq!(get_as(&app, path, editor).await.0, StatusCode::FORBIDDEN);
    }
    domain.shutdown().await;
}

async fn get_as(app: &Router, path: &str, token: &str) -> (StatusCode, String) {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(path)
                .header("authorization", format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let body = response.into_body().collect().await.unwrap().to_bytes();
    (status, String::from_utf8_lossy(&body).into_owned())
}

#[tokio::test]
async fn browsers_keep_hashed_files_and_always_ask_for_the_page() {
    let (dir, app, domain) = fixture().await;
    let assets = dir.path().join("assets");
    std::fs::create_dir_all(assets.join("assets")).unwrap();
    std::fs::write(assets.join("index.html"), "<!doctype html>").unwrap();
    std::fs::write(assets.join("cellule.svg"), "<svg/>").unwrap();
    std::fs::write(assets.join("assets/index-Ab12.js"), "export {}").unwrap();
    for (path, status, cache) in [
        (
            "/assets/index-Ab12.js",
            StatusCode::OK,
            Some("public, max-age=31536000, immutable"),
        ),
        ("/", StatusCode::OK, Some("no-cache")),
        ("/index.html", StatusCode::OK, Some("no-cache")),
        ("/cellule.svg", StatusCode::OK, Some("no-cache")),
        // The app answers its own addresses, even one that looks like a folder.
        ("/fleets/alpha/overview", StatusCode::OK, Some("no-cache")),
        ("/assets/gone", StatusCode::OK, Some("no-cache")),
        // A file of an older version must not turn into the page.
        ("/assets/index-Old1.js", StatusCode::NOT_FOUND, None),
    ] {
        let response = app
            .clone()
            .oneshot(Request::builder().uri(path).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), status, "{path}");
        let header = response.headers().get("cache-control");
        assert_eq!(header.map(|value| value.to_str().unwrap()), cache, "{path}");
    }
    domain.shutdown().await;
}

/// Starts the shipped binary, and stops it the way that a service manager does.
#[cfg(unix)]
#[test]
fn the_process_reports_health_and_stops_cleanly_on_sigterm() {
    use std::{
        io::{BufRead, BufReader, Read, Write},
        process::{Command, Stdio},
        time::{Duration, Instant},
    };

    struct Running(std::process::Child);

    impl Drop for Running {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("console.json");
    std::fs::write(
        &config,
        json!({
            "listen":"127.0.0.1:0", "assets":"assets", "audit":"audit.sqlite", "origins":[],
            "fleets":[{"id":"local","name":"Local","environment":"Test","local_store":"objects.sqlite"}],
            "users":[{"id":"ada","token_env":"CONSOLE_TEST_TOKEN","grants":{"local":["metadata_read"]}}]
        })
        .to_string(),
    )
    .unwrap();
    let mut process = Running(
        Command::new(env!("CARGO_BIN_EXE_cellule-dashboard"))
            .arg("--config")
            .arg(&config)
            .env("CONSOLE_TEST_TOKEN", TOKEN)
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let mut log = BufReader::new(process.0.stderr.take().unwrap());
    let mut line = String::new();
    log.read_line(&mut line).unwrap();
    let address = line.trim().rsplit_once("http://").expect(&line).1;

    // No token: a probe must not need a credential, and learns nothing else.
    let mut connection = std::net::TcpStream::connect(address).unwrap();
    connection
        .set_read_timeout(Some(Duration::from_secs(30)))
        .unwrap();
    write!(
        connection,
        "GET /.well-known/cellule/health HTTP/1.1\r\nhost: {address}\r\nconnection: close\r\n\r\n"
    )
    .unwrap();
    let mut reply = String::new();
    connection.read_to_string(&mut reply).unwrap();
    assert!(reply.starts_with("HTTP/1.1 200"), "{reply}");
    assert!(reply.ends_with("{\"ok\":true}"), "{reply}");

    let signalled = Command::new("kill")
        .args(["-TERM", &process.0.id().to_string()])
        .status()
        .unwrap();
    assert!(signalled.success());
    let deadline = Instant::now() + Duration::from_secs(30);
    let status = loop {
        if let Some(status) = process.0.try_wait().unwrap() {
            break status;
        }
        assert!(Instant::now() < deadline, "still running after SIGTERM");
        std::thread::sleep(Duration::from_millis(20));
    };
    assert!(status.success(), "{status}");
}
