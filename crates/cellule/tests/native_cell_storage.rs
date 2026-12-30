// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Scoped storage capabilities through native ingress and the cell alarm path.
#![recursion_limit = "256"]

#[path = "../../cellule-javascript/tests/support/native.rs"]
mod native;

use anyhow::{bail, Result};
use cellule::sdk::{
    cell_storage::{Capabilities, Error, Kv},
    cell_workflow::{self, Status},
    filesystem,
    http::Response,
    Cell, Context, HandlerFuture, Invocation, Output, Registry, ShutdownMode,
};
use serde_json::json;
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::Notify;

struct Repository {
    escaped: Mutex<Option<Kv>>,
    fired: Arc<Notify>,
}

impl Cell for Repository {
    fn invoke(self: Arc<Self>, ctx: Context, event: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let storage = ctx.storage()?;
            if let Invocation::Alarm { scheduled_ms } = event {
                storage.tx(|tx| {
                    let workflows = tx.workflow()?;
                    let due = workflows.due(scheduled_ms, 2)?;
                    let [instance] = due.as_slice() else {
                        bail!("expected one due workflow")
                    };
                    assert_eq!(instance.id, "merge:alarm");
                    workflows.transition(
                        &instance.id,
                        instance.revision,
                        Status::Completed,
                        b"merged",
                    )?;
                    tx.kv()?.put_json("alarm-completed", &json!(true))?;
                    Ok(())
                })?;
                storage.sync().await?;
                self.fired.notify_one();
                return Ok(Output::Done);
            }
            let Invocation::Fetch(request) = event else {
                return Ok(Output::Done);
            };
            match url::Url::parse(&request.url)?.path() {
                "/disabled" => {
                    assert!(matches!(ctx.cell_kv(), Err(Error::CapabilityMissing(_))));
                    assert!(matches!(ctx.cell_sql(), Err(Error::CapabilityMissing(_))));
                    assert!(matches!(
                        ctx.cell_workflows(),
                        Err(cell_workflow::Error::Access(Error::CapabilityMissing(_)))
                    ));
                    assert_eq!(ctx.fs().err().unwrap().code, "CapabilityMissing");
                    storage.tx(|tx| {
                        assert!(matches!(tx.kv(), Err(Error::CapabilityMissing(_))));
                        assert!(matches!(tx.sql(), Err(Error::CapabilityMissing(_))));
                        assert!(matches!(
                            tx.workflow(),
                            Err(cell_workflow::Error::Access(Error::CapabilityMissing(_)))
                        ));
                        assert_eq!(tx.fs().err().unwrap().code, "CapabilityMissing");
                        Ok(())
                    })?;
                }
                "/update" => {
                    let kv = ctx.cell_kv()?;
                    let sql = ctx.cell_sql()?;
                    let workflows = ctx.cell_workflows()?;
                    assert!(workflows.get("merge:1")?.is_none());
                    assert!(matches!(
                        workflows.create("merge:1", b"", None),
                        Err(cell_workflow::Error::Access(Error::TransactionRequired))
                    ));
                    sql.execute("CREATE TABLE issues (id INTEGER PRIMARY KEY)", vec![])?;
                    assert!(sql
                        .execute(
                            "INSERT INTO issues VALUES (99) RETURNING hex(zeroblob(2048))",
                            vec![],
                        )
                        .is_err());
                    assert!(sql.query("SELECT id FROM issues", vec![])?.rows.is_empty());
                    let rollback = storage.tx(|tx| -> Result<()> {
                        assert!(matches!(kv.get_json("issue"), Err(Error::WrongTransaction)));
                        tx.kv()?.put_json("issue", &json!(1))?;
                        tx.sql()?.execute("INSERT INTO issues VALUES (1)", vec![])?;
                        tx.fs()?.write_file("/result", b"discard")?;
                        tx.workflow()?.create("merge:1", b"pending", None)?;
                        bail!("rollback all four writes")
                    });
                    assert!(rollback.is_err());
                    assert!(kv.get_json("issue")?.is_none());
                    assert!(sql.query("SELECT id FROM issues", vec![])?.rows.is_empty());
                    assert!(ctx.fs()?.stat("/result").is_err());
                    assert!(workflows.get("merge:1")?.is_none());
                    let tx_sql = storage.tx(|tx| {
                        let sql = tx.sql()?;
                        let workflows = tx.workflow()?;
                        let initial = workflows.create("merge:1", b"pending", None)?;
                        tx.transaction_sync(|child| {
                            assert!(matches!(
                                sql.query("SELECT 1", vec![]),
                                Err(Error::WrongTransaction)
                            ));
                            let workflows = child.workflow()?;
                            assert!(matches!(
                                workflows.remove("merge:1", initial),
                                Err(cell_workflow::Error::StillActive)
                            ));
                            let cancelled = workflows.transition(
                                "merge:1",
                                initial,
                                Status::Cancelled,
                                b"closed",
                            )?;
                            assert!(matches!(
                                workflows.transition(
                                    "merge:1",
                                    initial,
                                    Status::Completed,
                                    b"late"
                                ),
                                Err(cell_workflow::Error::RevisionConflict { .. })
                            ));
                            workflows.remove("merge:1", cancelled)?;
                            workflows.create("merge:1", b"reopened", None)?;
                            assert!(matches!(
                                workflows.transition(
                                    "merge:1",
                                    initial,
                                    Status::Completed,
                                    b"late"
                                ),
                                Err(cell_workflow::Error::RevisionConflict { .. })
                            ));
                            Ok(())
                        })?;
                        tx.kv()?.put_json("issue", &json!(1))?;
                        sql.execute("INSERT INTO issues VALUES (1)", vec![])?;
                        tx.fs()?.write_file("/result", b"saved")?;
                        assert!(sql
                            .query("SELECT payload FROM __sys_cell_workflows", vec![])
                            .is_err());
                        Ok(sql)
                    })?;
                    assert!(matches!(
                        tx_sql.query("SELECT 1", vec![]),
                        Err(Error::WrongTransaction)
                    ));
                    assert!(sql
                        .query("DELETE FROM issues RETURNING id", vec![])
                        .is_err());
                    *self.escaped.lock().unwrap() = Some(kv);
                }
                "/schedule" => {
                    let escaped = self.escaped.lock().unwrap().take().unwrap();
                    assert!(matches!(
                        escaped.get_json("issue"),
                        Err(Error::WrongInvocation)
                    ));
                    assert_eq!(ctx.cell_kv()?.get_json("issue")?, Some(json!(1)));
                    assert_eq!(ctx.fs()?.read_file("/result")?, b"saved");
                    storage
                        .transaction(&ctx, |tx| async move {
                            let workflows = tx.workflow()?;
                            workflows.create("merge:alarm", b"ready", Some(1))?;
                            assert!(matches!(
                                workflows.create("over-limit", b"", None),
                                Err(cell_workflow::Error::Capacity { limit: 2 })
                            ));
                            tx.set_alarm(workflows.next_deadline()?.unwrap())
                        })
                        .await?;
                }
                "/result" => {
                    assert_eq!(
                        ctx.cell_kv()?.get_json("alarm-completed")?,
                        Some(json!(true))
                    );
                    assert_eq!(
                        ctx.cell_workflows()?.get("merge:alarm")?.unwrap().status,
                        Status::Completed
                    );
                    assert_eq!(ctx.cell_workflows()?.next_deadline()?, None);
                }
                _ => bail!("unexpected native cell storage operation"),
            }
            reply(&ctx)
        })
    }
}

fn reply(ctx: &Context) -> Result<Output> {
    Ok(Output::Http(
        Response::new(200, "OK", vec![]).into_http(ctx)?,
    ))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_cell_storage_permissions_atomicity_and_alarm() -> Result<()> {
    cellule::asyncrt::set_host_handle(tokio::runtime::Handle::current());
    let fired = Arc::new(Notify::new());
    let factory = {
        let fired = fired.clone();
        move || {
            Arc::new(Repository {
                escaped: Mutex::new(None),
                fired: fired.clone(),
            })
        }
    };
    let disabled_factory = factory.clone();
    let registry = Registry::new(|ctx, event| {
        Box::pin(async move {
            let Invocation::Fetch(request) = event else {
                return Ok(Output::Done);
            };
            let url = url::Url::parse(&request.url)?;
            let binding = match url.path() {
                "/stateless" => {
                    assert!(matches!(ctx.cell_kv(), Err(Error::UnsupportedScope)));
                    return reply(&ctx);
                }
                "/disabled" => "DISABLED",
                _ => "REPOSITORIES",
            };
            let repository = ctx.namespace(binding)?.get_by_name("one");
            Ok(Output::Http(repository.fetch(&ctx, request).await?))
        })
    })
    .cell("Repository", move |_, _| Ok(factory()))?
    .cell("Disabled", move |_, _| Ok(disabled_factory()))?
    .cell_storage(
        "Repository",
        Capabilities {
            kv: true,
            sql: true,
            workflow: Some(cell_workflow::Policy {
                max_instances: 2,
                max_payload_bytes: 16,
            }),
        },
    )?
    .filesystem("Repository", filesystem::Policy::default())?;
    let directory = tempfile::tempdir()?;
    let (node, base) = native::start_with_configuration(
        directory.path(),
        Arc::new(registry),
        vec!["Repository".into(), "Disabled".into()],
        vec![
            ("REPOSITORIES".into(), "Repository".into()),
            ("DISABLED".into(), "Disabled".into()),
        ],
        |config, _, _| {
            config.runtime.handler_budget = Duration::from_secs(4);
            config.cell_limits.sql.max_result_bytes = 1024;
        },
    )
    .await?;
    let requests = async {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()?;
        for path in ["/stateless", "/disabled", "/update", "/schedule", "/result"] {
            if path == "/result" {
                cellule::asyncrt::timeout(Duration::from_secs(10), fired.notified()).await?;
            }
            let response = client.get(format!("{base}{path}")).send().await?;
            let status = response.status();
            let body = response.text().await?;
            anyhow::ensure!(
                status.is_success() && body == "OK",
                "{path}: {status} {body}"
            );
        }
        Ok::<_, anyhow::Error>(())
    }
    .await;
    node.shutdown(ShutdownMode::Preserve).await?;
    requests
}
