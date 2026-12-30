// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Exercise all six directed language pairs under each JavaScript backend.
//! Each test process owns CPython and three successive RF3 groups per backend.
#![recursion_limit = "256"]
// The standalone driver owns its clock, temporary Node module and test runner
// outside the Cellule execution domain, as in the other shared group fixtures.
#![allow(clippy::disallowed_methods)]

#[path = "support/facet_voter.rs"]
mod facet_voter;
use facet_voter::{Backend, Config, Parent, Profile};

#[path = "../../../../crates/cellule/tests/support/cell_group_rustfs.rs"]
#[allow(dead_code)]
mod rustfs;

#[path = "../../../../crates/cellule-javascript/tests/support/native.rs"]
mod native;
#[path = "../../../../crates/cellule-python/tests/support/shared_cases.rs"]
mod shared_cases;
#[path = "../../../../crates/cellule-javascript/tests/support/shared_cluster.rs"]
mod shared_cluster;

use anyhow::{ensure, Context as _, Result};
use cellule::engine_api::{RequestBody, RpcData};
use cellule::sdk::{
    consensus::{Durability, RaftImageStorage},
    facets::{AbortError, Facet, Startup},
    *,
};
use cellule_javascript::{
    EventKind as Js, FacetHandlers, FacetProvider, JavaScriptRuntime, SharedCell,
};
use cellule_javascript::{JavaScriptApplication, NodeOptions, NodeRuntime};
use cellule_python::PythonApplication;
use cellule_python::{EventKind as Py, PythonRuntime};
use serde_json::{json, Value};
use std::{sync::Arc, time::Duration};

fn child(ctx: &Context, name: &str, class: String) -> Result<Facet> {
    ctx.facets()?.get(ctx, name, move |ctx| {
        Box::pin(async move { Ok(Startup::new(ctx.exported_cell_class(&class)?)) })
    })
}

fn decode(data: RpcData) -> Result<Value> {
    let RpcData::Json(value) = data else {
        anyhow::bail!("JSON required")
    };
    Ok(serde_json::from_str(&value)?)
}

fn response(ctx: &Context, value: Value) -> Result<Output> {
    Ok(Output::Http(
        http::Response::new(200, value.to_string(), vec![]).into_http(ctx)?,
    ))
}

struct RustLedger;

impl Cell for RustLedger {
    fn invoke(self: Arc<Self>, ctx: Context, event: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let storage = ctx.storage()?;
            match event {
                Invocation::Fetch(_) => response(&ctx, json!("rust")),
                Invocation::Alarm { .. } => {
                    ensure!(storage.get_json("alarm")?.is_none(), "duplicate alarm");
                    storage.put_json("alarm", &json!("rust"))?;
                    Ok(Output::Done)
                }
                Invocation::CellRpc { method, args } => {
                    let value = match method.as_str() {
                        "seed" => {
                            let args = decode(args)?;
                            storage.put_json("n", &args[0])?;
                            let due = cellule::asyncrt::wall_ms() + 5000;
                            storage.set_alarm(due)?;
                            let nested =
                                child(&ctx, "nested", args[1].as_str().context("target")?.into())?;
                            let request = Request {
                                url: "http://nested/".into(),
                                method: "GET".into(),
                                body: RequestBody::Bytes(Default::default()),
                                headers: vec![],
                                entrypoint: None,
                            };
                            let fetched = nested.fetch(&ctx, request).await?;
                            json!(["rust", serde_json::from_slice::<Value>(&fetched.body)?, due])
                        }
                        "rollback" => {
                            storage.put_json("n", &json!(999))?;
                            storage.delete_alarm()?;
                            anyhow::bail!("rollback probe")
                        }
                        "inspect" => {
                            json!([
                                "rust",
                                storage.get_json("n")?,
                                storage.get_json("alarm")?,
                                storage.get_alarm()?.is_some()
                            ])
                        }
                        _ => anyhow::bail!("unknown method"),
                    };
                    Ok(Output::Rpc(RpcData::Json(value.to_string())))
                }
                _ => anyhow::bail!("unexpected ledger event"),
            }
        })
    }
}

struct RustParent;

impl Cell for RustParent {
    fn invoke(self: Arc<Self>, ctx: Context, event: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let Invocation::Fetch(request) = event else {
                anyhow::bail!("expected fetch")
            };
            let inspect = RpcData::Json("[]".into());
            let result = if request.method == "POST" {
                let old = child(&ctx, "ledger", "PyLedger".into())?;
                let args = RpcData::Json(json!([41, "JsLedger"]).to_string());
                let nested = old.rpc(&ctx, "seed", args).await?;
                ensure!(old
                    .rpc(&ctx, "rollback", RpcData::Json("[]".into()))
                    .await
                    .is_err());
                let old = child(&ctx, "ledger", "PyLedger".into())?;
                let before = decode(old.rpc(&ctx, "inspect", RpcData::Json("[]".into())).await?)?;
                ensure!(
                    before == json!(["python", 41, null, true]),
                    "rollback lost data: {before}"
                );
                ctx.facets()?.upgrade(
                    &ctx,
                    "ledger",
                    ctx.exported_cell_class("PyLedger")?,
                    ctx.exported_cell_class("JsLedger")?,
                )?;
                ensure!(old
                    .rpc(&ctx, "inspect", inspect)
                    .await
                    .err()
                    .is_some_and(|error| error.is::<AbortError>()));
                nested
            } else if request.method == "PUT" {
                ctx.facets()?.upgrade(
                    &ctx,
                    "ledger",
                    ctx.exported_cell_class("JsLedger")?,
                    ctx.exported_cell_class("PyLedger")?,
                )?;
                child(&ctx, "ledger", "PyLedger".into())?
                    .rpc(&ctx, "inspect", inspect)
                    .await?
            } else {
                let upgraded = child(&ctx, "ledger", "JsLedger".into())?;
                let fetched = upgraded.fetch(&ctx, request).await?;
                ensure!(serde_json::from_slice::<Value>(&fetched.body)? == "javascript");
                upgraded.rpc(&ctx, "inspect", inspect).await?
            };
            response(&ctx, decode(result)?)
        })
    }
}

fn rust_parent(py: FacetProvider, js: FacetProvider) -> Result<Arc<Registry>> {
    let class = RaftClass::new("Parent", 1, [61; 32])?
        .initializer([63; 32], |_, _| Ok(()))?
        .cell_fetch([62; 32])?
        .durable_callbacks()?;
    let class = FacetProvider::install(class, [py, js])?;
    let app = Registry::new(|ctx, event| {
        Box::pin(async move {
            let Invocation::Fetch(request) = event else {
                anyhow::bail!("expected fetch")
            };
            let name = request
                .url
                .rsplit('/')
                .next()
                .filter(|s| !s.is_empty())
                .unwrap_or("alice");
            let parent = ctx.namespace("PARENTS")?.get_by_name(name);
            // The parent command only consumes the method. Use the same owned
            // request shape as the two language ingress handlers.
            let request = Request {
                url: "http://parent/".into(),
                method: request.method,
                body: RequestBody::Bytes(Default::default()),
                headers: vec![],
                entrypoint: None,
            };
            Ok(Output::Http(parent.fetch(&ctx, request).await?))
        })
    })
    .raft_cell(class, |_, _| Ok(Arc::new(RustParent)))?;
    Ok(Arc::new(app))
}

async fn exercise(cluster: &shared_cluster::Cluster, first: &str, replacement: &str) -> Result<()> {
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(shared_cluster::TIMEOUT)
        .build()?;
    let leader = cluster.leader().await?;
    let res = client.post(&cluster.urls[leader]).send().await?;
    let status = res.status();
    let reply = res.text().await?;
    ensure!(status.is_success(), "seed returned {status}: {reply}");
    let seeded: Value = serde_json::from_str(&reply)?;
    ensure!(
        seeded == json!([first, replacement, seeded[2].as_u64().context("alarm due")?]),
        "nested fetch: {reply}"
    );
    let successor = cluster.move_leader().await?;
    let deadline = tokio::time::Instant::now() + shared_cluster::TIMEOUT;
    // Allow time to move leadership before the five-second alarm. Even
    // inspection via Fetch submits a replicated command. Leave the new
    // leader idle while it discovers and commits the callback.
    tokio::time::sleep(Duration::from_secs(6)).await;
    loop {
        let res = client.get(&cluster.urls[successor]).send().await?;
        let status = res.status();
        let reply = res.text().await?;
        ensure!(status.is_success(), "inspect returned {status}: {reply}");
        let state: Value = serde_json::from_str(&reply)?;
        if state == json!([replacement, 41, replacement, false]) {
            break;
        }
        ensure!(
            state == json!([replacement, 41, null, true]) && tokio::time::Instant::now() < deadline,
            "unexpected replacement state {state}"
        );
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
    // Exercise the reverse direction on the same SQLite database. The
    // original class must see both its own write and its successor's alarm.
    let res = client.put(&cluster.urls[successor]).send().await?;
    let status = res.status();
    let reply = res.text().await?;
    ensure!(
        status.is_success(),
        "reverse upgrade returned {status}: {reply}"
    );
    ensure!(
        serde_json::from_str::<Value>(&reply)? == json!([first, 41, replacement, false]),
        "reverse upgrade state: {reply}"
    );
    Ok(())
}

fn deployment(
    first: &str,
    profile: (RaftImageStorage, Durability),
    real_store: bool,
) -> Result<shared_cluster::Deployment> {
    Ok(shared_cluster::Deployment {
        class: "Parent",
        binding: "PARENTS",
        vars: vec![],
        image: profile.0,
        minimum: profile.1,
        ingress: shared_cluster::Ingress::Native,
        store: real_store
            .then(|| {
                rustfs::store(
                    &format!("mixed-facets-{first}"),
                    matches!(profile.0, RaftImageStorage::Extents),
                )
            })
            .transpose()?,
    })
}

async fn scenario(
    app: Arc<dyn Application>,
    first: &str,
    replacement: &str,
    profile: (RaftImageStorage, Durability),
    real_store: bool,
) -> Result<()> {
    let deployment = deployment(first, profile, real_store)?;
    let label = format!("upgrade {first} to {replacement} on {profile:?}, RustFS={real_store}");
    eprintln!("Starting {label}");
    let cluster = shared_cluster::start(app, deployment)
        .await
        .with_context(|| label.clone())?;
    let exercised = exercise(&cluster, first, replacement).await;
    let closed = cluster.close().await;
    exercised.and(closed).context(label)
}

fn matrix(
    py: &Arc<PythonApplication>,
    js: Arc<JavaScriptApplication>,
    profile: (RaftImageStorage, Durability),
    real_store: bool,
    voter: Option<&Config>,
) -> Result<()> {
    let rust = FacetProvider::native(
        "RustLedger",
        [47; 32],
        FacetHandlers {
            fetch: true,
            rpc: true,
            alarm: true,
        },
        |_, _| Ok(Arc::new(RustLedger)),
    )?;
    let p = py.facet_provider("PyLedger")?;
    let j = js.facet_provider("JsLedger")?;
    ensure!(!py.supports_cell("PyLedger") && !js.supports_cell("JsLedger"));
    ensure!(js.facet_provider("Parent").is_err() && py.facet_provider("Parent").is_err());
    ensure!(py.with_facet("Parent", p.clone()).is_err());
    let js_parent = js
        .with_facet("Parent", rust.clone())?
        .with_facet("Parent", p.clone())?;
    let py_parent = py
        .with_facet("Parent", j.clone())?
        .with_facet("Parent", rust)?;
    let native = rust_parent(p, j)?;
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(8)
        .enable_all()
        .build()?
        .block_on(async {
            if let Some(config) = voter {
                let profile = match config.profile {
                    Some(Profile::S3) => (RaftImageStorage::Extents, Durability::S3),
                    Some(Profile::Quorum) => (RaftImageStorage::Materialized, Durability::Quorum),
                    None => profile,
                };
                let (app, first): (Arc<dyn Application>, _) = match config.parent {
                    Parent::Rust => (native, "python"),
                    Parent::Python => (py_parent, "javascript"),
                    Parent::Javascript => (js_parent, "rust"),
                };
                return facet_voter::serve(app, deployment(first, profile, true)?, config).await;
            }
            scenario(native, "python", "javascript", profile, real_store).await?;
            scenario(py_parent, "javascript", "rust", profile, real_store).await?;
            scenario(js_parent, "rust", "python", profile, real_store).await
        })
}

fn javascript(
    source: cellule_javascript::Source,
    parent: SharedCell,
) -> Result<cellule_javascript::Source> {
    source
        .events([Js::Fetch])
        .cell_events("Parent", [Js::Fetch])
        .cell_events("JsLedger", [Js::Fetch, Js::FacetRpc, Js::Alarm])
        .shared_cell("Parent", parent)?
        .export_facet("JsLedger", [46; 32])
}

fn qualify(real_store: bool, voter: Option<Config>) -> Result<()> {
    let parent = SharedCell {
        schema_version: 1,
        schema_digest: [44; 32],
        initializer: String::new(),
    };
    let python = cellule_python::Source::new(include_str!("mixed_facets.py"), "mixed_facets.py")
        .events([Py::Fetch])
        .cell_events("Parent", [Py::Fetch])
        .cell_events("PyLedger", [Py::Fetch, Py::FacetRpc, Py::Alarm])
        .shared_cell("Parent", parent.clone())?
        .export_facet("PyLedger", [45; 32])?;
    // SAFETY: this standalone process owns CPython on its main thread.
    // Its supervisor joins all nodes and the embedded JS runtime before exit.
    let report = unsafe {
        PythonRuntime::run(Default::default(), python, move |py, _| {
            let options = cellule_javascript::Options {
                turn_timeout: Duration::from_secs(2),
                ..Default::default()
            };
            let source =
                cellule_javascript::Source::new(include_str!("mixed_facets.js"), "mixed_facets.js");
            if voter
                .as_ref()
                .is_none_or(|config| config.backend == Backend::V8)
            {
                JavaScriptRuntime::run(
                    options.clone(),
                    javascript(source, parent.clone())?,
                    |js| {
                        matrix(
                            &py,
                            js,
                            (RaftImageStorage::Materialized, Durability::Quorum),
                            real_store,
                            voter.as_ref(),
                        )
                    },
                )?;
                if voter.is_some() {
                    return Ok(());
                }
            }
            let directory = tempfile::tempdir()?;
            let entry = directory.path().join("mixed_facets.mjs");
            std::fs::write(
                &entry,
                concat!(
                    include_str!("mixed_facets.js"),
                    "\nexport default CelluleApp;\n"
                ),
            )?;
            let mut node = NodeOptions::new(entry);
            if let Some(executable) = std::env::var_os("CELLULE_TEST_NODE_EXECUTABLE") {
                node.executable = executable.into();
            }
            NodeRuntime::run(
                options,
                node,
                javascript(cellule_javascript::Source::module(), parent)?,
                |js| {
                    matrix(
                        &py,
                        js,
                        (RaftImageStorage::Extents, Durability::S3),
                        real_store,
                        voter.as_ref(),
                    )
                },
            )
        })
    }?;
    ensure!(report.complete(), "incomplete CPython shutdown: {report:?}");
    Ok(())
}

fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    if args.next().as_deref() == Some("--facet-voter") {
        let config = serde_json::from_str(&args.next().context("missing voter configuration")?)?;
        ensure!(args.next().is_none());
        return qualify(true, Some(config));
    }
    shared_cases::run(
        &[
            ("mixed_facets_upgrade_across_all_three_runtimes", false),
            (
                "rustfs_mixed_facets_upgrade_across_all_three_runtimes",
                true,
            ),
        ],
        |real| qualify(real, None),
    )
}
