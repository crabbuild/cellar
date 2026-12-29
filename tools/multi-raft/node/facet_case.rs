// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Ordinary native SDK workload for the owned process and Docker/RustFS facet drill.

use super::*;
use cellule::engine_api::{HttpResponse, RequestBody, RpcData};
use cellule::sdk::{
    facets::{AbortError, Startup},
    Application, Cell, Context as Turn, HandlerFuture, Invocation, Output, Registry, Request,
    Storage,
};
use cellule_native::clone::StructuredValue;
use std::sync::atomic::{AtomicUsize, Ordering};

pub(super) fn application(class: RaftClass, commands: Arc<AtomicUsize>) -> Result<Arc<RaftClass>> {
    let class = class.json_cell_rpc("FacetAdd", [92; 32])?.facet_class(
        "Ledger",
        [93; 32],
        |context, _| {
            let depth = context.facet().context("child startup context")?.depth;
            let storage = context.storage()?;
            storage.sql(
                "CREATE TABLE IF NOT EXISTS entries(seq INTEGER PRIMARY KEY, marker TEXT NOT NULL)",
                &[],
            )?;
            Ok(Arc::new(Ledger { depth, storage }))
        },
    )?;
    let class = class.facet_class("LedgerV2", [94; 32], |context, _| {
        let depth = context
            .facet()
            .context("upgraded child startup context")?
            .depth;
        ensure!(depth == 1);
        Ok(Arc::new(Ledger {
            depth,
            storage: context.storage()?,
        }))
    })?;
    let registry = Registry::new(|_, _| Box::pin(async { Ok(Output::Done) })).raft_cell(
        class,
        move |context, identity| {
            Ok(Arc::new(Parent {
                storage: context.storage()?,
                commands: commands.clone(),
                scope: identity.scope.clone(),
            }))
        },
    )?;
    Ok(registry.resolve_raft_class("DockerCounter")?)
}

fn get(context: &Turn, name: &str) -> Result<cellule::sdk::facets::Facet> {
    open_class(context, name, "Ledger")
}

fn open_class(
    context: &Turn,
    name: &str,
    class: &'static str,
) -> Result<cellule::sdk::facets::Facet> {
    context.facets()?.get(context, name, move |context| {
        Box::pin(async move {
            Ok(Startup {
                class: context.exported_cell_class(class)?,
                id: Some(StructuredValue::from_json(json!("fixture-ledger"))?),
            })
        })
    })
}

fn with_changed_props(context: &Turn, name: &str) -> Result<cellule::sdk::facets::Facet> {
    context.facets()?.get(context, name, |context| {
        Box::pin(async move {
            let props = StructuredValue::from_json(json!({"changed": true}))?;
            Ok(Startup {
                class: context.exported_cell_class("Ledger")?.with_props(&props)?,
                id: Some(StructuredValue::from_json(json!("fixture-ledger"))?),
            })
        })
    })
}

fn rpc(value: Value) -> RpcData {
    RpcData::Json(value.to_string())
}

fn json_rpc(data: RpcData) -> Result<Value> {
    let RpcData::Json(data) = data else {
        anyhow::bail!("JSON result required")
    };
    Ok(serde_json::from_str(&data)?)
}

struct Parent {
    storage: Storage,
    commands: Arc<AtomicUsize>,
    scope: String,
}

impl Cell for Parent {
    fn invoke(self: Arc<Self>, context: Turn, invocation: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let Invocation::CellRpc { method, args } = invocation else {
                anyhow::bail!("expected native cell RPC");
            };
            ensure!(method == "FacetAdd");
            self.commands.fetch_add(1, Ordering::AcqRel);
            let (sequence, input): (u64, Vec<u8>) = serde_json::from_value(json_rpc(args)?)?;
            ensure!(
                matches!(input.as_slice(), [1] | [2] | [3] | [4]),
                "bounded increment input"
            );
            ensure!(
                context.exported_cell_class("Unknown").is_err(),
                "undeclared facet admitted"
            );
            let facets = context.facets()?;
            let implementation = if input == [4] { "LedgerV2" } else { "Ledger" };
            let handle = open_class(&context, "account", implementation)?;
            if input == [3] {
                // The child writes its own DB and a nested DB before refusing.
                // The parent catches that error, then checks the saved child.
                let refused = handle
                    .rpc(&context, "fail", rpc(json!(999)))
                    .await
                    .err()
                    .context("child failure")?;
                ensure!(refused.to_string() == "facet rollback probe");
                facets
                    .abort(
                        &context,
                        "account",
                        StructuredValue::from_json(json!("after failure"))?,
                    )
                    .await?;
                let reopened = get(&context, "account")?;
                ensure!(json_rpc(reopened.rpc(&context, "read", rpc(Value::Null)).await?)? == 1);
                ensure!(
                    json_rpc(
                        reopened
                            .rpc(&context, "read-child", rpc(Value::Null))
                            .await?
                    )? == 1
                );
                anyhow::bail!("facet rollback probe");
            }
            let (_, rows, _) = self
                .storage
                .sql("UPDATE value SET n=n+1 RETURNING n", &[])?;
            let value = rows[0][0].as_u64().context("native parent value")?;
            handle.rpc(&context, "write", rpc(json!(value))).await?;
            if input == [2] {
                handle.rpc(&context, "large", rpc(Value::Null)).await?;
            }
            let response = handle
                .fetch(
                    &context,
                    Request {
                        url: "http://facet/health".into(),
                        method: "GET".into(),
                        headers: Vec::new(),
                        body: RequestBody::Bytes(Default::default()),
                        entrypoint: None,
                    },
                )
                .await?;
            ensure!(response.status == 200 && response.body == b"facet");
            // Capture an old stub, retire its entire activation tree, then
            // re-open it in the same invocation and read the persisted bytes.
            facets
                .abort(
                    &context,
                    "account",
                    StructuredValue::from_json(json!("retired"))?,
                )
                .await?;
            let stale = handle
                .rpc(&context, "read", rpc(Value::Null))
                .await
                .err()
                .context("stale facet was callable")?;
            ensure!(stale.is::<AbortError>());
            if value == 1 {
                let mismatched = with_changed_props(&context, "account")?;
                let refused = mismatched
                    .rpc(&context, "read", rpc(Value::Null))
                    .await
                    .err()
                    .context("mismatched startup props admitted")?;
                ensure!(
                    refused.downcast_ref::<CommandFailure>()
                        == Some(&CommandFailure::UnsupportedCapability)
                );
            }
            let replacement = open_class(&context, "account", implementation)?;
            let count = json_rpc(replacement.rpc(&context, "read", rpc(Value::Null)).await?)?;
            ensure!(count == value, "abort lost the child data");
            if value == 1 {
                // Exercise true subtree deletion and new-generation startup
                // without modifying the source ledger.
                let discarded = get(&context, "temporary")?;
                discarded.rpc(&context, "write", rpc(json!(1))).await?;
                facets.delete(&context, "temporary").await?;
                ensure!(discarded
                    .rpc(&context, "read", rpc(Value::Null))
                    .await
                    .err()
                    .is_some_and(|err| err.is::<AbortError>()));
                let recreated = get(&context, "temporary")?;
                ensure!(json_rpc(recreated.rpc(&context, "read", rpc(Value::Null)).await?)? == 0);
                facets.delete(&context, "temporary").await?;
            }
            if input == [2] {
                facets.upgrade(
                    &context,
                    "account",
                    context.exported_cell_class("Ledger")?,
                    context.exported_cell_class("LedgerV2")?,
                )?;
                ensure!(replacement
                    .rpc(&context, "read", rpc(Value::Null))
                    .await
                    .err()
                    .is_some_and(|err| err.is::<AbortError>()));
                let upgraded = open_class(&context, "account", "LedgerV2")?;
                ensure!(
                    json_rpc(
                        upgraded
                            .rpc(&context, "read-child", rpc(Value::Null))
                            .await?
                    )? == value
                );
            }
            let identity = context.identity().context("parent identity")?;
            ensure!(identity.scope == self.scope);
            // The fixture's history for an already enrolled cell is fixed.
            // Use the committed query version to check fresh incarnation.
            Ok(Output::Rpc(rpc(
                json!({"cell":identity.scope,"command":sequence,"value":value}),
            )))
        })
    }
}

struct Ledger {
    depth: usize,
    storage: Storage,
}

impl Cell for Ledger {
    fn invoke(self: Arc<Self>, context: Turn, invocation: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            ensure!(context.facet().context("child context")?.depth == self.depth);
            match invocation {
                Invocation::Fetch(_) => Ok(Output::Http(HttpResponse {
                    status: 200,
                    body: b"facet".to_vec(),
                    stream: None,
                    headers: Vec::new(),
                    websocket: None,
                    write_position: None,
                    observed_position: None,
                })),
                Invocation::CellRpc { method, args } if method == "write" || method == "fail" => {
                    let value = json_rpc(args)?;
                    let marker = if context.identity().is_some_and(|id| id.class == "LedgerV2") {
                        "upgraded"
                    } else if self.depth == 1 {
                        "balance"
                    } else {
                        "entries"
                    };
                    self.storage.sql(
                        "INSERT INTO entries VALUES(?1,?2)",
                        &[value.clone(), json!(marker)],
                    )?;
                    self.storage.put_json("last", &value)?;
                    if self.depth == 1 {
                        let child = get(&context, "entries/β")?;
                        child.rpc(&context, "write", rpc(value)).await?;
                    }
                    ensure!(method != "fail", "facet rollback probe");
                    Ok(Output::Rpc(rpc(Value::Null)))
                }
                Invocation::CellRpc { method, .. } if method == "large" => {
                    self.storage.sql(
                        "CREATE TABLE payload(id INTEGER PRIMARY KEY, data BLOB)",
                        &[],
                    )?;
                    self.storage.sql(
                        "WITH RECURSIVE chunks(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM chunks WHERE n<288)
                         INSERT INTO payload SELECT n, CAST(printf('%04096d',n) AS BLOB) FROM chunks", &[])?;
                    Ok(Output::Rpc(rpc(Value::Null)))
                }
                Invocation::CellRpc { method, .. } if method == "read" => {
                    let (_, rows, _) = self.storage.sql("SELECT count(*) FROM entries", &[])?;
                    let last = self.storage.get_json("last")?;
                    ensure!(
                        last.as_ref()
                            == rows[0][0]
                                .as_u64()
                                .filter(|n| *n > 0)
                                .map(|n| json!(n))
                                .as_ref()
                    );
                    Ok(Output::Rpc(rpc(rows[0][0].clone())))
                }
                Invocation::CellRpc { method, .. } if method == "read-child" && self.depth == 1 => {
                    let child = get(&context, "entries/β")?;
                    Ok(Output::Rpc(
                        child.rpc(&context, "read", rpc(Value::Null)).await?,
                    ))
                }
                _ => anyhow::bail!("invalid facet call"),
            }
        })
    }
}
