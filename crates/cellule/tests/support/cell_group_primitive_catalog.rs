// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Case 5's EventStream catalog on the signed operator path.
//!
//! The driver sends a voter's peer listener the requests that
//! `FleetClient::event_resources` and `FleetClient::event_retirement_proof`
//! send, and decodes every reply into the SDK's catalog types. It pages the
//! first resource's catalog while the resource is active, retires the
//! resource through the SDK path, then pages the catalog again and reads the
//! resource's terminal retirement proof. A namespace the SDK refuses is
//! refused at the node too.
#![allow(clippy::disallowed_methods)] // Outer fixture deadlines run outside all voters.

use super::{
    evidence::OutcomeKind,
    primitive_driver::{Deployment, FamilyDriver, Faults, Path, Phase, Record},
    primitive_events::{identity, send, Records},
};
use anyhow::{ensure, Context as _, Result};
use cellule::sdk::event_stream::{
    CatalogEntry, CatalogListOptions, CatalogNamespace, CatalogPage, CatalogState, Resource,
    RetirementProof,
};
use futures_util::future::BoxFuture;
use serde_json::{json, Value};
use std::time::{Duration, Instant};

const NAMESPACE: &[&str] = &[
    "cellule::sdk::event_stream::CatalogNamespace",
    "cellule::sdk::event_stream::CatalogNamespace::validate",
    // Requests address the catalog cell by its reserved class.
    "cellule::sdk::EVENT_CATALOG_CLASS",
];
const PAGE: &[&str] = &[
    "cellule::sdk::event_stream::CatalogEntry",
    "cellule::sdk::event_stream::CatalogListOptions",
    "cellule::sdk::event_stream::CatalogPage",
    "cellule::sdk::event_stream::CatalogState",
];
const PROOF: &[&str] = &["cellule::sdk::event_stream::RetirementProof"];
const SETTLE: Duration = Duration::from_secs(60);
const POLL: Duration = Duration::from_millis(500);

/// The first resource, as examples/primitive-coverage declares it.
fn resource() -> Resource {
    Resource {
        tenant: "primitive".into(),
        application: "notes-0".into(),
        id: "00000000000000000000000000000001".into(),
        name: "notes".into(),
        family: "primitive-notes".into(),
    }
}

fn namespace(resource: &Resource) -> CatalogNamespace {
    CatalogNamespace {
        tenant: resource.tenant.clone(),
        application: resource.application.clone(),
    }
}

/// The catalog cell the node derives for `namespace`, without validating it.
fn scope(namespace: &CatalogNamespace) -> Result<String> {
    let name = serde_json::to_string(&(&namespace.tenant, &namespace.application))?;
    let id = cellule_native::cell_id::for_name("cells:v1:event-catalog:__EventCatalog", &name);
    Ok(format!(
        "{}:{}",
        cellule::deploy::EVENT_CATALOG_CLASS,
        cellule_native::cell_id::encode_hex(&id)
    ))
}

/// The list request `FleetClient::event_resources` builds from its options.
fn list(namespace: &CatalogNamespace, options: &CatalogListOptions) -> Value {
    json!({"namespace": namespace, "cursor": options.cursor, "limit": options.max_records})
}

fn lower_hex(text: &str, len: usize) -> bool {
    text.len() == len
        && text
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

/// Send `body` to `namespace`'s catalog through `slot` and return its result,
/// refusing an error envelope as the fleet operator client does.
async fn call(
    deployment: &Deployment,
    slot: usize,
    namespace: &CatalogNamespace,
    body: &Value,
) -> Result<Value> {
    let (status, text) = deployment
        .operator()?
        .catalog(deployment, slot, &scope(namespace)?, body)
        .await?;
    ensure!(
        status == 200,
        "catalog operator through slot {slot}: {status} {text}"
    );
    let reply: Value = serde_json::from_str(&text)?;
    reply
        .get("result")
        .cloned()
        .with_context(|| format!("catalog reply without a result: {text}"))
}

/// Page `namespace` through `slot` until its one row is in a `done` state.
async fn settled(
    deployment: &Deployment,
    slot: usize,
    namespace: &CatalogNamespace,
    done: impl Fn(&CatalogState) -> bool,
) -> Result<CatalogPage> {
    let options = CatalogListOptions {
        cursor: None,
        max_records: 1,
    };
    let deadline = Instant::now() + SETTLE;
    loop {
        let page: CatalogPage = serde_json::from_value(
            call(deployment, slot, namespace, &list(namespace, &options)).await?,
        )?;
        let rows: &[CatalogEntry] = &page.records;
        if rows.len() == 1 && done(&rows[0].state) {
            return Ok(page);
        }
        ensure!(
            Instant::now() < deadline,
            "catalog {} did not settle: {page:?}",
            namespace.application
        );
        tokio::time::sleep(POLL).await;
    }
}

/// The typed page as JSON. Before the driver retires the resource, the row
/// carries the activation's operation, which only the catalog knows.
fn summary(page: &CatalogPage, retired: bool) -> Result<Value> {
    let mut value = serde_json::to_value(page)?;
    if !retired {
        for record in value["records"].as_array_mut().context("catalog rows")? {
            record["operation"] = json!(record["operation"]
                .as_str()
                .is_some_and(|id| lower_hex(id, 32)));
        }
    }
    Ok(value)
}

#[derive(Default)]
pub struct Catalog {
    records: Records,
}

impl Catalog {
    async fn baseline(&mut self, deployment: &Deployment) -> Result<()> {
        let resource = resource();
        let accepted = namespace(&resource);
        let refused = CatalogNamespace {
            tenant: String::new(),
            application: accepted.application.clone(),
        };
        // The node checks the command's own namespace before it dispatches,
        // so the SDK's refusal and the node's are the same verdict.
        let options = CatalogListOptions {
            cursor: None,
            max_records: 1,
        };
        let (status, body) = deployment
            .operator()?
            .catalog(deployment, 0, &scope(&refused)?, &list(&refused, &options))
            .await?;
        let expected = json!({
            "accepted": true,
            "refused": "invalid catalog tenant",
            "node": {"status": 400, "body": "command names another catalog"},
        });
        let actual = json!({
            "accepted": accepted.validate().is_ok(),
            "refused": refused.validate().err().map(|error| error.to_string()),
            "node": {"status": status, "body": body},
        });
        self.records.push(
            Path::Admin,
            NAMESPACE,
            "namespace",
            OutcomeKind::Observed,
            (&expected, &actual),
            "none",
        )?;

        let page = settled(deployment, 1, &accepted, |state| {
            matches!(state, CatalogState::Active)
        })
        .await?;
        let expected = json!({
            "namespace": accepted,
            "records": [{"resource": resource, "state": "active", "operation": true,
                         "accepted_revision": "1", "desired_revision": null}],
            "cursor": null,
        });
        self.records.push(
            Path::Admin,
            PAGE,
            "active",
            OutcomeKind::Observed,
            (&expected, &summary(&page, false)?),
            "none",
        )
    }

    /// Retire the resource through the SDK path, then read its tombstone and
    /// terminal proof, which both name the retirement's operation.
    async fn reconcile(&mut self, deployment: &Deployment) -> Result<()> {
        let resource = resource();
        let namespace = namespace(&resource);
        let operation = identity()?;
        let fields = json!({"id": operation, "revision": 1});
        let retire = send(deployment, 0, Path::Sdk, "stream-retire", fields).await?;
        ensure!(
            matches!(retire["state"].as_str(), Some("retiring" | "deleted"))
                && retire["last_error"].is_null(),
            "the SDK path did not accept the retirement: {retire}"
        );
        let page = settled(deployment, 2, &namespace, |state| {
            matches!(state, CatalogState::Deleted)
        })
        .await?;
        let expected = json!({
            "namespace": namespace,
            "records": [{"resource": resource, "state": "deleted", "operation": operation,
                         "accepted_revision": "1", "desired_revision": null}],
            "cursor": null,
        });
        self.records.push(
            Path::Admin,
            PAGE,
            "deleted",
            OutcomeKind::Observed,
            (&expected, &summary(&page, true)?),
            "none",
        )?;

        let request = json!({"namespace": namespace, "cursor": null, "limit": 1, "retired_resource": resource});
        let proof: RetirementProof =
            serde_json::from_value(call(deployment, 1, &namespace, &request).await?)?;
        let mut actual = serde_json::to_value(&proof)?;
        actual["digest"] = json!(lower_hex(&proof.digest, 64));
        let expected = json!({"resource": resource, "state": "deleted", "operation": operation,
                              "digest": true, "revision": "1"});
        self.records.push(
            Path::Admin,
            PROOF,
            "proof",
            OutcomeKind::Observed,
            (&expected, &actual),
            "none",
        )
    }
}

impl FamilyDriver for Catalog {
    fn entries(&self) -> &'static [&'static str] {
        &["event-catalog"]
    }

    fn coverage(&self) -> Vec<(&'static str, Vec<Path>)> {
        [NAMESPACE, PAGE, PROOF]
            .concat()
            .into_iter()
            .map(|symbol| (symbol, vec![Path::Admin]))
            .collect()
    }

    fn prepare<'a>(&'a mut self, deployment: &'a Deployment) -> BoxFuture<'a, Result<()>> {
        Box::pin(deployment.enroll_probes(Duration::from_secs(30)))
    }

    fn phase<'a>(
        &'a mut self,
        phase: Phase,
        deployment: &'a Deployment,
        _faults: &'a mut Faults,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            match phase {
                Phase::Baseline => self.baseline(deployment).await,
                // A catalog read acknowledges no mutation, so the entry's
                // retry cells carry no reply to lose.
                Phase::LoseReplies { leader: None } => Ok(()),
                Phase::Reconcile { joined: None } => self.reconcile(deployment).await,
                // The runner schedules this entry's retry cells only.
                phase => anyhow::bail!("the catalog driver has no {phase:?} step"),
            }
        })
    }

    fn records(&mut self, path: Path) -> Result<Vec<Record>> {
        ensure!(path == Path::Admin, "catalog reads use the operator path");
        self.records.take(path)
    }
}
