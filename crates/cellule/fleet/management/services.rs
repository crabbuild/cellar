// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Opt-in, fleet-scoped telemetry. Observations never participate in routing.
use super::{FleetClient, Page, PageRequest};
use crate::{discovery::routing::Counters, sdk::Cellule};
use anyhow::{ensure, Context, Result};
use futures_util::{stream, StreamExt};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

const PREFIX: &str = "fleet/service-observations-v1/";
const MAX_BYTES: usize = 96 * 1024;

#[derive(Serialize, Deserialize)]
pub(crate) struct ServiceInstance {
    pub service: String,
    pub ready: bool,
}

/// One application's declared edges and local admission state. No endpoint,
/// credential, business identifier or instance name is included.
#[derive(Serialize, Deserialize)]
pub struct ServiceObservation {
    pub(crate) namespace: String,
    pub(crate) managed: bool,
    pub(crate) instances: Vec<ServiceInstance>,
    pub(crate) dependencies: BTreeMap<String, Option<Counters>>,
}

/// The store's modification time is advisory and travels with the exact report.
#[derive(Serialize)]
pub struct ServiceReport {
    pub reporter: String,
    pub updated_ms: i64,
    pub stale: bool,
    pub observation: ServiceObservation,
}

fn valid(label: &str) -> bool {
    (1..=63).contains(&label.len())
        && label
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
}

impl ServiceObservation {
    fn validate(&self) -> Result<()> {
        ensure!(
            valid(&self.namespace)
                && (1..=256).contains(&self.instances.len())
                && self.instances.iter().all(|i| valid(&i.service))
                && self.dependencies.len() <= 256
                && self.dependencies.keys().all(|label| valid(label)),
            "invalid service observation"
        );
        Ok(())
    }
}

impl FleetClient {
    /// Publish once from the owning host. Use a distinct, stable, non-secret
    /// reporter label per application and refresh within 60 seconds. A failed
    /// diagnostic write must never change service admission.
    pub async fn report_services(&self, reporter: &str, app: &Cellule) -> Result<()> {
        ensure!(valid(reporter), "invalid service reporter");
        let observation = app.observation();
        observation.validate()?;
        let bytes = serde_json::to_vec(&observation)?;
        ensure!(bytes.len() <= MAX_BYTES, "service observation too large");
        self.bucket.put(&format!("{PREFIX}{reporter}"), bytes).await
    }

    /// Read a bounded page. Missing or malformed reports produce a partial
    /// view. They cannot make other reporters appear healthy or unavailable.
    pub async fn service_topology(&self, page: PageRequest) -> Result<Page<ServiceReport>> {
        let limit = page.limit()?;
        ensure!(page.prefix.is_none(), "unsupported service prefix");
        let after = page
            .cursor
            .as_deref()
            .map(|cursor| {
                ensure!(valid(cursor), "invalid service cursor");
                Ok::<_, anyhow::Error>(format!("{PREFIX}{cursor}"))
            })
            .transpose()?;
        let listing = self
            .bucket
            .list_page(PREFIX, after.as_deref(), limit, None)
            .await?;
        let next = listing
            .cursor
            .filter(|_| listing.truncated)
            .map(|key| {
                key.strip_prefix(PREFIX)
                    .filter(|v| valid(v))
                    .map(str::to_owned)
                    .context("invalid service continuation")
            })
            .transpose()?;
        let mut reports = stream::iter(listing.objects)
            .map(|entry| async move {
                let reporter = entry
                    .key
                    .strip_prefix(PREFIX)
                    .filter(|v| valid(v))
                    .context("invalid reporter")?;
                let (bytes, _, updated_ms) = self
                    .bucket
                    .get_bounded_with_time(&entry.key, MAX_BYTES)
                    .await?
                    .context("missing service report")?;
                let observation: ServiceObservation = serde_json::from_slice(&bytes)?;
                observation.validate()?;
                let age = crate::asyncrt::wall_ms().saturating_sub(updated_ms);
                Ok::<_, anyhow::Error>(ServiceReport {
                    reporter: reporter.to_owned(),
                    updated_ms,
                    stale: !(-5000..60000).contains(&age),
                    observation,
                })
            })
            .buffered(8);
        let mut items = Vec::new();
        let mut warnings = Vec::new();
        while let Some(result) = reports.next().await {
            match result {
                Ok(report) => items.push(report),
                Err(_) if warnings.is_empty() => {
                    warnings.push("Some service reports could not be read".into())
                }
                Err(_) => {}
            }
        }
        Ok(Page::new(items, next, warnings))
    }
}
