// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Bounded root observations for the console; no background fleet scan.
use super::{FleetClient, PageRequest};
use crate::event_inventory::InventoryRequest;
use crate::event_state::StateTotals;
use anyhow::{ensure, Result};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use futures_util::{stream, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Cursor {
    selector: String,
    token: String,
}

fn decode(cursor: Option<String>, selector: &str) -> Result<Option<String>> {
    cursor
        .map(|cursor| {
            ensure!(
                cursor.len() <= 16384,
                "event inventory cursor exceeds bounds"
            );
            let encoded = cursor
                .strip_prefix("events1:")
                .ok_or_else(|| anyhow::anyhow!("invalid event inventory cursor"))?;
            let bytes = URL_SAFE_NO_PAD.decode(encoded)?;
            ensure!(
                URL_SAFE_NO_PAD.encode(&bytes) == encoded,
                "noncanonical event inventory cursor"
            );
            let cursor: Cursor = serde_json::from_slice(&bytes)?;
            ensure!(
                cursor.selector == selector
                    && !cursor.token.is_empty()
                    && cursor.token.len() <= 8192,
                "event inventory cursor belongs to another fleet or prefix"
            );
            Ok(cursor.token)
        })
        .transpose()
}

/// Continuations name their phase: Raft-hosted classes first, then bucket owners.
const RAFT: &str = "raft:";
const BUCKET: &str = "bucket:";
const RAFT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RaftPosition {
    class: String,
    cells: Option<String>,
}

/// Scopes, the phase-tagged continuation, scanned entries and failed entries.
type ScopePage = (Vec<String>, Option<String>, usize, usize);

impl FleetClient {
    async fn bucket_scopes(&self, prefix: &str, token: &str, limit: usize) -> Result<ScopePage> {
        let token = (!token.is_empty()).then(|| token.to_owned());
        let page = self
            .bucket
            .common_prefixes_page(&format!("cells/{prefix}"), None, token.clone(), limit)
            .await?;
        ensure!(
            page.prefixes.len() <= limit && (page.page_token.is_none() || page.page_token != token),
            "provider exceeded inventory bounds or repeated its cursor"
        );
        let scanned = page.prefixes.len();
        let mut seen = std::collections::HashSet::new();
        let scopes = crate::cell_cli::cell_scopes_from_prefixes(page.prefixes, None, None)
            .filter(|scope| seen.insert(scope.clone()))
            .collect::<Vec<_>>();
        let failed = scanned - scopes.len();
        let next = page.page_token.map(|token| format!("{BUCKET}{token}"));
        Ok((scopes, next, scanned, failed))
    }

    /// One class's page of Raft-hosted business cells. `None` when no such
    /// class matches `prefix`, so the scan starts with bucket owners.
    async fn raft_scopes(
        &self,
        prefix: &str,
        position: Option<&str>,
        limit: usize,
    ) -> Result<Option<ScopePage>> {
        let Some(raft) = &self.raft else {
            return Ok(None);
        };
        let position: Option<RaftPosition> = position.map(serde_json::from_str).transpose()?;
        let class_filter = prefix.split_once(':').map(|(class, _)| class);
        let classes: Vec<String> = raft
            .classes(RAFT_TIMEOUT)
            .await?
            .into_iter()
            .filter(|class| {
                !crate::deploy::is_reserved_class(class)
                    && class_filter.map_or(class.starts_with(prefix), |filter| filter == class)
                    && position
                        .as_ref()
                        .is_none_or(|position| *class >= position.class)
            })
            .collect();
        let Some(class) = classes.first() else {
            return Ok(position.map(|_| (Vec::new(), Some(BUCKET.into()), 0, 0)));
        };
        let cursor = position
            .filter(|position| position.class == *class)
            .and_then(|position| position.cells);
        let page = raft
            .class_cells(
                class,
                cursor.as_deref(),
                limit.clamp(1, 256) as u16,
                RAFT_TIMEOUT,
            )
            .await?;
        let scopes: Vec<String> = page
            .scopes
            .into_iter()
            .filter(|scope| scope.starts_with(prefix))
            .collect();
        let next = match (page.next, classes.get(1)) {
            (Some(cells), _) => Some(RaftPosition {
                class: class.clone(),
                cells: Some(cells),
            }),
            (None, Some(next)) => Some(RaftPosition {
                class: next.clone(),
                cells: None,
            }),
            (None, None) => None,
        };
        let next = match next {
            Some(position) => format!("{RAFT}{}", serde_json::to_string(&position)?),
            None => BUCKET.into(),
        };
        let scanned = scopes.len();
        Ok(Some((scopes, Some(next), scanned, page.unavailable.len())))
    }

    /// One provider page, four concurrent owner probes; unavailable is never empty.
    pub async fn event_inventory_page(&self, fleet: &str, request: PageRequest) -> Result<Value> {
        let limit = request.limit()?;
        let prefix = request.prefix.unwrap_or_default();
        ensure!(
            prefix.is_empty() || cellule_logic::cell::valid_cell_scope(&prefix),
            "invalid cell prefix"
        );
        let selector = hex::encode(Sha256::digest(serde_json::to_vec(
            &json!({"fleet":fleet,"backend":format!("{:?}",self.bucket.backend),"bucket":self.bucket.name,"prefix":self.bucket.prefix,"filter":prefix}),
        )?));
        let token = decode(request.cursor, &selector)?;
        let (scopes, next_token, scanned, failed) = match token
            .as_deref()
            .and_then(|token| token.strip_prefix(BUCKET))
        {
            Some(token) => self.bucket_scopes(&prefix, token, limit).await?,
            None => {
                let raft = token.as_deref().map(|token| {
                    token
                        .strip_prefix(RAFT)
                        .ok_or_else(|| anyhow::anyhow!("invalid event inventory cursor"))
                });
                match self.raft_scopes(&prefix, raft.transpose()?, limit).await? {
                    Some(page) => page,
                    None => self.bucket_scopes(&prefix, "", limit).await?,
                }
            }
        };
        let mut totals = StateTotals::default();
        totals.failed += failed;
        let mut probes = stream::iter(scopes.into_iter().map(|scope| async move {
            let observation = async {
                let descriptor = self
                    .event_inventory(&scope, InventoryRequest::Describe)
                    .await?;
                let state = self.cell_event_state(&scope).await?;
                Ok::<_, anyhow::Error>((descriptor, state))
            }
            .await;
            (scope, observation)
        }))
        .buffered(4);
        let mut records = Vec::new();
        while let Some((scope, result)) = probes.next().await {
            match result {
                Ok((descriptor, state)) => match totals.add(&state, &scope) {
                    Ok(()) => records.push(json!({"scope":scope,"status":"observed","inventory":descriptor,"state":state})),
                    Err(_) => { totals.failed += 1; records.push(json!({"scope":scope,"status":"unavailable"})); }
                },
                Err(_) => { totals.failed += 1; records.push(json!({"scope":scope,"status":"unavailable"})); }
            }
        }
        let next = next_token
            .map(|token| -> Result<String> {
                Ok(format!(
                    "events1:{}",
                    URL_SAFE_NO_PAD.encode(serde_json::to_vec(&Cursor { selector, token })?)
                ))
            })
            .transpose()?;
        Ok(
            json!({"records":records,"next":next,"scanned_prefixes":scanned,"complete_probes":totals.failed==0,"totals":totals.json(false)}),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn console_inventory_continuation_pins_fleet_and_filter() -> Result<()> {
        let cursor = format!(
            "events1:{}",
            URL_SAFE_NO_PAD.encode(serde_json::to_vec(&Cursor {
                selector: "fleet-a/order".into(),
                token: "provider-token".into()
            })?)
        );
        assert_eq!(
            decode(Some(cursor.clone()), "fleet-a/order")?,
            Some("provider-token".into())
        );
        assert!(decode(Some(cursor.clone()), "fleet-b/order").is_err());
        assert!(decode(Some(cursor), "fleet-a/account").is_err());
        assert!(decode(Some("census1:other".into()), "fleet-a/order").is_err());
        Ok(())
    }
}
