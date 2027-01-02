// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! An application index committed by the publication CAS. Neither the
//! index nor a watch result is authority to use a selected instance.
use super::service_batches::relay as service_relay;
use super::*;
use cellule_logic::consensus::{NodeId, ProposalId};
use std::collections::BTreeMap;

type Candidates = BTreeMap<NodeId, ProposalId>;
type Candidate = (NodeId, ProposalId);

const PAGE: usize = 64;
const ATTEMPTS: usize = 8;
const WATCH_LIMIT: usize = 1024;

fn initial_key(observer: Option<NodeId>) -> [u8; 16] {
    observer.map_or_else(
        || {
            let mut key = [0; 16];
            rand::RngCore::fill_bytes(&mut crate::asyncrt::rng("service-selection"), &mut key);
            key
        },
        |node| node.bytes(),
    )
}

#[cfg(test)]
#[path = "service_names_tests.rs"]
mod tests;

/// Only the current immutable name page and enough lookahead for one dial.
/// A new root discards every cached boot. The last node is only a seek key.
#[derive(Default)]
pub(crate) struct ServiceSelection {
    // A retained page can suggest the next node, never authorize a dial.
    // Check its global name index in the first exact pre-dial observation.
    source: Option<Source>,
    revision: u64,
    root: Option<[u8; 32]>,
    seek: Option<[u8; 16]>,
    page: Vec<Candidate>,
    offset: usize,
    remaining: usize,
    complete: bool,
}

struct Source {
    names: [u8; 32],
    generation: u64,
    caller: u64,
}

fn candidate(entry: FleetEntry) -> Result<Candidate> {
    let bad = || FleetCatalogError::Corrupt("service candidate");
    let mut id = [0; 16];
    hex::decode_to_slice(&entry.key, &mut id).map_err(|_| bad())?;
    if hex::encode(id) != entry.key {
        return Err(bad());
    }
    Ok((
        NodeId::new(id).map_err(|_| bad())?,
        ProposalId::new(entry.value.try_into().map_err(|_| bad())?).map_err(|_| bad())?,
    ))
}

impl ServiceSelection {
    pub(crate) async fn hint(
        &mut self,
        catalog: &FleetCatalog,
        caller: u64,
        timeout: Duration,
    ) -> Result<Option<([u8; 32], Vec<Candidate>)>> {
        let Some(source) = self.source.as_ref() else {
            return Ok(None);
        };
        let policy = catalog.service_read_status();
        if !matches!(
            policy.mode,
            FleetServiceReadMode::Configured | FleetServiceReadMode::Granted
        ) || source.generation != policy.generation
            || source.caller != caller
        {
            return Ok(None);
        }
        let names = source.names;
        if let Some(choices) = self.next_choices() {
            return Ok(Some((names, choices)));
        }
        // Only advance an already bound cursor. The immutable name root
        // belongs to this exact global index. A cold, changed or expired
        // cut still takes the independent pin/head selection path.
        if policy.mode != FleetServiceReadMode::Granted
            || catalog.inner.heartbeat_io.relay.is_some()
        {
            return Ok(None);
        }
        let Some(cut) = catalog.cached_service_page_cut(policy.generation)? else {
            return Ok(None);
        };
        if cut.revision() < self.revision || cut.head.service_names != Some(names) {
            return Ok(None);
        }
        let root = self
            .root
            .ok_or(FleetCatalogError::Corrupt("service selection root"))?;
        let choices = catalog
            .run(
                timeout,
                cut.with_service_pages(self.select(catalog, root, cut.discovery_service_count())),
            )
            .await?;
        if catalog.service_read_status().generation != policy.generation {
            return Err(FleetCatalogError::Conflict);
        }
        self.revision = cut.revision();
        // The normal exact observation must still verify this index before TLS,
        // even if the grant expired or the service changed while scanning.
        Ok(Some((names, choices)))
    }

    // The position and admission budget remain at the caller. Even the
    // first choice of a remotely fetched page must prove its index before TLS.
    pub(crate) async fn relay_hint(
        &mut self,
        catalog: &FleetCatalog,
        capability: [u8; 32],
        observer: Option<NodeId>,
        caller: u64,
    ) -> Result<Option<([u8; 32], Vec<Candidate>)>> {
        let Some(relay) = &catalog.inner.heartbeat_io.relay else {
            return Ok(None);
        };
        let policy = catalog.service_read_status();
        if policy.mode != FleetServiceReadMode::Granted {
            return Ok(None);
        }
        let after = self.seek.unwrap_or_else(|| initial_key(observer));
        let Some(page) = relay.page(catalog, capability, after).await? else {
            return Ok(None);
        };
        if catalog.service_read_status().generation != policy.generation {
            return Err(FleetCatalogError::Conflict);
        }
        self.install_relay_page(page, policy.generation, caller)
            .map(Some)
    }

    fn install_relay_page(
        &mut self,
        page: service_relay::Page,
        generation: u64,
        caller: u64,
    ) -> Result<([u8; 32], Vec<Candidate>)> {
        if page.revision < self.revision {
            return Err(FleetCatalogError::Conflict);
        }
        let invalid = || FleetCatalogError::Corrupt("service relay page");
        let size = page.members.len();
        if !(1..=PAGE).contains(&page.remaining)
            || size > page.remaining + ATTEMPTS - 1
            || (page.complete && size != page.remaining)
            // A 65–70 entry roster can wrap during the seven-entry
            // lookahead. The cursor cycles through the unique prefix.
            || (!page.complete && size < (page.remaining + ATTEMPTS - 1).min(PAGE+1))
            || page.revision == 0
            || page.index == [0; 32]
            || page.root == [0; 32]
        {
            return Err(invalid());
        }
        let mut seen = std::collections::BTreeSet::new();
        let candidates = page
            .members
            .into_iter()
            .map(|(node, boot)| {
                if !seen.insert(node) {
                    return Err(invalid());
                }
                Ok((
                    NodeId::new(node).map_err(|_| invalid())?,
                    ProposalId::new(boot).map_err(|_| invalid())?,
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        self.page = candidates;
        self.offset = 0;
        self.remaining = page.remaining;
        self.complete = page.complete;
        self.root = Some(page.root);
        self.revision = page.revision;
        self.source = Some(Source {
            names: page.index,
            generation,
            caller,
        });
        Ok((page.index, self.next_choices().ok_or_else(invalid)?))
    }

    fn next_choices(&mut self) -> Option<Vec<Candidate>> {
        if self.complete && self.remaining == 0 {
            self.offset = 0;
            self.remaining = self.page.len();
        }
        if self.remaining == 0 {
            return None;
        }
        let choices = self
            .page
            .iter()
            .cycle()
            .skip(self.offset)
            .take(ATTEMPTS.min(self.page.len()))
            .copied()
            .collect();
        self.seek = Some(self.page[self.offset].0.bytes());
        self.offset += 1;
        self.remaining -= 1;
        Some(choices)
    }

    async fn select(
        &mut self,
        catalog: &FleetCatalog,
        root: [u8; 32],
        total: u32,
    ) -> Result<Vec<Candidate>> {
        if self.root == Some(root) && self.page.len() > total as usize {
            return Err(FleetCatalogError::Corrupt("service selection count"));
        }
        if self.root != Some(root) || (self.remaining == 0 && !self.complete) {
            let seek = self
                .seek
                .map(|key| FleetCursor::after(Some(root), hex::encode(key)))
                .transpose()?;
            let scan = |after: Option<FleetCursor>, limit| async move {
                catalog
                    .inner
                    .scan(Some(root), after.as_ref(), limit)
                    .await?
                    .entries
                    .into_iter()
                    .map(candidate)
                    .collect::<Result<Vec<_>>>()
            };
            let mut from_start = seek.is_none();
            let mut page = scan(seek, PAGE + ATTEMPTS - 1).await?;
            if page.is_empty() && self.seek.is_some() {
                page = scan(None, PAGE + ATTEMPTS - 1).await?;
                from_start = true;
            }
            let mut remaining = page.len().min(PAGE);
            if remaining == 0 || page.len() > total as usize {
                return Err(FleetCatalogError::Corrupt("service selection page"));
            }
            let mut complete = from_start && page.len() <= PAGE;
            if !from_start && page.len() < remaining + ATTEMPTS - 1 {
                // A seek can split even a tiny roster. A repeated first
                // entry proves the suffix and prefix cover the entire name.
                // Otherwise keep just enough lookahead for the last dial.
                let needed = remaining + ATTEMPTS - 1 - page.len();
                let probe = needed.max((PAGE + 1).saturating_sub(page.len()));
                let prefix = scan(None, probe).await?;
                let overlap = prefix.iter().position(|entry| entry.0 == page[0].0);
                let unique = overlap.unwrap_or(prefix.len());
                if overlap.is_some() && page.len() + unique <= PAGE {
                    page.extend_from_slice(&prefix[..unique]);
                    remaining = page.len();
                    complete = true;
                } else {
                    page.extend_from_slice(&prefix[..needed.min(unique)]);
                }
            }
            if page.len() > total as usize {
                return Err(FleetCatalogError::Corrupt("service selection count"));
            }
            self.root = Some(root);
            self.complete = complete;
            self.page = page;
            self.offset = 0;
            self.remaining = remaining;
        }
        self.next_choices()
            .ok_or(FleetCatalogError::Corrupt("empty service selection"))
    }
}

impl FleetCatalog {
    pub(super) async fn relay_page(
        &self,
        cut: &FleetSnapshot,
        capability: [u8; 32],
        after: [u8; 16],
    ) -> Result<Option<service_relay::Page>> {
        cut.with_service_pages(async {
            let Some(root) = self.name_root(&cut.head, &hex::encode(capability)).await? else {
                return Ok(None);
            };
            let mut selection = ServiceSelection {
                seek: Some(after),
                ..Default::default()
            };
            selection
                .select(self, root, cut.discovery_service_count())
                .await?;
            // select consumed exactly the first choice. The caller will do
            // its own consumption after validating and installing the page.
            Ok(Some(service_relay::Page {
                revision: cut.revision(),
                index: cut
                    .head
                    .service_names
                    .ok_or(FleetCatalogError::Corrupt("service index"))?,
                root,
                members: selection
                    .page
                    .into_iter()
                    .map(|(node, boot)| (node.bytes(), boot.bytes()))
                    .collect(),
                remaining: selection.remaining + 1,
                complete: selection.complete,
            }))
        })
        .await
    }

    pub(crate) async fn select_service_candidates(
        &self,
        capability: [u8; 32],
        selection: &tokio::sync::Mutex<ServiceSelection>,
        observer: Option<NodeId>,
        caller: u64,
        timeout: Duration,
    ) -> Result<Vec<Candidate>> {
        let generation = self.service_read_status().generation;
        self.run(timeout, async {
            let cut = self.inner.current().await?;
            cut.with_service_pages(async {
                let root = self.name_root(&cut.head, &hex::encode(capability)).await?;
                let mut selection = selection.lock().await;
                // Concurrent independent reads can finish out of order. Do
                // not rewind a cursor or restore a withdrawn publication.
                if cut.revision() < selection.revision {
                    return Err(FleetCatalogError::Conflict);
                }
                selection.revision = cut.revision();
                selection.source = None;
                let Some(root) = root else {
                    return Ok(Vec::new());
                };
                if selection.root.is_none() {
                    // The index hashes the seek key. Standalone callers have
                    // no observer ID and would otherwise start on the same
                    // instance. The random key is never a dial candidate.
                    selection.seek = Some(initial_key(observer));
                }
                let choices = selection
                    .select(self, root, cut.discovery_service_count())
                    .await?;
                selection.source = cut.head.service_names.map(|names| Source {
                    names,
                    generation,
                    caller,
                });
                Ok(choices)
            })
            .await
        })
        .await
    }

    async fn name_root(&self, head: &Head, key: &str) -> Result<Option<[u8; 32]>> {
        let Some(bytes) = self.inner.lookup(head.service_names, key).await? else {
            return Ok(None);
        };
        let bad = || FleetCatalogError::Corrupt("service name root");
        let root: [u8; 32] = bytes.try_into().map_err(|_| bad())?;
        if root == [0; 32] {
            return Err(bad());
        }
        Ok(Some(root))
    }

    pub(super) async fn index_service(
        &self,
        next: &mut Head,
        capability: [u8; 32],
        node: &str,
        boot: Option<[u8; 16]>,
    ) -> Result<()> {
        let key = hex::encode(capability);
        let root = self.name_root(next, &key).await?;
        let updated = self
            .inner
            .update(root, node, boot.map(|b| b.to_vec()), 0)
            .await?;
        next.service_names = self
            .inner
            .update(next.service_names, &key, updated.map(|r| r.to_vec()), 0)
            .await?;
        Ok(())
    }

    pub(crate) async fn service_candidates(
        &self,
        capability: [u8; 32],
        timeout: Duration,
        partition: (u16, u16),
        previous: Option<([u8; 32], &Candidates)>,
    ) -> Result<(u64, [u8; 32], Candidates)> {
        self.run(timeout, async {
            let cut = self.inner.current().await?;
            cut.with_service_pages(async {
                let root = self.name_root(&cut.head, &hex::encode(capability)).await?;
                let revision = root.unwrap_or_default();
                let total = cut.discovery_service_count();
                let candidates = match previous {
                    Some((prior, rows)) if prior == revision && rows.len() <= total as usize => {
                        rows.clone()
                    }
                    _ => self.watch_candidates(root, total, partition).await?,
                };
                Ok((cut.revision(), revision, candidates))
            })
            .await
        })
        .await
    }

    // Seek directly to the lower hash bound. Read at most one page beyond
    // this watch's interval, even for names much larger than the watch cap.
    async fn watch_candidates(
        &self,
        root: Option<[u8; 32]>,
        total: u32,
        (index, count): (u16, u16),
    ) -> Result<Candidates> {
        let mut candidates = Candidates::new();
        let bad = || FleetCatalogError::Corrupt("service candidate");
        if !count.is_power_of_two() || index >= count {
            return Err(bad());
        }
        let width = 65536 / u32::from(count);
        let start = u32::from(index) * width;
        if let Some(root) = root {
            let mut cursor = (start > 0).then(|| FleetCursor::before_prefix(root, start as u16));
            'scan: loop {
                let page = self.inner.scan(Some(root), cursor.as_ref(), PAGE).await?;
                if page.entries.is_empty() && (cursor.is_none() || page.next.is_some()) {
                    return Err(bad());
                }
                for entry in page.entries {
                    if u32::from(entry.hash_prefix()) >= start + width {
                        break 'scan;
                    }
                    if candidates.len() == WATCH_LIMIT {
                        return Err(FleetCatalogError::Limit);
                    }
                    let (node, boot) = candidate(entry)?;
                    if candidates.insert(node, boot).is_some() {
                        return Err(bad());
                    }
                }
                cursor = page.next;
                if cursor.is_none() {
                    break;
                }
            }
        }
        if candidates.len() > total as usize {
            return Err(bad());
        }
        Ok(candidates)
    }
}
