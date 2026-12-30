// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Descriptive topology inventory for operator views. Catalog rows are rooted
//! intent; live samples come only from replicas hosted by the observer node
//! and grant no quorum, health or placement authority.
use super::*;
use crate::raft::fleet_catalog::{
    FleetHistoryState, FleetHistoryView, FleetMemberView, FleetNodeState, FleetReplicaSeparation,
    MAX_TOPOLOGY_HISTORIES,
};
use crate::raft::hosting::{RaftCellsOperator, RaftReplicaRole};
use serde::{Deserialize, Serialize};

const SAMPLE_TIMEOUT: Duration = Duration::from_millis(250);

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RaftFleetInventory {
    pub catalog_id: String,
    pub observed_revision: u64,
    /// `nodes` or `physical_hosts`: the failure domain voters must not share.
    pub replica_separation: String,
    pub namespaces: Vec<RaftFleetNamespaceRow>,
    pub nodes: Vec<RaftFleetNodeRow>,
    pub groups: Vec<RaftFleetGroupRow>,
    /// More group histories exist than this response lists.
    pub truncated: bool,
    /// Whether this server can sample its locally hosted replicas.
    pub live_samples: bool,
    /// The park that holds the fleet's disruption slot. Until it settles, the
    /// fleet refuses other disruptive operations.
    pub pending_park: Option<RaftFleetPendingPark>,
    /// Planned maintenance that has neither completed nor been cancelled.
    pub pending_maintenance: Option<RaftFleetPendingMaintenance>,
}

/// Open maintenance. Its steps and its cancellation take this operation ID; a
/// node's `operation` names the controller's run of it instead. A stop names
/// this process, which the node may no longer run. It stays `requested` until a
/// maintenance service picks it up.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RaftFleetPendingMaintenance {
    pub node_id: String,
    pub operation_id: String,
    pub principal: String,
    pub process: String,
    pub phase: RaftFleetMaintenancePhase,
}

/// A park that has not settled, with the fields that only its request held.
/// Waking the group takes them unchanged, from the same principal.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RaftFleetPendingPark {
    pub namespace_id: String,
    pub group: RaftFleetTransitionGroup,
    pub operation_id: String,
    pub request_id: String,
    pub expected_revision: u64,
    pub principal: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RaftFleetNamespaceRow {
    pub namespace_id: String,
    pub class: String,
    pub schema_digest: String,
    /// The server holds a management handle for this namespace.
    pub managed: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RaftFleetNodeRow {
    pub node: String,
    pub disk: String,
    pub physical_host: String,
    pub label: String,
    pub server_name: String,
    pub state: FleetNodeState,
    pub epoch: u64,
    pub operation: Option<String>,
    pub process: Option<String>,
    pub isolated: bool,
    /// Whether the capacity attestation still speaks for this boot. A node
    /// that restarted keeps its state and takes no replica until it is
    /// qualified again.
    pub qualified: bool,
    /// Catalog voter memberships in live or reserved histories.
    pub voters: u32,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RaftFleetGroupRow {
    pub cluster: String,
    pub namespace_id: String,
    pub group: String,
    pub incarnation: String,
    /// Inclusive lower cell; `None` is negative infinity.
    pub lower: Option<String>,
    /// Exclusive upper cell; `None` is positive infinity.
    pub upper: Option<String>,
    pub epoch: u64,
    /// `reserved`, `live`, `retired` or `cancelled`.
    pub state: String,
    /// Operation that retired or cancelled the history.
    pub closed_by: Option<String>,
    pub managed: bool,
    pub replicas: Vec<RaftFleetReplicaRow>,
    pub local: Option<RaftFleetGroupSample>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RaftFleetReplicaRow {
    pub member: u64,
    pub node: String,
    pub voter: bool,
    /// Leader-reported match index, present only when the observer leads.
    pub matched: Option<u64>,
    pub recent_active: Option<bool>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RaftFleetGroupSample {
    pub member: u64,
    /// `leader`, `voter`, `learner`, `removed` or `unknown`.
    pub role: String,
    pub term: u64,
    pub leader: Option<u64>,
    pub ready: bool,
    pub applied: u64,
    pub committed: u64,
    pub persisted: u64,
    pub membership_revision: u64,
    pub retained_entries: u64,
    pub cells: u32,
    pub logical_bytes: Option<u64>,
    pub largest_cell: Option<String>,
    pub largest_cell_bytes: Option<u64>,
    pub hot_cell: Option<String>,
    pub archive_lag_entries: Option<u64>,
}

/// Applied cells of one live group, read from this server's local replica.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RaftFleetCellPage {
    pub namespace_id: String,
    pub group: String,
    pub incarnation: String,
    /// This server's replica role for the group.
    pub role: String,
    /// The local applied index this page was read at.
    pub applied: u64,
    /// Applied cells in the group.
    pub cells: u32,
    pub start: u32,
    /// Rank of the next page, absent after the last cell.
    pub next: Option<u32>,
    pub items: Vec<RaftFleetCellRow>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RaftFleetCellRow {
    pub cell: String,
    pub sequence: u64,
    pub logical_bytes: u64,
    pub last_mutation_term: u64,
    pub last_mutation_index: u64,
}

/// Applied cell scopes of one class across its live groups.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RaftFleetClassCells {
    pub scopes: Vec<String>,
    /// Opaque continuation, absent after the class's last live group.
    pub next: Option<String>,
    /// Live groups of the class this server could not list.
    pub unavailable: Vec<String>,
}

/// Largest cell page one request may list.
const MAX_CELL_PAGE: u16 = 256;

impl RaftFleetControl {
    /// List up to `limit` applied cells of one live catalog group from rank
    /// `start`, as this server's local replica applied them. A group this
    /// server does not host is unavailable here rather than empty.
    pub async fn cells(
        &self,
        group: &str,
        start: u32,
        limit: u16,
        timeout: Duration,
    ) -> Result<RaftFleetCellPage> {
        self.observe(timeout, |timeout| {
            self.cells_once(group, start, limit, timeout)
        })
        .await
    }

    async fn cells_once(
        &self,
        group: &str,
        start: u32,
        limit: u16,
        timeout: Duration,
    ) -> Result<RaftFleetCellPage> {
        if !(1..=MAX_CELL_PAGE).contains(&limit) {
            return Err(RaftFleetFailure::invalid("cell limit must be 1–256"));
        }
        let turn = Turn::new(&self.domain, timeout)?;
        let snapshot = self.catalog.read(turn.remaining()?).await?;
        let view = self
            .catalog
            .topology_view(&snapshot, MAX_TOPOLOGY_HISTORIES, turn.remaining()?)
            .await?;
        let history = view
            .histories
            .iter()
            .find(|h| {
                h.state == FleetHistoryState::Live && hex::encode(h.scope.group.bytes()) == group
            })
            .ok_or_else(|| RaftFleetFailure::invalid("no live group has this ID"))?;
        let observer = self
            .node_observer
            .as_ref()
            .ok_or_else(|| RaftFleetFailure::unavailable("this server hosts no replicas"))?;
        let handle = RaftCellsOperator::new(observer)
            .group(history.scope)
            .map_err(|_| {
                RaftFleetFailure::unavailable("this server hosts no replica of the group")
            })?;
        let observed = handle
            .observe(turn.remaining()?.min(SAMPLE_TIMEOUT))
            .await
            .map_err(|e| RaftFleetFailure::unavailable(&format!("replica observation: {e}")))?;
        let page = handle
            .list_cells(start, limit, turn.remaining()?)
            .await
            .map_err(|e| RaftFleetFailure::unavailable(&format!("cell listing: {e}")))?;
        let end = page.start.saturating_add(page.entries.len() as u32);
        Ok(RaftFleetCellPage {
            namespace_id: hex::encode(history.scope.namespace.bytes()),
            group: group.to_owned(),
            incarnation: hex::encode(history.scope.incarnation.bytes()),
            role: role(observed.role).into(),
            applied: page.applied.index.get(),
            cells: page.cells,
            start: page.start,
            next: (end < page.cells).then_some(end),
            items: page
                .entries
                .into_iter()
                .map(|entry| RaftFleetCellRow {
                    cell: entry.key.cell().as_str().to_owned(),
                    sequence: entry.sequence,
                    logical_bytes: entry.logical_bytes,
                    last_mutation_term: entry.last_mutation.term.get(),
                    last_mutation_index: entry.last_mutation.index.get(),
                })
                .collect(),
        })
    }

    /// Classes of this fleet's namespaces, sorted and without duplicates.
    pub async fn classes(&self, timeout: Duration) -> Result<Vec<String>> {
        self.observe(timeout, |timeout| self.classes_once(timeout))
            .await
    }

    async fn classes_once(&self, timeout: Duration) -> Result<Vec<String>> {
        let turn = Turn::new(&self.domain, timeout)?;
        let snapshot = self.catalog.read(turn.remaining()?).await?;
        let view = self
            .catalog
            .topology_view(&snapshot, MAX_TOPOLOGY_HISTORIES, turn.remaining()?)
            .await?;
        let classes: std::collections::BTreeSet<_> =
            view.namespaces.iter().map(|n| n.class.clone()).collect();
        Ok(classes.into_iter().collect())
    }

    /// The group whose range covers `scope` in its class's managed namespace,
    /// or `None` when no configured namespace hosts the class. A route is
    /// placement; it does not prove the cell was ever created.
    pub async fn cell_group(&self, scope: &str, timeout: Duration) -> Result<Option<String>> {
        self.observe(timeout, |timeout| self.cell_group_once(scope, timeout))
            .await
    }

    async fn cell_group_once(&self, scope: &str, timeout: Duration) -> Result<Option<String>> {
        let class = scope
            .split_once(':')
            .map(|(class, _)| class)
            .ok_or_else(|| RaftFleetFailure::invalid("cell scope"))?;
        let cell = cellule_logic::cell_group::CellId::new(scope)
            .map_err(|_| RaftFleetFailure::invalid("cell scope"))?;
        let turn = Turn::new(&self.domain, timeout)?;
        let snapshot = self.catalog.read(turn.remaining()?).await?;
        let view = self
            .catalog
            .topology_view(&snapshot, MAX_TOPOLOGY_HISTORIES, turn.remaining()?)
            .await?;
        for namespace in view.namespaces.iter().filter(|n| n.class == class) {
            let Some(directory) = self
                .namespaces
                .iter()
                .find(|d| d.namespace_config().namespace.bytes() == namespace.namespace)
            else {
                continue;
            };
            let unavailable = |e: crate::raft::catalog::CatalogError| {
                RaftFleetFailure::unavailable(&format!("range directory: {e}"))
            };
            let ranges = turn.run(directory.observe()).await?.map_err(unavailable)?;
            let route = turn
                .run(directory.lookup(&ranges, &cell))
                .await?
                .map_err(unavailable)?;
            return Ok(Some(hex::encode(route.history.group.bytes())));
        }
        Ok(None)
    }

    /// Whether a namespace of this fleet hosts `class`.
    pub async fn hosts_class(&self, class: &str, timeout: Duration) -> Result<bool> {
        self.observe(timeout, |timeout| self.hosts_class_once(class, timeout))
            .await
    }

    async fn hosts_class_once(&self, class: &str, timeout: Duration) -> Result<bool> {
        let turn = Turn::new(&self.domain, timeout)?;
        let snapshot = self.catalog.read(turn.remaining()?).await?;
        let view = self
            .catalog
            .topology_view(&snapshot, MAX_TOPOLOGY_HISTORIES, turn.remaining()?)
            .await?;
        Ok(view.namespaces.iter().any(|n| n.class == class))
    }

    /// List up to `limit` applied cell scopes of `class` across its live
    /// groups in group order, from this server's local replicas. Pass the
    /// previous page's `next` to continue. Groups this server cannot list are
    /// reported, never treated as empty.
    pub async fn class_cells(
        &self,
        class: &str,
        cursor: Option<&str>,
        limit: u16,
        timeout: Duration,
    ) -> Result<RaftFleetClassCells> {
        self.observe(timeout, |timeout| {
            self.class_cells_once(class, cursor, limit, timeout)
        })
        .await
    }

    async fn class_cells_once(
        &self,
        class: &str,
        cursor: Option<&str>,
        limit: u16,
        timeout: Duration,
    ) -> Result<RaftFleetClassCells> {
        if !(1..=MAX_CELL_PAGE).contains(&limit) {
            return Err(RaftFleetFailure::invalid("cell limit must be 1–256"));
        }
        let (resume, mut start) = match cursor {
            None => (None, 0),
            Some(cursor) => {
                let (group, rank) = cursor
                    .split_once(':')
                    .filter(|(group, _)| group.len() == 32)
                    .and_then(|(group, rank)| Some((group.to_owned(), rank.parse().ok()?)))
                    .ok_or_else(|| RaftFleetFailure::invalid("invalid class cell cursor"))?;
                (Some(group), rank)
            }
        };
        let turn = Turn::new(&self.domain, timeout)?;
        let snapshot = self.catalog.read(turn.remaining()?).await?;
        let view = self
            .catalog
            .topology_view(&snapshot, MAX_TOPOLOGY_HISTORIES, turn.remaining()?)
            .await?;
        let mut groups: Vec<_> = view
            .histories
            .iter()
            .filter(|h| {
                h.state == FleetHistoryState::Live
                    && view
                        .namespaces
                        .iter()
                        .any(|n| n.class == class && n.namespace == h.scope.namespace.bytes())
            })
            .map(|h| (hex::encode(h.scope.group.bytes()), h.scope))
            .collect();
        groups.sort_by(|a, b| a.0.cmp(&b.0));
        if let Some(resume) = &resume {
            groups.retain(|(group, _)| group >= resume);
            if groups.first().is_none_or(|(group, _)| group != resume) {
                start = 0;
            }
        }
        let observer = self
            .node_observer
            .as_ref()
            .ok_or_else(|| RaftFleetFailure::unavailable("this server hosts no replicas"))?;
        let prefix = format!("{class}:");
        let mut page = RaftFleetClassCells {
            scopes: Vec::new(),
            next: None,
            unavailable: Vec::new(),
        };
        for (index, (group, scope)) in groups.iter().enumerate() {
            let rank = if index == 0 { start } else { 0 };
            let remaining = limit - page.scopes.len() as u16;
            let listed = match RaftCellsOperator::new(observer).group(*scope) {
                Ok(handle) => handle
                    .list_cells(rank, remaining, turn.remaining()?)
                    .await
                    .ok(),
                Err(_) => None,
            };
            let Some(listed) = listed else {
                page.unavailable.push(group.clone());
                continue;
            };
            let end = listed.start.saturating_add(listed.entries.len() as u32);
            page.scopes.extend(
                listed
                    .entries
                    .iter()
                    .map(|entry| entry.key.cell().as_str())
                    .filter(|cell| cell.starts_with(&prefix))
                    .map(str::to_owned),
            );
            if end < listed.cells {
                page.next = Some(format!("{group}:{end}"));
                break;
            }
            if page.scopes.len() as u16 >= limit {
                page.next = groups.get(index + 1).map(|(next, _)| format!("{next}:0"));
                break;
            }
        }
        Ok(page)
    }

    /// Read up to `max_groups` histories from one catalog snapshot and sample
    /// each live history this server hosts. A missing sample is not a fault.
    pub async fn inventory(
        &self,
        max_groups: usize,
        timeout: Duration,
    ) -> Result<RaftFleetInventory> {
        self.observe(timeout, |timeout| self.inventory_once(max_groups, timeout))
            .await
    }

    async fn inventory_once(
        &self,
        max_groups: usize,
        timeout: Duration,
    ) -> Result<RaftFleetInventory> {
        if !(1..=MAX_TOPOLOGY_HISTORIES).contains(&max_groups) {
            return Err(RaftFleetFailure::invalid("group limit must be 1–1024"));
        }
        let turn = Turn::new(&self.domain, timeout)?;
        let snapshot = self.catalog.read(turn.remaining()?).await?;
        let view = self
            .catalog
            .topology_view(&snapshot, max_groups, turn.remaining()?)
            .await?;
        let namespaces = view
            .namespaces
            .iter()
            .map(|namespace| RaftFleetNamespaceRow {
                namespace_id: hex::encode(namespace.namespace),
                class: namespace.class.clone(),
                schema_digest: hex::encode(namespace.schema_digest),
                managed: self.namespaces.iter().any(|directory| {
                    directory.namespace_config().namespace.bytes() == namespace.namespace
                }),
            })
            .collect();
        let nodes = view
            .nodes
            .iter()
            .map(|node| RaftFleetNodeRow {
                node: hex::encode(node.node),
                disk: hex::encode(node.disk),
                physical_host: hex::encode(node.physical_host),
                label: node.label.clone(),
                server_name: node.server_name.clone(),
                state: node.state,
                epoch: node.epoch,
                operation: node.operation.map(hex::encode),
                process: node.process.map(hex::encode),
                isolated: node.isolated,
                qualified: node.qualified,
                voters: view
                    .histories
                    .iter()
                    .filter(|h| {
                        matches!(
                            h.state,
                            FleetHistoryState::Live | FleetHistoryState::Reserved
                        )
                    })
                    .flat_map(|h| &h.voters)
                    .filter(|voter| voter.node == node.node)
                    .count() as u32,
            })
            .collect();
        let mut groups = Vec::with_capacity(view.histories.len());
        for history in &view.histories {
            let mut row = group_row(history);
            if history.state == FleetHistoryState::Live {
                if let Some(observer) = &self.node_observer {
                    self.sample(observer, history, &mut row, &turn).await;
                }
            }
            groups.push(row);
        }
        let pending_park = match self
            .catalog
            .pending_managed_park(&snapshot, turn.remaining()?)
            .await?
        {
            Some(park) => {
                let scope = park.scope()?;
                let request = park.request();
                Some(RaftFleetPendingPark {
                    namespace_id: hex::encode(scope.namespace.bytes()),
                    group: RaftFleetTransitionGroup {
                        group_id: hex::encode(scope.group.bytes()),
                        incarnation_id: hex::encode(scope.incarnation.bytes()),
                    },
                    operation_id: hex::encode(request.operation),
                    request_id: hex::encode(request.id),
                    expected_revision: request.expected_revision,
                    principal: request.principal.clone(),
                })
            }
            None => None,
        };
        let pending_maintenance = match self
            .catalog
            .active_restart_operator(&snapshot, turn.remaining()?)
            .await?
        {
            Some(open) => {
                let operation = ProposalId::new(open.identity().operation)
                    .map_err(|_| FleetCatalogError::Corrupt("operator operation"))?;
                let status = self
                    .catalog
                    .restart_operator_status(&snapshot, operation, turn.remaining()?)
                    .await?
                    .ok_or(FleetCatalogError::Corrupt("missing operator restart"))?;
                Some(RaftFleetPendingMaintenance {
                    node_id: hex::encode(open.boot().node),
                    operation_id: hex::encode(operation.bytes()),
                    principal: open.identity().principal.clone(),
                    process: hex::encode(open.boot().process),
                    phase: status.phase,
                })
            }
            None => None,
        };
        Ok(RaftFleetInventory {
            catalog_id: self.catalog_id.clone(),
            observed_revision: view.revision,
            replica_separation: match view.replica_separation {
                FleetReplicaSeparation::Nodes => "nodes",
                FleetReplicaSeparation::PhysicalHosts => "physical_hosts",
            }
            .into(),
            namespaces,
            nodes,
            groups,
            truncated: view.truncated,
            live_samples: self.node_observer.is_some(),
            pending_park,
            pending_maintenance,
        })
    }

    async fn sample(
        &self,
        observer: &RaftCells,
        history: &FleetHistoryView,
        row: &mut RaftFleetGroupRow,
        turn: &Turn<'_>,
    ) {
        let Ok(group) = RaftCellsOperator::new(observer).group(history.scope) else {
            return;
        };
        let budget = || turn.remaining().map(|left| left.min(SAMPLE_TIMEOUT));
        let Ok(observed) = (match budget() {
            Ok(budget) => group.observe(budget).await,
            Err(_) => return,
        }) else {
            return;
        };
        let partition = match budget() {
            Ok(budget) => group.observe_partition(budget).await.ok(),
            Err(_) => None,
        };
        if observed.role == RaftReplicaRole::Leader {
            if let Ok(budget) = budget() {
                if let Ok(status) = group.replication_status(budget).await {
                    for progress in status.members {
                        let member = progress.member.get();
                        if let Some(replica) = row.replicas.iter_mut().find(|r| r.member == member)
                        {
                            replica.matched = Some(progress.matched.get());
                            replica.recent_active = Some(progress.recent_active);
                        }
                    }
                }
            }
        }
        let cell = |key: &cellule_logic::cell_group::CellKey| key.cell().as_str().to_owned();
        row.local = Some(RaftFleetGroupSample {
            member: observed.replica.member.get(),
            role: role(observed.role).into(),
            term: observed.status.term.get(),
            leader: observed.status.leader,
            ready: observed.status.ready,
            applied: observed.status.applied.index.get(),
            committed: observed.status.committed.get(),
            persisted: observed.persisted.get(),
            membership_revision: observed.membership_revision.get(),
            retained_entries: observed.retained_entries as u64,
            cells: observed.cells,
            logical_bytes: partition.as_ref().map(|p| p.logical_bytes),
            largest_cell: partition
                .as_ref()
                .and_then(|p| p.largest_cell.as_ref())
                .map(|c| cell(&c.key)),
            largest_cell_bytes: partition
                .as_ref()
                .and_then(|p| p.largest_cell.as_ref())
                .map(|c| c.logical_bytes),
            hot_cell: partition
                .as_ref()
                .and_then(|p| p.hot_writer.as_ref())
                .map(|w| cell(&w.cell.key)),
            archive_lag_entries: partition.and_then(|p| p.archive_lag_entries),
        });
    }
}

fn role(role: RaftReplicaRole) -> &'static str {
    match role {
        RaftReplicaRole::Leader => "leader",
        RaftReplicaRole::Voter => "voter",
        RaftReplicaRole::Learner => "learner",
        RaftReplicaRole::Removed => "removed",
        RaftReplicaRole::Unknown => "unknown",
    }
}

fn group_row(history: &FleetHistoryView) -> RaftFleetGroupRow {
    let (state, closed_by) = match &history.state {
        FleetHistoryState::Reserved => ("reserved", None),
        FleetHistoryState::Live => ("live", None),
        FleetHistoryState::Retired { operation, .. } => ("retired", Some(hex::encode(operation))),
        FleetHistoryState::Cancelled { operation } => ("cancelled", Some(hex::encode(operation))),
    };
    let replica = |voter: bool| {
        move |member: &FleetMemberView| RaftFleetReplicaRow {
            member: member.member,
            node: hex::encode(member.node),
            voter,
            matched: None,
            recent_active: None,
        }
    };
    RaftFleetGroupRow {
        cluster: hex::encode(history.scope.cluster.bytes()),
        namespace_id: hex::encode(history.scope.namespace.bytes()),
        group: hex::encode(history.scope.group.bytes()),
        incarnation: hex::encode(history.scope.incarnation.bytes()),
        lower: history.lower.clone(),
        upper: history.upper.clone(),
        epoch: history.epoch,
        state: state.into(),
        closed_by,
        managed: history.managed,
        replicas: history
            .voters
            .iter()
            .map(replica(true))
            .chain(history.learners.iter().map(replica(false)))
            .collect(),
        local: None,
    }
}
