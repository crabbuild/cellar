//! Read-only operator inventory of rooted fleet records. Rows report catalog
//! intent only; they attest to no live quorum, leadership or replica health.
use super::*;
use cellule_logic::cell_group::GroupHistory;

#[cfg(test)]
#[path = "topology_view_tests.rs"]
mod tests;

const HISTORY_PAGE: usize = 128;
/// Bound on history rows returned by one inventory read.
pub const MAX_TOPOLOGY_HISTORIES: usize = 1024;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FleetTopologyView {
    pub revision: u64,
    pub replica_separation: FleetReplicaSeparation,
    pub namespaces: Vec<FleetNamespaceView>,
    /// Current roster slots. Journaled removals remain in the permanent
    /// Nodes index and the operation-specific removal receipts.
    pub nodes: Vec<FleetNodeView>,
    pub histories: Vec<FleetHistoryView>,
    /// More history rows exist beyond the requested bound.
    pub truncated: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FleetNamespaceView {
    pub namespace: [u8; 16],
    pub schema_digest: [u8; 32],
    pub class: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FleetNodeView {
    pub node: [u8; 16],
    pub disk: [u8; 16],
    pub physical_host: [u8; 16],
    pub label: String,
    pub server_name: String,
    pub state: FleetNodeState,
    pub epoch: u64,
    /// Lifecycle operation currently holding this node.
    pub operation: Option<[u8; 16]>,
    /// Process generation of the admitted boot, if any.
    pub process: Option<[u8; 16]>,
    pub isolated: bool,
    /// The capacity attestation still speaks for this boot.
    pub qualified: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FleetMemberView {
    pub member: u64,
    pub node: [u8; 16],
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FleetHistoryView {
    pub scope: GroupHistory,
    /// Inclusive lower cell key; `None` is negative infinity.
    pub lower: Option<String>,
    /// Exclusive upper cell key; `None` is positive infinity.
    pub upper: Option<String>,
    pub epoch: u64,
    pub state: FleetHistoryState,
    /// Placed by fleet management rather than observed from an import.
    pub managed: bool,
    pub voters: Vec<FleetMemberView>,
    pub learners: Vec<FleetMemberView>,
}

impl FleetCatalog {
    /// Read namespaces, nodes and up to `max_histories` group histories from
    /// one snapshot. Rows are copied from rooted records without inference.
    pub async fn topology_view(
        &self,
        snapshot: &FleetSnapshot,
        max_histories: usize,
        timeout: Duration,
    ) -> Result<FleetTopologyView> {
        self.check_snapshot(snapshot)?;
        if !(1..=MAX_TOPOLOGY_HISTORIES).contains(&max_histories) {
            return Err(FleetCatalogError::Limit);
        }
        self.run(timeout, async {
            let namespaces = self.namespace_views(snapshot).await?;
            let records = self.node_records(snapshot).await?;
            // One lookup for each node, together: the console reads this often.
            let nodes = futures_util::future::try_join_all(
                records
                    .iter()
                    .map(|record| self.node_view(snapshot, record)),
            )
            .await?;
            let index = snapshot.head.tables[FleetTable::Histories.slot()];
            let mut histories = Vec::new();
            let mut cursor = None;
            let mut truncated = false;
            loop {
                let page = self
                    .inner
                    .scan(index, cursor.as_ref(), HISTORY_PAGE)
                    .await?;
                for entry in page.entries {
                    if histories.len() == max_histories {
                        truncated = true;
                        break;
                    }
                    let history = FleetHistory::decode(&entry.value)?;
                    if history
                        .binding
                        .key()
                        .map_err(|_| FleetCatalogError::Corrupt("history key"))?
                        != entry.key
                    {
                        return Err(FleetCatalogError::Corrupt("history index"));
                    }
                    histories.push(history.view()?);
                }
                match page.next {
                    Some(next) if !truncated => cursor = Some(next),
                    _ => break,
                }
            }
            Ok(FleetTopologyView {
                revision: snapshot.revision(),
                replica_separation: snapshot.replica_separation(),
                namespaces,
                nodes,
                histories,
                truncated,
            })
        })
        .await
    }

    async fn node_view(
        &self,
        snapshot: &FleetSnapshot,
        record: &super::nodes::NodeRecord,
    ) -> Result<FleetNodeView> {
        let view = record.view();
        let qualified = view.process.is_some() && self.capacity_current(snapshot, record).await?;
        Ok(FleetNodeView { qualified, ..view })
    }
}
