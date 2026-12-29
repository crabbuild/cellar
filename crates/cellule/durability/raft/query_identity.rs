// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Query origins identify a node process, not a voting or learner member.
//! The complete target history remains authenticated in each request/reply.

use super::transport::TransportError;
use crate::application::consensus::CommandAdmission;
use cellule_logic::cell_group::{CellHistory, CellId, GroupHistory};
use cellule_logic::consensus::{
    ClusterId, DiskLineage, GroupId, IncarnationId, MemberId, NamespaceId, NodeId, NodeIdentity,
    ProcessGeneration, ReplicaIdentity,
};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Endpoint {
    node: [u8; 16],
    disk: [u8; 16],
    process: [u8; 16],
    label: String,
    member: Option<String>,
}

impl Endpoint {
    fn new(node: NodeIdentity, label: &str, member: Option<MemberId>) -> Self {
        Self {
            node: node.node.bytes(),
            disk: node.disk.bytes(),
            process: node.process.bytes(),
            label: label.into(),
            member: member.map(|id| id.get().to_string()),
        }
    }

    fn identity(&self) -> Result<NodeIdentity, TransportError> {
        crate::machine::validate_node_name(&self.label).map_err(|_| TransportError::Identity)?;
        Ok(NodeIdentity {
            node: NodeId::new(self.node).map_err(|_| TransportError::Identity)?,
            disk: DiskLineage::new(self.disk).map_err(|_| TransportError::Identity)?,
            process: ProcessGeneration::new(self.process).map_err(|_| TransportError::Identity)?,
        })
    }
}

// Marker-1 hard cutover: only physical-group plus logical-cell query histories.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "identity", deny_unknown_fields)]
enum History {
    Shared {
        group: [[u8; 16]; 4],
        cell: String,
        incarnation: [u8; 16],
    },
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
enum Purpose {
    Query,
    Command,
    CommandProbe,
    BindingRetirement,
    BindingReservation,
    BindingAbort,
    BindingRetireReservation,
    BindingPrepare,
    BindingCommand,
    BindingEventCommand,
    EventCommand,
    EventQuery,
    QueueQuery,
    QueueMetricsQuery,
    OperatorQuery,
    Enrollment,
    Receipt,
    Name,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct QueryRoute {
    purpose: Purpose,
    scope: History,
    schema: [u8; 32],
    source: Endpoint,
    target: Endpoint,
}

impl QueryRoute {
    fn endpoints<S>(&self, scope: S) -> Result<(NodeIdentity, ReplicaIdentity<S>), TransportError> {
        if self.source.member.is_some() || self.schema == [0; 32] {
            return Err(TransportError::Identity);
        }
        let member = self
            .target
            .member
            .as_ref()
            .ok_or(TransportError::Identity)?;
        let id = member
            .parse::<u64>()
            .map_err(|_| TransportError::Identity)?;
        if id.to_string() != *member {
            return Err(TransportError::Identity);
        }
        let target = self.target.identity()?;
        Ok((
            self.source.identity()?,
            ReplicaIdentity {
                scope,
                node: target.node,
                disk: target.disk,
                process: target.process,
                member: MemberId::new(id).map_err(|_| TransportError::Identity)?,
            },
        ))
    }

    pub fn new_shared(
        source: NodeIdentity,
        source_label: &str,
        target: &ReplicaIdentity<GroupHistory>,
        target_label: &str,
        cell: &CellHistory,
        schema: [u8; 32],
    ) -> Result<Self, TransportError> {
        if !target.scope.same_namespace(cell) {
            return Err(TransportError::Identity);
        }
        let g = target.scope;
        let route = Self {
            purpose: Purpose::Query,
            scope: History::Shared {
                group: [
                    g.cluster.bytes(),
                    g.namespace.bytes(),
                    g.group.bytes(),
                    g.incarnation.bytes(),
                ],
                cell: cell.cell.as_str().into(),
                incarnation: cell.incarnation.bytes(),
            },
            schema,
            source: Endpoint::new(source, source_label, None),
            target: Endpoint::new(target.node_identity(), target_label, Some(target.member)),
        };
        route.decode_shared()?;
        Ok(route)
    }

    pub fn decode_shared(
        &self,
    ) -> Result<(NodeIdentity, ReplicaIdentity<GroupHistory>, CellHistory), TransportError> {
        let History::Shared {
            group,
            cell,
            incarnation,
        } = &self.scope;
        let scope = GroupHistory {
            cluster: ClusterId::new(group[0]).map_err(|_| TransportError::Identity)?,
            namespace: NamespaceId::new(group[1]).map_err(|_| TransportError::Identity)?,
            group: GroupId::new(group[2]).map_err(|_| TransportError::Identity)?,
            incarnation: IncarnationId::new(group[3]).map_err(|_| TransportError::Identity)?,
        };
        let cell = CellHistory {
            cluster: scope.cluster,
            namespace: scope.namespace,
            cell: CellId::new(cell).map_err(|_| TransportError::Identity)?,
            incarnation: IncarnationId::new(*incarnation).map_err(|_| TransportError::Identity)?,
        };
        let (source, target) = self.endpoints(scope)?;
        Ok((source, target, cell))
    }

    pub fn for_command(mut self) -> Result<Self, TransportError> {
        self.decode_shared()?;
        self.purpose = Purpose::Command;
        Ok(self)
    }

    pub fn is_command(&self) -> bool {
        self.purpose == Purpose::Command
    }

    pub fn is_query(&self) -> bool {
        self.purpose == Purpose::Query
    }

    pub fn for_event_command(mut self) -> Result<Self, TransportError> {
        self.decode_shared()?;
        self.purpose = Purpose::EventCommand;
        Ok(self)
    }

    pub fn is_event_command(&self) -> bool {
        self.purpose == Purpose::EventCommand
    }

    pub fn for_command_admission(
        mut self,
        admission: CommandAdmission,
    ) -> Result<Self, TransportError> {
        self.purpose = match admission {
            CommandAdmission::Public => return self.for_command(),
            CommandAdmission::Event => return self.for_event_command(),
            CommandAdmission::Binding => Purpose::BindingCommand,
            CommandAdmission::BindingEvent => Purpose::BindingEventCommand,
            CommandAdmission::System => return Err(TransportError::Protocol),
        };
        self.decode_shared()?;
        Ok(self)
    }

    pub fn command_admission(&self) -> Option<CommandAdmission> {
        match self.purpose {
            Purpose::Command => Some(CommandAdmission::Public),
            Purpose::EventCommand => Some(CommandAdmission::Event),
            Purpose::BindingCommand => Some(CommandAdmission::Binding),
            Purpose::BindingEventCommand => Some(CommandAdmission::BindingEvent),
            _ => None,
        }
    }

    pub fn for_event_query(mut self) -> Result<Self, TransportError> {
        self.decode_shared()?;
        self.purpose = Purpose::EventQuery;
        Ok(self)
    }

    pub fn is_event_query(&self) -> bool {
        self.purpose == Purpose::EventQuery
    }

    pub fn for_queue_query(mut self) -> Result<Self, TransportError> {
        self.decode_shared()?;
        self.purpose = Purpose::QueueQuery;
        Ok(self)
    }

    pub fn is_queue_query(&self) -> bool {
        self.purpose == Purpose::QueueQuery
    }

    pub fn for_queue_metrics_query(mut self) -> Result<Self, TransportError> {
        self.decode_shared()?;
        self.purpose = Purpose::QueueMetricsQuery;
        Ok(self)
    }

    pub fn is_queue_metrics_query(&self) -> bool {
        self.purpose == Purpose::QueueMetricsQuery
    }

    pub fn for_operator_query(mut self) -> Result<Self, TransportError> {
        self.decode_shared()?;
        self.purpose = Purpose::OperatorQuery;
        Ok(self)
    }

    pub fn is_operator_query(&self) -> bool {
        self.purpose == Purpose::OperatorQuery
    }

    pub fn for_command_probe(mut self) -> Result<Self, TransportError> {
        self.decode_shared()?;
        self.purpose = Purpose::CommandProbe;
        Ok(self)
    }

    pub fn is_command_probe(&self) -> bool {
        self.purpose == Purpose::CommandProbe
    }

    pub fn for_binding_retirement(mut self) -> Result<Self, TransportError> {
        self.decode_shared()?;
        self.purpose = Purpose::BindingRetirement;
        Ok(self)
    }

    pub fn is_binding_retirement(&self) -> bool {
        self.purpose == Purpose::BindingRetirement
    }

    pub fn is_binding_reservation(&self) -> bool {
        self.purpose == Purpose::BindingReservation
    }

    pub fn for_binding_reservation(mut self) -> Result<Self, TransportError> {
        self.decode_shared()?;
        self.purpose = Purpose::BindingReservation;
        Ok(self)
    }

    pub(crate) fn is_binding_abort(&self) -> bool {
        self.purpose == Purpose::BindingAbort
    }

    pub(crate) fn for_binding_abort(mut self) -> Result<Self, TransportError> {
        self.decode_shared()?;
        self.purpose = Purpose::BindingAbort;
        Ok(self)
    }

    pub(crate) fn is_binding_retire_reservation(&self) -> bool {
        self.purpose == Purpose::BindingRetireReservation
    }

    pub(crate) fn for_binding_retire_reservation(mut self) -> Result<Self, TransportError> {
        self.decode_shared()?;
        self.purpose = Purpose::BindingRetireReservation;
        Ok(self)
    }

    pub fn for_binding_prepare(mut self) -> Result<Self, TransportError> {
        self.decode_shared()?;
        self.purpose = Purpose::BindingPrepare;
        Ok(self)
    }

    pub fn is_binding_prepare(&self) -> bool {
        self.purpose == Purpose::BindingPrepare
    }

    pub fn for_enrollment(mut self) -> Result<Self, TransportError> {
        self.decode_shared()?;
        self.purpose = Purpose::Enrollment;
        Ok(self)
    }

    pub fn is_enrollment(&self) -> bool {
        self.purpose == Purpose::Enrollment
    }

    pub fn for_receipt(mut self) -> Result<Self, TransportError> {
        self.decode_shared()?;
        self.purpose = Purpose::Receipt;
        Ok(self)
    }

    pub fn is_receipt(&self) -> bool {
        self.purpose == Purpose::Receipt
    }

    pub fn for_name(mut self) -> Result<Self, TransportError> {
        self.decode_shared()?;
        self.purpose = Purpose::Name;
        Ok(self)
    }

    pub fn is_name(&self) -> bool {
        self.purpose == Purpose::Name
    }

    pub fn requires_command_grant(&self) -> bool {
        self.is_command()
            || self.is_event_command()
            || matches!(
                self.purpose,
                Purpose::BindingCommand | Purpose::BindingEventCommand
            )
            || self.is_event_query()
            || self.is_queue_query()
            || self.is_queue_metrics_query()
            || self.is_operator_query()
            || self.is_command_probe()
            || self.is_binding_retirement()
            || self.is_binding_reservation()
            || self.is_binding_abort()
            || self.is_binding_retire_reservation()
            || self.is_binding_prepare()
            || self.is_enrollment()
            || self.is_receipt()
    }

    pub fn validate(&self) -> Result<(), TransportError> {
        self.decode_shared()?;
        Ok(())
    }

    pub fn source(&self) -> Result<NodeIdentity, TransportError> {
        self.validate()?;
        self.source.identity()
    }

    pub fn schema(&self) -> [u8; 32] {
        self.schema
    }

    pub fn source_label(&self) -> &str {
        &self.source.label
    }

    pub fn target_label(&self) -> &str {
        &self.target.label
    }

    pub fn reversed(&self) -> Self {
        Self {
            purpose: self.purpose,
            scope: self.scope.clone(),
            schema: self.schema,
            source: self.target.clone(),
            target: self.source.clone(),
        }
    }
}
