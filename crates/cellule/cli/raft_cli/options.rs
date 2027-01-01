// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Process-boundary input; credentials never enter canonical fleet requests.
use super::*;
use crate::fleet::management::{
    RaftFleetBegin, RaftFleetBirthResolution, RaftFleetCancel, RaftFleetCapacityAttestation,
    RaftFleetFirstGroupMutation, RaftFleetFirstGroupPlan, RaftFleetFirstGroupPublish,
    RaftFleetMaintenanceAction, RaftFleetMaintenanceCancel, RaftFleetMaintenancePrepare,
    RaftFleetNodeCancel, RaftFleetNodeCapacity, RaftFleetNodeDescriptor, RaftFleetNodeOperation,
    RaftFleetNodeRemove, RaftFleetNodeStop, RaftFleetParkRequest, RaftFleetRegisterNode,
    RaftFleetTransitionActivationRequest, RaftFleetTransitionAdmissionRequest,
    RaftFleetTransitionCancel, RaftFleetTransitionChildSetupRequest,
    RaftFleetTransitionPrepareRequest, RaftFleetTransitionPublishRequest,
    RaftFleetTransitionResume, RaftFleetTransitionSealRequest,
    RaftFleetTransitionSourceSealRequest,
};
use std::io::Read;

pub(super) const HELP: &str = "cellule raft fleet nodes stop-maintenance NODE --operation-id OP --request-id REQUEST --expected-revision R --expected-process PROCESS --stop-id STOP [--wait]
cellule raft fleet nodes return-maintenance NODE --operation-id OP --request-id REQUEST --expected-revision R --next-process PROCESS [--wait]
cellule raft fleet nodes resume-maintenance NODE --operation-id OP --request-id REQUEST --expected-revision R --attestation CAPACITY.json --resume-id RESUME [--wait]
cellule raft fleet nodes prepare-maintenance NODE_HEX --operation-id OP --request-id REQUEST --expected-revision R --expected-process PROCESS --grace-seconds N --birth-resolution finish|cancel [--wait]
cellule raft fleet nodes cancel-maintenance NODE_HEX --operation-id OP --request-id REQUEST --expected-revision R --fence-id FENCE [--wait]
cellule raft fleet nodes maintenance-status OP [--wait]
cellule raft fleet nodes evacuate NODE_HEX --operation-id OP --request-id REQUEST --expected-revision R
cellule raft fleet nodes cancel-evacuation NODE_HEX --operation-id OP --request-id REQUEST --expected-revision R [--expected-process PROCESS --fence-id FENCE]
cellule raft fleet nodes prepare-removal NODE_HEX --operation-id OP --request-id REQUEST --expected-revision R [--wait]
cellule raft fleet nodes stop NODE_HEX --operation-id OP --request-id STOP --expected-process PROCESS --expected-revision R
cellule raft fleet nodes remove NODE_HEX --operation-id OP --request-id REQUEST --stop-id STOP --expected-revision R [--wait]
cellule raft fleet nodes evacuation-status OP
cellule raft fleet nodes add --descriptor NODE.json --operation-id REQUEST_HEX --expected-revision R
cellule raft fleet nodes status NODE_HEX
cellule raft fleet nodes qualify NODE_HEX --attestation CAPACITY.json --operation-id REQUEST_HEX --expected-revision R
cellule raft fleet nodes activate NODE_HEX --attestation CAPACITY.json --operation-id REQUEST_HEX --expected-revision R
cellule raft fleet first-group standby NAMESPACE_HEX
cellule raft fleet first-group reserve NAMESPACE_HEX --plan PLAN.json
cellule raft fleet first-group publish NAMESPACE_HEX --plan PLAN.json --request-id ID --expected-revision R
cellule raft fleet first-group archive NAMESPACE_HEX --plan PLAN.json --request-id ID --expected-revision R
cellule raft fleet first-group apply NAMESPACE_HEX --plan SETUP.json
cellule raft fleet operation review-hold HOLD_HEX --request-id REQUEST --expected-revision R
cellule raft fleet discovery status|members|diagnose [--cursor TOKEN] [--limit 64]
cellule raft fleet discovery set-mode --catalog-id DIGEST --plan REQUEST.json
cellule raft fleet status --fleet F --admin-url URL [--json]
cellule raft fleet rebalance --keep NODE_HEX,... --policy POLICY.json --operation-id OP_HEX --expected-revision R [--wait]
cellule raft fleet transition status NAMESPACE_HEX --operation-id OP_HEX
cellule raft fleet transition basis NAMESPACE_HEX
cellule raft fleet transition admit NAMESPACE_HEX --plan REQUEST.json
cellule raft fleet transition prepare NAMESPACE_HEX --plan REQUEST.json
cellule raft fleet transition authorize-seal NAMESPACE_HEX --plan REQUEST.json
cellule raft fleet transition seal-source NAMESPACE_HEX --plan REQUEST.json
cellule raft fleet transition capture-source NAMESPACE_HEX --plan REQUEST.json
cellule raft fleet transition retire-source NAMESPACE_HEX --plan REQUEST.json
cellule raft fleet transition setup-child NAMESPACE_HEX --plan REQUEST.json
cellule raft fleet transition verify-archive NAMESPACE_HEX --plan REQUEST.json
cellule raft fleet transition verify-child-archives NAMESPACE_HEX --plan REQUEST.json
cellule raft fleet transition publish NAMESPACE_HEX --plan REQUEST.json
cellule raft fleet transition activate NAMESPACE_HEX --plan REQUEST.json
cellule raft fleet transition resume NAMESPACE_HEX --plan REQUEST.json
cellule raft fleet transition cancel NAMESPACE_HEX --plan REQUEST.json
cellule raft fleet group park|park-status|wake NAMESPACE_HEX --plan REQUEST.json
cellule raft fleet operation status OP_HEX
cellule raft fleet operation progress OP_HEX [--cursor TOKEN] [--limit 64]
cellule raft fleet operation wait OP_HEX [--timeout-seconds 600]
cellule raft fleet operation cancel OP_HEX --operation-id CANCEL_REQUEST_HEX --expected-revision R [--wait]

All commands require --fleet and --admin-url (or CELLULE_ADMIN_URL).
All operation commands require --catalog-id DIGEST from fleet status; retain it
with the request so a replacement fleet cannot receive an old command.
Read the bearer credential from CELLULE_ADMIN_TOKEN or --token-file FILE.
Mutations retain the exact ID, revision and payload across unknown outcomes.
Wait expiry leaves the operation running. Rebalancing verifies replica placement;
it does not certify leader balance or authorize node/storage deletion.
Exit codes: 0 success, 2 invalid input, 3 conflict, 4 blocked/cancelled,
5 unavailable/unknown outcome, 6 wait timeout.";

pub(super) enum ParkAction {
    Park,
    Status,
    Wake,
}

pub(super) enum Action {
    Discovery(String, Option<String>, usize),
    DiscoveryMode(Box<crate::fleet::management::RaftFleetDiscoveryChange>),
    ReviewHold(crate::fleet::management::RaftFleetAutomationReview),
    GrantMaintenance(String, Box<RaftFleetMaintenanceAction>),
    MaintenanceStatus(String),
    PrepareMaintenance(String, Box<RaftFleetMaintenancePrepare>),
    CancelMaintenance(String, Box<RaftFleetMaintenanceCancel>),
    Status,
    FirstGroupStandby(String),
    FirstGroupReserve(Box<RaftFleetFirstGroupPlan>),
    FirstGroupPublish(Box<RaftFleetFirstGroupPublish>),
    FirstGroupArchive(Box<RaftFleetFirstGroupMutation>),
    FirstGroupApply(Box<first_group::ApplyPlan>),
    NodeStatus(String),
    EvacuationStatus(String),
    Evacuate(String, Box<RaftFleetNodeOperation>),
    PrepareRemoval(String, Box<RaftFleetNodeOperation>),
    StopNode(String, Box<RaftFleetNodeStop>),
    RemoveNode(String, Box<RaftFleetNodeRemove>),
    CancelEvacuation(String, Box<RaftFleetNodeCancel>),
    NodeRegister(Box<RaftFleetRegisterNode>),
    NodeCapacity(String, Box<RaftFleetNodeCapacity>, bool),
    Begin(RaftFleetBegin),
    Operation(String),
    Park(ParkAction, Box<RaftFleetParkRequest>),
    TransitionStatus(String, String),
    TransitionResume(Box<RaftFleetTransitionResume>),
    TransitionCancel(Box<RaftFleetTransitionCancel>),
    TransitionActivate(Box<RaftFleetTransitionActivationRequest>),
    TransitionBasis(String),
    TransitionAdmit(Box<RaftFleetTransitionAdmissionRequest>),
    TransitionPrepare(Box<RaftFleetTransitionPrepareRequest>),
    TransitionSeal(Box<RaftFleetTransitionSealRequest>),
    TransitionSealSource(Box<RaftFleetTransitionSourceSealRequest>),
    TransitionCaptureSource(Box<RaftFleetTransitionSourceSealRequest>),
    TransitionRetireSource(Box<RaftFleetTransitionSourceSealRequest>),
    TransitionSetupChild(Box<RaftFleetTransitionChildSetupRequest>),
    TransitionVerifyArchive(Box<RaftFleetTransitionPrepareRequest>),
    TransitionVerifyChildArchives(Box<RaftFleetTransitionPrepareRequest>),
    TransitionPublish(Box<RaftFleetTransitionPublishRequest>),
    Progress(String, Option<String>, usize),
    Wait(String),
    Cancel(String, RaftFleetCancel),
}

pub(super) struct Options {
    pub action: Action,
    pub fleet: String,
    pub catalog_id: Option<String>,
    pub admin_url: String,
    pub token: String,
    pub wait: bool,
    pub timeout: Duration,
}

pub(super) fn parse(arguments: Vec<String>) -> Result<Options> {
    let mut args = arguments.into_iter();
    if args.next().as_deref() != Some("fleet") {
        return Err(invalid("raft requires the fleet command"));
    }
    let command = args
        .next()
        .ok_or_else(|| invalid("missing fleet command"))?;
    let (command, target) = if command == "nodes" {
        let verb = args.next().ok_or_else(|| invalid("missing node command"))?;
        let target = if verb == "add" {
            None
        } else {
            Some(args.next().ok_or_else(|| invalid("missing node ID"))?)
        };
        (format!("nodes_{verb}"), target)
    } else if command == "discovery" {
        (
            command,
            Some(
                args.next()
                    .ok_or_else(|| invalid("missing discovery command"))?,
            ),
        )
    } else if command == "first-group" {
        let verb = args
            .next()
            .ok_or_else(|| invalid("missing first group command"))?;
        let namespace = args.next().ok_or_else(|| invalid("missing namespace ID"))?;
        (format!("first_group_{verb}"), Some(namespace))
    } else if command == "transition" {
        let verb = args
            .next()
            .ok_or_else(|| invalid("missing transition command"))?;
        let namespace = args.next().ok_or_else(|| invalid("missing namespace ID"))?;
        (format!("transition_{verb}"), Some(namespace))
    } else if command == "group" {
        let verb = args.next().ok_or_else(|| {
            invalid("expected group park, park-status or wake followed by a namespace ID")
        })?;
        let namespace = args.next().ok_or_else(|| invalid("missing namespace ID"))?;
        (format!("group_{verb}"), Some(namespace))
    } else if command == "operation" {
        let command = args
            .next()
            .ok_or_else(|| invalid("missing operation command"))?;
        let target = args.next().ok_or_else(|| invalid("missing operation ID"))?;
        (command, Some(target))
    } else {
        (command, None)
    };
    let mut fleet = None;
    let mut catalog_id = None;
    let mut admin_url = None;
    let mut token_file = None;
    let mut operation_id = None;
    let mut expected_revision = None;
    let mut request_id = None;
    let mut expected_process = None;
    let mut next_process = None;
    let mut resume_id = None;
    let mut stop_id = None;
    let mut fence_id = None;
    let mut grace_seconds = None;
    let mut birth_resolution = None;
    let mut keep = None;
    let mut policy = None;
    let mut descriptor = None;
    let mut attestation = None;
    let mut first_group_plan = None;
    let mut cursor = None;
    let mut limit = 64usize;
    let mut wait = false;
    let mut seconds = 600u64;
    while let Some(flag) = args.next() {
        if flag == "--json" {
            continue;
        }
        if flag == "--wait" {
            wait = true;
            continue;
        }
        let value = args
            .next()
            .ok_or_else(|| invalid("option requires a value"))?;
        match flag.as_str() {
            "--fleet" => set(&mut fleet, value)?,
            "--catalog-id" => set(&mut catalog_id, value)?,
            "--admin-url" => set(&mut admin_url, value)?,
            "--token-file" => set(&mut token_file, value)?,
            "--operation-id" => set(&mut operation_id, value)?,
            "--request-id" => set(&mut request_id, value)?,
            "--expected-process" => set(&mut expected_process, value)?,
            "--next-process" => set(&mut next_process, value)?,
            "--resume-id" => set(&mut resume_id, value)?,
            "--stop-id" => set(&mut stop_id, value)?,
            "--fence-id" => set(&mut fence_id, value)?,
            "--grace-seconds" => set(
                &mut grace_seconds,
                value
                    .parse::<u16>()
                    .map_err(|_| invalid("invalid maintenance grace"))?,
            )?,
            "--birth-resolution" => set(
                &mut birth_resolution,
                match value.as_str() {
                    "finish" => RaftFleetBirthResolution::Finish,
                    "cancel" => RaftFleetBirthResolution::Cancel,
                    _ => return Err(invalid("birth resolution must be finish or cancel")),
                },
            )?,
            "--expected-revision" => set(
                &mut expected_revision,
                value
                    .parse::<u64>()
                    .map_err(|_| invalid("invalid expected revision"))?,
            )?,
            "--keep" => set(
                &mut keep,
                value.split(',').map(str::to_owned).collect::<Vec<_>>(),
            )?,
            "--descriptor" => set(
                &mut descriptor,
                json_file::<RaftFleetNodeDescriptor>(&value)?,
            )?,
            "--attestation" => set(
                &mut attestation,
                json_file::<RaftFleetCapacityAttestation>(&value)?,
            )?,
            "--policy" => set(
                &mut policy,
                json_file::<crate::raft::fleet_catalog::FleetTopologyPolicy>(&value)?,
            )?,
            "--plan" => set(&mut first_group_plan, value)?,
            "--cursor" => set(&mut cursor, value)?,
            "--limit" => limit = value.parse().map_err(|_| invalid("invalid page limit"))?,
            "--timeout-seconds" => {
                seconds = value.parse().map_err(|_| invalid("invalid wait timeout"))?
            }
            _ => return Err(invalid("unsupported raft fleet option")),
        }
    }
    if seconds == 0
        || seconds > 86_400
        || !(1..=128).contains(&limit)
        || cursor.as_ref().is_some_and(|s| s.len() > 2048)
    {
        return Err(invalid("invalid wait or pagination bounds"));
    }
    let fleet = fleet.ok_or_else(|| invalid("--fleet is required"))?;
    if fleet.is_empty()
        || fleet.len() > 128
        || !fleet
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_".contains(&b))
    {
        return Err(invalid("invalid fleet ID"));
    }
    if let Some(pin) = &catalog_id {
        validate_catalog(pin)?;
    }
    let action = match (command.as_str(), target) {
        (verb @ ("group_park" | "group_park-status" | "group_wake"), Some(namespace))
            if !wait && cursor.is_none() =>
        {
            let path = first_group_plan
                .take()
                .ok_or_else(|| invalid("--plan is required"))?;
            let plan = json_file::<RaftFleetParkRequest>(&path)?;
            plan.validate(&namespace, &plan.operation_id)?;
            let catalog = catalog_id
                .as_deref()
                .ok_or_else(|| invalid("--catalog-id from fleet status is required"))?;
            check_catalog(Some(catalog), &plan.catalog_id)?;
            let action = match verb {
                "group_park" => ParkAction::Park,
                "group_park-status" => ParkAction::Status,
                _ => ParkAction::Wake,
            };
            Action::Park(action, Box::new(plan))
        }
        ("transition_status", Some(namespace)) if !wait && cursor.is_none() => {
            validate_id(&namespace)?;
            let operation = operation_id
                .take()
                .ok_or_else(|| invalid("--operation-id is required"))?;
            validate_id(&operation)?;
            if catalog_id.is_none() {
                return Err(invalid("--catalog-id from fleet status is required"));
            }
            Action::TransitionStatus(namespace, operation)
        }
        ("transition_basis", Some(namespace)) if !wait && cursor.is_none() => {
            validate_id(&namespace)?;
            Action::TransitionBasis(namespace)
        }
        ("transition_admit", Some(namespace)) if !wait && cursor.is_none() => {
            let path = first_group_plan
                .take()
                .ok_or_else(|| invalid("--plan is required"))?;
            let plan = json_file::<RaftFleetTransitionAdmissionRequest>(&path)?;
            plan.validate(&namespace, &plan.operation_id)?;
            let catalog = catalog_id
                .as_deref()
                .ok_or_else(|| invalid("--catalog-id from fleet status is required"))?;
            check_catalog(Some(catalog), &plan.catalog_id)?;
            Action::TransitionAdmit(Box::new(plan))
        }
        ("transition_prepare", Some(namespace)) if !wait && cursor.is_none() => {
            let path = first_group_plan
                .take()
                .ok_or_else(|| invalid("--plan is required"))?;
            let plan = json_file::<RaftFleetTransitionPrepareRequest>(&path)?;
            plan.validate(&namespace, &plan.operation_id)?;
            let catalog = catalog_id
                .as_deref()
                .ok_or_else(|| invalid("--catalog-id from fleet status is required"))?;
            check_catalog(Some(catalog), &plan.catalog_id)?;
            Action::TransitionPrepare(Box::new(plan))
        }
        (
            command @ ("transition_verify-archive" | "transition_verify-child-archives"),
            Some(namespace),
        ) if !wait && cursor.is_none() => {
            let path = first_group_plan
                .take()
                .ok_or_else(|| invalid("--plan is required"))?;
            let plan = json_file::<RaftFleetTransitionPrepareRequest>(&path)?;
            plan.validate(&namespace, &plan.operation_id)?;
            let catalog = catalog_id
                .as_deref()
                .ok_or_else(|| invalid("--catalog-id from fleet status is required"))?;
            check_catalog(Some(catalog), &plan.catalog_id)?;
            if command == "transition_verify-child-archives" {
                Action::TransitionVerifyChildArchives(Box::new(plan))
            } else {
                Action::TransitionVerifyArchive(Box::new(plan))
            }
        }
        ("transition_authorize-seal", Some(namespace)) if !wait && cursor.is_none() => {
            let path = first_group_plan
                .take()
                .ok_or_else(|| invalid("--plan is required"))?;
            let plan = json_file::<RaftFleetTransitionSealRequest>(&path)?;
            plan.validate(&namespace, &plan.operation_id)?;
            let catalog = catalog_id
                .as_deref()
                .ok_or_else(|| invalid("--catalog-id from fleet status is required"))?;
            check_catalog(Some(catalog), &plan.catalog_id)?;
            Action::TransitionSeal(Box::new(plan))
        }
        ("transition_seal-source", Some(namespace)) if !wait && cursor.is_none() => {
            let path = first_group_plan
                .take()
                .ok_or_else(|| invalid("--plan is required"))?;
            let plan = json_file::<RaftFleetTransitionSourceSealRequest>(&path)?;
            plan.validate(&namespace, &plan.operation_id)?;
            let catalog = catalog_id
                .as_deref()
                .ok_or_else(|| invalid("--catalog-id from fleet status is required"))?;
            check_catalog(Some(catalog), &plan.catalog_id)?;
            Action::TransitionSealSource(Box::new(plan))
        }
        (command @ ("transition_capture-source" | "transition_retire-source"), Some(namespace))
            if !wait && cursor.is_none() =>
        {
            let path = first_group_plan
                .take()
                .ok_or_else(|| invalid("--plan is required"))?;
            let plan = json_file::<RaftFleetTransitionSourceSealRequest>(&path)?;
            plan.validate(&namespace, &plan.operation_id)?;
            let catalog = catalog_id
                .as_deref()
                .ok_or_else(|| invalid("--catalog-id from fleet status is required"))?;
            check_catalog(Some(catalog), &plan.catalog_id)?;
            if command == "transition_retire-source" {
                Action::TransitionRetireSource(Box::new(plan))
            } else {
                Action::TransitionCaptureSource(Box::new(plan))
            }
        }
        ("transition_setup-child", Some(namespace)) if !wait && cursor.is_none() => {
            let path = first_group_plan
                .take()
                .ok_or_else(|| invalid("--plan is required"))?;
            let plan = json_file::<RaftFleetTransitionChildSetupRequest>(&path)?;
            plan.validate(&namespace, &plan.operation_id)?;
            let catalog = catalog_id
                .as_deref()
                .ok_or_else(|| invalid("--catalog-id from fleet status is required"))?;
            check_catalog(Some(catalog), &plan.catalog_id)?;
            Action::TransitionSetupChild(Box::new(plan))
        }
        ("transition_publish", Some(namespace)) if !wait && cursor.is_none() => {
            let path = first_group_plan
                .take()
                .ok_or_else(|| invalid("--plan is required"))?;
            let plan = json_file::<RaftFleetTransitionPublishRequest>(&path)?;
            plan.validate(&namespace, &plan.operation_id)?;
            let catalog = catalog_id
                .as_deref()
                .ok_or_else(|| invalid("--catalog-id from fleet status is required"))?;
            check_catalog(Some(catalog), &plan.catalog_id)?;
            Action::TransitionPublish(Box::new(plan))
        }
        ("transition_activate", Some(namespace)) if !wait && cursor.is_none() => {
            let path = first_group_plan
                .take()
                .ok_or_else(|| invalid("--plan is required"))?;
            let plan = json_file::<RaftFleetTransitionActivationRequest>(&path)?;
            plan.validate(&namespace, &plan.operation_id)?;
            let catalog = catalog_id
                .as_deref()
                .ok_or_else(|| invalid("--catalog-id from fleet status is required"))?;
            check_catalog(Some(catalog), &plan.catalog_id)?;
            Action::TransitionActivate(Box::new(plan))
        }
        ("transition_resume", Some(namespace)) if !wait && cursor.is_none() => {
            let path = first_group_plan
                .take()
                .ok_or_else(|| invalid("--plan is required"))?;
            let plan = json_file::<RaftFleetTransitionResume>(&path)?;
            plan.validate(&namespace, &plan.operation_id)?;
            let catalog = catalog_id
                .as_deref()
                .ok_or_else(|| invalid("--catalog-id from fleet status is required"))?;
            check_catalog(Some(catalog), &plan.catalog_id)?;
            Action::TransitionResume(Box::new(plan))
        }
        ("transition_cancel", Some(namespace)) if !wait && cursor.is_none() => {
            let path = first_group_plan
                .take()
                .ok_or_else(|| invalid("--plan is required"))?;
            let plan = json_file::<RaftFleetTransitionCancel>(&path)?;
            plan.validate(&namespace, &plan.operation_id)?;
            let catalog = catalog_id
                .as_deref()
                .ok_or_else(|| invalid("--catalog-id from fleet status is required"))?;
            check_catalog(Some(catalog), &plan.catalog_id)?;
            Action::TransitionCancel(Box::new(plan))
        }
        ("first_group_standby", Some(namespace)) if !wait && cursor.is_none() => {
            validate_id(&namespace)?;
            if catalog_id.is_none() {
                return Err(invalid("--catalog-id from fleet status is required"));
            }
            Action::FirstGroupStandby(namespace)
        }
        ("first_group_apply", Some(namespace)) if !wait && cursor.is_none() => {
            let path = first_group_plan
                .take()
                .ok_or_else(|| invalid("--plan is required"))?;
            let plan = json_file::<first_group::ApplyPlan>(&path)?;
            let catalog = catalog_id
                .as_deref()
                .ok_or_else(|| invalid("--catalog-id from fleet status is required"))?;
            plan.validate(&namespace, catalog)?;
            Action::FirstGroupApply(Box::new(plan))
        }
        (
            verb @ ("first_group_reserve" | "first_group_publish" | "first_group_archive"),
            Some(namespace),
        ) if !wait && cursor.is_none() && operation_id.is_none() => {
            let path = first_group_plan
                .take()
                .ok_or_else(|| invalid("--plan is required"))?;
            let plan = json_file::<RaftFleetFirstGroupPlan>(&path)?;
            plan.validate(&namespace)?;
            let catalog = catalog_id
                .as_deref()
                .ok_or_else(|| invalid("--catalog-id from fleet status is required"))?;
            if catalog != plan.catalog_id {
                return Err(invalid("first group plan belongs to another catalog"));
            }
            if verb != "first_group_reserve" {
                let request = RaftFleetFirstGroupMutation {
                    plan,
                    request_id: request_id
                        .take()
                        .ok_or_else(|| invalid("--request-id is required"))?,
                    expected_revision: expected_revision
                        .take()
                        .ok_or_else(|| invalid("--expected-revision is required"))?,
                };
                request.validate(&namespace)?;
                if verb == "first_group_archive" {
                    Action::FirstGroupArchive(Box::new(request))
                } else {
                    Action::FirstGroupPublish(Box::new(request))
                }
            } else {
                if request_id.is_some() || expected_revision.is_some() {
                    return Err(invalid("reservation identity belongs in the plan"));
                }
                Action::FirstGroupReserve(Box::new(plan))
            }
        }
        ("nodes_maintenance-status", Some(operation)) if cursor.is_none() => {
            validate_id(&operation)?;
            Action::MaintenanceStatus(operation)
        }
        ("nodes_evacuation-status", Some(operation)) if !wait && cursor.is_none() => {
            validate_id(&operation)?;
            Action::EvacuationStatus(operation)
        }
        (
            verb @ ("nodes_evacuate"
            | "nodes_prepare-removal"
            | "nodes_stop"
            | "nodes_remove"
            | "nodes_cancel-evacuation"
            | "nodes_prepare-maintenance"
            | "nodes_cancel-maintenance"
            | "nodes_stop-maintenance"
            | "nodes_return-maintenance"
            | "nodes_resume-maintenance"),
            Some(node),
        ) if cursor.is_none() => {
            validate_id(&node)?;
            let request = RaftFleetNodeOperation {
                catalog_id: catalog_id
                    .clone()
                    .ok_or_else(|| invalid("--catalog-id from fleet status is required"))?,
                operation_id: operation_id
                    .take()
                    .ok_or_else(|| invalid("--operation-id is required"))?,
                request_id: request_id
                    .take()
                    .ok_or_else(|| invalid("--request-id is required"))?,
                expected_revision: expected_revision
                    .take()
                    .ok_or_else(|| invalid("--expected-revision is required"))?,
            };
            request.validate()?;
            match verb {
                "nodes_stop-maintenance"
                | "nodes_return-maintenance"
                | "nodes_resume-maintenance" => {
                    let action = match verb {
                        "nodes_stop-maintenance" => RaftFleetMaintenanceAction::Stop {
                            operation: request,
                            expected_process: expected_process
                                .take()
                                .ok_or_else(|| invalid("--expected-process is required"))?,
                            stop_id: stop_id
                                .take()
                                .ok_or_else(|| invalid("--stop-id is required"))?,
                        },
                        "nodes_return-maintenance" => RaftFleetMaintenanceAction::Return {
                            operation: request,
                            next_process: next_process
                                .take()
                                .ok_or_else(|| invalid("--next-process is required"))?,
                        },
                        _ => RaftFleetMaintenanceAction::Resume {
                            operation: request,
                            attestation: Box::new(
                                attestation
                                    .take()
                                    .ok_or_else(|| invalid("--attestation is required"))?,
                            ),
                            resume_id: resume_id
                                .take()
                                .ok_or_else(|| invalid("--resume-id is required"))?,
                        },
                    };
                    action.validate()?;
                    Action::GrantMaintenance(node, Box::new(action))
                }
                "nodes_prepare-maintenance" => {
                    let request = RaftFleetMaintenancePrepare {
                        operation: request,
                        expected_process: expected_process
                            .take()
                            .ok_or_else(|| invalid("--expected-process is required"))?,
                        grace_seconds: grace_seconds
                            .take()
                            .ok_or_else(|| invalid("--grace-seconds is required"))?,
                        birth_resolution: birth_resolution
                            .take()
                            .ok_or_else(|| invalid("--birth-resolution is required"))?,
                    };
                    request.validate()?;
                    Action::PrepareMaintenance(node, Box::new(request))
                }
                "nodes_cancel-maintenance" => {
                    let request = RaftFleetMaintenanceCancel {
                        operation: request,
                        fence_id: fence_id
                            .take()
                            .ok_or_else(|| invalid("--fence-id is required"))?,
                    };
                    request.validate()?;
                    Action::CancelMaintenance(node, Box::new(request))
                }
                "nodes_evacuate" if !wait => Action::Evacuate(node, Box::new(request)),
                "nodes_prepare-removal" => Action::PrepareRemoval(node, Box::new(request)),
                "nodes_stop" if !wait => {
                    let request = RaftFleetNodeStop {
                        operation: request,
                        expected_process: expected_process
                            .take()
                            .ok_or_else(|| invalid("--expected-process is required"))?,
                    };
                    request.validate()?;
                    Action::StopNode(node, Box::new(request))
                }
                "nodes_cancel-evacuation" if !wait => {
                    let request = RaftFleetNodeCancel {
                        operation: request,
                        expected_process: expected_process.take(),
                        fence_id: fence_id.take(),
                    };
                    request.validate()?;
                    Action::CancelEvacuation(node, Box::new(request))
                }
                "nodes_remove" => {
                    let request = RaftFleetNodeRemove {
                        operation: request,
                        stop_id: stop_id
                            .take()
                            .ok_or_else(|| invalid("--stop-id is required"))?,
                    };
                    request.validate()?;
                    Action::RemoveNode(node, Box::new(request))
                }
                _ => return Err(invalid("--wait is only supported for verification steps")),
            }
        }
        ("nodes_status", Some(node)) if !wait && cursor.is_none() => {
            validate_id(&node)?;
            Action::NodeStatus(node)
        }
        ("nodes_add", None) if !wait && cursor.is_none() => {
            let request = RaftFleetRegisterNode {
                catalog_id: catalog_id
                    .clone()
                    .ok_or_else(|| invalid("--catalog-id from fleet status is required"))?,
                request_id: operation_id
                    .take()
                    .ok_or_else(|| invalid("node add requires --operation-id"))?,
                expected_revision: expected_revision
                    .take()
                    .ok_or_else(|| invalid("node add requires --expected-revision"))?,
                descriptor: descriptor
                    .take()
                    .ok_or_else(|| invalid("node add requires --descriptor"))?,
            };
            request.validate()?;
            Action::NodeRegister(Box::new(request))
        }
        ("nodes_qualify" | "nodes_activate", Some(node)) if !wait && cursor.is_none() => {
            let request = RaftFleetNodeCapacity {
                catalog_id: catalog_id
                    .clone()
                    .ok_or_else(|| invalid("--catalog-id from fleet status is required"))?,
                request_id: operation_id
                    .take()
                    .ok_or_else(|| invalid("node capacity requires --operation-id"))?,
                expected_revision: expected_revision
                    .take()
                    .ok_or_else(|| invalid("node capacity requires --expected-revision"))?,
                attestation: attestation
                    .take()
                    .ok_or_else(|| invalid("node capacity requires --attestation"))?,
            };
            request.validate(&node)?;
            Action::NodeCapacity(node, Box::new(request), command == "nodes_activate")
        }
        ("discovery", Some(verb)) if verb == "set-mode" && !wait && cursor.is_none() => {
            let path = first_group_plan
                .take()
                .ok_or_else(|| invalid("--plan is required"))?;
            let request = json_file::<crate::fleet::management::RaftFleetDiscoveryChange>(&path)?;
            request.validate()?;
            check_catalog(catalog_id.as_deref(), &request.catalog_id)?;
            Action::DiscoveryMode(Box::new(request))
        }
        ("discovery", Some(verb))
            if !wait
                && (verb == "members"
                    || cursor.is_none() && matches!(verb.as_str(), "status" | "diagnose")) =>
        {
            Action::Discovery(verb, cursor.take(), limit)
        }
        ("status", None)
            if operation_id.is_none()
                && expected_revision.is_none()
                && keep.is_none()
                && policy.is_none()
                && cursor.is_none()
                && !wait =>
        {
            Action::Status
        }
        ("rebalance", None) if cursor.is_none() => Action::Begin(
            RaftFleetBegin {
                catalog_id: catalog_id
                    .clone()
                    .ok_or_else(|| invalid("--catalog-id from fleet status is required"))?,
                operation_id: operation_id
                    .take()
                    .ok_or_else(|| invalid("rebalance requires --operation-id"))?,
                expected_revision: expected_revision
                    .take()
                    .ok_or_else(|| invalid("rebalance requires --expected-revision"))?,
                keep: keep
                    .take()
                    .ok_or_else(|| invalid("rebalance requires an explicit --keep set"))?,
                policy: policy
                    .take()
                    .ok_or_else(|| invalid("rebalance requires --policy"))?,
            }
            .canonicalize()?,
        ),
        ("status", Some(id)) if !wait && cursor.is_none() => Action::Operation(id),
        ("progress", Some(id)) if !wait => Action::Progress(id, cursor.take(), limit),
        ("wait", Some(id)) if cursor.is_none() => Action::Wait(id),
        ("review-hold", Some(hold_id)) if !wait && cursor.is_none() => {
            let request = crate::fleet::management::RaftFleetAutomationReview {
                catalog_id: catalog_id
                    .clone()
                    .ok_or_else(|| invalid("--catalog-id from fleet status is required"))?,
                hold_id,
                request_id: request_id
                    .take()
                    .ok_or_else(|| invalid("review-hold requires --request-id"))?,
                expected_revision: expected_revision
                    .take()
                    .ok_or_else(|| invalid("review-hold requires --expected-revision"))?,
            };
            request.validate()?;
            Action::ReviewHold(request)
        }
        ("cancel", Some(id)) if cursor.is_none() => {
            let request = RaftFleetCancel {
                catalog_id: catalog_id
                    .clone()
                    .ok_or_else(|| invalid("--catalog-id from fleet status is required"))?,
                request_id: operation_id
                    .take()
                    .ok_or_else(|| invalid("cancel requires --operation-id"))?,
                expected_revision: expected_revision
                    .take()
                    .ok_or_else(|| invalid("cancel requires --expected-revision"))?,
            };
            request.validate(&id)?;
            Action::Cancel(id, request)
        }
        _ => return Err(invalid("unsupported fleet command or options")),
    };
    if !matches!(&action, Action::Status | Action::Discovery(..)) && catalog_id.is_none() {
        return Err(invalid("--catalog-id from fleet status is required"));
    }
    if operation_id.is_some()
        || expected_revision.is_some()
        || keep.is_some()
        || policy.is_some()
        || cursor.is_some()
        || descriptor.is_some()
        || attestation.is_some()
        || first_group_plan.is_some()
        || request_id.is_some()
        || expected_process.is_some()
        || next_process.is_some()
        || resume_id.is_some()
        || stop_id.is_some()
        || fence_id.is_some()
        || grace_seconds.is_some()
        || birth_resolution.is_some()
    {
        return Err(invalid("options do not apply to this command"));
    }
    if let Action::Operation(id)
    | Action::Progress(id, ..)
    | Action::Wait(id)
    | Action::Cancel(id, _) = &action
    {
        validate_id(id)?;
    }
    let admin_url = admin_url
        .or_else(|| std::env::var("CELLULE_ADMIN_URL").ok())
        .ok_or_else(|| invalid("--admin-url or CELLULE_ADMIN_URL is required"))?;
    let token = if let Some(file) = token_file {
        String::from_utf8(read_file(&file, 8192)?).map_err(|_| invalid("invalid token file"))?
    } else {
        std::env::var("CELLULE_ADMIN_TOKEN")
            .map_err(|_| invalid("CELLULE_ADMIN_TOKEN or --token-file is required"))?
    };
    let token = token.trim().to_owned();
    if token.len() < 32
        || token.len() > 8192
        || reqwest::header::HeaderValue::from_str(&format!("Bearer {token}")).is_err()
    {
        return Err(invalid("invalid management credential"));
    }
    Ok(Options {
        action,
        fleet,
        catalog_id,
        admin_url,
        token,
        wait,
        timeout: Duration::from_secs(seconds),
    })
}

fn set<T>(slot: &mut Option<T>, value: T) -> Result<()> {
    if slot.replace(value).is_some() {
        Err(invalid("duplicate option"))
    } else {
        Ok(())
    }
}

fn read_file(path: &str, limit: usize) -> Result<Vec<u8>> {
    let file =
        std::fs::File::open(path).map_err(|_| invalid("cannot open the requested input file"))?;
    let mut bytes = Vec::new();
    file.take(limit as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| invalid("cannot read the requested input file"))?;
    if bytes.len() > limit {
        return Err(invalid("input file exceeds its byte limit"));
    }
    Ok(bytes)
}

fn json_file<T: serde::de::DeserializeOwned>(path: &str) -> Result<T> {
    serde_json::from_slice(&read_file(path, 16 * 1024)?).map_err(|_| invalid("invalid JSON input"))
}

pub(super) fn validate_id(value: &str) -> Result<()> {
    let mut bytes = [0; 16];
    if value.len() != 32
        || hex::decode_to_slice(value, &mut bytes).is_err()
        || hex::encode(bytes) != value
        || bytes == [0; 16]
    {
        Err(invalid(
            "operation IDs require 32 nonzero lowercase hexadecimal digits",
        ))
    } else {
        Ok(())
    }
}

pub(super) fn validate_catalog(value: &str) -> Result<()> {
    let mut bytes = [0; 32];
    if value.len() != 64
        || hex::decode_to_slice(value, &mut bytes).is_err()
        || hex::encode(bytes) != value
        || bytes == [0; 32]
    {
        Err(invalid(
            "catalog ID requires 64 nonzero lowercase hexadecimal digits",
        ))
    } else {
        Ok(())
    }
}
