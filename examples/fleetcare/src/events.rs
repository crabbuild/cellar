// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! The work-order event stream on shared cell groups. Each accepted work-order
//! command emits one event in its command transaction; the audit and billing
//! subscriptions read it independently.
use crate::config::SCRIPT;
use cellule::sdk::event_stream::*;
use serde::{Deserialize, Serialize};

/// The binding work-order books publish through.
pub const BINDING: &str = "WORK_ORDER_EVENTS";

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkOrderEvent {
    pub key: String,
    pub tenant: usize,
    pub book: usize,
    pub action: String,
    pub version: u64,
}

impl Event for WorkOrderEvent {
    const FAMILY: &'static str = "fleetcare-work-orders";
    const VERSION: u32 = 1;

    fn key(&self) -> &str {
        &self.key
    }
}

fn resource() -> Resource {
    Resource {
        tenant: "fleetcare".into(),
        application: SCRIPT.into(),
        id: "00000000000000000000000000000f01".into(),
        name: "work-orders".into(),
        family: WorkOrderEvent::FAMILY.into(),
    }
}

const SUBSCRIPTIONS: [&str; 2] = ["audit", "billing"];

pub fn binding() -> Binding {
    Binding {
        environment: BINDING.into(),
        resource: resource(),
        principal: SCRIPT.into(),
        grant: "fleetcare".into(),
        publish: true,
        read: true,
        subscriptions: SUBSCRIPTIONS.iter().map(|&name| name.into()).collect(),
        administer: true,
    }
}

pub fn definition() -> Definition {
    Definition {
        resource: resource(),
        revision: 1,
        retention: Retention::Bounded,
        max_bytes: 4 << 20,
        max_records: 10_000,
        max_age_ms: 7 * 86_400_000,
        grants: vec![Grant::from_binding(&binding())],
        subscriptions: SUBSCRIPTIONS
            .iter()
            .map(|&name| SubscriptionDefinition {
                name: name.into(),
                start: Start::Earliest,
                required: false,
            })
            .collect(),
    }
}
