// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Arm a real archive write fault at the committed source settlement's S3 handoff.

use crate::raft::cell_groups::CellCommandRequest;
use crate::storage::raft_binding_recovery::{Settlement, SETTLE, SETTLE_ABORT, SETTLE_ARMED};
use cellule_logic::{
    cell_group::CellHistory,
    consensus::{ClientId, CommandId},
};
use std::sync::{Arc, Mutex, Weak};

type InstallFault = Box<dyn FnOnce() + Send>;

struct State {
    source: CellHistory,
    parent: CommandId,
    fault: Option<InstallFault>,
    submitted: Option<CommandId>,
    reconciled: Option<CommandId>,
}

static ARMS: Mutex<Vec<Weak<Mutex<State>>>> = Mutex::new(Vec::new());

/// Keep the plan alive for this fixture. Dropping it removes its observer.
pub struct Arm(Arc<Mutex<State>>);

impl Arm {
    pub fn new(source: CellHistory, parent: CommandId, fault: InstallFault) -> Self {
        let state = Arc::new(Mutex::new(State {
            source,
            parent,
            fault: Some(fault),
            submitted: None,
            reconciled: None,
        }));
        let mut arms = ARMS.lock().unwrap();
        arms.retain(|state| state.strong_count() > 0);
        arms.push(Arc::downgrade(&state));
        Self(state)
    }

    pub fn snapshot(&self) -> (Option<CommandId>, Option<CommandId>) {
        let state = self.0.lock().unwrap();
        (state.submitted, state.reconciled)
    }
}

fn with_matching(source: &CellHistory, parent: CommandId, update: impl Fn(&mut State)) {
    for arm in ARMS.lock().unwrap().iter().filter_map(Weak::upgrade) {
        let mut state = arm.lock().unwrap();
        if &state.source == source && state.parent == parent {
            update(&mut state);
        }
    }
}

pub(crate) fn before_archive(source: &CellHistory, request: &CellCommandRequest) {
    if !matches!(
        request.contract.operation.as_str(),
        SETTLE | SETTLE_ABORT | SETTLE_ARMED
    ) {
        return;
    }
    let Ok(settlement) = serde_json::from_slice::<Settlement>(&request.input) else {
        return;
    };
    let Some(parent) = ClientId::new(settlement.key.client)
        .ok()
        .and_then(|client| CommandId::new(client, settlement.key.sequence).ok())
    else {
        return;
    };
    with_matching(source, parent, |state| {
        if let Some(fault) = state.fault.take() {
            (fault)();
            state.submitted = Some(request.id);
        }
    });
}

pub(crate) fn receipt_proved(source: &CellHistory, parent: CommandId, settlement: CommandId) {
    with_matching(source, parent, |state| {
        if state.submitted == Some(settlement) {
            state.reconciled = Some(settlement);
        }
    });
}
