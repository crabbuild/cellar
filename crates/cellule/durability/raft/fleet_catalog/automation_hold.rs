// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A correlated-loss hold gates new work independently of the disruption
//! owner. Recording, reviewing or clearing it never settles an entered action.
use super::*;
use crate::raft::fleet_stop::BootBinding;
use serde::Deserialize;

const PREFIX: &str = "automation-hold/";
const KIND: u8 = 191;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Subject {
    pub node: [u8; 16],
    pub process: [u8; 16],
    pub boot: [u8; 16],
    pub epoch: u64,
}

impl From<&BootBinding> for Subject {
    fn from(binding: &BootBinding) -> Self {
        Self {
            node: binding.node,
            process: binding.process,
            boot: binding.boot,
            epoch: binding.epoch,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Hold {
    pub id: [u8; 16],
    pub raised_revision: u64,
    pub observer: Subject,
    pub failures: [Subject; 2],
    pub reviewed_revision: Option<u64>,
}

impl Hold {
    pub(super) fn validate(&self, revision: u64) -> Result<()> {
        if self.id == [0; 16]
            || self.raised_revision < 2
            || self.raised_revision > revision
            || self
                .reviewed_revision
                .is_some_and(|r| r <= self.raised_revision || r > revision)
            || self.failures[0].node >= self.failures[1].node
            || self.failures.iter().any(|s| s.node == self.observer.node)
            || self.failures.iter().chain([&self.observer]).any(|s| {
                s.node == [0; 16] || s.process == [0; 16] || s.boot == [0; 16] || s.epoch == 0
            })
        {
            return Err(FleetCatalogError::Corrupt("automation hold"));
        }
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
enum Event {
    Raise {
        observer: Subject,
        failures: [Subject; 2],
    },
    Review,
    Clear {
        observer: Subject,
        reviewed_revision: u64,
    },
}

impl FleetSnapshot {
    pub(crate) fn automation_hold(&self) -> Option<&Hold> {
        self.head.automation_hold.as_deref()
    }

    pub(super) fn permit_elective(&self) -> Result<()> {
        if let Some(hold) = self.automation_hold() {
            return Err(FleetCatalogError::DisruptionInProgress { operation: hold.id });
        }
        Ok(())
    }

    // Check private authority before writing even an uncommitted request.
    pub(super) fn check_automation_event(
        &self,
        request: &FleetMutation,
        authority: resources::Authority,
    ) -> Result<Option<Box<Hold>>> {
        let owned = authority == resources::Authority::AutomationHold;
        let row = request
            .changes
            .iter()
            .find(|row| row.table == FleetTable::Operations && row.key.starts_with(PREFIX));
        if owned != row.is_some() {
            return Err(FleetCatalogError::Invalid("automation hold authority"));
        }
        let Some(row) = row else {
            if matches!(
                authority,
                resources::Authority::FailureAdmission | resources::Authority::TopologyAdmission
            ) {
                self.permit_elective()?;
            }
            return Ok(self.head.automation_hold.clone());
        };
        if request.changes.len() != 1 || row.key != format!("{PREFIX}{}", hex::encode(request.id)) {
            return Err(FleetCatalogError::Invalid("automation hold event"));
        }
        let event: Event = decode(
            KIND,
            row.value.as_deref().ok_or(FleetCatalogError::Conflict)?,
            4096,
        )?;
        let revision = self
            .revision()
            .checked_add(1)
            .ok_or(FleetCatalogError::Limit)?;
        let mut current = self.head.automation_hold.clone();
        match event {
            Event::Raise { observer, failures } => {
                if request.operation != request.id
                    || current
                        .as_ref()
                        .is_some_and(|h| h.reviewed_revision.is_none())
                {
                    return Err(FleetCatalogError::Conflict);
                }
                let next = Hold {
                    id: request.id,
                    observer,
                    failures,
                    raised_revision: revision,
                    reviewed_revision: None,
                };
                next.validate(revision)?;
                current = Some(Box::new(next));
            }
            Event::Review => {
                let hold = current.as_mut().ok_or(FleetCatalogError::Conflict)?;
                if hold.id != request.operation || hold.reviewed_revision.is_some() {
                    return Err(FleetCatalogError::Conflict);
                }
                hold.reviewed_revision = Some(revision);
            }
            Event::Clear {
                reviewed_revision, ..
            } => {
                let hold = current.as_ref().ok_or(FleetCatalogError::Conflict)?;
                if hold.id != request.operation
                    || hold.reviewed_revision != Some(reviewed_revision)
                    || self.disruption_held()
                {
                    return Err(FleetCatalogError::Conflict);
                }
                current = None;
            }
        }
        Ok(current)
    }
}

impl FleetCatalog {
    async fn record_automation_event(
        &self,
        snapshot: &FleetSnapshot,
        event: Event,
        review: Option<&FleetRequestIdentity>,
        timeout: Duration,
        check: impl FnOnce() -> Result<()>,
    ) -> Result<FleetCommit> {
        self.check_snapshot(snapshot)?;
        let bytes = encode(KIND, &event, 4096)?;
        let request = if let Some(request) = review {
            request.clone()
        } else {
            let mut key = b"cellule-automation-hold-1".to_vec();
            key.extend_from_slice(&self.birth_owner()?.catalog);
            key.extend_from_slice(&snapshot.revision().to_be_bytes());
            key.extend_from_slice(&bytes);
            let mut id = [0; 16];
            id.copy_from_slice(&hash(&key)[..16]);
            FleetRequestIdentity {
                id,
                operation: if matches!(event, Event::Raise { .. }) {
                    id
                } else {
                    snapshot
                        .automation_hold()
                        .ok_or(FleetCatalogError::Conflict)?
                        .id
                },
                expected_revision: snapshot.revision(),
                principal: "fleet-failure-recovery".into(),
            }
        };
        let mutation = FleetMutation {
            id: request.id,
            operation: request.operation,
            principal: request.principal,
            expected_revision: request.expected_revision,
            changes: vec![FleetChange {
                table: FleetTable::Operations,
                key: format!("{PREFIX}{}", hex::encode(request.id)),
                value: Some(bytes),
            }],
        };
        mutation.validate()?;
        self.run(
            timeout,
            self.commit_with_disruption(
                snapshot,
                &mutation,
                None,
                resources::Authority::AutomationHold,
                check,
            ),
        )
        .await
    }

    pub(super) async fn hold_automation(
        &self,
        snapshot: &FleetSnapshot,
        observer: &BootBinding,
        failures: [&BootBinding; 2],
        timeout: Duration,
    ) -> Result<FleetCommit> {
        let mut failures = failures.map(Subject::from);
        failures.sort_by_key(|s| s.node);
        self.record_automation_event(
            snapshot,
            Event::Raise {
                observer: observer.into(),
                failures,
            },
            None,
            timeout,
            || Ok(()),
        )
        .await
    }

    pub(crate) async fn review_automation_hold(
        &self,
        snapshot: &FleetSnapshot,
        request: &FleetRequestIdentity,
        timeout: Duration,
    ) -> Result<FleetCommit> {
        self.record_automation_event(snapshot, Event::Review, Some(request), timeout, || Ok(()))
            .await
    }

    pub(super) async fn clear_automation_hold(
        &self,
        snapshot: &FleetSnapshot,
        observer: &BootBinding,
        reviewed_revision: u64,
        timeout: Duration,
        check: impl FnOnce() -> Result<()>,
    ) -> Result<FleetCommit> {
        self.record_automation_event(
            snapshot,
            Event::Clear {
                observer: observer.into(),
                reviewed_revision,
            },
            None,
            timeout,
            check,
        )
        .await
    }
}

#[cfg(test)]
#[path = "automation_hold_tests.rs"]
mod tests;
