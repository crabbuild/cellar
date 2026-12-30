// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use crate::{api::ApiError, audit::AuditStore, raft::*, Console, Permission, Principal};
use axum::{
    extract::{rejection::JsonRejection, Path, State},
    response::{IntoResponse, Response},
    Extension, Json,
};
use cellule::fleet::management::{
    RaftFleetFailure, RaftFleetParkPhase, RaftFleetParkRequest, RaftFleetParkStatus,
    RaftFleetWakeStatus,
};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Action {
    Park,
    Status,
    Wake,
}

#[derive(Serialize)]
#[serde(untagged)]
enum Outcome {
    Park(RaftFleetParkStatus),
    Wake(RaftFleetWakeStatus),
}

impl Outcome {
    /// What the log says of a change that the fleet answered. A wake can end a
    /// park that no voter carried out, and that park never took effect.
    fn record(&self) -> &'static str {
        match self {
            Self::Park(park) if park.phase == RaftFleetParkPhase::Superseded => "superseded",
            Self::Park(_) | Self::Wake(_) => "accepted",
        }
    }

    /// An answered wake also says what became of the park that it ended, which
    /// settles the record of a park whose own answer was lost.
    fn settle_park(
        &self,
        audit: &AuditStore,
        fleet: &str,
        actor: &str,
        record: &str,
    ) -> anyhow::Result<()> {
        let Self::Wake(wake) = self else {
            return Ok(());
        };
        let status = match wake.park.phase {
            RaftFleetParkPhase::Superseded => "superseded",
            RaftFleetParkPhase::Delivered => "accepted",
            RaftFleetParkPhase::Negotiating => return Ok(()),
        };
        audit.reconcile_park(fleet, actor, record, status)
    }
}

/// The log record of a park. Its wake names the same request.
fn park_record(request: &RaftFleetParkRequest) -> String {
    format!("raft-{}-{}", request.catalog_id, request.request_id)
}

pub(crate) async fn dispatch(
    State(console): State<Arc<Console>>,
    Extension(principal): Extension<Principal>,
    Path((fleet, namespace, operation, action)): Path<(String, String, String, Action)>,
    body: Result<Json<RaftFleetParkRequest>, JsonRejection>,
) -> Result<Response, ApiError> {
    let permission = match action {
        Action::Status => Permission::MetadataRead,
        Action::Park | Action::Wake => Permission::FleetTopology,
    };
    principal.require(&fleet, permission)?;
    let request = match body {
        Ok(Json(request)) => request,
        Err(rejected) => return Ok(failure(unreadable("expected a group park plan with a group ID, incarnation and distinct request and settlement IDs", rejected))),
    };
    if let Err(error) = request.validate(&namespace, &operation) {
        return Ok(failure(error));
    }
    let control = match backend(&console, &fleet) {
        Ok(control) => control,
        Err(error) => return Ok(failure(error)),
    };
    let (audit_id, verb) = match action {
        Action::Status => {
            return Ok(
                match control
                    .park_group_status(&principal.id, &request, TIMEOUT)
                    .await
                {
                    Ok(value) => Json(value).into_response(),
                    Err(error) => failure(error),
                },
            );
        }
        Action::Park => (park_record(&request), "park"),
        Action::Wake => (
            format!(
                "raft-wake-{}-{}",
                request.catalog_id, request.settlement_request_id
            ),
            "wake",
        ),
    };
    let fingerprint = match serde_json::to_vec(&request) {
        Ok(bytes) => hex_digest(&bytes),
        Err(_) => {
            return Ok(failure(RaftFleetFailure::invalid(
                "could not encode the group park plan for audit",
            )))
        }
    };
    let (park, park_fleet) = (park_record(&request), fleet.clone());
    let park_actor = principal.id.clone();
    let owner = console.clone();
    let actor = principal.id.clone();
    let begin = console.domain.blocking(move || {
        owner.audit.begin_attempt(
            &audit_id,
            &fleet,
            &actor,
            &format!("raft/namespaces/{namespace}/parks/{operation}/{verb}"),
            &format!("raft_group_{verb}"),
            &fingerprint,
        )
    });
    let mut audit = match begin {
        Ok(task) => match task.await {
            Ok(Ok(audit)) => audit,
            Ok(Err(error)) => return Ok(audit_failure(error)),
            Err(error) => return Ok(audit_failure(error.into())),
        },
        Err(error) => return Ok(audit_failure(error.into())),
    };
    let result = match action {
        Action::Park => control
            .park_group(&principal.id, &request, TIMEOUT)
            .await
            .map(Outcome::Park),
        Action::Wake => control
            .wake_group(&principal.id, &request, TIMEOUT)
            .await
            .map(Outcome::Wake),
        Action::Status => unreachable!("status returns before audit"),
    };
    let owner = console.clone();
    let completed = console.domain.blocking(move || {
        if let Ok(outcome) = &result {
            if let Err(error) = outcome.settle_park(&owner.audit, &park_fleet, &park_actor, &park) {
                return Ok(audit_failure(error));
            }
        }
        let status = result.as_ref().map_or("accepted", Outcome::record);
        finish_with_status(&owner, &mut audit, result, status)
    });
    match completed {
        Ok(task) => match task.await {
            Ok(result) => result,
            Err(error) => Ok(audit_failure(error.into())),
        },
        Err(error) => Ok(audit_failure(error.into())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::audit::Begin;

    /// A retry after a wake answers with the park, which was never carried out.
    #[test]
    fn a_park_that_a_wake_ended_is_not_recorded_as_accepted() {
        let park = |phase| {
            Outcome::Park(RaftFleetParkStatus {
                catalog_id: String::new(),
                namespace_id: String::new(),
                group: cellule::fleet::management::RaftFleetTransitionGroup {
                    group_id: String::new(),
                    incarnation_id: String::new(),
                },
                operation_id: String::new(),
                generation: 1,
                phase,
                observed_revision: 1,
            })
        };
        assert_eq!(park(RaftFleetParkPhase::Delivered).record(), "accepted");
        assert_eq!(park(RaftFleetParkPhase::Superseded).record(), "superseded");
    }

    /// Only a wake ends a park, and it says whether the park was carried out.
    #[test]
    fn a_wake_settles_the_record_of_a_park_whose_answer_was_lost() -> anyhow::Result<()> {
        let directory = tempfile::tempdir()?;
        let audit = AuditStore::open(&directory.path().join("audit.sqlite"))?;
        let group = cellule::fleet::management::RaftFleetTransitionGroup {
            group_id: String::new(),
            incarnation_id: String::new(),
        };
        for (request_id, phase, status) in [
            ("1", RaftFleetParkPhase::Superseded, "superseded"),
            ("2", RaftFleetParkPhase::Delivered, "accepted"),
            ("3", RaftFleetParkPhase::Negotiating, "outcome_unknown"),
        ] {
            let request = RaftFleetParkRequest {
                catalog_id: "catalog".into(),
                namespace_id: String::new(),
                group: group.clone(),
                operation_id: String::new(),
                request_id: request_id.into(),
                settlement_request_id: String::new(),
                expected_revision: 1,
            };
            let record = park_record(&request);
            let Begin::Started(mut park) = audit.begin_attempt(
                &record,
                "fleet",
                "alice",
                "parks",
                "raft_group_park",
                "digest",
            )?
            else {
                anyhow::bail!("new park expected")
            };
            audit.finish(&mut park, "outcome_unknown")?;
            let wake = Outcome::Wake(RaftFleetWakeStatus {
                park: RaftFleetParkStatus {
                    catalog_id: request.catalog_id.clone(),
                    namespace_id: request.namespace_id.clone(),
                    group: group.clone(),
                    operation_id: request.operation_id.clone(),
                    generation: 1,
                    phase,
                    observed_revision: 1,
                },
                applied_index: 1,
                applied_term: 1,
            });
            wake.settle_park(&audit, "fleet", "alice", &record)?;
            let settled = audit
                .list("fleet")?
                .into_iter()
                .find(|operation| operation.id == record)
                .map(|operation| operation.status);
            assert_eq!(settled.as_deref(), Some(status), "{request_id}");
        }
        Ok(())
    }
}
