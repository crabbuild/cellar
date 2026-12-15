// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! One node queue and physical shutdown owner. Provisioning has independent
//! admission so command ownership need not recursively acquire its own budget.
use super::*;

pub(super) enum Request {
    Archive(Box<archive::Request>),
    EnsureArchive(cellar_logic::cell_group::GroupHistory),
    S3(Box<archive::settlement::Request>),
    Registration(Box<registration::Request>),
    Retirement(Box<retirement::Request>),
    Reclamation(Box<source_reclaim::Request>),
    Provision(Box<provision::Request>),
    Command(Box<commands::Request>),
    ReceiptSettlement(Box<binding_settlement::Request>),
    Query(Box<queries::Request>),
    Enrollment(Box<enrollments::Request>),
}

pub(super) enum Completed {
    Command(Box<commands::Completed>),
    ReceiptSettlement(Box<binding_settlement::Unresolved>),
    Enrollment(Box<enrollments::Completed>),
    Settled,
}

impl Completed {
    pub fn group(&self) -> Option<cellar_logic::cell_group::GroupHistory> {
        match self {
            Self::Command(done) => done.invocation.as_ref().and_then(|i| i.unresolved_group()),
            Self::ReceiptSettlement(done) => Some(done.group),
            Self::Enrollment(done) => done.invocation.unresolved_group(),
            Self::Settled => None,
        }
    }

    /// The cell of a native callback refused before its claim could commit.
    /// Its installation is unchanged and still due.
    pub fn refused_callback(&self) -> Option<&cellar_logic::cell_group::CellHistory> {
        match self {
            Self::Command(done) if done.error.as_ref().is_some_and(|error| !error.ambiguous) => {
                done.invocation.as_ref()?.native_callback_cell()
            }
            _ => None,
        }
    }

    pub fn failure(&self) -> Option<CellGroupControllerError> {
        match self {
            Self::Command(done) if done.invocation.as_ref().is_some_and(|i| i.unresolved()) => {
                Some(done.error.clone().map_or(
                    CellGroupControllerError::Invalid("unresolved successful command"),
                    CellGroupControllerError::Command,
                ))
            }
            Self::Enrollment(done) if done.invocation.unresolved() => {
                Some(done.error.clone().map_or(
                    CellGroupControllerError::Invalid("unresolved successful enrollment"),
                    CellGroupControllerError::Enrollment,
                ))
            }
            Self::ReceiptSettlement(done) => Some(done.failure.clone()),
            _ => None,
        }
    }
}

pub(super) async fn drive(
    request: Request,
    runtime: CellGroupRuntime,
    sql: CellGroupSqlPool,
    shared: Arc<Shared>,
    progress: tokio::sync::watch::Receiver<()>,
    transport: RaftTransport,
) -> Completed {
    match request {
        Request::Reclamation(_)
        | Request::Retirement(_)
        | Request::Registration(_)
        | Request::Provision(_)
        | Request::Archive(_)
        | Request::EnsureArchive(_)
        | Request::S3(_) => {
            unreachable!("registration has its own physical join owner")
        }
        Request::Command(request) => {
            match commands::drive(*request, runtime, sql, shared, progress, transport).await {
                Some(done) => Completed::Command(Box::new(done)),
                None => Completed::Settled,
            }
        }
        Request::ReceiptSettlement(request) => request.drive(runtime, sql, &shared, progress).await,
        Request::Enrollment(request) => Completed::Enrollment(Box::new(
            enrollments::drive(*request, runtime, sql, shared, progress, transport).await,
        )),
        Request::Query(request) => {
            queries::drive(*request, runtime, sql, shared, transport).await;
            Completed::Settled
        }
    }
}
