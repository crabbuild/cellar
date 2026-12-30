// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use cellule_logic::consensus::ClientId;

/// What an application can learn from a dispatch error through its public API.
#[derive(Debug, Default, PartialEq)]
struct Reading {
    refusal: Option<CommandFailure>,
    ambiguous_command: Option<CommandId>,
    uncertain: bool,
    deadline_exceeded: bool,
    not_ready: bool,
    not_leader: bool,
    overloaded: bool,
}

fn read(error: &CellDispatchError) -> Reading {
    Reading {
        refusal: error.refusal().cloned(),
        ambiguous_command: error.ambiguous_command(),
        uncertain: error.is_uncertain(),
        deadline_exceeded: error.is_deadline_exceeded(),
        not_ready: error.is_not_ready(),
        not_leader: error.is_not_leader(),
        overloaded: error.is_overloaded(),
    }
}

fn routing(reason: CellRoutingFailure, ambiguous_command: Option<CommandId>) -> CellDispatchError {
    CellDispatchError::routing(CellRoutingError {
        reason,
        ambiguous_command,
    })
}

fn refused(failure: CommandFailure) -> Reading {
    Reading {
        refusal: Some(failure),
        ..Reading::default()
    }
}

#[test]
fn public_predicates_classify_each_internal_fault() {
    let command = CommandId::new(ClientId::new([7; 16]).unwrap(), 3).unwrap();
    let failure = CommandFailure::StorageFull;
    let cases = [
        (
            "runtime not ready",
            CellDispatchError::runtime(RuntimeError::NotReady),
            Reading {
                not_ready: true,
                ..refused(CommandFailure::Unavailable)
            },
        ),
        (
            "origin refused",
            CellDispatchError::transport(TransportError::CommandOriginRefused),
            refused(CommandFailure::Unavailable),
        ),
        (
            "execution refusal",
            CellDispatchError::execution(ExecutionError::Refused(failure.clone())),
            refused(failure.clone()),
        ),
        (
            "remote query refusal",
            CellDispatchError::transport(TransportError::Query(failure.clone())),
            refused(failure.clone()),
        ),
        (
            "remote command refusal",
            CellDispatchError::transport(TransportError::Command(failure.clone())),
            refused(failure.clone()),
        ),
        (
            "remote command rejected",
            CellDispatchError::transport(TransportError::CommandRejected(failure.clone())),
            refused(failure.clone()),
        ),
        (
            "command not sent",
            CellDispatchError::transport(TransportError::CommandNotSent(failure.clone())),
            refused(failure.clone()),
        ),
        (
            "execution uncertain",
            CellDispatchError::execution(ExecutionError::Uncertain),
            Reading {
                uncertain: true,
                ..Reading::default()
            },
        ),
        (
            "runtime deadline",
            CellDispatchError::runtime(RuntimeError::DeadlineExceeded),
            Reading {
                deadline_exceeded: true,
                ..Reading::default()
            },
        ),
        (
            "routing deadline",
            routing(CellRoutingFailure::Deadline, None),
            Reading {
                deadline_exceeded: true,
                ..Reading::default()
            },
        ),
        (
            "routing after submission",
            routing(CellRoutingFailure::AttemptsExhausted, Some(command)),
            Reading {
                ambiguous_command: Some(command),
                ..Reading::default()
            },
        ),
        (
            "runtime not leader",
            CellDispatchError::runtime(RuntimeError::NotLeader),
            Reading {
                not_leader: true,
                ..Reading::default()
            },
        ),
        (
            "runtime overloaded",
            CellDispatchError::runtime(RuntimeError::Overloaded),
            Reading {
                overloaded: true,
                ..Reading::default()
            },
        ),
        (
            "execution busy",
            CellDispatchError::execution(ExecutionError::Busy),
            Reading {
                overloaded: true,
                ..Reading::default()
            },
        ),
        (
            "transport overloaded",
            CellDispatchError::transport(TransportError::Overloaded),
            Reading {
                overloaded: true,
                ..Reading::default()
            },
        ),
        // A closed runtime stays outside the public predicates; only
        // verification code tells it apart, through `dispatch_fault`.
        (
            "runtime closed",
            CellDispatchError::runtime(RuntimeError::Closed),
            Reading::default(),
        ),
        (
            "transport timeout",
            CellDispatchError::transport(TransportError::Timeout),
            Reading::default(),
        ),
        (
            "invalid request",
            CellDispatchError::Invalid("bad request"),
            Reading::default(),
        ),
    ];
    for (name, error, expected) in cases {
        assert_eq!(read(&error), expected, "{name}");
    }
}

#[test]
fn an_expired_remote_read_reports_its_deadline() {
    let lost = || TransportError::Io("stream closed".into());
    for error in [lost(), TransportError::Timeout] {
        let error = CellDispatchError::remote_read(error, true);
        assert!(error.is_deadline_exceeded());
        assert_eq!(error.refusal(), None);
    }
    // Before the deadline a lost stream is an unavailable replica.
    assert_eq!(
        read(&CellDispatchError::remote_read(lost(), false)),
        refused(CommandFailure::Unavailable)
    );
    // An authenticated refusal keeps its meaning, however late it arrives.
    assert_eq!(
        read(&CellDispatchError::remote_read(
            TransportError::Query(CommandFailure::VersionUnavailable),
            true,
        )),
        refused(CommandFailure::VersionUnavailable)
    );
}
