// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Retain admitted starts while their disposable workspace's physical owner runs.

use super::super::workspace_opening::SqlOpening;
use super::*;
use std::task::{Context, Poll, Waker};

struct CommandStart {
    forecast: Option<SettlementForecast>,
    incremental: bool,
    stage: Capture,
    authority: Option<CellExecutionAuthority>,
    activation: Option<RpcActivation>,
}

struct EnrollmentStart {
    options: CellSqlOptions,
    authority: Option<CellEnrollmentAuthority>,
    attempt: CellEnrollmentAttempt,
    callback: Initializer,
    lease: CellLease,
    bytes: Arc<Bytes>,
}

enum Starting {
    Command(Box<CommandStart>),
    Enrollment(Box<EnrollmentStart>),
}

impl Starting {
    fn check(&self, closed: bool, stopped: bool, now: u64) -> Result<(), ExecutionError> {
        if closed || stopped {
            return Err(unavailable());
        }
        match self {
            Self::Command(command) => {
                // The opening rechecks live pressure. Only the actual caller
                // deadline is a storage deadline during a capacity wait.
                if command.stage.mode.entered().expired(now) {
                    return Err(crate::raft::execution::authority_failure(
                        RuntimeError::DeadlineExceeded,
                    ));
                }
                command
                    .authority
                    .as_ref()
                    .ok_or_else(unavailable)?
                    .check()
                    .map_err(crate::raft::execution::authority_failure)?;
                if command
                    .activation
                    .as_ref()
                    .and_then(|a| a.activation.as_ref())
                    .is_some_and(|a| !a.live())
                {
                    return Err(unavailable());
                }
                Ok(())
            }
            Self::Enrollment(enrollment) => enrollment
                .authority
                .as_ref()
                .ok_or_else(unavailable)?
                .check()
                .map_err(crate::raft::execution::authority_failure),
        }
    }

    fn close_activation(&mut self) -> Result<(), ExecutionError> {
        match self {
            Self::Command(command) => command
                .activation
                .take()
                .map_or(Ok(()), RpcActivation::close),
            Self::Enrollment(_) => Ok(()),
        }
    }
}

enum Start {
    Opening(Box<(CellSqlOptions, Starting)>),
    Warm(Box<(Capture, CellPrivateExecutor, Option<RpcActivation>)>),
    Replay(Box<CellSqlEnrollment>),
}

enum Opened {
    Command(Box<CellPrivateExecutor>),
    Enrollment(Box<CellPrivateEnrollment>),
}

pub(super) struct Opening {
    // Join physical custody before request admission, including unwinding.
    // SQLite, continuation and callback execution stay on this SQL worker.
    task: SqlOpening,
    pub(super) cell: CellHistory,
    starting: Starting,
    reply: oneshot::Sender<SqlReply>,
    timer: crate::raft::performance::Timer,
    opening_timer: crate::raft::performance::Timer,
    waker: Waker,
    _slot: super::cleanup::Reservation,
}

impl Opening {
    pub(super) fn contended(&self) -> bool {
        self.task.deferred() || self.task.waiting_for_capacity()
    }

    pub(super) fn close(mut self, closure: rpc::Closure) -> Result<(), ExecutionError> {
        let joined = self.task.close(&self.waker);
        let retired = self.starting.close_activation();
        self.opening_timer.finish(false);
        self.timer.finish(false);
        closure.complete(self.reply);
        joined.and(retired)
    }
}

pub(super) struct Completion {
    pub(super) defer: bool,
    pub(super) reply: oneshot::Sender<SqlReply>,
    pub(super) slot: WorkerReservation,
    pub(super) timer: crate::raft::performance::Timer,
}

impl Cells {
    pub(super) fn start_opening(
        &mut self,
        cell: CellHistory,
        action: Action,
        completion: Completion,
        max: usize,
        domain: &crate::asyncrt::DomainToken,
        now: u64,
    ) {
        let Completion {
            defer,
            reply,
            slot,
            timer,
        } = completion;
        let start = (|| {
            self.check_capacity(&cell, max)?;
            if reply.is_closed() {
                return Err(unavailable());
            }
            match action {
                Action::Stage(stage) => {
                    if stage.authority.cell().version.history != cell {
                        return Err(ExecutionError::Invalid("SQL cell history"));
                    }
                    stage
                        .authority
                        .check()
                        .map_err(crate::raft::execution::authority_failure)?;
                    // Binding settlement carries the original operation's
                    // name. Its private callback still requires a joined writer.
                    let requires_joined_writer =
                        matches!(&stage.callback, Callback::ReceiptSettlement(_))
                            || matches!(
                                stage.attempt.request.operation.as_str(),
                                crate::raft::execution::binding_seal::OPERATION
                                    | crate::storage::raft_binding_recovery::CLAIM
                                    | crate::storage::raft_binding_recovery::SETTLE
                                    | crate::storage::raft_binding_recovery::SETTLE_ABORT
                                    | crate::storage::raft_binding_recovery::SETTLE_ARMED
                                    | crate::storage::raft_binding_recovery::CONFIRM
                                    | crate::raft::receipts::SETTLE_INVOCATION
                            );
                    if requires_joined_writer
                        && self.suspended.iter().any(|rpc| rpc.belongs_to(&cell))
                    {
                        return Err(ExecutionError::Busy);
                    }
                    // Reject only a validated cached input conflict, before
                    // workspace I/O or admission of another native instance.
                    let activation = if stage.is_cell_rpc() {
                        Some(self.start_activation(&cell, &stage, now)?)
                    } else {
                        None
                    };
                    let Stage {
                        forecast,
                        incremental,
                        options,
                        authority,
                        attempt,
                        mode,
                        callback,
                        lease,
                        bytes,
                    } = *stage;
                    let capture = Capture {
                        options: options.clone(),
                        attempt,
                        mode,
                        callback,
                        lease,
                        bytes,
                    };
                    let mut authority = authority;
                    if let Some(parked) = self.warm_writers.take(&cell) {
                        let reuse = self
                            .performance
                            .timer(crate::raft::performance::Operation::SqlWorkspaceReuse);
                        let (writer, pin) = parked.into_parts();
                        let resumed = match &options {
                            CellSqlOptions::Materialized(materialized) => {
                                writer.resume_materialized(materialized, authority)
                            }
                            CellSqlOptions::Extents(rooted) => writer.resume_rooted(
                                &rooted.images,
                                rooted.application_digest,
                                rooted.limits,
                                &rooted.sqlite_vfs,
                                self.root_apply_limits,
                                authority,
                            ),
                        };
                        match resumed {
                            Ok(executor) => {
                                reuse.finish(true);
                                drop(pin);
                                return Ok(Start::Warm(Box::new((capture, executor, activation))));
                            }
                            Err(refused) => {
                                reuse.finish(false);
                                let (writer, returned) = *refused;
                                authority = returned;
                                self.evict_warm_writer(writer, pin, domain);
                            }
                        }
                    }
                    Ok(Start::Opening(Box::new((
                        options,
                        Starting::Command(Box::new(CommandStart {
                            forecast,
                            incremental,
                            stage: capture,
                            authority: Some(authority),
                            activation,
                        })),
                    ))))
                }
                Action::Initialize(request) => {
                    let Initialize {
                        options,
                        authority,
                        attempt,
                        callback,
                        lease,
                        bytes,
                    } = *request;
                    if authority.state().cell() != &cell {
                        return Err(ExecutionError::Invalid("initialization cell history"));
                    }
                    authority
                        .check()
                        .map_err(crate::raft::execution::authority_failure)?;
                    if let Some(record) = authority.state().record() {
                        if record.cell() != &cell || record.creation() != attempt.creation {
                            return Err(ExecutionError::Refused(CommandFailure::CommandConflict));
                        }
                        return Ok(Start::Replay(Box::new(CellSqlEnrollment {
                            record: record.clone(),
                            _retention: OutputRetention::Sql { _bytes: bytes },
                            s3: None,
                        })));
                    }
                    Ok(Start::Opening(Box::new((
                        options.clone(),
                        Starting::Enrollment(Box::new(EnrollmentStart {
                            options,
                            authority: Some(authority),
                            attempt,
                            callback,
                            lease,
                            bytes,
                        })),
                    ))))
                }
                _ => Err(ExecutionError::Invalid("workspace opening dispatch")),
            }
        })();
        match start {
            Ok(Start::Opening(starting)) => {
                let (options, mut starting) = *starting;
                let task = SqlOpening::new(&options, &cell, domain, self.workspace_lane.clone())
                    .observed(self.performance.clone());
                let mut task = match &mut starting {
                    Starting::Command(command) => match command.stage.mode {
                        CellSqlStageMode::InvokeWithSettlement { deadline, .. } => task
                            .growing_wal(command.incremental)
                            .with_forecast(command.forecast.take())
                            .wait_for_capacity_before(deadline)
                            .reserve_completion_time(now, deadline),
                        CellSqlStageMode::InvokeBefore(deadline) => task
                            .growing_wal(command.incremental)
                            .wait_for_capacity_before(deadline),
                        _ => task,
                    },
                    Starting::Enrollment(_) => task,
                };
                if defer {
                    task.defer();
                }
                self.opening.push_back(Opening {
                    opening_timer: self
                        .performance
                        .timer(crate::raft::performance::Operation::SqlPrivateOpen),
                    task,
                    cell,
                    starting,
                    reply,
                    timer,
                    waker: Waker::from(Arc::new(crate::raft::host_sql::ApplyWake(
                        self.wake.clone(),
                    ))),
                    _slot: slot.into(),
                });
            }
            Ok(Start::Warm(warm)) => {
                let (stage, executor, activation) = *warm;
                let success = match activation {
                    Some(activation) => {
                        self.capture_rpc(cell, stage, reply, (executor, activation), domain, now)
                    }
                    None => self.capture_stage(cell, stage, reply, executor, domain, now),
                };
                timer.finish(success);
            }
            Ok(Start::Replay(enrollment)) => {
                timer.finish(true);
                let _ = reply.send(Ok(CellSqlOutcome::Enrollment(enrollment)));
            }
            Err(error) => {
                timer.finish(false);
                let _ = reply.send(Err(error));
            }
        }
    }

    fn start_activation(
        &self,
        cell: &CellHistory,
        stage: &Stage,
        now: u64,
    ) -> Result<RpcActivation, ExecutionError> {
        let Callback::Registered {
            class,
            input,
            admission,
            commits,
        } = &stage.callback
        else {
            return Err(ExecutionError::Invalid("cell RPC callback"));
        };
        let activation = self.activations.take(cell, &stage.authority, class, now)?;
        if commits.is_some() && activation.conflicts_with(&stage.attempt.request) {
            let refusal = (|| {
                stage
                    .authority
                    .check()
                    .map_err(crate::raft::execution::authority_failure)?;
                if stage.authority.route().schema_digest != stage.options.application_digest() {
                    return Err(ExecutionError::Invalid("cell execution schema"));
                }
                crate::raft::execution::validate_admitted_registered_command(
                    stage.options.limits(),
                    stage.options.application_digest(),
                    cell,
                    &stage.attempt.request,
                    class,
                    input,
                    *admission,
                )?;
                stage
                    .authority
                    .check()
                    .map_err(crate::raft::execution::authority_failure)?;
                Err(ExecutionError::Refused(CommandFailure::CommandConflict))
            })();
            return self
                .activations
                .put(cell.clone(), activation, now)
                .and(refusal);
        }
        Ok(activation)
    }

    pub(super) fn poll_opening(
        &mut self,
        domain: &crate::asyncrt::DomainToken,
        stopped: &AtomicBool,
        now: u64,
    ) -> Result<bool, ExecutionError> {
        // Poll in place so a completion cannot rotate later waiters ahead
        // of older ones. A blocked opener already owns the release wake.
        let mut active = self.opening.iter().filter(|f| !f.task.deferred()).count();
        for index in 0..self.opening.len() {
            let frame = &mut self.opening[index];
            let mut admission = frame.starting.check(
                frame.reply.is_closed(),
                stopped.load(Ordering::Acquire),
                now,
            );
            if frame.task.deferred() && admission.is_ok() {
                match frame.task.try_promote(active < CONTENDED_OPENINGS) {
                    Ok(false) => continue,
                    Ok(true) => active += 1,
                    Err(error) => admission = Err(error),
                }
            }
            let mut cx = Context::from_waker(&frame.waker);
            let opening =
                frame
                    .task
                    .poll_with(&mut cx, admission, |root| match &mut frame.starting {
                        Starting::Command(command) => command
                            .stage
                            .options
                            .clone()
                            .open(
                                root,
                                command.authority.take().ok_or_else(unavailable)?,
                                self.root_apply_limits,
                            )
                            .map(Box::new)
                            .map(Opened::Command),
                        Starting::Enrollment(enrollment) => enrollment
                            .options
                            .clone()
                            .open_enrollment(
                                root,
                                enrollment.authority.take().ok_or_else(unavailable)?,
                                self.root_apply_limits,
                            )
                            .map(Box::new)
                            .map(Opened::Enrollment),
                    });
            let opened = match opening {
                Poll::Pending => continue,
                Poll::Ready(Err(error)) if preparation::task_failed(&error) => return Err(error),
                Poll::Ready(result) => result,
            };
            let mut frame = self.opening.remove(index).expect("polled opening");
            frame.opening_timer.finish(opened.is_ok());
            if matches!(frame.starting, Starting::Command(_))
                && matches!(
                    opened,
                    Err(ExecutionError::Refused(CommandFailure::Overloaded))
                )
            {
                self.performance
                    .increment(crate::raft::performance::Counter::SqlPrivateOpenRefusals, 1);
            }
            let success = match opened {
                Err(error) => {
                    let command = matches!(&frame.starting, Starting::Command(command)
                        if command.activation.is_none() && matches!(&command.stage.callback,
                            Callback::Registered { admission: CommandAdmission::Public, commits: None, .. }));
                    let retired = frame.starting.close_activation();
                    // The worker joined workspace cleanup, and no callback or
                    // proposal entered. A lost delivery still remains uncertain.
                    let result = if command {
                        Ok(CellSqlOutcome::FailedBeforeCheckpoint(error))
                    } else {
                        Err(error)
                    };
                    let _ = frame.reply.send(retired.and(result));
                    false
                }
                Ok(Opened::Command(executor)) => {
                    let Starting::Command(command) = frame.starting else {
                        unreachable!("command opening context")
                    };
                    let CommandStart {
                        stage, activation, ..
                    } = *command;
                    match activation {
                        Some(activation) => self.capture_rpc(
                            frame.cell,
                            stage,
                            frame.reply,
                            (*executor, activation),
                            domain,
                            now,
                        ),
                        None => self.capture_stage(
                            frame.cell,
                            stage,
                            frame.reply,
                            *executor,
                            domain,
                            now,
                        ),
                    }
                }
                Ok(Opened::Enrollment(executor)) => {
                    let Starting::Enrollment(enrollment) = frame.starting else {
                        unreachable!("enrollment opening context")
                    };
                    let EnrollmentStart {
                        attempt,
                        callback,
                        lease,
                        bytes,
                        ..
                    } = *enrollment;
                    let result = self
                        .capture_enrollment(frame.cell, *executor, attempt, callback, lease, bytes);
                    let success = result.is_ok();
                    let _ = frame.reply.send(result);
                    success
                }
            };
            frame.timer.finish(success);
            return Ok(true);
        }
        Ok(false)
    }

    fn capture_enrollment(
        &mut self,
        cell: CellHistory,
        mut executor: CellPrivateEnrollment,
        attempt: CellEnrollmentAttempt,
        callback: Initializer,
        lease: CellLease,
        mut bytes: Arc<Bytes>,
    ) -> SqlReply {
        let prepared = match executor.prepare(attempt, callback) {
            Ok(prepared) => prepared,
            Err(error) => {
                executor.close()?;
                return Err(error);
            }
        };
        let retained = prepared
            .bytes()
            .len()
            .checked_add(4096)
            .ok_or_else(overloaded);
        if let Err(error) = retained.and_then(|retained| Bytes::adjust(&mut bytes, retained)) {
            executor.close()?;
            return Err(error);
        }
        let prepared = CellSqlPrepared {
            prepared,
            _bytes: bytes,
            handed_off: Arc::default(),
        };
        self.pending.insert(
            cell,
            Pending {
                scratch: None,
                captured: None,
                producer: Producer::Enrollment(Box::new(executor)),
                prepared: prepared.clone(),
                submitted: false,
                _lease: lease,
                activation: None,
            },
        );
        Ok(CellSqlOutcome::Prepared(prepared))
    }
}
