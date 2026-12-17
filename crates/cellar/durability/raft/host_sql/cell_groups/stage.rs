// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Registered and verification SQL capture shares the native RPC image owner.

use super::*;
use crate::raft::execution::{CellStageCapture, ReceiptSettlementCapture};

// Bound immutable work per worker even when disposable scratch is free.
// Shared admission still charges the cell, command and pending proposal.
const MAX_CAPTURED_WITHOUT_WORKSPACE: usize = 3;

impl Cells {
    pub(super) fn capture_stage(
        &mut self,
        cell: CellHistory,
        stage: Capture,
        reply: oneshot::Sender<SqlReply>,
        mut executor: CellPrivateExecutor,
        domain: &crate::asyncrt::DomainToken,
        now: u64,
    ) -> bool {
        let Capture {
            options,
            attempt,
            mode,
            callback,
            lease,
            bytes,
        } = stage;
        let max_result = options.limits().max_result_bytes;
        // A binding reservation or retirement keeps this cell's writer until
        // its settlement, which may advance a parked shared instance's fence.
        let maintenance = matches!(
            &callback,
            Callback::Registered { admission, .. } if admission.is_system()
        ) && crate::raft::execution::binding_seal::maintains_bindings(
            &attempt.request.operation,
        );
        let disposable = matches!(mode, CellSqlStageMode::InvokeWithSettlement { .. })
            && matches!(
                &callback,
                Callback::Registered {
                    admission: CommandAdmission::Public,
                    commits: None,
                    class, ..
                } if !class.is_cell_rpc(&attempt.request.operation)
            )
            && self.pending.len() + self.preparing.len() < MAX_CAPTURED_WITHOUT_WORKSPACE;
        let captured = match callback {
            Callback::Verification(callback) => {
                executor.capture(attempt, mode.allows_new(), callback)
            }
            Callback::Registered {
                class,
                input,
                admission,
                ..
            } => {
                if admission.is_event() && mode.allows_new() {
                    Err(ExecutionError::Invalid("event requires the RPC owner"))
                } else {
                    executor.capture_registered(
                        attempt,
                        &class,
                        &input,
                        mode.allows_new(),
                        admission,
                    )
                }
            }
            Callback::ReceiptSettlement(settlement) => {
                match executor.capture_receipt_settlement(attempt, settlement) {
                    Ok(ReceiptSettlementCapture::Captured(input)) => {
                        Ok(CellStageCapture::Captured(input))
                    }
                    Ok(ReceiptSettlementCapture::Observed(proof)) => {
                        let closed = executor.close();
                        drop(lease);
                        let success = closed.is_ok();
                        let result = closed.map(|()| {
                            CellSqlOutcome::Queried(CellSqlQueryResult::receipt_settlement(
                                *proof, bytes,
                            ))
                        });
                        let _ = reply.send(result);
                        return success;
                    }
                    Err(error) => Err(error),
                }
            }
        };
        let mut retention = StageRetention {
            lease,
            bytes,
            max_result,
        };
        let result = match captured {
            Ok(CellStageCapture::Captured(mut input)) => {
                // Charge the observed capture before preparation allocates
                // preview or proposal buffers. A refusal returns before entry.
                let growth_timer = self
                    .performance
                    .timer(crate::raft::performance::Operation::SqlCaptureGrowth);
                let grown = capture_growth_bytes(input.encoded_bytes_len(), max_result)
                    .ok_or_else(overloaded)
                    .and_then(|n| Bytes::grow_at_least(&mut retention.bytes, n));
                growth_timer.finish(grown.is_ok());
                if let Err(error) = grown {
                    self.publish_stage(cell, executor, Err(error), retention, None, now)
                } else {
                    // A writer that settlement can park keeps its workspace
                    // for warm reuse. Otherwise release the scratch early.
                    let release =
                        disposable && !(self.warm_writers.enabled() && executor.may_park_warm());
                    let cleanup = if release {
                        executor.release_captured_workspace(&mut input).map(|work| {
                            let timer = self
                                .performance
                                .timer(crate::raft::performance::Operation::SqlCapturedCleanup);
                            (
                                super::cleanup_task::CleanupTask::observed(
                                    work,
                                    domain,
                                    self.performance.clone(),
                                ),
                                timer,
                            )
                        })
                    } else {
                        None
                    };
                    if maintenance {
                        // Without the hold, a parked invocation only loses its
                        // instance and resumes as Unavailable.
                        let _ = self
                            .activations
                            .hold_for_maintenance(&cell, &executor.rpc_activation_fence());
                    }
                    let mode = mode.entered();
                    self.preparing.push_back(Preparing {
                        task: Preparation::new(*input, domain.clone(), mode).with_cleanup(cleanup),
                        executor,
                        cell,
                        mode,
                        reply,
                        retention,
                        activation: None,
                        waker: std::task::Waker::from(Arc::new(crate::raft::host_sql::ApplyWake(
                            self.wake.clone(),
                        ))),
                    });
                    return true;
                }
            }
            captured => {
                let outcome = captured.map(|capture| match capture {
                    CellStageCapture::Duplicate(receipt) => CellStageOutcome::Duplicate(receipt),
                    CellStageCapture::Captured(_) => unreachable!("captured image dispatched"),
                });
                self.publish_stage(cell, executor, outcome, retention, None, now)
            }
        };
        let success = result.is_ok();
        let _ = reply.send(result);
        success
    }
}
