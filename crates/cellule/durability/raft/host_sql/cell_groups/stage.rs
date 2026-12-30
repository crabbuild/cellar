// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Registered and verification SQL capture shares the native RPC image owner.

use super::*;
use crate::raft::execution::{CellStageCapture, ReceiptSettlementCapture};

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
            );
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
            captured: None,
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
                        use crate::raft::performance::Operation;
                        let (slot, cleanup) = try_detach(&self.detached, || {
                            executor.release_captured_workspace(&mut input)
                        })
                        .unzip();
                        if slot.is_some() || matches!(options, CellSqlOptions::Extents(_)) {
                            let operation = if slot.is_some() {
                                Operation::SqlCapturedDetached
                            } else {
                                Operation::SqlCapturedRetention
                            };
                            retention.captured = Some(CapturedWorkspace {
                                slot,
                                elapsed: self.performance.timer(operation),
                            });
                        }
                        cleanup.map(|work| {
                            let timer = self.performance.timer(Operation::SqlCapturedCleanup);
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
                    self.count_update(&input);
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

// Reserve before touching SQLite. If custody cannot be transferred, the
// command retains scratch and the next eligible capture can use the slot.
fn try_detach<T>(
    slots: &Arc<tokio::sync::Semaphore>,
    release: impl FnOnce() -> Option<T>,
) -> Option<(tokio::sync::OwnedSemaphorePermit, T)> {
    let slot = slots.clone().try_acquire_owned().ok()?;
    Some((slot, release()?))
}

impl CapturedWorkspace {
    pub(super) fn try_release<T>(
        &mut self,
        slots: &Arc<tokio::sync::Semaphore>,
        performance: &Arc<crate::raft::performance::Registry>,
        release: impl FnOnce() -> Option<T>,
    ) -> Option<T> {
        if self.slot.is_some() {
            return None;
        }
        let (slot, cleanup) = try_detach(slots, release)?;
        self.slot = Some(slot);
        let detached = performance.timer(crate::raft::performance::Operation::SqlCapturedDetached);
        std::mem::replace(&mut self.elapsed, detached).finish(true);
        Some(cleanup)
    }
}

#[tokio::test]
async fn joined_capture_transfers_scratch_once_when_a_slot_returns() {
    use crate::raft::performance::{Operation, Registry};
    let domain = crate::asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let performance = Registry::new(domain.services().domain_token().unwrap());
    let slots = Arc::new(tokio::sync::Semaphore::new(1));
    let busy = slots.try_acquire().unwrap();
    let mut captured = CapturedWorkspace {
        slot: None,
        elapsed: performance.timer(Operation::SqlCapturedRetention),
    };
    assert!(captured
        .try_release::<()>(&slots, &performance, || panic!("no capacity"))
        .is_none());
    drop(busy);
    assert!(captured
        .try_release::<()>(&slots, &performance, || None)
        .is_none());
    assert_eq!(slots.available_permits(), 1);
    assert_eq!(
        captured.try_release(&slots, &performance, || Some(42)),
        Some(42)
    );
    assert_eq!(slots.available_permits(), 0);
    slots.add_permits(1);
    assert!(captured
        .try_release::<()>(&slots, &performance, || panic!("already detached"))
        .is_none());
    drop(captured);
    assert_eq!(slots.available_permits(), 2);
    domain.shutdown().await;
}

#[test]
fn retained_captures_do_not_block_reuse_of_a_settled_slot() {
    let slots = Cells::detached_budget(1).unwrap();
    let mut pending: Vec<_> = (0..DETACHED_PER_WORKER)
        .map(|i| try_detach(&slots, || Some(i)).unwrap())
        .collect();
    let retained = try_detach::<usize>(&slots, || panic!("no capacity to detach"));
    assert!(retained.is_none());
    drop(pending.pop());
    assert!(try_detach::<usize>(&slots, || None).is_none());
    let replacement = try_detach(&slots, || Some(42)).unwrap();
    assert_eq!(slots.available_permits(), 0);
    drop((pending, retained, replacement));
    assert_eq!(slots.available_permits(), DETACHED_PER_WORKER);
}

#[test]
fn uneven_worker_load_borrows_only_unoccupied_detachment_slots() {
    let hot = Cells::detached_budget(2).unwrap();
    let cold = hot.clone();
    let held: Vec<_> = (0..=DETACHED_PER_WORKER)
        .map(|i| try_detach(&hot, || Some(i)).unwrap())
        .collect();
    let rest: Vec<_> = (1..DETACHED_PER_WORKER)
        .map(|i| try_detach(&cold, || Some(i)).unwrap())
        .collect();
    assert!(try_detach::<()>(&hot, || panic!("all slots held")).is_none());
    assert!(try_detach::<()>(&cold, || panic!("all slots held")).is_none());
    drop(held);
    assert_eq!(cold.available_permits(), DETACHED_PER_WORKER + 1);
    drop(rest);
    assert_eq!(hot.available_permits(), 2 * DETACHED_PER_WORKER);
    assert!(Cells::detached_budget(usize::MAX).is_err());
}
