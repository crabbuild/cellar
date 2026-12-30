// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use crate::application::consensus::QueryAdmission;
use crate::raft::budget::{Budget, Permit};
use crate::raft::execution::binding_seal::MAX_PREPARE_READ;
use std::sync::Arc;

pub(super) const QUERY_BASE_BYTES: usize = 8192;
pub(super) const PROOF_METADATA_BYTES: usize =
    2 * crate::storage::raft_binding_recovery::MAX_METADATA;
const MAX_PROOF_BYTES: usize = QUERY_BASE_BYTES + PROOF_METADATA_BYTES + 2 * MAX_PREPARE_READ;
const TARGET_ROUTE_BYTES: usize = 40 * 1024;

#[derive(Clone)]
pub(super) struct BindingDispatchBudgets {
    local: Arc<Budget>,
    forwarded: Arc<Budget>,
    target_routes: Arc<Budget>,
}

impl BindingDispatchBudgets {
    pub(super) fn new(retained_bytes: usize, max_invocations: usize, enabled: bool) -> Self {
        let bank = |request_bytes| {
            let bytes = if enabled {
                // Allow one full internal request even with a small public limit.
                retained_bytes.clamp(request_bytes, request_bytes * max_invocations)
            } else {
                0
            };
            Budget::new(bytes, max_invocations)
        };
        Self {
            local: bank(MAX_PROOF_BYTES),
            forwarded: bank(MAX_PROOF_BYTES),
            target_routes: bank(TARGET_ROUTE_BYTES),
        }
    }

    pub(super) fn add_capacity(&self, bytes: usize) -> Option<usize> {
        bytes
            .checked_add(self.local.capacity().0)?
            .checked_add(self.forwarded.capacity().0)?
            .checked_add(self.target_routes.capacity().0)
    }

    pub(super) fn add_usage(&self, ordinary: (usize, usize)) -> (usize, usize) {
        let local = self.local.usage();
        let forwarded = self.forwarded.usage();
        let target = self.target_routes.usage();
        (
            ordinary
                .0
                .saturating_add(local.0)
                .saturating_add(forwarded.0)
                .saturating_add(target.0),
            ordinary.1 + local.1 + forwarded.1 + target.1,
        )
    }

    pub(super) fn acquire_target_route(&self) -> Option<Permit> {
        self.target_routes.acquire(TARGET_ROUTE_BYTES)
    }

    pub(super) fn select<'a>(
        &'a self,
        lane: QueryLane,
        ordinary: &'a Arc<Budget>,
    ) -> &'a Arc<Budget> {
        match lane {
            // A source read keeps this namespace's ordinary invocation bank;
            // only the node controller admits it in an independent lane.
            QueryLane::Ordinary | QueryLane::SourceRead | QueryLane::ForwardedSourceRead => {
                ordinary
            }
            QueryLane::BindingProof => &self.local,
            QueryLane::ForwardedBindingProof => &self.forwarded,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::raft::cell_groups) enum QueryLane {
    Ordinary,
    BindingProof,
    ForwardedBindingProof,
    /// A leaf resource read that an admitted command issues for its proven
    /// source. That command and its ancestors can hold every ordinary slot.
    SourceRead,
    ForwardedSourceRead,
}

impl QueryLane {
    pub(super) fn for_request(
        admission: QueryAdmission,
        forwarded: bool,
        source_proven: bool,
    ) -> Self {
        match admission {
            QueryAdmission::BindingPrepare(_) if forwarded => Self::ForwardedBindingProof,
            QueryAdmission::BindingPrepare(_) => Self::BindingProof,
            _ if source_proven && forwarded => Self::ForwardedSourceRead,
            _ if source_proven => Self::SourceRead,
            _ => Self::Ordinary,
        }
    }

    /// A remote attempt carries this marker, so the receiving controller also
    /// admits the read outside its ordinary lane.
    pub(super) fn is_source_read(self) -> bool {
        matches!(self, Self::SourceRead | Self::ForwardedSourceRead)
    }

    pub(in crate::raft::cell_groups) fn label(self) -> &'static str {
        match self {
            Self::Ordinary => "ordinary",
            Self::BindingProof => "binding-proof",
            Self::ForwardedBindingProof => "forwarded-binding-proof",
            Self::SourceRead => "source-read",
            Self::ForwardedSourceRead => "forwarded-source-read",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::application::consensus::Durability;

    #[test]
    fn binding_proofs_admit_independently_at_full_dispatch_capacity() {
        let ordinary = Budget::new(MAX_PROOF_BYTES, 2);
        let proofs = BindingDispatchBudgets::new(ordinary.capacity().0, 2, true);
        assert!(ordinary.acquire(MAX_PROOF_BYTES).is_some());
        let _one = ordinary.acquire(QUERY_BASE_BYTES).unwrap();
        let _two = ordinary
            .acquire(MAX_PROOF_BYTES - QUERY_BASE_BYTES)
            .unwrap();
        let forwarded_public = QueryLane::for_request(QueryAdmission::Public, true, false);
        assert!(proofs
            .select(forwarded_public, &ordinary)
            .acquire(0)
            .is_none());
        assert_eq!(
            proofs.add_capacity(ordinary.capacity().0),
            Some(2 * ordinary.capacity().0 + 2 * MAX_PROOF_BYTES)
        );

        let prepare = QueryAdmission::BindingPrepare(Durability::Quorum);
        let local = proofs.select(QueryLane::for_request(prepare, false, false), &ordinary);
        let forwarded = proofs.select(QueryLane::for_request(prepare, true, false), &ordinary);
        let waiter = Arc::new(local.acquire(MAX_PROOF_BYTES).unwrap());
        let physical = waiter.clone();
        assert!(local.acquire(1).is_none());
        assert!(forwarded.acquire(MAX_PROOF_BYTES + 1).is_none());
        let incoming = forwarded.acquire(MAX_PROOF_BYTES).unwrap();
        assert!(forwarded.acquire(1).is_none());
        let target = proofs.acquire_target_route().unwrap();
        assert!(proofs.acquire_target_route().is_none());
        assert_eq!(
            proofs.add_usage(ordinary.usage()),
            (3 * MAX_PROOF_BYTES + TARGET_ROUTE_BYTES, 5)
        );
        drop(waiter);
        assert!(local.acquire(1).is_none());
        drop(physical);
        assert!(local.acquire(MAX_PROOF_BYTES).is_some());
        assert!(forwarded.acquire(1).is_none());
        drop(incoming);
        drop(target);
        assert_eq!(forwarded.usage(), (0, 0));
        assert!(proofs.acquire_target_route().is_some());
    }

    #[test]
    fn binding_proof_dispatch_keeps_the_item_limit_and_skips_disabled_classes() {
        let bytes = MAX_PROOF_BYTES * 16;
        let ordinary = Budget::new(bytes, 2);
        let proof =
            QueryLane::for_request(QueryAdmission::BindingPrepare(Durability::S3), false, false);
        let enabled = BindingDispatchBudgets::new(bytes, 2, true);
        assert_eq!(
            enabled.add_capacity(bytes),
            Some(bytes + 4 * MAX_PROOF_BYTES + 2 * TARGET_ROUTE_BYTES)
        );
        assert_eq!(enabled.add_capacity(usize::MAX), None);
        let local = enabled.select(proof, &ordinary);
        let _first = local.acquire(QUERY_BASE_BYTES).unwrap();
        let _second = local.acquire(QUERY_BASE_BYTES).unwrap();
        assert!(local.acquire(QUERY_BASE_BYTES).is_none());

        let small = BindingDispatchBudgets::new(10 * 1024, 1, true);
        assert!(small
            .select(proof, &ordinary)
            .acquire(MAX_PROOF_BYTES)
            .is_some());
        let disabled = BindingDispatchBudgets::new(bytes, 2, false);
        assert_eq!(disabled.add_capacity(bytes), Some(bytes));
        assert!(disabled
            .select(proof, &ordinary)
            .acquire(QUERY_BASE_BYTES)
            .is_none());
        assert!(disabled.acquire_target_route().is_none());
    }

    #[test]
    fn source_reads_take_controller_lanes_but_keep_the_namespace_bank() {
        let ordinary = Budget::new(MAX_PROOF_BYTES, 2);
        let banks = BindingDispatchBudgets::new(ordinary.capacity().0, 2, true);
        for admission in [
            QueryAdmission::Public,
            QueryAdmission::Event(Durability::Quorum),
            QueryAdmission::QueueOperator(Durability::S3),
            QueryAdmission::QueueMetrics(Durability::Quorum),
            QueryAdmission::Operator(Durability::Quorum),
        ] {
            for forwarded in [false, true] {
                let caller = QueryLane::for_request(admission, forwarded, false);
                assert_eq!(caller, QueryLane::Ordinary);
                assert!(!caller.is_source_read());
            }
            let local = QueryLane::for_request(admission, false, true);
            let forwarded = QueryLane::for_request(admission, true, true);
            assert_eq!(
                (local, forwarded),
                (QueryLane::SourceRead, QueryLane::ForwardedSourceRead)
            );
            assert!(local.is_source_read() && forwarded.is_source_read());
            assert!(Arc::ptr_eq(banks.select(local, &ordinary), &ordinary));
            assert!(Arc::ptr_eq(banks.select(forwarded, &ordinary), &ordinary));
        }
        // A binding source decision read keeps its own lanes and marker.
        let prepare = QueryAdmission::BindingPrepare(Durability::Quorum);
        for source_proven in [false, true] {
            let local = QueryLane::for_request(prepare, false, source_proven);
            let forwarded = QueryLane::for_request(prepare, true, source_proven);
            assert_eq!(
                (local, forwarded),
                (QueryLane::BindingProof, QueryLane::ForwardedBindingProof)
            );
            assert!(!local.is_source_read() && !forwarded.is_source_read());
        }
    }
}
