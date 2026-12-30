// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use pyo3::prelude::*;
use pyo3::types::PyBytes;
use pyo3::{PyTraverseError, PyVisit};
use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc,
};
use tokio::sync::{mpsc, watch};

pub(crate) type Life = Arc<AtomicBool>;

pub(super) fn body_charge(metadata: usize, body: usize, raw: bool) -> anyhow::Result<usize> {
    if raw {
        metadata
            .checked_add(body)
            .ok_or_else(|| anyhow::anyhow!("RPC bridge size overflow"))
    } else {
        crate::values::envelope_size(metadata, body)
    }
}

/// Resident Python objects observe retirement without retaining an invocation's
/// mailbox, caller scope or event loop. This token grants no SDK authority.
#[pyclass(frozen)]
struct OwnerLifetime {
    active: Life,
}

#[pymethods]
impl OwnerLifetime {
    fn active(&self) -> bool {
        self.active.load(Ordering::Acquire)
    }
}

pub(crate) enum Event {
    Operation {
        id: u64,
        name: String,
        payload: String,
        body: Option<Vec<u8>>,
        rpc: Option<super::rpc_calls::PendingCall>,
        rpc_budget: Option<cellule::sdk::rpc::CallBudget>,
        mutation: Option<Mutation>,
        reservation: super::Reservation,
        observation: super::telemetry::Operation,
    },
    Complete {
        queued_at: std::time::Instant,
        payload: String,
        body: Option<Vec<u8>>,
        failed: bool,
        reservation: super::Reservation,
    },
}

/// Admission lasts until the native future completes or is dropped, including
/// queued/cancelled operations. No Python callback is needed to release it.
pub(crate) struct Mutation(Arc<AtomicBool>);

impl Drop for Mutation {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

pub(crate) struct Start {
    pub queued_at: std::time::Instant,
    pub id: u64,
    pub payload: String,
    pub body: Vec<u8>,
    pub bridge: InvocationBridge,
    pub reservation: super::Reservation,
}

#[pyclass]
pub(crate) struct InvocationBridge {
    pub sender: mpsc::Sender<Event>,
    pub active: Arc<super::InvocationState>,
    pub lifecycle: Arc<std::sync::atomic::AtomicU8>,
    pub cancelled: watch::Sender<bool>,
    pub completion_enqueued: AtomicBool,
    pub owner: Life,
    pub operations: AtomicUsize,
    pub mutation: Arc<AtomicBool>,
    pub rpc_calls: Arc<super::RpcCalls>,
    pub rpc_budget_source: cellule::sdk::rpc::BudgetSource,
    pub max_operations: usize,
    pub max_bytes: usize,
    pub raw_rpc: bool,
    pub budget: Arc<super::Budget>,
    pub event_loop: Option<Py<PyAny>>,
    pub scope: Option<super::scope::CallerScope>,
    pub clock_origin: std::time::Instant,
}

#[pymethods]
impl InvocationBridge {
    // The loop can hold tasks/contexts which refer back to this bridge. Expose
    // the owned edge to CPython's cyclic collector instead of leaking cycles.
    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        visit.call(&self.event_loop)?;
        if let Some(scope) = &self.scope {
            scope.traverse(&visit)?;
        }
        Ok(())
    }

    fn __clear__(&mut self) {
        self.expire(false);
        self.event_loop = None;
        self.scope = None;
    }

    fn active(&self) -> bool {
        self.active.active() && self.owner.load(Ordering::Acquire)
    }

    #[pyo3(signature = (finished=false))]
    fn expire(&self, finished: bool) {
        self.active.expire(finished);
        if !finished {
            // Direct Python expiration is visible even if the native driver
            // has not yet consumed cancellation. This flag owns no descriptor
            // or runtime and cannot keep either alive through a retained context.
            self.lifecycle
                .fetch_or(super::wakeup::INVALIDATED, Ordering::AcqRel);
        }
        // Completion remains in the ordered mailbox. Cancellation needs a
        // separate wakeup: application code can retain this sender after the
        // task ends, and a full mailbox must not delay revocation.
        if !self.completion_enqueued.load(Ordering::Acquire) {
            self.cancelled.send_replace(true);
        }
    }

    fn owner_active(&self) -> bool {
        self.owner.load(Ordering::Acquire)
    }

    fn owner_lifetime(&self) -> OwnerLifetime {
        OwnerLifetime {
            active: self.owner.clone(),
        }
    }

    /// Cancel only an admitted RPC owned by this original caller scope. This
    /// control consumes neither mutation admission nor a mailbox/byte permit.
    fn cancel_operation(&self, py: Python<'_>, id: u64) -> PyResult<bool> {
        if !self.active() {
            return Err(pyo3::exceptions::PyRuntimeError::new_err("ContextExpired"));
        }
        self.ensure_scope(py)?;
        self.rpc_calls
            .cancel(id)
            .map_err(|_| pyo3::exceptions::PyRuntimeError::new_err("RPC cancellation failed"))
    }

    fn rpc_budget(&self, py: Python<'_>) -> PyResult<super::rpc_budget::RpcBudget> {
        if !self.active() {
            return Err(pyo3::exceptions::PyRuntimeError::new_err("ContextExpired"));
        }
        self.ensure_scope(py)?;
        Ok(super::rpc_budget::RpcBudget {
            budget: self
                .rpc_budget_source
                .start()
                .map_err(super::rpc_budget::failure)?,
        })
    }

    #[pyo3(signature = (id, name, payload, body=None, rpc_budget=None))]
    fn submit(
        &self,
        py: Python<'_>,
        id: u64,
        name: &str,
        payload: &str,
        body: Option<&Bound<'_, PyBytes>>,
        rpc_budget: Option<PyRef<'_, super::rpc_budget::RpcBudget>>,
    ) -> PyResult<()> {
        if !self.active() {
            return Err(pyo3::exceptions::PyRuntimeError::new_err("ContextExpired"));
        }
        self.ensure_scope(py)?;
        if name.is_empty() || name.len() > 64 {
            return Err(pyo3::exceptions::PyValueError::new_err(
                "Python SDK operation name must be 1..64 bytes",
            ));
        }
        if rpc_budget.as_ref().is_some_and(|budget| {
            name != "cell.call" || !self.rpc_budget_source.owns(&budget.budget)
        }) {
            return Err(pyo3::exceptions::PyRuntimeError::new_err("ContextMismatch"));
        }
        let body = body.map(|body| body.as_bytes());
        if body.is_some() != matches!(name, "cell.fetch" | "cell.call") {
            return Err(pyo3::exceptions::PyValueError::new_err(
                "Cell HTTP and RPC calls require a byte body",
            ));
        }
        let charge = body_charge(
            payload.len(),
            body.map_or(0, <[u8]>::len),
            name == "cell.call",
        )
        .map_err(|_| pyo3::exceptions::PyValueError::new_err("Python operation size overflow"))?;
        if charge > self.max_bytes {
            return Err(pyo3::exceptions::PyValueError::new_err(
                "Python SDK value budget exceeded",
            ));
        }
        if self.operations.fetch_add(1, Ordering::Relaxed) >= self.max_operations {
            return Err(pyo3::exceptions::PyBlockingIOError::new_err(
                "Python SDK operation budget exceeded",
            ));
        }
        let reservation = self.budget.reserve(charge).map_err(|_| {
            pyo3::exceptions::PyBlockingIOError::new_err(
                "Python aggregate bridge byte budget exhausted",
            )
        })?;
        let mutation = if crate::operations::is_read(name) {
            None
        } else {
            self.mutation
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .map_err(|_| {
                    pyo3::exceptions::PyBlockingIOError::new_err(
                        "Only one outstanding Cellule mutation is allowed per invocation",
                    )
                })?;
            Some(Mutation(self.mutation.clone()))
        };
        // Reserve mailbox capacity before counting admission. The observation
        // then follows every accepted event even if the receiver retires.
        let permit = self.sender.try_reserve().map_err(|error| match error {
            mpsc::error::TrySendError::Full(_) => {
                pyo3::exceptions::PyBlockingIOError::new_err("Python SDK operation queue is full")
            }
            mpsc::error::TrySendError::Closed(_) => {
                pyo3::exceptions::PyRuntimeError::new_err("Python SDK operation queue is closed")
            }
        })?;
        let rpc = if name == "cell.call" {
            Some(self.rpc_calls.register(id).map_err(|_| {
                pyo3::exceptions::PyValueError::new_err("Duplicate RPC operation ID")
            })?)
        } else {
            None
        };
        permit.send(Event::Operation {
            id,
            name: name.to_owned(),
            payload: payload.to_owned(),
            body: body.map(<[u8]>::to_vec),
            rpc,
            rpc_budget: rpc_budget.map(|budget| budget.budget.clone()),
            mutation,
            reservation,
            observation: self.budget.metrics.admit(self.clock_origin),
        });
        self.budget
            .copied_input(name.len() + payload.len() + body.map_or(0, <[u8]>::len));
        Ok(())
    }

    #[pyo3(signature = (payload, failed, body=None))]
    fn complete(
        &self,
        py: Python<'_>,
        payload: &str,
        failed: bool,
        body: Option<&Bound<'_, PyBytes>>,
    ) -> PyResult<()> {
        if !self.active() {
            return Err(pyo3::exceptions::PyRuntimeError::new_err("ContextExpired"));
        }
        self.ensure_scope(py)?;
        let body = body.map(|body| body.as_bytes());
        let charge = body_charge(payload.len(), body.map_or(0, <[u8]>::len), self.raw_rpc)
            .map_err(|_| {
                pyo3::exceptions::PyValueError::new_err("Python response size overflow")
            })?;
        if charge > self.max_bytes {
            return Err(pyo3::exceptions::PyValueError::new_err(
                "Python response exceeds value budget",
            ));
        }
        let reservation = self.budget.reserve(charge).map_err(|_| {
            pyo3::exceptions::PyRuntimeError::new_err(
                "Python aggregate bridge byte budget exhausted",
            )
        })?;
        let permit = self.sender.try_reserve().map_err(|_| {
            pyo3::exceptions::PyRuntimeError::new_err("Python completion queue is full or closed")
        })?;
        // Reserve both byte and mailbox capacity before owning copies. The
        // encoded-equivalent charge covers the smaller raw body allocation.
        let payload = payload.to_owned();
        let body = body.map(<[u8]>::to_vec);
        self.budget
            .copied_input(payload.len() + body.as_ref().map_or(0, Vec::len));
        permit.send(Event::Complete {
            queued_at: self.clock_origin + self.clock_origin.elapsed(),
            reservation,
            payload,
            body,
            failed,
        });
        self.completion_enqueued.store(true, Ordering::Release);
        Ok(())
    }
}

impl InvocationBridge {
    fn ensure_scope(&self, py: Python<'_>) -> PyResult<()> {
        let valid = (|| -> PyResult<bool> {
            let Some(scope) = &self.scope else {
                return Ok(false);
            };
            let current_loop = scope.running_loop(py)?;
            if !self
                .event_loop
                .as_ref()
                .is_some_and(|owner| current_loop.is(owner.bind(py)))
            {
                return Ok(false);
            }
            let current = scope.invocation(py)?;
            Ok(current
                .extract::<PyRef<'_, Self>>()
                .is_ok_and(|owner| std::ptr::eq(&*owner, self)))
        })()
        .unwrap_or(false);
        if valid {
            Ok(())
        } else {
            Err(pyo3::exceptions::PyRuntimeError::new_err("ContextMismatch"))
        }
    }
}
