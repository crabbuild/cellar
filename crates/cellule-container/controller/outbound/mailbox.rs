// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Provider custody for one installed rule. Polling repeats only the last
//! offered delivery, while completion consumes it and wakes the proxy.

use super::*;
use anyhow::Context as _;
use std::{collections::VecDeque, sync::Mutex};
use tokio::sync::{oneshot, Notify};

/// One bounded HTTP mailbox for a provider-owned interception rule. The
/// provider checks the exact active claim and Configure opening before calling
/// `exchange`, and closes this mailbox before replacing or revoking the rule.
pub struct OutboundMailbox {
    limits: ExecutionControllerLimits,
    max_pending: usize,
    max_body: usize,
    state: Mutex<State>,
    changed: Notify,
}

#[derive(Default)]
struct State {
    closed: bool,
    last_id: u64,
    last_resolved: u64,
    active: Option<Pending>,
    queued: VecDeque<Pending>,
}

struct Pending {
    deadline: u64,
    delivery: Delivery,
    response: oneshot::Sender<Option<HttpResponse>>,
}

impl State {
    fn prune(&mut self, now: u64) {
        let expired = |request: &Pending| request.response.is_closed() || request.deadline <= now;
        self.queued.retain(|request| !expired(request));
        if self.active.as_ref().is_some_and(expired) {
            let pending = self.active.take().expect("expired offered delivery");
            self.last_resolved = pending.delivery.id;
        }
    }
}

impl OutboundMailbox {
    pub fn new(
        limits: ExecutionControllerLimits,
        max_pending: usize,
        max_body: usize,
    ) -> Result<Self> {
        ensure!(
            (1..=64).contains(&max_pending)
                && max_body > 0
                && max_body <= limits.max_payload_bytes.min(limits.max_result_bytes)
                && limits.operation_timeout_ms > 0,
            ExecutionControllerFailure::Capacity
        );
        Ok(Self {
            limits,
            max_pending,
            max_body,
            state: Mutex::new(State::default()),
            changed: Notify::new(),
        })
    }

    /// Submit a buffered request selected by the proxy. The provider retains
    /// the original socket destination and expiry even if transport polls lag.
    pub async fn request(
        &self,
        destination: SocketAddr,
        request: Request,
        timeout: Duration,
    ) -> Result<HttpResponse> {
        let millis = u64::try_from(timeout.as_millis())?.min(self.limits.operation_timeout_ms);
        ensure!(millis != 0, ExecutionControllerFailure::UnknownOperation);
        let now = cellule::asyncrt::mono_ms();
        let deadline = now
            .checked_add(millis)
            .context(ExecutionControllerFailure::Capacity)?;
        let expires_unix_ms = u64::try_from(cellule::asyncrt::wall_ms())?
            .checked_add(millis)
            .context(ExecutionControllerFailure::Capacity)?;
        let RequestBody::Bytes(body) = request.body else {
            return Err(ExecutionControllerFailure::ConflictingRequest.into());
        };
        ensure!(
            request.entrypoint.is_none() && body.len() <= self.max_body,
            ExecutionControllerFailure::Capacity
        );
        let head = request
            .headers
            .iter()
            .try_fold(
                request.method.len().saturating_add(request.url.len()),
                |bytes, (name, value)| bytes.checked_add(name.len())?.checked_add(value.len()),
            )
            .context(ExecutionControllerFailure::Capacity)?;
        ensure!(
            head <= self.limits.max_result_bytes,
            ExecutionControllerFailure::Capacity
        );
        let (response, receiver) = oneshot::channel();
        {
            let mut state = self
                .state
                .lock()
                .map_err(|_| ExecutionControllerFailure::Unavailable)?;
            ensure!(!state.closed, ExecutionControllerFailure::StaleClaim);
            state.prune(now);
            ensure!(
                state.queued.len() + usize::from(state.active.is_some()) < self.max_pending,
                ExecutionControllerFailure::Busy
            );
            let id = state
                .last_id
                .checked_add(1)
                .context(ExecutionControllerFailure::Capacity)?;
            let delivery = Delivery {
                id,
                expires_unix_ms,
                destination,
                method: request.method,
                url: request.url,
                headers: request.headers,
                body: STANDARD.encode(body),
            };
            ensure!(
                serde_json::to_vec(&Event::Request(delivery.clone()))?.len()
                    <= self.limits.max_result_bytes,
                ExecutionControllerFailure::Capacity
            );
            state.last_id = id;
            state.queued.push_back(Pending {
                deadline,
                delivery,
                response,
            });
        }
        self.changed.notify_one();
        cellule::asyncrt::timeout_at(deadline, receiver)
            .await
            .context(ExecutionControllerFailure::UnknownOperation)?
            .context(ExecutionControllerFailure::Unavailable)?
            .context(ExecutionControllerFailure::UnknownOperation)
    }

    /// Backend endpoint for the Configure transport after claim admission.
    pub async fn exchange(&self, payload: &[u8]) -> Result<Vec<u8>> {
        ensure!(
            payload.len() <= self.limits.max_payload_bytes,
            ExecutionControllerFailure::Capacity
        );
        let call = serde_json::from_slice(payload)
            .context(ExecutionControllerFailure::ConflictingRequest)?;
        let event = match call {
            Call::Next { wait_ms } => self.next(wait_ms).await?,
            Call::Complete { id, response } => self.complete(id, response)?,
            Call::Close => {
                self.close()?;
                Event::Completed
            }
        };
        let bytes = serde_json::to_vec(&event)?;
        ensure!(
            bytes.len() <= self.limits.max_result_bytes,
            ExecutionControllerFailure::Capacity
        );
        Ok(bytes)
    }

    pub fn close(&self) -> Result<()> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| ExecutionControllerFailure::Unavailable)?;
        state.closed = true;
        state.active.take();
        state.queued.clear();
        drop(state);
        self.changed.notify_waiters();
        Ok(())
    }

    async fn next(&self, wait_ms: u64) -> Result<Event> {
        ensure!(
            wait_ms <= self.limits.operation_timeout_ms,
            ExecutionControllerFailure::ConflictingRequest
        );
        let deadline = cellule::asyncrt::mono_ms()
            .checked_add(wait_ms)
            .context(ExecutionControllerFailure::Capacity)?;
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            {
                let now = cellule::asyncrt::mono_ms();
                let mut state = self
                    .state
                    .lock()
                    .map_err(|_| ExecutionControllerFailure::Unavailable)?;
                ensure!(!state.closed, ExecutionControllerFailure::StaleClaim);
                state.prune(now);
                if state.active.is_none() {
                    state.active = state.queued.pop_front();
                }
                if let Some(request) = &state.active {
                    return Ok(Event::Request(request.delivery.clone()));
                }
                if now >= deadline {
                    return Ok(Event::Idle);
                }
            }
            if cellule::asyncrt::timeout_at(deadline, changed)
                .await
                .is_err()
            {
                return Ok(Event::Idle);
            }
        }
    }

    fn complete(&self, id: u64, response: Option<Response>) -> Result<Event> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| ExecutionControllerFailure::Unavailable)?;
        ensure!(!state.closed, ExecutionControllerFailure::StaleClaim);
        ensure!(id != 0, ExecutionControllerFailure::ConflictingRequest);
        state.prune(cellule::asyncrt::mono_ms());
        if id <= state.last_resolved {
            return Ok(Event::Completed);
        }
        ensure!(
            state
                .active
                .as_ref()
                .is_some_and(|request| request.delivery.id == id),
            ExecutionControllerFailure::ConflictingRequest
        );
        let response = response
            .map(|response| response.into_http(self.max_body))
            .transpose()?;
        let pending = state.active.take().expect("checked offered delivery");
        state.last_resolved = id;
        let _ = pending.response.send(response);
        Ok(Event::Completed)
    }
}

impl Response {
    fn into_http(self, max_body: usize) -> Result<HttpResponse> {
        let body = STANDARD
            .decode(self.body)
            .context(ExecutionControllerFailure::ConflictingRequest)?;
        ensure!(
            (200..=599).contains(&self.status) && body.len() <= max_body,
            ExecutionControllerFailure::Capacity
        );
        Ok(HttpResponse {
            status: self.status,
            body,
            headers: self.headers,
            stream: None,
            websocket: None,
            write_position: None,
            observed_position: None,
        })
    }
}

#[cfg(test)]
#[path = "mailbox_tests.rs"]
mod tests;
