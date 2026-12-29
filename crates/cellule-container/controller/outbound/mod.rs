// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Bounded reverse HTTP exchanges over a claim-bound Configure transport.

mod mailbox;
pub use mailbox::OutboundMailbox;

use super::ControllerEndpoint;
use anyhow::{ensure, Result};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cellule::{
    engine_api::{HttpResponse, RequestBody},
    sdk::{containers::*, Request},
};
use serde::{Deserialize, Serialize};
use std::{net::SocketAddr, sync::Arc, time::Duration};

const IDLE_WAIT: Duration = Duration::from_millis(100);
const CONTROL_RETRY: Duration = Duration::from_millis(30);

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Configuration {
    pub format: u8,
    pub id: [u8; 16],
    pub target: String,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum Call {
    Next { wait_ms: u64 },
    Complete { id: u64, response: Option<Response> },
    Close,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "event", rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum Event {
    Idle,
    Request(Delivery),
    Completed,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Delivery {
    pub id: u64,
    pub expires_unix_ms: u64,
    pub destination: SocketAddr,
    pub method: String,
    pub url: String,
    pub headers: Vec<(String, String)>,
    pub body: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Response {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: String,
}

impl Response {
    fn from_http(response: HttpResponse, max_body: usize) -> Result<Self> {
        ensure!(
            response.stream.is_none()
                && response.websocket.is_none()
                && (200..=599).contains(&response.status)
                && response.body.len() <= max_body,
            ExecutionControllerFailure::Capacity
        );
        Ok(Self {
            status: response.status,
            headers: response.headers,
            body: STANDARD.encode(response.body),
        })
    }
}

pub(super) async fn bridge(
    endpoint: Arc<dyn ControllerEndpoint>,
    claim: ExecutionClaim,
    opening: [u8; 16],
    ingress: ContainerOutboundIngress,
    max_body: usize,
) -> Result<()> {
    let transport = Transport {
        endpoint,
        claim,
        opening,
    };
    let result = transport.forward(&ingress, max_body).await;
    // Provider revocation may already have disposed of the queue. Closing
    // here also releases its waiters when the node notices term loss first.
    let _ = transport.call(&Call::Close).await;
    result
}

struct Transport {
    endpoint: Arc<dyn ControllerEndpoint>,
    claim: ExecutionClaim,
    opening: [u8; 16],
}

impl Transport {
    async fn call(&self, call: &Call) -> Result<Event> {
        let payload = serde_json::to_vec(call)?;
        ensure!(
            payload.len() <= self.endpoint.limits().max_payload_bytes,
            ExecutionControllerFailure::Capacity
        );
        let bytes = self
            .endpoint
            .clone()
            .configured_session(self.claim.clone(), self.opening, payload)
            .await?;
        ensure!(
            bytes.len() <= self.endpoint.limits().max_result_bytes,
            ExecutionControllerFailure::Capacity
        );
        Ok(serde_json::from_slice(&bytes)?)
    }

    async fn forward(&self, ingress: &ContainerOutboundIngress, max_body: usize) -> Result<()> {
        let limits = self.endpoint.limits();
        let wait_ms = limits.operation_timeout_ms.saturating_sub(1).min(100);
        let timeout = Duration::from_millis(limits.operation_timeout_ms);
        let mut last_handled = 0;
        while ingress.term_current() {
            let delivery = match self.call(&Call::Next { wait_ms }).await {
                Ok(Event::Request(delivery)) => delivery,
                Ok(Event::Idle) => {
                    if wait_ms == 0 {
                        cellule::asyncrt::sleep(IDLE_WAIT).await;
                    }
                    continue;
                }
                Err(error) if retry_control(&error) => {
                    cellule::asyncrt::sleep(CONTROL_RETRY).await;
                    continue;
                }
                Ok(_) => return Err(ExecutionControllerFailure::UnknownOperation.into()),
                Err(error) => return Err(error),
            };
            let id = delivery.id;
            ensure!(
                id > last_handled,
                ExecutionControllerFailure::ConflictingRequest
            );
            last_handled = id;
            let response = forward_request(ingress, delivery, max_body)
                .await
                .ok()
                .flatten();
            // Only the controller acknowledgement is repeatable. The HTTP
            // request has already run or has an unknown outcome.
            let mut complete = Call::Complete { id, response };
            if serde_json::to_vec(&complete)?.len() > limits.max_payload_bytes {
                complete = Call::Complete { id, response: None };
            }
            cellule::asyncrt::timeout(timeout, async {
                loop {
                    ensure!(
                        ingress.term_current(),
                        ExecutionControllerFailure::StaleClaim
                    );
                    match self.call(&complete).await {
                        Ok(Event::Completed) => return Ok::<_, anyhow::Error>(()),
                        Err(error) if retry_control(&error) => {
                            cellule::asyncrt::sleep(CONTROL_RETRY).await
                        }
                        Ok(_) => return Err(ExecutionControllerFailure::UnknownOperation.into()),
                        Err(error) => return Err(error),
                    }
                }
            })
            .await??;
        }
        Ok(())
    }
}

async fn forward_request(
    ingress: &ContainerOutboundIngress,
    delivery: Delivery,
    max_body: usize,
) -> Result<Option<Response>> {
    ensure!(
        delivery.id != 0,
        ExecutionControllerFailure::ConflictingRequest
    );
    let body = STANDARD.decode(delivery.body)?;
    ensure!(body.len() <= max_body, ExecutionControllerFailure::Capacity);
    let remaining = delivery
        .expires_unix_ms
        .saturating_sub(u64::try_from(cellule::asyncrt::wall_ms())?);
    if remaining == 0 {
        return Ok(None);
    }
    let response = ingress
        .fetch(
            delivery.destination,
            Request {
                method: delivery.method,
                url: delivery.url,
                headers: delivery.headers,
                body: RequestBody::Bytes(body.into()),
                entrypoint: None,
            },
            Duration::from_millis(remaining),
        )
        .await?;
    Ok(Some(Response::from_http(response, max_body)?))
}

fn retry_control(error: &anyhow::Error) -> bool {
    matches!(
        error.downcast_ref::<ExecutionControllerFailure>(),
        Some(
            ExecutionControllerFailure::Busy
                | ExecutionControllerFailure::UnknownOperation
                | ExecutionControllerFailure::RecoveryPending
        )
    )
}
