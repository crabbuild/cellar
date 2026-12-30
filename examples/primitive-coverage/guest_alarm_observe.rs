// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! The alarm qualification sink attributes callbacks to the live peer socket.
use super::Observer;
use crate::configuration::{Config, Namespace, INITIAL_VOTERS, TIMEOUT};
use anyhow::{ensure, Result};
use axum::{
    extract::{ConnectInfo, DefaultBodyLimit, FromRequest, Request, State},
    http::{HeaderMap, StatusCode},
    routing::{get, post},
    Json, Router,
};
use cellule::raft::hosting::{LeadershipTransfer, RaftCellsOperator};
use cellule::sdk::consensus::{CellId, MemberId};
use serde::{Deserialize, Serialize};
use std::{
    net::{IpAddr, SocketAddr},
    sync::{Arc, Mutex},
};

const EVENTS_PATH: &str = "/observe/alarm-events";
const MAX_EVENTS: usize = 64;
const MAX_BODY_BYTES: usize = 4096;

fn peer_addresses(config: &Config) -> Result<[IpAddr; INITIAL_VOTERS]> {
    ensure!(
        config.voters.len() == INITIAL_VOTERS && config.slot < INITIAL_VOTERS,
        "alarm observer requires exactly three voter slots"
    );
    let addresses: [IpAddr; INITIAL_VOTERS] =
        std::array::from_fn(|slot| config.voters[slot].control.ip().to_canonical());
    ensure!(
        addresses.iter().enumerate().all(|(slot, address)| {
            !address.is_unspecified()
                && !address.is_multicast()
                && !addresses[..slot].contains(address)
        }) && config.ingress.ip().to_canonical() == addresses[config.slot]
            && config.ingress.port() != 0,
        "alarm observer requires distinct peer addresses on the observer bridge"
    );
    Ok(addresses)
}

/// The guest uses the same observer URL on every voter, preserving the class schema.
pub fn alarm_observer_url(config: &Config) -> Result<String> {
    let addresses = peer_addresses(config)?;
    let address = SocketAddr::new(addresses[0], config.ingress.port());
    Ok(format!("http://{address}{EVENTS_PATH}"))
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Delivery {
    name: String,
    scope: String,
    attempt: String,
    scheduled_ms: u64,
}

impl Delivery {
    fn validate(&self) -> Result<(), StatusCode> {
        if CellId::validate(&self.name).is_err()
            || CellId::validate(&self.scope).is_err()
            || self.attempt.len() != 32
            || !self
                .attempt
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
            || self.scheduled_ms == 0
        {
            return Err(StatusCode::UNPROCESSABLE_ENTITY);
        }
        Ok(())
    }
}

#[derive(Clone, Serialize)]
struct ObservedEvent {
    #[serde(flatten)]
    delivery: Delivery,
    slot: usize,
}

pub(super) struct Collector {
    peer_ips: [IpAddr; INITIAL_VOTERS],
    events: Mutex<Vec<ObservedEvent>>,
}

impl Collector {
    pub(super) fn new(config: &Config) -> Result<Self> {
        Ok(Self {
            peer_ips: peer_addresses(config)?,
            events: Mutex::new(Vec::new()),
        })
    }

    fn slot(&self, peer: SocketAddr) -> Result<usize, StatusCode> {
        self.peer_ips
            .iter()
            .position(|ip| *ip == peer.ip().to_canonical())
            .ok_or(StatusCode::FORBIDDEN)
    }

    fn record(&self, delivery: Delivery, slot: usize) -> Result<(), StatusCode> {
        delivery.validate()?;
        let mut events = self
            .events
            .lock()
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
        if events.len() >= MAX_EVENTS {
            return Err(StatusCode::TOO_MANY_REQUESTS);
        }
        events.push(ObservedEvent { delivery, slot });
        Ok(())
    }

    fn snapshot(&self) -> Result<Vec<ObservedEvent>, StatusCode> {
        self.events
            .lock()
            .map(|events| events.clone())
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)
    }
}

pub(super) fn routes() -> Router<Arc<Observer>> {
    Router::new()
        .route(EVENTS_PATH, get(observe).post(record))
        .route("/observe/alarm-leader-transfer", post(transfer))
        .layer(DefaultBodyLimit::max(MAX_BODY_BYTES))
}

async fn observe(
    State(observer): State<Arc<Observer>>,
    headers: HeaderMap,
) -> Result<Json<Vec<ObservedEvent>>, StatusCode> {
    observer.authorize(&headers)?;
    observer.local_identity()?;
    let alarm = observer.alarm.as_ref().ok_or(StatusCode::NOT_FOUND)?;
    alarm.snapshot().map(Json)
}

async fn record(
    State(observer): State<Arc<Observer>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    request: Request,
) -> Result<StatusCode, StatusCode> {
    observer.authorize(&headers)?;
    observer.local_identity()?;
    let alarm = observer.alarm.as_ref().ok_or(StatusCode::NOT_FOUND)?;
    let slot = alarm.slot(peer)?;
    let Json(delivery) = Json::<Delivery>::from_request(request, &observer)
        .await
        .map_err(|error| error.status())?;
    alarm.record(delivery, slot)?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Transfer {
    target_slot: usize,
    term: u64,
}

async fn transfer(
    State(observer): State<Arc<Observer>>,
    headers: HeaderMap,
    request: Request,
) -> Result<StatusCode, StatusCode> {
    observer.authorize(&headers)?;
    let local = observer.local_identity()?;
    if observer.config.slot != 0 || observer.alarm.is_none() {
        return Err(StatusCode::NOT_FOUND);
    }
    let Json(request) = Json::<Transfer>::from_request(request, &observer)
        .await
        .map_err(|error| error.status())?;
    if !(1..INITIAL_VOTERS).contains(&request.target_slot) || request.term == 0 {
        return Err(StatusCode::UNPROCESSABLE_ENTITY);
    }
    let target = MemberId::new(request.target_slot as u64 + 1)
        .map_err(|_| StatusCode::UNPROCESSABLE_ENTITY)?;
    let history = Namespace::Probe
        .group()
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    let group = RaftCellsOperator::new(&observer.service)
        .group(history)
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    let observed = group
        .observe(TIMEOUT)
        .await
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    if observed.replica.scope != history
        || observed.replica.member.get() != 1
        || observed.replica.node_identity() != local
        || !observed.status.ready
        || observed.status.leader != Some(observed.replica.member.get())
        || observed.status.term.get() != request.term
    {
        return Err(StatusCode::CONFLICT);
    }
    group
        .transfer_leadership(
            LeadershipTransfer {
                target,
                expected_term: observed.status.term,
                expected_revision: observed.membership_revision,
            },
            TIMEOUT,
        )
        .await
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    Ok(StatusCode::ACCEPTED)
}
