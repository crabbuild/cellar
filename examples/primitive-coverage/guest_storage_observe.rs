// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Authenticated physical group observation for the guest storage voter.
use crate::configuration::{Config, Namespace, TIMEOUT};
use anyhow::Result;
use axum::{extract::State, http::HeaderMap, http::StatusCode, routing::get, Json, Router};
use cellar::sdk::consensus::RaftCells;
use serde::Serialize;
use std::sync::Arc;
use subtle::ConstantTimeEq as _;

struct Observer {
    config: Arc<Config>,
    service: RaftCells,
    authorization: String,
}

#[derive(Serialize)]
struct Group {
    history: String,
    voters: Vec<u64>,
    cells: u32,
}

#[derive(Serialize)]
struct Observation {
    slot: usize,
    mode: &'static str,
    image: String,
    minimum: String,
    groups: Vec<Group>,
}

async fn observe(
    State(observer): State<Arc<Observer>>,
    headers: HeaderMap,
) -> Result<Json<Observation>, StatusCode> {
    let mut supplied = headers.get_all("authorization").iter();
    if !matches!((supplied.next(), supplied.next()), (Some(value), None)
        if bool::from(value.as_bytes().ct_eq(observer.authorization.as_bytes())))
    {
        return Err(StatusCode::UNAUTHORIZED);
    }
    let unavailable = |_| StatusCode::SERVICE_UNAVAILABLE;
    let mut groups = Vec::new();
    for namespace in [Namespace::Probe, Namespace::Sql] {
        let history = namespace.group().map_err(unavailable)?;
        let handle = observer
            .service
            .group(history)
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
        let proof = handle
            .quorum_membership(TIMEOUT)
            .await
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
        groups.push(Group {
            history: format!(
                "{}/{}/{}",
                namespace.name(),
                hex::encode(proof.replica().scope.group.bytes()),
                hex::encode(proof.replica().scope.incarnation.bytes()),
            ),
            voters: proof.configuration().get_voters().to_vec(),
            cells: proof.root().root().cells(),
        });
    }
    Ok(Json(Observation {
        slot: observer.config.slot,
        mode: "unmanaged",
        image: observer.config.image.clone(),
        minimum: observer.config.minimum.clone(),
        groups,
    }))
}

/// Bind to the fixture's separate ingress inside the native host's task domain.
pub async fn start(config: Arc<Config>, service: RaftCells) -> Result<()> {
    let listener = tokio::net::TcpListener::bind(config.ingress).await?;
    let state = Arc::new(Observer {
        authorization: format!("Bearer {}", config.token()?),
        config,
        service,
    });
    let router = Router::new()
        .route("/observe", get(observe))
        .with_state(state);
    cellar::asyncrt::try_spawn(async move {
        if let Err(error) = axum::serve(listener, router).await {
            eprintln!("guest storage observer stopped: {error}");
        }
    })?
    .detach();
    Ok(())
}
