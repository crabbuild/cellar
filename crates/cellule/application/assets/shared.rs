// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Deployment-owned Assets under the caller's original source proof and deadline.

use super::{Context, Fetcher, HandlerFuture, HttpResponse, Request};
use crate::application::{consensus::CommandFailure, service::shared};
use anyhow::{anyhow, ensure, Result};
use std::sync::{Arc, Weak};

#[derive(Clone)]
pub(super) struct Owner {
    host: Weak<crate::host_services::HostServices>,
    authority: Arc<crate::host_services::AssetResolver>,
    generation: crate::generation::GenerationId,
    script: String,
    class: String,
    schema: [u8; 32],
    binding: String,
}

impl Owner {
    fn resolve(&self) -> Result<crate::assets::AssetResolver> {
        self.host
            .upgrade()
            .ok_or(CommandFailure::Unavailable)?
            .raft_assets(
                &self.authority,
                self.generation,
                &self.script,
                &self.class,
                self.schema,
                &self.binding,
            )
    }

    fn check(&self, context: &Context) -> Result<()> {
        context.check_binding_turn()?;
        ensure!(
            context.raft_storage.is_some(),
            CommandFailure::UnsupportedCapability
        );
        let host = self.host.upgrade().ok_or(CommandFailure::Unavailable)?;
        ensure!(
            Arc::ptr_eq(&host, context.io.host_services()),
            CommandFailure::Unavailable
        );
        self.resolve()?;
        Ok(())
    }
}

pub(in crate::application) fn fetcher(context: &Context, name: &str) -> Result<Fetcher> {
    ensure!(
        context.worker_config.asset_binding.as_deref() == Some(name),
        "no assets binding named {name}"
    );
    let class = context
        .identity
        .as_ref()
        .ok_or(CommandFailure::Unavailable)?
        .class
        .clone();
    let schema = crate::storage::capture_raft_dispatch()?
        .ok_or(CommandFailure::UnsupportedCapability)?
        .source_schema()?;
    let script = context.worker_config.script_name.clone();
    let host = context.io.host_services();
    let owner = Owner {
        host: Arc::downgrade(host),
        authority: host.asset_resolver()?,
        generation: host.raft_service_generation(&script, &class, schema)?,
        script: script.clone(),
        class,
        schema,
        binding: name.into(),
    };
    owner.resolve()?;
    Ok(Fetcher {
        script: script.into(),
        owner: Some(owner),
    })
}

pub(super) fn fetch(
    fetcher: &Fetcher,
    context: &Context,
    mut request: Request,
) -> HandlerFuture<HttpResponse> {
    let prepared = (|| -> Result<Owner> {
        let owner = fetcher
            .owner
            .as_ref()
            .ok_or(CommandFailure::UnsupportedCapability)?;
        owner.check(context)?;
        url::Url::parse(&request.url)?;
        request.method = crate::application::http::normalize_method(&request.method)?;
        shared::request(
            context,
            &request.method,
            &request.url,
            &request.headers,
            None,
            owner.script.len() + owner.binding.len(),
        )?;
        context.io.charge_subrequest().map_err(anyhow::Error::msg)?;
        // Bodies are ignored by Assets, even for a 405. Transfer the exact
        // producer claim out of this invocation and drop it without a poll.
        if let Some(id) = request.body.stream_id() {
            drop(
                context
                    .io
                    .transfer_body_stream(id)
                    .ok_or_else(|| anyhow!("assets body stream is not owned"))?,
            );
        }
        Ok(owner.clone())
    })();
    match prepared {
        Err(error) => Box::pin(async move { Err(error) }),
        Ok(owner) => shared::call(context, None, move |limit| async move {
            let resolver = owner.resolve()?;
            let response = resolver
                .binding_response(&request.url, &request.method, &request.headers)
                .await?;
            // No asset stream may escape the source proof, cancellation owner,
            // result byte bound or deadline into an unguarded later consumer.
            let response = crate::application::http::buffer(response, limit).await?;
            owner.resolve()?;
            Ok(response)
        }),
    }
}
