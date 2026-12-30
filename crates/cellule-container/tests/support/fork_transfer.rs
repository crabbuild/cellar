// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Different cells on fresh node roots. Only a sealed fork crosses the
//! boundary. The separate ownership handoff exercises the replicated store.
use super::*;

#[derive(Clone)]
struct Branch {
    provider: Unkernel,
    name: &'static str,
    bytes: Arc<Mutex<Option<Vec<u8>>>>,
}

impl Application for Branch {
    fn supports_cell(&self, class: &str) -> bool {
        class == "Counter"
    }

    fn create_cell(&self, _: Context, _: &CellIdentity) -> Result<Arc<dyn Cell>> {
        Ok(Arc::new(self.clone()))
    }

    fn invoke(self: Arc<Self>, ctx: Context, event: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let Invocation::Fetch(request) = event else {
                return Ok(Output::Done);
            };
            let target = ctx.namespace("COUNTERS")?.get_by_name(self.name);
            Ok(Output::Http(target.fetch(&ctx, request).await?))
        })
    }
}

impl Cell for Branch {
    fn invoke(self: Arc<Self>, ctx: Context, event: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let Invocation::Fetch(request) = event else {
                return Ok(Output::Done);
            };
            let ns = ctx.namespace("COUNTERS")?;
            let scope = |name| ns.id_from_name(name).scope();
            let provider = &self.provider;
            let name = "branch";
            let mut ws = if request.url.ends_with("/reopen") {
                let mut recovered = provider.workspace(&ctx, name).await?;
                let value = command(&mut recovered, &ctx, "cat /tmp/owner").await?;
                ensure!(value == self.name.as_bytes());
                recovered
            } else if self.name == "origin" {
                let mut source = provider.create_workspace(&ctx, name).await?;
                command(&mut source, &ctx, "echo seed >/tmp/base").await?;
                command(&mut source, &ctx, "printf origin >/tmp/owner").await?;
                source
            } else {
                let from = if self.name == "successor" {
                    "origin"
                } else {
                    "successor"
                };
                let source = scope(from);
                let bytes = self.bytes.lock().unwrap().take().context("missing fork")?;
                let mut damaged = bytes.clone();
                *damaged.last_mut().context("empty fork")? ^= 1;
                ensure!(provider
                    .import_fork(&ctx, name, &source, name, damaged)
                    .await
                    .is_err());
                ensure!(provider
                    .import_fork(&ctx, "wrong", &source, name, bytes.clone())
                    .await
                    .is_err());
                ensure!(provider
                    .import_fork(&ctx, name, &scope("other"), name, bytes.clone())
                    .await
                    .is_err());
                ensure!(provider.workspace(&ctx, name).await.is_err());
                let occupied = provider.create_workspace(&ctx, name).await?;
                ensure!(provider
                    .import_fork(&ctx, name, &source, name, bytes.clone())
                    .await
                    .is_err());
                occupied.delete(&ctx).await?;
                let mut fork = provider
                    .import_fork(&ctx, name, &source, name, bytes.clone())
                    .await?;
                ensure!(fork.generation() == 1 && !fork.resident());
                let out = command(
                    &mut fork,
                    &ctx,
                    "cat /tmp/base /tmp/owner; cat /sys/devices/system/cpu/online",
                )
                .await?;
                ensure!(out == format!("seed\n{from}0-1\n").as_bytes());
                if self.name == "witness" {
                    *self.bytes.lock().unwrap() = Some(bytes);
                }
                fork
            };
            if request.url.ends_with("/reopen") {
                ws.delete(&ctx).await?;
                if self.name == "witness" {
                    let bytes = self
                        .bytes
                        .lock()
                        .unwrap()
                        .take()
                        .context("missing replay")?;
                    ensure!(provider
                        .import_fork(&ctx, name, &scope("successor"), name, bytes)
                        .await
                        .is_err());
                    ensure!(provider.workspace(&ctx, name).await.is_err());
                }
            } else {
                if self.name != "origin" {
                    command(&mut ws, &ctx, &format!("printf {} >/tmp/owner", self.name)).await?;
                }
                if self.name != "witness" {
                    let to = if self.name == "origin" {
                        "successor"
                    } else {
                        "witness"
                    };
                    let bytes = ws.export_fork(&ctx, &scope(to), name).await?;
                    *self.bytes.lock().unwrap() = Some(bytes);
                }
                // A source-side mutation after export cannot leak to the next cell.
                command(&mut ws, &ctx, "echo private >/tmp/base").await?;
                ws.hibernate(&ctx).await?;
            }
            Ok(Output::Http(
                http::Response::from_json(&json!(true))?.into_http(&ctx)?,
            ))
        })
    }
}

pub(super) async fn phase(path: &Path, stage: &str, image: Arc<Image>) -> Result<()> {
    let name = match stage {
        "export" => "origin",
        "promote" => "successor",
        "verify" => "witness",
        _ => anyhow::bail!("invalid fork stage"),
    };
    let directory = tempfile::tempdir()?;
    let bytes = if stage == "export" {
        None
    } else {
        Some(std::fs::read(path)?)
    };
    let shared = Arc::new(Mutex::new(bytes));
    for step in ["fork", "reopen"] {
        let provider = provider(image.clone(), Duration::from_secs(60))?;
        let app = Branch {
            provider: provider.clone(),
            name,
            bytes: shared.clone(),
        };
        let (node, addr) =
            native::start_configured(directory.path(), Arc::new(app), |config, _, _| {
                config.runtime.handler_budget = Duration::from_secs(120);
                config.actor.core.operation_deadline_ms = Some(130_000);
            })
            .await?;
        let outcome = step_with_timeout(&addr, step, Duration::from_secs(125)).await;
        let closed = close(node).await;
        outcome?;
        closed?;
        ensure!(provider.active_guests() == 0);
    }
    if stage != "verify" {
        let bytes = shared
            .lock()
            .unwrap()
            .take()
            .context("missing sealed fork")?;
        std::fs::write(path, bytes)?;
    }
    eprintln!(
        "independent workspace fork {stage} {} restart passed",
        std::env::consts::ARCH
    );
    Ok(())
}
