// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! An offline helper namespace and its provider-owned HTTP custody.

mod engine;
mod proxy;

use super::super::{outbound::Configuration, OutboundMailbox};
use anyhow::{ensure, Context as _, Result};
use cellule::{
    asyncrt::{self, TaskHandle},
    container::EgressCertificateAuthority,
    docker::{ContainerId, Stream},
    sdk::containers::{
        ContainerOutboundProtocol, ExecutionControllerFailure, ExecutionControllerLimits,
    },
};
use cellule_egress::{control, docker_io::DockerIo, transport, HttpTarget};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::RwLock;
use tokio_util::sync::CancellationToken;

const CA_PATH: &str = "/workspace/.cellule-egress-ca.pem";

/// Immutable offline interception policy for the Docker execution profile.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DockerOutboundOptions {
    pub helper_image: String,
    pub executable: String,
    pub nft_path: String,
    pub dns: SocketAddr,
    pub https: bool,
}

impl DockerOutboundOptions {
    pub(super) fn validate(&self) -> Result<()> {
        ensure!(
            self.helper_image
                .strip_prefix("sha256:")
                .is_some_and(|digest| {
                    digest.len() == 64 && digest.bytes().all(|byte| byte.is_ascii_hexdigit())
                }),
            "Docker outbound helper requires an immutable local image ID"
        );
        ensure!(
            self.dns.port() != 0,
            "Docker outbound helper resolver port is zero"
        );
        for path in [&self.executable, &self.nft_path] {
            ensure!(
                path.starts_with('/') && path.len() <= 4096 && !path.contains(['\0', '\n', '\r']),
                "invalid Docker outbound helper path"
            );
        }
        Ok(())
    }

    pub(super) fn supports(&self, protocol: ContainerOutboundProtocol) -> bool {
        protocol == ContainerOutboundProtocol::Http || self.https
    }

    pub(super) fn command(&self, token: &str) -> Vec<String> {
        let mut command = vec![
            "--session".into(),
            token.into(),
            "--internet".into(),
            "false".into(),
            "--dns".into(),
            self.dns.to_string(),
            "--nft-path".into(),
            self.nft_path.clone(),
            "--isolate-inbound".into(),
            "true".into(),
        ];
        if self.https {
            command.extend(["--https".into(), "true".into()]);
        }
        command
    }

    pub(super) fn target(&self, configuration: &Configuration) -> Result<HttpTarget> {
        let target = HttpTarget::try_from(configuration.target.clone())?;
        ensure!(
            configuration.format == 1
                && configuration.id != [0; 16]
                && target.as_str() == configuration.target
                && self.supports(target.protocol()),
            ExecutionControllerFailure::ConflictingRequest
        );
        Ok(target)
    }
}

/// The network namespace belongs to the immutable Docker helper. Each claim
/// has a fresh HTTP activation inside that namespace.
pub(super) struct Run {
    pub helper: ContainerId,
    installer: control::Installer<Arc<OutboundMailbox>>,
    routes: control::Routes<Arc<OutboundMailbox>>,
    epoch: Arc<Mutex<Option<Arc<Epoch>>>>,
    rules: Mutex<BTreeMap<String, Rule>>,
    task: Mutex<Option<TaskHandle<Result<()>>>>,
}

struct Rule {
    opening: [u8; 16],
    mailbox: Arc<OutboundMailbox>,
}

struct Epoch {
    stop: CancellationToken,
    custody: RwLock<()>,
    ca: Option<Arc<EgressCertificateAuthority>>,
}

impl Run {
    pub(super) fn attach(
        helper: ContainerId,
        io: Box<dyn Stream>,
        session: [u8; 32],
        max_body: usize,
        timeout: Duration,
    ) -> Result<Arc<Self>> {
        let (link, mut incoming, driver) =
            transport::session(DockerIo::new(io), transport::Role::Host);
        let (installer, routes, controller) = control::channel(link, session);
        let epoch = Arc::new(Mutex::new(None));
        let serving = epoch.clone();
        let active_routes = routes.clone();
        let task = asyncrt::try_spawn(async move {
            let backend = async {
                let control = incoming
                    .next()
                    .await
                    .context("Docker egress helper omitted readiness")?;
                tokio::try_join!(
                    controller.run(control),
                    proxy::serve(incoming, active_routes, serving, max_body, timeout)
                )?;
                Ok::<_, anyhow::Error>(())
            };
            tokio::try_join!(driver.run(), backend).map(|_| ())
        })?;
        Ok(Arc::new(Self {
            helper,
            installer,
            routes,
            epoch,
            rules: Mutex::new(BTreeMap::new()),
            task: Mutex::new(Some(task)),
        }))
    }

    pub(super) async fn ready(&self) -> Result<()> {
        self.installer.ready().await
    }

    pub(super) async fn activate(
        &self,
        https: bool,
    ) -> Result<Option<Arc<EgressCertificateAuthority>>> {
        self.ready().await?;
        let ca = if https {
            Some(EgressCertificateAuthority::new().await?)
        } else {
            None
        };
        let mut epoch = self
            .epoch
            .lock()
            .map_err(|_| ExecutionControllerFailure::Unavailable)?;
        ensure!(
            epoch.is_none(),
            ExecutionControllerFailure::ConflictingRequest
        );
        *epoch = Some(Arc::new(Epoch {
            stop: CancellationToken::new(),
            custody: RwLock::new(()),
            ca: ca.clone(),
        }));
        Ok(ca)
    }

    pub(super) async fn install(
        &self,
        opening: [u8; 16],
        target: HttpTarget,
        max_body: usize,
        timeout_ms: u64,
    ) -> Result<()> {
        self.ready().await?;
        ensure!(
            self.epoch
                .lock()
                .map_err(|_| ExecutionControllerFailure::Unavailable)?
                .is_some(),
            ExecutionControllerFailure::StaleClaim
        );
        let key = target.as_str().to_owned();
        let mailbox = Arc::new(OutboundMailbox::new(
            ExecutionControllerLimits {
                operation_timeout_ms: timeout_ms,
                ..Default::default()
            },
            2,
            max_body,
        )?);
        self.installer.install(target, mailbox.clone()).await?;
        let previous = self
            .rules
            .lock()
            .map_err(|_| ExecutionControllerFailure::Unavailable)?
            .insert(key, Rule { mailbox, opening });
        if let Some(previous) = previous {
            previous.mailbox.close()?;
        }
        Ok(())
    }

    pub(super) fn mailbox(&self, opening: [u8; 16]) -> Result<Arc<OutboundMailbox>> {
        self.rules
            .lock()
            .map_err(|_| ExecutionControllerFailure::Unavailable)?
            .values()
            .find(|rule| rule.opening == opening)
            .map(|rule| rule.mailbox.clone())
            .context(ExecutionControllerFailure::StaleClaim)
    }

    async fn drain(&self) -> Result<()> {
        let epoch = self
            .epoch
            .lock()
            .map_err(|_| ExecutionControllerFailure::Unavailable)?
            .take();
        if let Some(epoch) = &epoch {
            epoch.stop.cancel();
        }
        let rules = std::mem::take(
            &mut *self
                .rules
                .lock()
                .map_err(|_| ExecutionControllerFailure::Unavailable)?,
        );
        let mut result = Ok(());
        for rule in rules.into_values() {
            result = result.and(rule.mailbox.close());
        }
        if let Some(epoch) = epoch {
            let _joined = epoch.custody.write().await;
        }
        result
    }

    pub(super) async fn clear(&self) -> Result<()> {
        let result = self.drain().await;
        result.and(self.installer.clear().await)
    }

    pub(super) async fn shutdown(&self) -> Result<()> {
        self.routes.retire();
        let drained = self.drain().await;
        let task = self
            .task
            .lock()
            .map_err(|_| ExecutionControllerFailure::Unavailable)?
            .take();
        if let Some(task) = task {
            // EOF during an explicit stop is allowed. The task still joins all
            // of its proxy futures and the helper protocol driver.
            let _ = task.await?;
        }
        drained
    }
}

pub(super) const PUBLIC_CA_PATH: &str = CA_PATH;
