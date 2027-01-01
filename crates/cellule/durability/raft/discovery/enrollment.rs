// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Foreground enrollment for a provisioned service. Only the trusted host
//! supplies the reservation, issuer callback, roots and replacement authority.
use super::*;
use crate::{
    asyncrt,
    raft::fleet_catalog::{
        FleetCatalog, FleetCatalogError, FleetIssuerStage, FleetNodeReservation, FleetNodeSpec,
        FleetRequestIdentity, FleetServiceEndpoint, FleetServiceJournal, FleetServiceRegistration,
    },
};
use anyhow::{ensure, Context, Result};
use rand::RngCore;
use std::{future::Future, net::SocketAddr, path::PathBuf, time::Duration};
use tokio::{net::TcpListener, sync::watch};

const TURN: Duration = Duration::from_secs(4);

/// A stable reservation command and explicit predecessor grant. Persist this
/// command at the provisioner. Never populate these fields from gossip.
pub struct FleetServiceEnrollment {
    pub spec: FleetNodeSpec,
    pub reservation: FleetRequestIdentity,
    pub replaces: Option<ProposalId>,
    pub campaign: Option<([u8; 16], RaftFocaTrustChange)>,
}

/// A trusted host's request to replace one observed boot. Derive the target
/// publisher handle from the same open catalog. The listener always verifies
/// the committed predecessor and issues new credentials before switching.
#[derive(Clone)]
pub struct FleetHeartbeatHandoff {
    pub current: FleetServiceEndpoint,
    pub publishers: FleetCatalog,
}

/// Local operations for one published service boot. The handle never
/// follows a replacement or authorizes an application connection.
#[derive(Clone)]
pub struct FleetServiceBoot {
    pub node: NodeId,
    pub boot: ProposalId,
    pub process: ProcessGeneration,
    pub(super) monitor: Monitor,
}

impl FleetServiceBoot {
    /// Freshness and discovery state from this listener's independent poll.
    /// None until the initial heartbeat and authority checks complete.
    pub fn page(&self, cursor: Option<&str>, limit: usize) -> Result<Option<RaftDiscoveryPage>> {
        self.monitor.page(cursor, limit)
    }

    /// Change the local discovery transport or hint policy. On a concurrent
    /// handoff, recheck the new handle. A retired boot cannot resume its successor.
    pub async fn set_discovery_mode(&self, mode: RaftDiscoveryMode) -> Result<()> {
        self.monitor.set_mode(mode).await
    }
}

struct Published<'a> {
    output: &'a watch::Sender<Option<FleetServiceBoot>>,
    monitor: Monitor,
}

impl Drop for Published<'_> {
    fn drop(&mut self) {
        self.monitor.phase("stopped");
        self.output.send_replace(None);
    }
}

/// A fresh identity for the issuer. Use the original issuer for Original and
/// Overlap, and the new issuer for Reissued and Final. Supply single-set
/// discovery options. The controller installs the joint trust set itself.
#[derive(Clone)]
pub struct FleetServiceIssue {
    pub node: NodeId,
    pub server_name: String,
    pub boot: ProposalId,
    pub process: ProcessGeneration,
    pub replaces: Option<ProposalId>,
    pub stage: FleetIssuerStage,
}

/// Bind fresh sockets and supply distinct leaves for each invocation.
/// The application socket and its key stay inside the application adapter.
pub struct FleetServiceMaterial {
    pub socket: TcpListener,
    pub discovery: RaftFocaOptions,
    pub address: SocketAddr,
    pub application: Option<FleetServiceApplication>,
}

struct Boot {
    catalog: FleetCatalog,
    listener: FleetDiscoveryListener,
    request: FleetRequestIdentity,
    stage: FleetIssuerStage,
    material: FleetServiceMaterial,
    signer: Option<ed25519_dalek::SigningKey>,
}

impl Boot {
    async fn serve(self, stop: watch::Receiver<bool>) -> Result<()> {
        self.listener
            .listen(
                self.material.discovery,
                self.material.socket,
                self.material.application,
                self.signer,
                stop,
            )
            .await
    }
}

fn id() -> [u8; 16] {
    let mut bytes = [0; 16];
    asyncrt::rng("discovery-service-enrollment").fill_bytes(&mut bytes);
    bytes
}

fn stopping(stop: &watch::Receiver<bool>) -> bool {
    *stop.borrow() || stop.has_changed().is_err()
}

impl FleetServiceEnrollment {
    /// Reserve an absent identity or verify the exact existing grant. A lost
    /// response is reconciled by reservation ID and the entire immutable spec.
    async fn reserve(&self, catalog: &FleetCatalog) -> Result<FleetNodeReservation> {
        ensure!(
            self.spec.storage_instance.is_none(),
            "service-only reservation required"
        );
        let cut = catalog.read(TURN).await?;
        let grant = FleetNodeReservation {
            id: self.reservation.id,
            spec: self.spec.clone(),
        };
        if let Some(current) = catalog.node_reservation(&cut, self.spec.node, TURN).await? {
            ensure!(current == grant, "service reservation changed");
            return Ok(grant);
        }
        ensure!(
            self.replaces.is_none(),
            "replacement requires a reservation"
        );
        if let Err(error) = catalog
            .reserve_node(&cut, &self.reservation, &self.spec, TURN)
            .await
        {
            let latest = catalog.read(TURN).await?;
            if catalog
                .node_reservation(&latest, self.spec.node, TURN)
                .await?
                .as_ref()
                != Some(&grant)
            {
                return Err(error.into());
            }
        }
        Ok(grant)
    }

    async fn prepare<I, Fut>(
        &self,
        catalog: &FleetCatalog,
        replaces: Option<ProposalId>,
        issue: &mut I,
    ) -> Result<(FleetServiceIssue, FleetServiceMaterial)>
    where
        I: FnMut(FleetServiceIssue) -> Fut,
        Fut: Future<Output = Result<FleetServiceMaterial>>,
    {
        let cut = catalog.read(TURN).await?;
        let stage = catalog
            .issuance_stage(
                &cut,
                self.spec.node,
                replaces.map(|b| b.bytes()),
                self.campaign.as_ref(),
                TURN,
            )
            .await?;
        let identity = FleetServiceIssue {
            node: self.spec.node,
            server_name: self.spec.server_name.clone(),
            boot: ProposalId::new(id())?,
            process: ProcessGeneration::new(id())?,
            replaces,
            stage,
        };
        let mut material = asyncrt::timeout(Duration::from_secs(30), issue(identity.clone()))
            .await
            .map_err(|_| anyhow::anyhow!("service issuance timeout"))??;
        let options = material.discovery;
        ensure!(
            material.socket.local_addr()? == options.bind
                && options.rotations.is_none()
                && options.advertise.bundle == options.advertise.verified_by,
            "invalid service credential profile"
        );
        if matches!(
            stage,
            FleetIssuerStage::Overlap | FleetIssuerStage::Reissued
        ) {
            let (_, change) = self.campaign.as_ref().context("missing issuer campaign")?;
            let expected = if stage == FleetIssuerStage::Overlap {
                change.from
            } else {
                change.to
            };
            ensure!(
                options.advertise.verified_by == expected,
                "wrong discovery issuer"
            );
            material.discovery = options.with_overlap(change)?;
        } else {
            if let Some((_, change)) = &self.campaign {
                let expected = if stage == FleetIssuerStage::Original {
                    change.from
                } else {
                    change.to
                };
                ensure!(
                    options.advertise.verified_by == expected,
                    "unexpected campaign issuer"
                );
            }
            material.discovery = options;
        }
        asyncrt::timeout(
            TURN,
            material.discovery.preflight(self.spec.server_name.clone()),
        )
        .await
        .map_err(|_| anyhow::anyhow!("service issuer preflight timeout"))??;
        if let Some(app) = material.application.take() {
            app.validate(
                material.address,
                &self.spec.server_name,
                material.discovery.advertise.certificate,
            )?;
            material.application = Some(app.with_shared_reads());
        }
        Ok((identity, material))
    }

    async fn publish(
        &self,
        catalog: &FleetCatalog,
        journal: &FleetServiceJournal,
        grant: &FleetNodeReservation,
        prepared: (FleetServiceIssue, FleetServiceMaterial),
        handoff: Option<&watch::Receiver<Option<FleetHeartbeatHandoff>>>,
        stop: &watch::Receiver<bool>,
    ) -> Result<Option<Boot>> {
        let (identity, material) = prepared;
        let cut = catalog.read(TURN).await?;
        let stage = catalog
            .issuance_stage(
                &cut,
                self.spec.node,
                identity.replaces.map(|b| b.bytes()),
                self.campaign.as_ref(),
                TURN,
            )
            .await?;
        ensure!(
            stage == identity.stage,
            "issuer stage changed during provisioning"
        );
        let request = FleetRequestIdentity {
            id: identity.boot.bytes(),
            operation: self.reservation.operation,
            principal: self.reservation.principal.clone(),
            expected_revision: cut.revision(),
        };
        let registration = FleetServiceRegistration {
            reservation: grant.clone(),
            process: identity.process,
            address: material.address,
            replaces: identity.replaces,
        };
        if handoff.is_some() {
            if let Err(error) = catalog
                .preview_heartbeat_change(&request, &registration, TURN)
                .await
            {
                let reason = match error {
                    FleetCatalogError::Conflict => "conflict",
                    FleetCatalogError::Limit | FleetCatalogError::Overloaded => "capacity",
                    FleetCatalogError::Invalid(_) | FleetCatalogError::Refused(_) => "refused",
                    FleetCatalogError::Corrupt(_) => "corrupt",
                    _ => "unavailable",
                };
                tracing::warn!(
                    event = "service_heartbeat_preflight_deferred",
                    reason,
                    "keeping current service boot"
                );
                return Ok(None);
            }
        }
        let listener = FleetDiscoveryListener::for_registration(
            catalog,
            request.clone(),
            registration.clone(),
            material.discovery.clone(),
        )?;
        let signer = catalog.heartbeat_signer();
        let published = catalog
            .publish_listener(
                &request,
                &registration,
                &material.discovery,
                Some(journal),
                (
                    material
                        .application
                        .as_ref()
                        .map(FleetServiceApplication::pin),
                    signer.as_ref(),
                ),
                || {
                    stopping(stop)
                        || handoff.is_some_and(|rx| !matches!(rx.has_changed(), Ok(false)))
                },
            )
            .await?;
        Ok(published.then_some(Boot {
            catalog: catalog.clone(),
            listener,
            request,
            stage,
            material,
            signer,
        }))
    }

    /// Run one provisioned service and follow its authorized issuer campaign.
    /// Two exclusively owned journals keep the old and the candidate boot
    /// independently recoverable until the exact replacement commits. A stop
    /// must be signalled and this future joined. The issuer may be called
    /// again after a lost revision race and must always return fresh leaves.
    pub async fn run<I, Fut>(
        &self,
        catalog: &FleetCatalog,
        directory: PathBuf,
        issue: I,
        stop: watch::Receiver<bool>,
    ) -> Result<()>
    where
        I: FnMut(FleetServiceIssue) -> Fut + Send,
        Fut: Future<Output = Result<FleetServiceMaterial>> + Send,
    {
        self.run_with_heartbeat_changes(catalog, directory, issue, watch::channel(None).1, stop)
            .await
    }

    /// As `run`, with optional local heartbeat format changes. Start the watch
    /// at None. For each handoff send the latest observed boot and a publisher
    /// handle using the other format. A newer request or a closed channel can
    /// cancel preflight. Once journaled, reconcile the exact publication.
    ///
    /// A watch send is not a receipt. Observe the new boot, format and live
    /// heartbeat through service_status. Reissue after a deferred preflight
    /// or a revision race. Restart with the desired publisher configuration.
    pub async fn run_with_heartbeat_changes<I, Fut>(
        &self,
        catalog: &FleetCatalog,
        directory: PathBuf,
        issue: I,
        changes: watch::Receiver<Option<FleetHeartbeatHandoff>>,
        stop: watch::Receiver<bool>,
    ) -> Result<()>
    where
        I: FnMut(FleetServiceIssue) -> Fut + Send,
        Fut: Future<Output = Result<FleetServiceMaterial>> + Send,
    {
        self.run_supervised(
            catalog,
            directory,
            issue,
            changes,
            watch::channel(None).0,
            stop,
        )
        .await
    }

    /// As `run_with_heartbeat_changes`, reporting the current boot on a
    /// dedicated watch initially set to None. Clone the value before awaiting
    /// an operation. Publication precedes readiness. Require live service_status
    /// and a fresh page before promoting traffic. Suspension and observe-only
    /// policy survive in-process replacements. Reapply policy after restart.
    pub async fn run_supervised<I, Fut>(
        &self,
        catalog: &FleetCatalog,
        directory: PathBuf,
        mut issue: I,
        mut changes: watch::Receiver<Option<FleetHeartbeatHandoff>>,
        current_boot: watch::Sender<Option<FleetServiceBoot>>,
        stop: watch::Receiver<bool>,
    ) -> Result<()>
    where
        I: FnMut(FleetServiceIssue) -> Fut + Send,
        Fut: Future<Output = Result<FleetServiceMaterial>> + Send,
    {
        let domain = catalog.service_domain();
        let catalog = catalog.owned_client(domain.clone());
        ensure!(
            current_boot.borrow().is_none(),
            "occupied service boot watch"
        );
        domain
            .run(async {
                if stopping(&stop) {
                    return Ok(());
                }
                let node = self.spec.node;
                let journals = [
                    FleetServiceJournal::open(&catalog, node, directory.join("first")).await?,
                    FleetServiceJournal::open(&catalog, node, directory.join("second")).await?,
                ];
                let grant = self.reserve(&catalog).await?;
                let mut slot = 0;
                let first = self.prepare(&catalog, self.replaces, &mut issue).await?;
                let Some(mut active) = self
                    .publish(&catalog, &journals[slot], &grant, first, None, &stop)
                    .await?
                else {
                    return Ok(());
                };
                loop {
                    let catalog = active.catalog.clone();
                    let current = active.request.clone();
                    let boot = ProposalId::new(current.id)?;
                    let monitor = active.listener.monitor();
                    let published = Published {
                        output: &current_boot,
                        monitor: monitor.clone(),
                    };
                    current_boot.send_replace(Some(FleetServiceBoot {
                        node,
                        boot,
                        process: active.listener.process(),
                        monitor: monitor.clone(),
                    }));
                    let has_application = active.material.application.is_some();
                    let stage = active.stage;
                    let mut serving = Box::pin(active.serve(stop.clone()));
                    let result = loop {
                        // No extra bucket poll. The listener already consumes fresh
                        // trust snapshots. This observation only schedules a check.
                        let ready = async {
                            loop {
                                if let Some((op, _)) = &self.campaign {
                                    asyncrt::sleep(Duration::from_millis(500)).await;
                                    if monitor.issuance_due(*op, stage) {
                                        let prepared =
                                            self.prepare(&catalog, Some(boot), &mut issue).await?;
                                        return Ok::<_, anyhow::Error>((prepared, None));
                                    }
                                    if !matches!(changes.has_changed(), Ok(true)) {
                                        continue;
                                    }
                                } else if changes.changed().await.is_err() {
                                    // No campaign or command source remains. Only
                                    // the serving task can complete this selection.
                                    return std::future::pending().await;
                                }
                                let change = changes.borrow_and_update().clone();
                                let Some(change) = change else {
                                    continue;
                                };
                                if change.current.node != node
                                    || change.current.boot != boot
                                    || change.current.catalog != catalog.catalog_id()?
                                {
                                    continue;
                                }
                                let Ok(next) = catalog.heartbeat_handoff_client(&change.publishers)
                                else {
                                    tracing::warn!(
                                        event = "service_heartbeat_preflight_deferred",
                                        reason = "invalid_target",
                                        "keeping current service boot"
                                    );
                                    continue;
                                };
                                let prepared = self.prepare(&next, Some(boot), &mut issue).await?;
                                return Ok((prepared, Some(next)));
                            }
                        };
                        let prepared = asyncrt::select! {
                            outcome = &mut serving => break outcome.map(|_| None),
                            prepared = ready => prepared,
                        };
                        let Ok((prepared, handoff)) = prepared else {
                            tracing::warn!(
                                event = "service_credential_preflight_deferred",
                                "keeping current service boot"
                            );
                            continue;
                        };
                        if has_application != prepared.1.application.is_some() {
                            tracing::warn!(
                                event = "service_application_role_changed",
                                "keeping current service boot"
                            );
                            continue;
                        }
                        let mut publication = Box::pin(self.publish(
                            handoff.as_ref().unwrap_or(&catalog),
                            &journals[1 - slot],
                            &grant,
                            prepared,
                            handoff.as_ref().map(|_| &changes),
                            &stop,
                        ));
                        // Once entered, finish the exact journaled operation even
                        // if the previous listener observes its own supersession.
                        let next = asyncrt::select! {
                            result = &mut publication => result,
                            finished = &mut serving => {
                                let result = publication.await;
                                if !matches!(result, Ok(Some(_))) {
                                    break finished.and(result);
                                }
                                result
                            },
                        };
                        match next {
                            Err(ref e)
                                if matches!(
                                    e.downcast_ref::<FleetCatalogError>(),
                                    Some(FleetCatalogError::Conflict)
                                ) =>
                            {
                                continue
                            }
                            Ok(None) if !stopping(&stop) => continue,
                            Ok(None) => break (&mut serving).await.map(|_| None),
                            result => break result,
                        }
                    };
                    drop(serving);
                    // No request can now be acknowledged by the old listener.
                    // Carry its final local policy across the journal handoff.
                    let mode = monitor.mode();
                    drop(published);
                    catalog.withdraw_listener(&current, node, boot).await?;
                    journals[slot].store(None).await?;
                    let Some(next) = result? else {
                        return Ok(());
                    };
                    next.listener.monitor().policy(mode);
                    active = next;
                    slot = 1 - slot;
                }
            })
            .await?
    }
}
