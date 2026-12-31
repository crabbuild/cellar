// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Foreground enrollment for a provisioned service. Only the trusted host
//! supplies the reservation, issuer callback, roots and replacement authority.
use super::*;
use crate::{
    asyncrt,
    raft::fleet_catalog::{
        FleetCatalog, FleetCatalogError, FleetIssuerStage, FleetNodeReservation, FleetNodeSpec,
        FleetRequestIdentity, FleetServiceJournal, FleetServiceRegistration,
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
                || stopping(stop),
            )
            .await?;
        Ok(published.then_some(Boot {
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
        mut issue: I,
        stop: watch::Receiver<bool>,
    ) -> Result<()>
    where
        I: FnMut(FleetServiceIssue) -> Fut + Send,
        Fut: Future<Output = Result<FleetServiceMaterial>> + Send,
    {
        let domain = catalog.service_domain();
        let catalog = catalog.owned_client(domain.clone());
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
                    .publish(&catalog, &journals[slot], &grant, first, &stop)
                    .await?
                else {
                    return Ok(());
                };
                loop {
                    let current = active.request.clone();
                    let boot = ProposalId::new(current.id)?;
                    let monitor = active.listener.monitor();
                    let has_application = active.material.application.is_some();
                    let stage = active.stage;
                    let mut serving = Box::pin(active.serve(stop.clone()));
                    let result = loop {
                        // No extra bucket poll. The listener already consumes fresh
                        // trust snapshots. This observation only schedules a check.
                        let ready = async {
                            loop {
                                asyncrt::sleep(Duration::from_millis(500)).await;
                                if self
                                    .campaign
                                    .as_ref()
                                    .is_some_and(|(op, _)| monitor.issuance_due(*op, stage))
                                {
                                    return self.prepare(&catalog, Some(boot), &mut issue).await;
                                }
                            }
                        };
                        let prepared = asyncrt::select! {
                            outcome = &mut serving => break outcome.map(|_| None),
                            prepared = ready => prepared,
                        };
                        let Ok(prepared) = prepared else {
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
                            &catalog,
                            &journals[1 - slot],
                            &grant,
                            prepared,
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
                            Ok(None) => break (&mut serving).await.map(|_| None),
                            result => break result,
                        }
                    };
                    drop(serving);
                    catalog.withdraw_listener(&current, node, boot).await?;
                    journals[slot].store(None).await?;
                    let Some(next) = result? else {
                        return Ok(());
                    };
                    active = next;
                    slot = 1 - slot;
                }
            })
            .await?
    }
}
