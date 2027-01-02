// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! One dependency spanning all live registrations during two-group repair.
//! The expected boots and listening addresses come from the provisioner,
//! independently of the name index and of the caller's resolution results.
use super::*;
use crate::raft::discovery::{FleetNamedService, FleetServiceDialError, FleetServiceWatch};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::atomic::{AtomicBool, AtomicUsize, Ordering},
};

const DIAL: Duration = Duration::from_secs(5);

pub(super) struct Probe {
    issuer: Arc<Issuer>,
    resolver: FleetNamedService,
    watch: FleetServiceWatch,
    pub(super) completed: Arc<AtomicUsize>,
}

impl Probe {
    pub(super) fn new(catalog: &FleetCatalog, name: FleetServiceName) -> Result<Self> {
        let issuer = Arc::new(service_owner_tests::issuer()?);
        let resolver =
            FleetNamedService::new(catalog, name, credentials(&issuer)?, NonZeroU16::MIN);
        Ok(Self {
            issuer,
            watch: resolver.watch(),
            completed: Arc::default(),
            resolver,
        })
    }

    pub(super) fn provider(
        &self,
        catalog: &FleetCatalog,
        registration: &FleetServiceRegistration,
    ) -> Result<ApplicationProbe> {
        ApplicationProbe::with_issuer(catalog, registration, Some(true), self.issuer.clone())
    }

    pub(super) async fn during<T>(
        &mut self,
        peers: &[Peer],
        applications: &[ApplicationProbe],
        repair: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        ensure!(!peers.is_empty() && peers.len() == applications.len());
        let routes: BTreeMap<_, _> = peers
            .iter()
            .zip(applications)
            .map(|(&peer, app)| (peer.node, (peer, app.address)))
            .collect();
        let boot_map = peers
            .iter()
            .map(|peer| (peer.node, peer.boot))
            .collect::<BTreeMap<_, _>>();
        ensure!(routes.len() == peers.len());
        let observed = self
            .watch
            .refresh(DIAL)
            .await?
            .context("missing service roster")?;
        ensure!(observed.instances == boot_map);

        // Join both drivers, including the last started request. A fast repair
        // must still cover one complete rotation. Never retry a failed echo.
        let finished = AtomicBool::new(false);
        let recovery = async {
            let result = repair.await;
            finished.store(true, Ordering::Release);
            result
        };
        let calls = async {
            let mut seen = BTreeSet::new();
            let mut count = 0usize;
            while count < routes.len() || !finished.load(Ordering::Acquire) {
                let node = asyncrt::timeout(Duration::from_secs(6), async {
                    let mut session = self.resolver.connect(DIAL).await?;
                    let node = session.endpoint.node;
                    let &(peer, address) =
                        routes.get(&node).context("unknown named destination")?;
                    ApplicationProbe::echo(&mut session, address, peer).await?;
                    Ok::<_, anyhow::Error>(node)
                })
                .await??;
                ensure!(
                    seen.insert(node),
                    "duplicate destination within one rotation"
                );
                if seen.len() == routes.len() {
                    seen.clear();
                }
                count += 1;
                self.completed.store(count, Ordering::Release);
                sleep(Duration::from_millis(25)).await;
            }
            Ok::<_, anyhow::Error>(count)
        };
        let (repaired, checked) = futures_util::join!(recovery, Box::pin(calls));
        let result = repaired?;
        let count = checked?;
        ensure!(self.watch.refresh(DIAL).await?.is_none());
        eprintln!(
            "verified {count} named application echoes across {} service boots through RF3 repair",
            routes.len()
        );
        Ok(result)
    }

    pub(super) async fn withdrawn(&mut self) -> Result<()> {
        let final_view = self
            .watch
            .refresh(DIAL)
            .await?
            .context("missing withdrawal")?;
        ensure!(final_view.instances.is_empty());
        ensure!(matches!(
            self.resolver.connect(DIAL).await,
            Err(FleetServiceDialError::NotFound)
        ));
        Ok(())
    }
}
