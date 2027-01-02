// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Independent callers of the all-path RustFS trial. The store and its
//! HTTP meter are common. Each reader opens its own catalog, grant cache,
//! execution domain, credential, exact resolver and named cursor.
use super::*;
use crate::raft::{discovery::FleetNamedService, fleet_catalog::FleetServiceReadMode};
use cellule_logic::consensus::ClusterId;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::atomic::{AtomicUsize, Ordering},
};

pub(super) fn configured_count() -> Result<usize> {
    match std::env::var("CELLULE_BENCH_READER_DOMAINS") {
        Ok(value) => {
            let count = value.parse()?;
            ensure!(
                (1..=100).contains(&count),
                "expected 1 to 100 independent readers"
            );
            Ok(count)
        }
        Err(std::env::VarError::NotPresent) => Ok(0),
        Err(error) => Err(error.into()),
    }
}

struct Reader {
    catalog: FleetCatalog,
    hot: FleetServiceResolver,
    named: FleetNamedService,
}

pub(super) struct Readers {
    clients: Vec<Reader>,
    // The caller never receives this map. Use the provisioner's original
    // boot, process and address to check the result before sending bytes.
    routes: BTreeMap<NodeId, usize>,
    checkpoint: AtomicUsize,
}

impl Readers {
    pub(super) fn open(
        domains: &[ExecutionDomain],
        store: &Arc<super::super::fixture::fault::Store>,
        issuer: &Issuer,
        name: FleetServiceName,
        load: &AssignmentLoad,
    ) -> Result<Self> {
        let mut clients = Vec::new();
        let mut pins = BTreeSet::new();
        let capacity = NonZeroU16::new(32).unwrap();
        let routes: BTreeMap<_, _> = load
            .targets
            .iter()
            .enumerate()
            .map(|(i, (_, _, peer))| (peer.node, i))
            .collect();
        ensure!(!domains.is_empty() && routes.len() == 996 && routes.len() == load.targets.len());
        for domain in domains {
            let catalog = Fixture::open_catalog(domain, store.clone(), ClusterId::new([1; 16])?)?;
            ensure!(catalog.catalog_id()? == load.catalog.catalog_id()?);
            catalog.set_service_read_mode(
                catalog.service_read_status().generation,
                FleetServiceReadMode::Granted,
            )?;
            let tls = credentials(issuer)?;
            ensure!(pins.insert(tls.fingerprint()));
            let hot = FleetServiceResolver::new(
                &catalog,
                load.targets[0].2.node,
                NonZeroU16::MIN,
                name.capability_digest(),
                tls.clone(),
                capacity,
            )?
            .with_shared_reads();
            let named = FleetNamedService::new(&catalog, name, tls, capacity);
            clients.push(Reader {
                catalog,
                hot,
                named,
            });
        }
        Ok(Self {
            clients,
            routes,
            checkpoint: AtomicUsize::new(0),
        })
    }

    pub(super) fn count(&self) -> usize {
        self.clients.len()
    }

    pub(super) fn queued_dials(&self) -> Vec<u64> {
        self.clients
            .iter()
            .map(|c| c.named.queued_dials())
            .collect()
    }

    pub(super) fn reads(&self) -> Result<Vec<[u64; 2]>> {
        let count = |row: crate::bucket::ObjectTraffic| row.gets + row.heads + row.lists;
        self.clients
            .iter()
            .map(|reader| {
                let traffic = reader.catalog.object_traffic();
                let phases = [
                    count(traffic.activity.client_resolve),
                    count(traffic.activity.client_confirm),
                ];
                ensure!(
                    phases.iter().sum::<u64>()
                        == count(traffic.authority)
                            + count(traffic.individual)
                            + count(traffic.batches),
                    "unattributed reader traffic"
                );
                Ok(phases)
            })
            .collect()
    }

    pub(super) async fn assign(
        &self,
        reader: usize,
        hot: bool,
        targets: &[AssignmentTarget],
    ) -> Result<usize> {
        let client = &self.clients[reader];
        if hot {
            let (_, address, peer) = &targets[0];
            ApplicationProbe::assign(&client.hot, *address, *peer).await?;
            return Ok(0);
        }
        asyncrt::timeout(Duration::from_secs(6), async {
            let mut session = client.named.connect_queued(Duration::from_secs(5)).await?;
            let index = *self
                .routes
                .get(&session.endpoint.node)
                .context("unregistered named destination")?;
            let (_, address, peer) = &targets[index];
            ApplicationProbe::echo(&mut session, *address, *peer).await?;
            Ok(index)
        })
        .await?
    }

    // A round through one named cursor must reach every original process
    // exactly once, including with gossip suspended. Rotate the reader at
    // each incident and rejoin checkpoint so different caches see the cut.
    pub(super) async fn verify_round(&self, targets: &[AssignmentTarget]) -> Result<usize> {
        let turn = self.checkpoint.fetch_add(1, Ordering::Relaxed);
        let reader = turn % self.count();
        let mut seen = BTreeSet::new();
        for batch in targets.chunks(16) {
            let calls = batch.iter().map(|_| self.assign(reader, false, targets));
            for result in futures_util::future::join_all(calls).await {
                ensure!(seen.insert(result?), "named cursor repeated a provider");
            }
        }
        ensure!(seen.len() == targets.len());
        eprintln!(
            "verified named round {turn} reader {reader} unique original processes {}",
            seen.len()
        );
        Ok(seen.len())
    }
}
