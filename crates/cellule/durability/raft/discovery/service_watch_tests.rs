// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Real catalog publications and the public watch. No listener sockets or
//! heartbeats are needed to prove index membership across page boundaries.
use super::*;
use crate::raft::fleet_catalog::{FleetServiceReadMode, ServiceSelection};
use sha2::{Digest, Sha256};

const WATCH: Duration = Duration::from_secs(5);

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "1,025 service publications with TLS preflight and exact-boot withdrawal"]
async fn watch_resynchronizes_after_overflow_while_selection_continues() -> Result<()> {
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let (catalog, mut cut) = setup(&domain, 8).await?;
    let ca = issuer()?;
    let app_ca = issuer()?;
    let key = KeyPair::generate()?;
    let cert = CertificateParams::new(vec!["localhost".into()])?.signed_by(&key, &app_ca)?;
    let caller = FleetServiceCredentials::new(
        vec![app_ca.der().clone()],
        vec![cert.der().clone()],
        PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
    )?;
    let name = FleetServiceName::new("commerce", "inventory", NonZeroU16::MIN, [3; 32])?;
    let service = FleetNamedService::new(&catalog, name, caller, NonZeroU16::MIN);
    let mut watch = service.watch();
    let mut expected = BTreeMap::new();
    let cursor = tokio::sync::Mutex::new(ServiceSelection::default());
    for n in 1..=1025u128 {
        let reg = reserve_capability(&catalog, &mut cut, n, name.capability_digest()).await?;
        let node = reg.reservation.spec.node;
        let req = request(&cut, (1 << 64) + n);
        let tls = options(&ca, ([127, 0, 0, 1], (n + 20_000) as u16).into())?;
        let leaf = CertificateParams::new(vec!["localhost".into()])?
            .signed_by(&KeyPair::generate()?, &app_ca)?;
        let pin = Sha256::digest(leaf.der().as_ref()).into();
        ensure!(
            domain
                .run(Box::pin(catalog.publish_listener(
                    &req,
                    &reg,
                    &tls,
                    None,
                    (Some(pin), None),
                    || false,
                )))
                .await??
        );
        cut = catalog.read(TIMEOUT).await?;
        ensure!(expected.insert(node, ProposalId::new(req.id)?).is_none());
        if !matches!(n, 63..=65 | 127..=129 | 1023..=1025) {
            continue;
        }
        if n <= 1024 {
            let update = watch.refresh(WATCH).await?.context("missing publication")?;
            ensure!(update.revision == cut.revision() && update.instances == expected);
            ensure!(watch.refresh(WATCH).await?.is_none());
        } else {
            ensure!(matches!(
                watch.refresh(WATCH).await,
                Err(FleetServiceDialError::Authority(FleetCatalogError::Limit))
            ));
        }
        let choices = catalog
            .select_service_candidates(name.capability_digest(), &cursor, None, 0, TIMEOUT)
            .await?;
        ensure!(choices.len() == 8 && choices.iter().collect::<BTreeSet<_>>().len() == 8);
        ensure!(choices
            .iter()
            .all(|(id, boot)| expected.get(id) == Some(boot)));
    }

    // Return exactly to the last accepted snapshot. A truncated or cleared
    // cursor would incorrectly signal a change here. Then skip one update.
    for n in [1025, 1, 2] {
        let node = spec(n).node;
        let boot = expected.remove(&node).context("missing boot")?;
        let req = request(&cut, (2 << 64) + n);
        cut = catalog
            .withdraw_discovery_service(&cut, &req, node, boot, TIMEOUT)
            .await?
            .snapshot;
        if n == 1025 {
            ensure!(watch.refresh(WATCH).await?.is_none());
        }
    }
    let update = watch.refresh(WATCH).await?.context("missing withdrawals")?;
    ensure!(update.revision == cut.revision() && update.instances == expected);
    ensure!(catalog
        .topology_view(&cut, 1, TIMEOUT)
        .await?
        .nodes
        .is_empty());
    // Prime the actual grant through a withdrawn ID. Walk the whole name
    // twice. The second pass crosses every boundary without another GET.
    catalog
        .open_service_read_grants(&cut, &request(&cut, 3 << 64), TIMEOUT)
        .await?;
    let mode = catalog.set_service_read_mode(0, FleetServiceReadMode::Granted)?;
    let fresh = tokio::sync::Mutex::new(ServiceSelection::default());
    let first = catalog
        .select_service_candidates(name.capability_digest(), &fresh, None, 1, WATCH)
        .await?;
    ensure!(catalog
        .granted_service_status(spec(1).node, WATCH, mode.generation)
        .await?
        .is_none());
    domain
        .run(async {
            let mut cursor = fresh.lock().await;
            let mut index = None;
            for round in 0..2 {
                let mut seen = BTreeMap::new();
                if round == 0 {
                    seen.insert(first[0].0, first[0].1);
                }
                let before = catalog.object_traffic().authority.gets;
                while seen.len() < expected.len() {
                    ensure!(cursor.hint(&catalog, 2, WATCH).await?.is_none());
                    let (root, choices) = cursor
                        .hint(&catalog, 1, WATCH)
                        .await?
                        .context("missing granted page")?;
                    ensure!(*index.get_or_insert(root) == root);
                    ensure!(
                        choices.len() == 8 && seen.insert(choices[0].0, choices[0].1).is_none()
                    );
                }
                ensure!(seen == expected);
                if round == 1 {
                    ensure!(catalog.object_traffic().authority.gets == before);
                }
            }
            catalog.set_service_read_mode(mode.generation, FleetServiceReadMode::Direct)?;
            ensure!(cursor.hint(&catalog, 1, WATCH).await?.is_none());
            Ok::<_, anyhow::Error>(())
        })
        .await??;
    domain.shutdown().await;
    Ok(())
}
