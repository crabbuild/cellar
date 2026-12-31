// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Foca failure drill for the owned Linux repair campaign. The spare has no
//! public ingress until promotion. Use the fixture rendezvous for local SDK
//! commands and the real read-only management API for the serving voters.
use super::*;
use cellule::raft::hosting::{RaftDiscoveryMode, RaftDiscoveryPage, RaftFocaOptions};
use rcgen::{BasicConstraints, CertificateParams, CertifiedIssuer, IsCa, KeyPair};
use std::sync::OnceLock;

pub(crate) const ENABLED: &str = "CELLULE_RAFT_DAEMON_FOCA_GATE";
const IDENTITY: &str = "foca-identity.json";
static ISSUER: OnceLock<CertifiedIssuer<'static, KeyPair>> = OnceLock::new();

pub(crate) fn enabled() -> bool {
    std::env::var_os(ENABLED).is_some()
}

pub(crate) fn initialize() -> Result<()> {
    if enabled() {
        ensure!(
            docker::enabled() && std::env::var_os(repair::ENABLED).is_some(),
            "Foca drill requires the Docker repair campaign"
        );
        let mut params = CertificateParams::new(Vec::<String>::new())?;
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let issuer = CertifiedIssuer::self_signed(params, KeyPair::generate()?)?;
        ensure!(ISSUER.set(issuer).is_ok(), "duplicate Foca fixture issuer");
    }
    Ok(())
}

#[derive(serde::Serialize, serde::Deserialize)]
struct Identity {
    ca: Vec<u8>,
    leaf: Vec<u8>,
    key: Vec<u8>,
}

// Issue once per process, including retained-disk restarts. Only that voter's
// private mount receives the leaf key. The issuer never leaves the controller.
pub(crate) fn issue(disk: &Path) -> Result<()> {
    if !enabled() {
        return Ok(());
    }
    let ca = ISSUER.get().context("missing Foca issuer")?;
    let key = KeyPair::generate()?;
    let cert = CertificateParams::new(vec!["localhost".into()])?.signed_by(&key, ca)?;
    let file = tempfile::NamedTempFile::new_in(disk)?;
    serde_json::to_writer(
        &file,
        &Identity {
            ca: ca.der().to_vec(),
            leaf: cert.der().to_vec(),
            key: key.serialize_der(),
        },
    )?;
    file.persist_noclobber(disk.join(IDENTITY))?;
    Ok(())
}

pub(super) async fn configure(host: &mut RaftHostOptions, disk: &Path) -> Result<()> {
    if enabled() && std::env::var_os(docker::VOTER).is_some() {
        let file = disk.join(IDENTITY);
        let identity: Identity = serde_json::from_slice(&std::fs::read(&file)?)?;
        std::fs::remove_file(file)?;
        let address = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await?
            .local_addr()?;
        host.max_control_bytes = 32 * 1024 * 1024;
        host.targeted_directory = true;
        host.foca = Some(RaftFocaOptions::new(
            address,
            address,
            vec![identity.ca.into()],
            vec![identity.leaf.into()],
            rustls::pki_types::PrivatePkcs8KeyDer::from(identity.key).into(),
        )?);
    }
    Ok(())
}

fn ready(page: &RaftDiscoveryPage, count: usize, suspended: bool) -> bool {
    page.fresh
        && page.generation > 0
        && page.eligible_peers == count - 1
        && page.next_cursor.is_none()
        && page.revoked_peers == 0
        && if suspended {
            page.mode == RaftDiscoveryMode::TargetedOnly
                && page.phase == "suspended"
                && page.observed_peers == 0
                && page.exchange_age_ms.is_none()
        } else {
            page.mode == RaftDiscoveryMode::Active
                && page.phase == "active"
                && page.observed_peers == count - 1
                && page.exchange_age_ms.is_some()
        }
}

const STANDBY: &str = "foca_standby";
const SUSPEND: &str = "foca_suspended";
const RESUME: &str = "foca_resumed";

// This future is owned and cancelled by Host::run_until. A failed local
// command stops the voter, so it cannot produce a passing process ledger.
pub(super) async fn control(
    mut receiver: tokio::sync::mpsc::Receiver<RaftCells>,
    root: PathBuf,
    index: u8,
) {
    if enabled() {
        if let Some(service) = receiver.recv().await {
            if let Err(error) = drive(&service, &root, index).await {
                eprintln!("Foca drill failed on voter {index}: {error:#}");
                return;
            }
        }
    }
    std::future::pending().await
}

async fn drive(service: &RaftCells, root: &Path, index: u8) -> Result<()> {
    let operator = RaftCellsOperator::new(service);
    for stage in [STANDBY, SUSPEND, RESUME] {
        while !root.join(stage).try_exists()? {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        if stage == RESUME {
            return operator.set_discovery_mode(RaftDiscoveryMode::Active).await;
        }
        if stage == SUSPEND {
            operator
                .set_discovery_mode(RaftDiscoveryMode::TargetedOnly)
                .await?;
        }
        loop {
            let page = operator
                .discovery(None, 4)?
                .context("missing Foca observer")?;
            if ready(&page, 4, stage == SUSPEND) {
                repair::publish(root, &format!("{stage}-{index}.json"), &page)?;
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    Ok(())
}

pub(super) async fn suspend(root: &Path, ledger: &mut recovery::Ledger) -> Result<()> {
    if enabled() {
        // Wait for all twelve directed observations before any listener closes.
        for stage in [STANDBY, SUSPEND] {
            persist(root, stage, b"")?;
            let mut pages = Vec::new();
            for index in 0..=standby::INDEX {
                let page: RaftDiscoveryPage =
                    repair::await_worker(root, &format!("{stage}-{index}.json"), TIMEOUT * 4)
                        .await?;
                pages.push(page);
            }
            ledger.record(serde_json::json!({"phase":stage,"pages":pages}))?;
        }
    }
    Ok(())
}

pub(super) async fn resume(
    root: &Path,
    client: &reqwest::Client,
    addresses: &[ManagedIngress],
    revision: u64,
    ledger: &mut recovery::Ledger,
) -> Result<()> {
    if enabled() {
        persist(root, RESUME, b"")?;
        observe(client, addresses, RESUME, revision, ledger).await?;
    }
    Ok(())
}

pub(crate) async fn observe(
    client: &reqwest::Client,
    addresses: &[ManagedIngress],
    phase: &str,
    revision: u64,
    ledger: &mut recovery::Ledger,
) -> Result<()> {
    if !enabled() {
        return Ok(());
    }
    let deadline = Instant::now() + TIMEOUT * 4;
    loop {
        let mut pages = Vec::new();
        for address in addresses {
            let page: RaftDiscoveryPage = client
                .get(format!(
                    "{}/api/v1/fleets/{}/raft/discovery",
                    address.axum,
                    cli::FLEET
                ))
                .bearer_auth(cli::READER)
                .timeout(TIMEOUT)
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;
            pages.push(page);
        }
        if pages.iter().all(|page| {
            page.observed_revision >= revision
                && ready(page, addresses.len(), phase == "foca_repaired")
        }) {
            return ledger.record(serde_json::json!({"phase":phase,"pages":pages}));
        }
        ensure!(
            Instant::now() < deadline,
            "Foca did not converge for {phase}: {pages:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}
