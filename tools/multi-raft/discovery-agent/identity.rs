// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Disposable fixture identities. Only the controller's private run directory
//! carries keys. The provisioning process never persists the signing keys.
use super::*;
use rcgen::{BasicConstraints, CertificateParams, CertifiedIssuer, IsCa, KeyPair};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use sha2::{Digest, Sha256};

pub(super) struct Identity {
    pub(super) service: FleetServiceCredentials,
    pub(super) peers: Vec<[u8; 32]>,
    pub(super) gossip: Arc<FleetLeaseDiscovery>,
}

// Files here are CLI fixture inputs and outputs, outside node storage.
pub(super) fn provision(root: &Path, count: usize) -> Result<()> {
    let save = |name: String, bytes: &[u8]| -> Result<()> {
        let mut file = tempfile::NamedTempFile::new_in(root)?;
        file.write_all(bytes)?;
        file.persist_noclobber(root.join(name))?;
        Ok(())
    };
    // The last slot is the successor of the first provider.
    for role in ["service", "gossip"] {
        let mut params = CertificateParams::new(Vec::<String>::new())?;
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let ca = CertifiedIssuer::self_signed(params, KeyPair::generate()?)?;
        save(format!("{role}.ca"), ca.der())?;
        for slot in 0..=count {
            let key = KeyPair::generate()?;
            let cert = CertificateParams::new(vec!["localhost".into()])?.signed_by(&key, &ca)?;
            save(format!("{role}-{slot}.der"), cert.der())?;
            save(format!("{role}-{slot}.key"), &key.serialize_der())?;
        }
    }
    Ok(())
}

#[allow(clippy::disallowed_methods)]
pub(super) fn load(root: &Path, count: usize, callers: usize, slot: usize) -> Result<Identity> {
    let read = |file: String| std::fs::read(root.join(file));
    let cert = |file| read(file).map(CertificateDer::from);
    let key = |role: &str| -> Result<PrivateKeyDer<'static>> {
        Ok(PrivatePkcs8KeyDer::from(read(format!("{role}-{slot}.key"))?).into())
    };
    let service = FleetServiceCredentials::new(
        vec![cert("service.ca".into())?],
        vec![cert(format!("service-{slot}.der"))?],
        key("service")?,
    )?;
    let grants = if slot < callers {
        callers..count + 1
    } else {
        0..callers
    };
    let peers = grants
        .map(|index| Ok(Sha256::digest(read(format!("service-{index}.der"))?).into()))
        .collect::<Result<_>>()?;
    let (bind, advertise) = match std::env::var("DISCOVERY_LOCAL_RELAY") {
        Ok(ports) => {
            let (backend, relay) = ports.split_once(',').context("invalid relay")?;
            let local = |port: &str| -> Result<std::net::SocketAddr> {
                Ok(([127, 0, 0, 1], port.parse::<u16>()?).into())
            };
            (local(backend)?, local(relay)?)
        }
        Err(std::env::VarError::NotPresent) => {
            let address = std::net::TcpListener::bind("127.0.0.1:0")?.local_addr()?;
            (address, address)
        }
        Err(error) => return Err(error.into()),
    };
    let options = cellule::raft::hosting::RaftFocaOptions::new(
        bind,
        advertise,
        vec![cert("gossip.ca".into())?],
        vec![cert(format!("gossip-{slot}.der"))?],
        key("gossip")?,
    )?;
    let gossip = Arc::new(FleetLeaseDiscovery::new(
        options,
        "localhost".into(),
        std::num::NonZeroU16::MIN,
    )?);
    Ok(Identity {
        service,
        peers,
        gossip,
    })
}
