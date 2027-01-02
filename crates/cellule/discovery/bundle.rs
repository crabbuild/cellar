// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! The issuer provides public roots to each host. Only canonical fingerprints
//! of those sets cross the catalog boundary.
use rustls::pki_types::CertificateDer;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

type Roots = Vec<CertificateDer<'static>>;

fn canonical(roots: Roots) -> anyhow::Result<BTreeMap<[u8; 32], CertificateDer<'static>>> {
    anyhow::ensure!(
        (1..=128).contains(&roots.len()),
        "discovery trust root count"
    );
    let mut unique = BTreeMap::new();
    let mut store = rustls::RootCertStore::empty();
    for root in roots {
        store.add(root.clone())?;
        anyhow::ensure!(
            unique
                .insert(Sha256::digest(root.as_ref()).into(), root)
                .is_none(),
            "duplicate discovery root"
        );
    }
    Ok(unique)
}

pub(crate) fn fingerprint(roots: &[CertificateDer<'static>]) -> anyhow::Result<[u8; 32]> {
    let mut digest = Sha256::new();
    digest.update(b"cellule-foca-trust-1\0");
    for certificate in canonical(roots.to_vec())?.into_keys() {
        digest.update(certificate);
    }
    Ok(digest.finalize().into())
}

/// One ordered change of fleet trust anchors. All participants must use the
/// same sets. Ordering within a set does not affect its identity.
#[derive(Clone)]
pub struct RaftFocaTrustChange {
    pub(crate) overlap: Roots,
    pub(crate) next: Roots,
    pub(crate) from: [u8; 32],
    pub(crate) both: [u8; 32],
    pub(crate) to: [u8; 32],
}

impl RaftFocaTrustChange {
    /// Build the overlap from both validated sets of DER certificates.
    pub fn new(previous: Roots, next: Roots) -> anyhow::Result<Self> {
        let from = fingerprint(&previous)?;
        let to = fingerprint(&next)?;
        let mut union = canonical(previous)?;
        union.extend(canonical(next.clone())?);
        let overlap: Roots = union.into_values().collect();
        let both = fingerprint(&overlap)?;
        anyhow::ensure!(
            from != both && to != both,
            "root replacement requires adding and removing anchors"
        );
        Ok(Self {
            overlap,
            next,
            from,
            both,
            to,
        })
    }

    /// SHA-256 identifiers for the previous, overlapping and final trust sets.
    pub fn fingerprints(&self) -> [String; 3] {
        [self.from, self.both, self.to].map(hex::encode)
    }
}
