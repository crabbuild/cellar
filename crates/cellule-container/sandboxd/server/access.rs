// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! The daemon rereads one bounded operator-owned file on each request.
//! Atomic replacement rotates tokens without retaining an old credential.
use anyhow::{ensure, Result};
use cellule::sdk::linux_sandbox::Command;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{
    io::{Read, Write},
    path::{Path, PathBuf},
};
use subtle::ConstantTimeEq;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Rule {
    subject: String,
    cell: String,
    token_sha256: String,
    permissions: Vec<Permission>,
}

#[derive(Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum Permission {
    Inspect,
    Create,
    Execute,
    Upload,
    Download,
    Fork,
    Hibernate,
    Destroy,
}

impl Permission {
    fn operation(command: &Command) -> Self {
        match command {
            Command::Inspect => Self::Inspect,
            Command::Create => Self::Create,
            Command::Exec { .. } => Self::Execute,
            Command::Upload { .. } => Self::Upload,
            Command::Download { .. } => Self::Download,
            Command::Fork { .. } => Self::Fork,
            Command::Hibernate => Self::Hibernate,
            Command::Destroy => Self::Destroy,
        }
    }
}

pub(super) enum Access {
    Demo(String),
    Scoped(PathBuf),
}

pub(super) struct Grant {
    subject: String,
    permissions: Option<Vec<Permission>>,
}

pub(super) fn identifier(value: &str) -> bool {
    (1..=64).contains(&value.len())
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
}

fn load(path: &Path) -> Result<Vec<Rule>> {
    let mut data = Vec::new();
    std::fs::File::open(path)?
        .take(65537)
        .read_to_end(&mut data)?;
    ensure!(data.len() <= 65536, "grant file too large");
    let grants: Vec<Rule> =
        serde_json::from_slice(&data).map_err(|_| anyhow::anyhow!("invalid grants"))?;
    ensure!(grants.len() <= 256, "too many grants");
    let mut seen = std::collections::BTreeSet::new();
    for grant in &grants {
        let mut digest = [0u8; 32];
        ensure!(
            identifier(&grant.subject)
                && identifier(&grant.cell)
                && !grant.permissions.is_empty()
                && hex::decode_to_slice(&grant.token_sha256, &mut digest).is_ok()
                && seen.insert((grant.cell.as_str(), digest)),
            "invalid or ambiguous service grant"
        );
    }
    Ok(grants)
}

impl Access {
    pub(super) fn scoped(path: PathBuf) -> Result<Self> {
        ensure!(path.is_absolute(), "grant path must be absolute");
        load(&path)?;
        Ok(Self::Scoped(path))
    }

    pub(super) async fn authorize(
        &self,
        headers: &[(String, String)],
        cell: &str,
    ) -> Result<Option<Grant>> {
        let mut auth = headers
            .iter()
            .filter(|(k, _)| k.eq_ignore_ascii_case("authorization"));
        let Some((_, header)) = auth.next() else {
            return Ok(None);
        };
        if auth.next().is_some() {
            return Ok(None);
        }
        let Some(value) = header.strip_prefix("Bearer ") else {
            return Ok(None);
        };
        if !(32..=512).contains(&value.len()) || !value.bytes().all(|b| b.is_ascii_graphic()) {
            return Ok(None);
        }
        match self {
            Self::Demo(expected) => Ok(bool::from(value.as_bytes().ct_eq(expected.as_bytes()))
                .then(|| Grant {
                    subject: "demo".into(),
                    permissions: None,
                })),
            Self::Scoped(path) => {
                let key = Sha256::digest(value.as_bytes());
                let path = path.clone();
                let rules = cellule::asyncrt::try_blocking(move || load(&path))?.await??;
                let mut allowed = None;
                for rule in rules {
                    let digest = hex::decode(rule.token_sha256)?;
                    if bool::from(digest.as_slice().ct_eq(key.as_slice())) && rule.cell == cell {
                        allowed = Some(Grant {
                            subject: rule.subject,
                            permissions: Some(rule.permissions),
                        });
                    }
                }
                Ok(allowed)
            }
        }
    }
}

impl Grant {
    pub(super) fn permits(&self, command: &Command) -> bool {
        self.permissions
            .as_ref()
            .is_none_or(|list| list.contains(&Permission::operation(command)))
    }
}

// Deliberately omit the path, token, argv, file contents and transport errors.
pub(super) fn audit(grant: Option<&Grant>, cell: &str, operation: &str, status: u16) {
    let record = serde_json::json!({"event":"linux_sandbox","subject":grant.map(|g|g.subject.as_str()),"cell":cell,"operation":operation,"status":status});
    let _ = writeln!(std::io::stderr().lock(), "{record}");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn permissions_are_independent_and_grants_are_unambiguous() -> Result<()> {
        let grant = Grant {
            subject: "reader".into(),
            permissions: Some(vec![Permission::Inspect]),
        };
        assert!(grant.permits(&Command::Inspect));
        assert!(!grant.permits(&Command::Destroy));
        assert!(!grant.permits(&Command::Exec {
            argv: vec!["true".into()]
        }));
        let rule = serde_json::json!({"cell":"a","subject":"reader","permissions":["inspect"],"token_sha256":"ab".repeat(32)});
        let mut file = tempfile::NamedTempFile::new()?;
        serde_json::to_writer(file.as_file_mut(), &[&rule, &rule])?;
        assert!(load(file.path()).is_err());
        Ok(())
    }
}
