// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::hash;
use crate::Ownership;
use anyhow::{ensure, Result};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use url::Url;

#[derive(Clone)]
pub(crate) struct Settings {
    pub(crate) binding: String,
    pub(crate) timeout_ms: u64,
    pub(crate) allow_internet: bool,
    namespace: String,
}

impl Settings {
    pub(crate) fn new(namespace: String, ownership: Ownership) -> Result<Self> {
        ensure!(
            ownership == Ownership::LocalChecksAndExpiry,
            "provider requires explicit LocalChecksAndExpiry ownership"
        );
        ensure!(
            !namespace.is_empty()
                && namespace.len() <= 512
                && !namespace.chars().any(char::is_control),
            "invalid provider namespace"
        );
        Ok(Self {
            binding: "container".into(),
            timeout_ms: 30_000,
            allow_internet: false,
            namespace,
        })
    }

    pub(crate) fn binding(&mut self, name: String) -> Result<()> {
        ensure!(
            !name.is_empty()
                && name.len() <= 128
                && name
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.')),
            "invalid provider binding name"
        );
        self.binding = name;
        Ok(())
    }

    pub(crate) fn timeout(&mut self, timeout_ms: u64) -> Result<()> {
        ensure!(
            (1_000..=120_000).contains(&timeout_ms),
            "invalid provider timeout"
        );
        self.timeout_ms = timeout_ms;
        Ok(())
    }

    pub(crate) fn digest(&self, profile: Value) -> String {
        hash(&json!([
            1,
            self.namespace,
            self.binding,
            self.allow_internet,
            profile
        ]))
    }
}

pub(crate) fn endpoint(value: &str) -> Result<Url> {
    let url = Url::parse(value)?;
    let loopback = match url.host() {
        Some(url::Host::Domain("localhost")) => true,
        Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
        Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
        _ => false,
    };
    ensure!(
        url.host().is_some()
            && (url.scheme() == "https" || (url.scheme() == "http" && loopback))
            && url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none()
            && url.fragment().is_none()
            && url.path().ends_with('/'),
        "invalid provider endpoint"
    );
    Ok(url)
}

pub(crate) fn token(value: &str) -> Result<()> {
    ensure!(
        !value.is_empty()
            && value.len() <= 4096
            && value.bytes().all(|byte| (0x21..=0x7e).contains(&byte)),
        "invalid provider token encoding"
    );
    Ok(())
}

pub(crate) fn pairs(input: &Value) -> Result<BTreeMap<String, String>> {
    let mut result = BTreeMap::new();
    if input.is_null() {
        return Ok(result);
    }
    for (key, value) in serde_json::from_value::<Vec<(String, String)>>(input.clone())? {
        ensure!(
            result.insert(key, value).is_none(),
            "duplicate provider option"
        );
    }
    Ok(result)
}

pub(crate) fn environment(input: &Value) -> Result<BTreeMap<String, String>> {
    let result = pairs(input)?;
    ensure!(
        result.iter().all(|(key, value)| !key.is_empty()
            && !key.contains(['=', '\0'])
            && !value.contains('\0')),
        "invalid provider environment"
    );
    Ok(result)
}
