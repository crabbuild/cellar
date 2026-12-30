// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use crate::{
    named_remote::{self, Settings},
    Ownership,
};
use anyhow::{ensure, Result};
use url::Url;

/// Host-side configuration for a deployed Cloudflare gateway.
#[derive(Clone)]
pub struct Config {
    pub(super) gateway: Url,
    pub(super) token: String,
    pub(super) profile: String,
    pub(super) lifetime_ms: u64,
    pub(super) python: String,
    pub(super) settings: Settings,
}

impl Config {
    /// The profile must match the gateway deployment's configured profile.
    pub fn new(
        gateway: &str,
        namespace: impl Into<String>,
        token: impl Into<String>,
        profile: impl Into<String>,
        ownership: Ownership,
    ) -> Result<Self> {
        let token = token.into();
        named_remote::token(&token)?;
        let profile = profile.into();
        ensure!(
            !profile.is_empty()
                && profile.len() <= 128
                && profile
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.')),
            "invalid Cloudflare profile"
        );
        Ok(Self {
            gateway: named_remote::endpoint(gateway)?,
            token,
            profile,
            lifetime_ms: 300_000,
            python: "/usr/local/bin/python3".into(),
            settings: Settings::new(namespace.into(), ownership)?,
        })
    }

    pub fn binding(mut self, name: impl Into<String>) -> Result<Self> {
        self.settings.binding(name.into())?;
        Ok(self)
    }

    /// Gateway alarm deadline. Cloudflare's scheduler may delay actual teardown.
    pub fn lifetime_ms(mut self, lifetime_ms: u64) -> Result<Self> {
        ensure!(
            (1_000..=21_600_000).contains(&lifetime_ms),
            "invalid Cloudflare lifetime"
        );
        self.lifetime_ms = lifetime_ms;
        Ok(self)
    }

    pub fn request_timeout_ms(mut self, timeout_ms: u64) -> Result<Self> {
        self.settings.timeout(timeout_ms)?;
        Ok(self)
    }

    /// The Worker deployment must also allow outbound internet.
    pub fn allow_internet(mut self, allow: bool) -> Self {
        self.settings.allow_internet = allow;
        self
    }

    pub fn helper_python(mut self, path: impl Into<String>) -> Result<Self> {
        let path = path.into();
        ensure!(
            path.starts_with('/') && path.len() <= 4096 && !path.contains('\0'),
            "invalid Python path"
        );
        self.python = path;
        Ok(self)
    }
}
