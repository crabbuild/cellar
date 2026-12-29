// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use crate::{
    named_remote::{self, Settings},
    Ownership,
};
use anyhow::{ensure, Result};
use url::Url;

/// Host configuration for a Runloop Devbox blueprint and deny-all policy.
#[derive(Clone)]
pub struct Config {
    pub(super) api: Url,
    pub(super) token: String,
    pub(super) blueprint: String,
    pub(super) policy: String,
    pub(super) lifetime_seconds: u32,
    pub(super) python: String,
    pub(super) settings: Settings,
}

impl Config {
    /// Select an immutable blueprint ID and a dedicated deny-all network policy ID.
    pub fn new(
        namespace: impl Into<String>,
        token: impl Into<String>,
        blueprint_id: impl Into<String>,
        policy_id: impl Into<String>,
        ownership: Ownership,
    ) -> Result<Self> {
        let token = token.into();
        named_remote::token(&token)?;
        let blueprint = blueprint_id.into();
        let policy = policy_id.into();
        super::identifier(&blueprint)?;
        super::identifier(&policy)?;
        Ok(Self {
            api: Url::parse("https://api.runloop.ai/")?,
            token,
            blueprint,
            policy,
            lifetime_seconds: 300,
            python: "/usr/bin/python3".into(),
            settings: Settings::new(namespace.into(), ownership)?,
        })
    }

    pub fn api_endpoint(mut self, endpoint: &str) -> Result<Self> {
        self.api = named_remote::endpoint(endpoint)?;
        Ok(self)
    }

    pub fn binding(mut self, name: impl Into<String>) -> Result<Self> {
        self.settings.binding(name.into())?;
        Ok(self)
    }

    pub fn lifetime_seconds(mut self, seconds: u32) -> Result<Self> {
        ensure!((1..=172_800).contains(&seconds), "invalid Runloop lifetime");
        self.lifetime_seconds = seconds;
        Ok(self)
    }

    pub fn request_timeout_ms(mut self, timeout_ms: u64) -> Result<Self> {
        self.settings.timeout(timeout_ms)?;
        Ok(self)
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
