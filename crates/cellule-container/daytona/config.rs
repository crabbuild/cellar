// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use crate::{
    named_remote::{self, Settings},
    Ownership,
};
use anyhow::{ensure, Result};
use url::Url;

/// Host-side configuration for the Daytona REST and toolbox APIs.
#[derive(Clone)]
pub struct Config {
    pub(super) api: Url,
    pub(super) toolbox: Url,
    pub(super) organization: String,
    pub(super) snapshot: String,
    pub(super) token: String,
    pub(super) ttl_minutes: u32,
    pub(super) target: Option<String>,
    pub(super) python: String,
    pub(super) settings: Settings,
}

impl Config {
    /// Use an organization-scoped API key and a trusted Linux snapshot with Python 3.
    pub fn new(
        organization: impl Into<String>,
        namespace: impl Into<String>,
        token: impl Into<String>,
        snapshot: impl Into<String>,
        ownership: Ownership,
    ) -> Result<Self> {
        let organization = organization.into();
        super::identifier(&organization)?;
        let snapshot = snapshot.into();
        ensure!(
            !snapshot.is_empty()
                && snapshot.len() <= 512
                && !snapshot.chars().any(char::is_control),
            "invalid Daytona snapshot"
        );
        let token = token.into();
        named_remote::token(&token)?;
        Ok(Self {
            api: Url::parse("https://app.daytona.io/api/")?,
            toolbox: Url::parse("https://proxy.app.daytona.io/toolbox/")?,
            organization,
            snapshot,
            token,
            ttl_minutes: 5,
            target: None,
            python: "/usr/bin/python3".into(),
            settings: Settings::new(namespace.into(), ownership)?,
        })
    }

    /// Both endpoints are host-pinned. The API cannot redirect credentials to another toolbox.
    pub fn endpoints(mut self, api: &str, toolbox: &str) -> Result<Self> {
        self.api = named_remote::endpoint(api)?;
        self.toolbox = named_remote::endpoint(toolbox)?;
        Ok(self)
    }

    pub fn binding(mut self, name: impl Into<String>) -> Result<Self> {
        self.settings.binding(name.into())?;
        Ok(self)
    }

    pub fn target(mut self, target: impl Into<String>) -> Result<Self> {
        let target = target.into();
        super::identifier(&target)?;
        self.target = Some(target);
        Ok(self)
    }

    /// Server-enforced wall-clock lifetime, subject to the organization limit.
    pub fn ttl_minutes(mut self, minutes: u32) -> Result<Self> {
        ensure!(minutes > 0, "Daytona TTL must be positive");
        self.ttl_minutes = minutes;
        Ok(self)
    }

    pub fn request_timeout_ms(mut self, timeout_ms: u64) -> Result<Self> {
        self.settings.timeout(timeout_ms)?;
        Ok(self)
    }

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
