// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Docker's legacy volume plugin protocol (version 1). Docker names the
//! volume and an opaque mount ID; the authority decides from its journal.
//! Only the controller creates or deletes instances: Docker's own create and
//! remove calls can name an existing instance but never make or discard one.
//!
//! Docker asks every driver for a name it does not store, and remembers a
//! volume the driver reports without the controller's labels; its create then
//! returns that volume without calling the driver. The driver therefore
//! reports only names the controller presented after Docker created them
//! through this driver with the controller's token.
//!
//! Docker also looks a stored name up through its driver before removing it.
//! A failed lookup makes it drop its own record and refuse the removal, so it
//! never calls the driver's remove. A presented name therefore stays visible,
//! with or without an instance, until Docker removes it through this driver.
use super::{journal, journal::MountDecision, unix_now, CustodyFailure, VolumeCustody};
use anyhow::{bail, ensure, Context as _, Result};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{collections::BTreeMap, path::PathBuf, sync::Arc};

pub(super) const CONTENT_TYPE: &str = "application/vnd.docker.plugins.v1+json";
/// The Docker driver option that carries the controller's creation token.
pub const TOKEN_OPTION: &str = "cellule.token";

#[derive(Deserialize)]
struct Named {
    #[serde(rename = "Name")]
    name: String,
}

#[derive(Deserialize)]
struct Create {
    #[serde(rename = "Name")]
    name: String,
    #[serde(rename = "Opts", default)]
    options: Option<BTreeMap<String, String>>,
}

#[derive(Deserialize)]
struct Attachment {
    #[serde(rename = "Name")]
    name: String,
    #[serde(rename = "ID")]
    id: String,
}

fn parse<T: for<'de> Deserialize<'de>>(body: &[u8]) -> Result<T> {
    serde_json::from_slice(body).context("invalid volume plugin request")
}

/// Answer one plugin request. Docker reads a failure from `Err`.
pub(super) async fn handle(custody: &Arc<VolumeCustody>, path: &str, body: &[u8]) -> Value {
    match dispatch(custody, path, body).await {
        Ok(value) => value,
        Err(error) => json!({ "Err": format!("{error:#}") }),
    }
}

async fn dispatch(custody: &Arc<VolumeCustody>, path: &str, body: &[u8]) -> Result<Value> {
    match path {
        "/Plugin.Activate" => Ok(json!({ "Implements": ["VolumeDriver"] })),
        "/VolumeDriver.Capabilities" => Ok(json!({ "Capabilities": { "Scope": "local" } })),
        "/VolumeDriver.Create" => {
            let request: Create = parse(body)?;
            custody
                .plugin_create(request.name, request.options.unwrap_or_default())
                .await?;
            Ok(json!({ "Err": "" }))
        }
        "/VolumeDriver.Remove" => {
            let request: Named = parse(body)?;
            custody.plugin_remove(request.name).await?;
            Ok(json!({ "Err": "" }))
        }
        "/VolumeDriver.Mount" => {
            let request: Attachment = parse(body)?;
            let mountpoint = custody.plugin_mount(request.name, request.id).await?;
            Ok(json!({ "Mountpoint": mountpoint, "Err": "" }))
        }
        "/VolumeDriver.Unmount" => {
            let request: Attachment = parse(body)?;
            custody.plugin_unmount(request.name, request.id).await?;
            Ok(json!({ "Err": "" }))
        }
        "/VolumeDriver.Path" => {
            let request: Named = parse(body)?;
            let mountpoint = custody.plugin_mountpoint(&request.name)?;
            Ok(json!({ "Mountpoint": mountpoint.unwrap_or_default(), "Err": "" }))
        }
        "/VolumeDriver.Get" => {
            let request: Named = parse(body)?;
            Ok(json!({ "Volume": custody.plugin_volume(&request.name)?, "Err": "" }))
        }
        "/VolumeDriver.List" => Ok(json!({ "Volumes": custody.plugin_volumes()?, "Err": "" })),
        _ => bail!("unsupported volume plugin request"),
    }
}

impl VolumeCustody {
    /// Name an instance that the controller already created, under that
    /// create's token. Docker calls this only for a name it does not see.
    pub(super) async fn plugin_create(
        self: &Arc<Self>,
        name: String,
        options: BTreeMap<String, String>,
    ) -> Result<()> {
        ensure!(
            options.keys().all(|key| key == TOKEN_OPTION),
            "unsupported provider-volume driver option"
        );
        let mut token = [0u8; 16];
        hex::decode_to_slice(
            options
                .get(TOKEN_OPTION)
                .context("provider-volume naming requires the controller's creation token")?,
            &mut token,
        )
        .context("invalid creation token")?;
        let instance = self.journal.view(|state| {
            let volume = state
                .volumes
                .get(&name)
                .context("provider volume was not created by its controller")?;
            ensure!(volume.origin.token() == token, CustodyFailure::Conflict);
            Ok(volume.instance)
        })?;
        self.physical(move |custody| custody.open_instance(&name, &instance).map(drop))
            .await
    }

    /// Docker forgets a name only after the controller retired its instance.
    pub(super) async fn plugin_remove(&self, name: String) -> Result<()> {
        self.change(move |state| state.withdraw(&name)).await
    }

    pub(super) async fn plugin_mount(
        self: &Arc<Self>,
        name: String,
        id: String,
    ) -> Result<PathBuf> {
        let now = unix_now()?;
        let instance = self
            .journal
            .view(|state| Ok(state.volumes.get(&name).map(|volume| volume.instance)))?;
        let verified = match instance {
            Some(instance) => {
                let volume = name.clone();
                self.physical(move |custody| {
                    Ok(custody.verified(&volume, &instance).then_some(instance))
                })
                .await?
            }
            None => None,
        };
        let limits = self.options.limits;
        let decision = self
            .change(move |state| state.mount(&limits, &name, &id, now, verified))
            .await?;
        match decision {
            MountDecision::Admitted { instance } => Ok(self.mountpoint(&instance)),
            MountDecision::Refused(reason) => bail!(reason),
        }
    }

    pub(super) async fn plugin_unmount(&self, name: String, id: String) -> Result<()> {
        self.change(move |state| state.unmount(&name, &id).map(drop))
            .await
    }

    pub(super) fn plugin_mountpoint(&self, name: &str) -> Result<Option<PathBuf>> {
        self.journal.view(|state| {
            let volume = state
                .volumes
                .get(name)
                .context(CustodyFailure::UnknownVolume)?;
            Ok((!volume.mounts.is_empty()).then(|| self.mountpoint(&volume.instance)))
        })
    }

    /// A presented name, whether or not an instance holds it now: Docker
    /// removes a stored name only after its lookup still finds it.
    pub(super) fn plugin_volume(&self, name: &str) -> Result<Value> {
        self.journal.view(|state| {
            ensure!(
                state.presented.contains(name),
                CustodyFailure::UnknownVolume
            );
            let volume = state.volumes.get(name);
            Ok(json!({
                "Name": name,
                "Mountpoint": self.presented_mountpoint(volume),
                "Status": {
                    "authority": hex::encode(state.authority),
                    "instance": volume.map(|volume| hex::encode(volume.instance)),
                },
            }))
        })
    }

    pub(super) fn plugin_volumes(&self) -> Result<Vec<Value>> {
        self.journal.view(|state| {
            Ok(state
                .presented
                .iter()
                .map(|name| {
                    json!({
                        "Name": name,
                        "Mountpoint": self.presented_mountpoint(state.volumes.get(name)),
                    })
                })
                .collect())
        })
    }

    /// Only an attached instance has a mountpoint.
    fn presented_mountpoint(&self, volume: Option<&journal::Volume>) -> PathBuf {
        match volume {
            Some(volume) if !volume.mounts.is_empty() => self.mountpoint(&volume.instance),
            _ => PathBuf::new(),
        }
    }
}

#[cfg(test)]
#[path = "plugin_tests.rs"]
mod tests;
