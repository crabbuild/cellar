// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Docker's legacy volume plugin protocol (version 1). Docker names the
//! volume and an opaque mount ID; the authority decides from its journal.
//! Only the controller creates or deletes instances: Docker's own create and
//! remove calls can name an existing instance but never make or discard one.
use super::{journal::MountDecision, unix_now, CustodyFailure, VolumeCustody};
use anyhow::{bail, ensure, Context as _, Result};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{collections::BTreeMap, path::PathBuf, sync::Arc};

pub(super) const CONTENT_TYPE: &str = "application/vnd.docker.plugins.v1+json";
/// The Docker driver option that carries the controller's creation token.
pub const TOKEN_OPTION: &str = "cellar.token";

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
            custody.plugin_remove(&request.name)?;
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
    /// Name an instance that the controller already created. A token, when
    /// present, must be the original create's token.
    pub(super) async fn plugin_create(
        self: &Arc<Self>,
        name: String,
        options: BTreeMap<String, String>,
    ) -> Result<()> {
        ensure!(
            options.keys().all(|key| key == TOKEN_OPTION),
            "unsupported provider-volume driver option"
        );
        let token = options
            .get(TOKEN_OPTION)
            .map(|token| {
                let mut bytes = [0u8; 16];
                hex::decode_to_slice(token, &mut bytes).context("invalid creation token")?;
                Ok::<_, anyhow::Error>(bytes)
            })
            .transpose()?;
        let instance = self.journal.view(|state| {
            let volume = state
                .volumes
                .get(&name)
                .context("provider volume was not created by its controller")?;
            if let Some(token) = token {
                ensure!(volume.origin.token() == token, CustodyFailure::Conflict);
            }
            Ok(volume.instance)
        })?;
        self.physical(move |custody| custody.open_instance(&name, &instance).map(drop))
            .await
    }

    pub(super) fn plugin_remove(&self, name: &str) -> Result<()> {
        self.journal.view(|state| {
            ensure!(
                !state.volumes.contains_key(name),
                "provider volume {name} is retained by its custody authority; delete it through its controller"
            );
            Ok(())
        })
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

    pub(super) fn plugin_volume(&self, name: &str) -> Result<Value> {
        self.journal.view(|state| {
            let volume = state
                .volumes
                .get(name)
                .context(CustodyFailure::UnknownVolume)?;
            let mountpoint = if volume.mounts.is_empty() {
                PathBuf::new()
            } else {
                self.mountpoint(&volume.instance)
            };
            Ok(json!({
                "Name": name,
                "Mountpoint": mountpoint,
                "Status": {
                    "authority": hex::encode(state.authority),
                    "instance": hex::encode(volume.instance),
                },
            }))
        })
    }

    pub(super) fn plugin_volumes(&self) -> Result<Vec<Value>> {
        self.journal.view(|state| {
            Ok(state
                .volumes
                .iter()
                .map(|(name, volume)| {
                    json!({
                        "Name": name,
                        "Mountpoint": if volume.mounts.is_empty() {
                            PathBuf::new()
                        } else {
                            self.mountpoint(&volume.instance)
                        },
                    })
                })
                .collect())
        })
    }
}

#[cfg(test)]
#[path = "plugin_tests.rs"]
mod tests;
