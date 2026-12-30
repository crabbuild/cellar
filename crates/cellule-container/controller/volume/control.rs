// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! The private control protocol between a controller and its custody
//! authority. Every request except discovery names the authority the
//! controller recorded, so a replaced journal can never answer for it.
use super::{
    failure_of, journal::LeaseOutcome, manifest::hex_bytes, CheckpointReceipt, CheckpointRequest,
    CheckpointStatus, CustodyFailure, RestoreReceipt, RestoreRequest, RestoreStatus, VolumeCustody,
    VolumeInspection,
};
use anyhow::{anyhow, ensure, Context as _, Result};
use bytes::Bytes;
use futures_util::future::Either;
use http_body_util::{BodyExt as _, Full, Limited};
use hyper::{
    header::{CONTENT_TYPE, HOST},
    Request,
};
use hyper_util::rt::TokioIo;
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    future::{poll_fn, Future as _},
    path::{Path, PathBuf},
    pin::pin,
    sync::Arc,
    task::Poll,
};

pub(super) const AUTHORITY_HEADER: &str = "x-cellule-custody-authority";
pub(super) const MAX_REQUEST_BYTES: usize = 256 * 1024;
const MAX_REPLY_BYTES: usize = 1024 * 1024;
const PREFIX: &str = "/custody/v1/";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct VolumeName {
    volume: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateVolume {
    volume: String,
    #[serde(with = "hex_bytes")]
    token: [u8; 16],
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct VolumeInstance {
    volume: String,
    #[serde(with = "hex_bytes")]
    instance: [u8; 32],
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Arm {
    volume: String,
    #[serde(with = "hex_bytes")]
    instance: [u8; 32],
    purpose: String,
    #[serde(with = "hex_bytes")]
    lease: [u8; 16],
    expires_unix_ms: u64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Disarm {
    volume: String,
    #[serde(with = "hex_bytes")]
    lease: [u8; 16],
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Detach {
    volume: String,
    #[serde(with = "hex_bytes")]
    instance: [u8; 32],
    mounts: Vec<String>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Operation {
    #[serde(with = "hex_bytes")]
    operation: [u8; 16],
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Release {
    #[serde(with = "hex_bytes")]
    operation: [u8; 16],
    publication: String,
}

/// The identity a socket's authority reports before a controller pins it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CustodyIdentity {
    #[serde(with = "hex_bytes")]
    pub authority: [u8; 16],
    pub driver: String,
    #[serde(with = "hex_bytes")]
    pub configuration: [u8; 32],
    #[serde(with = "hex_bytes")]
    pub profile: [u8; 32],
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "result", rename_all = "snake_case", deny_unknown_fields)]
enum Reply {
    Ok {
        value: Value,
    },
    Refused {
        failure: CustodyFailure,
        message: String,
    },
    Failed {
        message: String,
    },
}

fn parse<T: DeserializeOwned>(body: &[u8]) -> Result<T> {
    serde_json::from_slice(body).context("invalid custody control request")
}

/// Answer one control request.
pub(super) async fn handle(
    custody: &Arc<VolumeCustody>,
    path: &str,
    authority: Option<&str>,
    body: &[u8],
) -> Vec<u8> {
    let reply = match dispatch(custody, path, authority, body).await {
        Ok(value) => Reply::Ok { value },
        Err(error) => match failure_of(&error) {
            Some(failure) => Reply::Refused {
                failure,
                message: format!("{error:#}"),
            },
            None => Reply::Failed {
                message: format!("{error:#}"),
            },
        },
    };
    serde_json::to_vec(&reply)
        .unwrap_or_else(|_| br#"{"result":"failed","message":"encode"}"#.to_vec())
}

async fn dispatch(
    custody: &Arc<VolumeCustody>,
    path: &str,
    authority: Option<&str>,
    body: &[u8],
) -> Result<Value> {
    let method = path
        .strip_prefix(PREFIX)
        .context("unsupported custody control request")?;
    if method == "identity" {
        return Ok(serde_json::to_value(CustodyIdentity {
            authority: custody.authority(),
            driver: custody.options().driver.clone(),
            configuration: custody.options().digest()?,
            profile: custody.options().profile.digest(),
        })?);
    }
    ensure!(
        authority == Some(hex::encode(custody.authority()).as_str()),
        CustodyFailure::AuthorityChanged
    );
    Ok(match method {
        "inspect" => {
            let request: VolumeName = parse(body)?;
            serde_json::to_value(custody.inspect(request.volume).await?)?
        }
        "create" => {
            let request: CreateVolume = parse(body)?;
            let instance = custody.create_volume(request.volume, request.token).await?;
            json!({ "instance": hex::encode(instance) })
        }
        "remove" => {
            let request: VolumeInstance = parse(body)?;
            custody
                .remove_volume(request.volume, request.instance)
                .await?;
            Value::Null
        }
        "present" => {
            let request: VolumeInstance = parse(body)?;
            custody.present(request.volume, request.instance).await?;
            Value::Null
        }
        "arm" => {
            let request: Arm = parse(body)?;
            custody
                .arm(
                    request.volume,
                    request.instance,
                    request.purpose,
                    request.lease,
                    request.expires_unix_ms,
                )
                .await?;
            Value::Null
        }
        "disarm" => {
            let request: Disarm = parse(body)?;
            serde_json::to_value(custody.disarm(request.volume, request.lease).await?)?
        }
        "detach" => {
            let request: Detach = parse(body)?;
            custody
                .detach(request.volume, request.instance, request.mounts)
                .await?;
            Value::Null
        }
        "checkpoint" => {
            let request: CheckpointRequest = parse(body)?;
            serde_json::to_value(custody.checkpoint(request).await?)?
        }
        "checkpoint_status" => {
            let request: Operation = parse(body)?;
            serde_json::to_value(custody.checkpoint_status(request.operation).await?)?
        }
        "release" => {
            let request: Release = parse(body)?;
            serde_json::to_value(
                custody
                    .release(request.operation, request.publication)
                    .await?,
            )?
        }
        "abandon" => {
            let request: Operation = parse(body)?;
            custody.abandon(request.operation).await?;
            Value::Null
        }
        "restore" => {
            let request: RestoreRequest = parse(body)?;
            serde_json::to_value(custody.restore(request).await?)?
        }
        "restore_status" => {
            let request: Operation = parse(body)?;
            serde_json::to_value(custody.restore_status(request.operation).await?)?
        }
        "activate" => {
            let request: Operation = parse(body)?;
            serde_json::to_value(custody.activate(request.operation).await?)?
        }
        "abandon_restore" => {
            let request: Operation = parse(body)?;
            custody.abandon_restore(request.operation).await?;
            Value::Null
        }
        _ => anyhow::bail!("unsupported custody control request"),
    })
}

/// A controller's client, pinned to the authority it recorded. Dropping a
/// call drops its connection; a mutation may still complete, and a retry
/// under the same operation ID reconciles it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CustodyClient {
    socket: PathBuf,
    authority: [u8; 16],
}

impl CustodyClient {
    pub fn new(socket: impl Into<PathBuf>, authority: [u8; 16]) -> Self {
        Self {
            socket: socket.into(),
            authority,
        }
    }

    /// Read the identity of whichever authority serves `socket`.
    pub async fn discover(socket: &Path) -> Result<CustodyIdentity> {
        let body = exchange(socket, "identity", None, Bytes::new()).await?;
        decode(&body)
    }

    pub fn authority(&self) -> [u8; 16] {
        self.authority
    }

    pub fn socket(&self) -> &Path {
        &self.socket
    }

    async fn call<T: DeserializeOwned>(&self, method: &str, request: &impl Serialize) -> Result<T> {
        let body = Bytes::from(serde_json::to_vec(request)?);
        let reply = exchange(&self.socket, method, Some(self.authority), body).await?;
        decode(&reply)
    }

    pub async fn inspect(&self, volume: &str) -> Result<VolumeInspection> {
        self.call(
            "inspect",
            &VolumeName {
                volume: volume.to_owned(),
            },
        )
        .await
    }

    pub async fn create_volume(&self, volume: &str, token: [u8; 16]) -> Result<[u8; 32]> {
        let value: Value = self
            .call(
                "create",
                &CreateVolume {
                    volume: volume.to_owned(),
                    token,
                },
            )
            .await?;
        let mut instance = [0u8; 32];
        hex::decode_to_slice(
            value["instance"]
                .as_str()
                .context("custody instance missing")?,
            &mut instance,
        )?;
        Ok(instance)
    }

    pub async fn remove_volume(&self, volume: &str, instance: [u8; 32]) -> Result<()> {
        self.call::<Value>(
            "remove",
            &VolumeInstance {
                volume: volume.to_owned(),
                instance,
            },
        )
        .await
        .map(drop)
    }

    /// Show the Engine's lookups a name it now stores with this
    /// controller's labels.
    pub async fn present(&self, volume: &str, instance: [u8; 32]) -> Result<()> {
        self.call::<Value>(
            "present",
            &VolumeInstance {
                volume: volume.to_owned(),
                instance,
            },
        )
        .await
        .map(drop)
    }

    pub async fn arm(
        &self,
        volume: &str,
        instance: [u8; 32],
        purpose: &str,
        lease: [u8; 16],
        expires_unix_ms: u64,
    ) -> Result<()> {
        self.call::<Value>(
            "arm",
            &Arm {
                volume: volume.to_owned(),
                instance,
                purpose: purpose.to_owned(),
                lease,
                expires_unix_ms,
            },
        )
        .await
        .map(drop)
    }

    pub async fn disarm(&self, volume: &str, lease: [u8; 16]) -> Result<LeaseOutcome> {
        self.call(
            "disarm",
            &Disarm {
                volume: volume.to_owned(),
                lease,
            },
        )
        .await
    }

    pub async fn detach(
        &self,
        volume: &str,
        instance: [u8; 32],
        mounts: Vec<String>,
    ) -> Result<()> {
        self.call::<Value>(
            "detach",
            &Detach {
                volume: volume.to_owned(),
                instance,
                mounts,
            },
        )
        .await
        .map(drop)
    }

    pub async fn checkpoint(&self, request: &CheckpointRequest) -> Result<CheckpointStatus> {
        self.call("checkpoint", request).await
    }

    pub async fn checkpoint_status(&self, operation: [u8; 16]) -> Result<CheckpointStatus> {
        self.call("checkpoint_status", &Operation { operation })
            .await
    }

    pub async fn release(
        &self,
        operation: [u8; 16],
        publication: &str,
    ) -> Result<CheckpointReceipt> {
        self.call(
            "release",
            &Release {
                operation,
                publication: publication.to_owned(),
            },
        )
        .await
    }

    pub async fn abandon(&self, operation: [u8; 16]) -> Result<()> {
        self.call::<Value>("abandon", &Operation { operation })
            .await
            .map(drop)
    }

    pub async fn restore(&self, request: &RestoreRequest) -> Result<RestoreStatus> {
        self.call("restore", request).await
    }

    pub async fn restore_status(&self, operation: [u8; 16]) -> Result<RestoreStatus> {
        self.call("restore_status", &Operation { operation }).await
    }

    pub async fn activate(&self, operation: [u8; 16]) -> Result<RestoreReceipt> {
        self.call("activate", &Operation { operation }).await
    }

    pub async fn abandon_restore(&self, operation: [u8; 16]) -> Result<()> {
        self.call::<Value>("abandon_restore", &Operation { operation })
            .await
            .map(drop)
    }
}

fn decode<T: DeserializeOwned>(body: &[u8]) -> Result<T> {
    match serde_json::from_slice::<Reply>(body).context("invalid custody control reply")? {
        Reply::Ok { value } => {
            serde_json::from_value(value).context("invalid custody control reply value")
        }
        Reply::Refused { failure, message } => Err(anyhow::Error::new(failure).context(message)),
        Reply::Failed { message } => Err(anyhow!(message)),
    }
}

/// One request on its own connection, driven inside the caller's future.
async fn exchange(
    socket: &Path,
    method: &str,
    authority: Option<[u8; 16]>,
    body: Bytes,
) -> Result<Bytes> {
    let stream = tokio::net::UnixStream::connect(socket)
        .await
        .with_context(|| format!("connect to volume custody at {}", socket.display()))?;
    let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .context("HTTP handshake with volume custody")?;
    let mut request = Request::builder()
        .method("POST")
        .uri(format!("{PREFIX}{method}"))
        .header(HOST, "custody")
        .header(CONTENT_TYPE, "application/json");
    if let Some(authority) = authority {
        request = request.header(AUTHORITY_HEADER, hex::encode(authority));
    }
    let request = request
        .body(Full::new(body))
        .context("build volume custody request")?;
    let operation = async move {
        let response = sender
            .send_request(request)
            .await
            .context("send volume custody request")?;
        ensure!(
            response.status().is_success(),
            "volume custody refused the request with {}",
            response.status()
        );
        let body = Limited::new(response.into_body(), MAX_REPLY_BYTES)
            .collect()
            .await
            .map_err(|_| anyhow!("volume custody reply exceeds its bound or is incomplete"))?
            .to_bytes();
        drop(sender);
        Ok(body)
    };
    let mut operation = pin!(operation);
    let connection = pin!(connection);
    match futures_util::future::select(operation.as_mut(), connection).await {
        Either::Left((result, _)) => result,
        Either::Right((Ok(()), _)) => operation.await,
        Either::Right((Err(error), _)) => {
            // A complete reply may already be buffered when the connection
            // fails to shut down; observe it once, never wait for more.
            match poll_fn(|cx| Poll::Ready(operation.as_mut().poll(cx))).await {
                Poll::Ready(result) => result,
                Poll::Pending => Err(error).context("drive the volume custody connection"),
            }
        }
    }
}
