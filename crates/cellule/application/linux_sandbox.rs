// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Bounded messages shared by a trusted Linux sandbox endpoint and the CLI.
//! The application chooses and authorizes the owning cell before dispatch.
use anyhow::{bail, ensure, Context as _, Result};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use serde::{Deserialize, Serialize};
use std::time::Duration;

/// Raw file or combined output bytes per operation, before base64.
pub const MAX_PAYLOAD: usize = 512 * 1024;
/// Maximum serialized request or response size.
pub const MAX_MESSAGE: usize = 1024 * 1024;

/// An operation on a named workspace inside the addressed cell.
/// An epoch precondition is useful when acting on a previous inspection.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    pub name: String,
    pub expected_epoch: Option<u64>,
    pub command: Command,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum Command {
    Create,
    Inspect,
    Exec { argv: Vec<String> },
    Upload { path: String, base64: String },
    Download { path: String },
    Fork { destination: String },
    Hibernate,
    Destroy,
}

/// An acknowledgement names the affected head (the destination for a fork).
/// A missing acknowledgement never authorizes replay.
#[derive(Debug, Serialize, Deserialize)]
pub struct Reply {
    pub name: String,
    pub epoch: u64,
    pub generation: i64,
    pub resident: bool,
    pub result: Outcome,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Outcome {
    Ready,
    Executed {
        exit_code: i64,
        stdout_base64: String,
        stderr_base64: String,
    },
    File {
        base64: String,
    },
    Destroyed,
}

/// Native client for one authorized sandbox cell. Requests are never
/// redirected or retried. Inspect the workspace after a lost acknowledgement.
#[derive(Clone)]
pub struct Client {
    endpoint: url::Url,
    http: reqwest::Client,
    token: Option<reqwest::header::HeaderValue>,
}

impl Client {
    /// Require HTTPS except on a numeric loopback address.
    pub fn validate_endpoint(endpoint: &url::Url) -> Result<()> {
        let local = match endpoint.host() {
            Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
            Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
            _ => false,
        };
        ensure!(
            endpoint.host().is_some()
                && endpoint.username().is_empty()
                && endpoint.password().is_none()
                && endpoint.fragment().is_none()
                && (endpoint.scheme() == "https" || (local && endpoint.scheme() == "http")),
            "expected HTTPS or a numeric HTTP loopback endpoint without credentials"
        );
        Ok(())
    }

    /// Bind this client and optional bearer credential to one endpoint.
    pub fn new(endpoint: url::Url, token: Option<&str>) -> Result<Self> {
        Self::validate_endpoint(&endpoint)?;
        let token = match token {
            Some(value) => {
                ensure!(
                    !value.is_empty() && value.bytes().all(|b| b.is_ascii_graphic()),
                    "invalid sandbox token"
                );
                let mut header =
                    reqwest::header::HeaderValue::from_str(&format!("Bearer {value}"))?;
                header.set_sensitive(true);
                Some(header)
            }
            None => None,
        };
        let http = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .timeout(Duration::from_secs(90))
            .build()?;
        Ok(Self {
            endpoint,
            http,
            token,
        })
    }

    /// Send one bounded operation and verify the acknowledged name,
    /// owner epoch, result type and decoded payload size.
    pub async fn execute(&self, operation: &Request) -> Result<Reply> {
        let body = serde_json::to_vec(operation)?;
        ensure!(body.len() <= MAX_MESSAGE, "command exceeds sandbox limit");
        if let Command::Upload { base64, .. } = &operation.command {
            ensure!(
                STANDARD.decode(base64)?.len() <= MAX_PAYLOAD,
                "oversized upload"
            );
        }
        let mut request = self
            .http
            .post(self.endpoint.clone())
            .header("content-type", "application/json")
            .body(body);
        if let Some(token) = &self.token {
            request = request.header(reqwest::header::AUTHORIZATION, token.clone());
        }
        let mut response = request
            .send()
            .await
            .context("sandbox response lost, inspect state before retrying")?;
        ensure!(
            response.status().is_success(),
            "sandbox returned {}, inspect state before retrying",
            response.status()
        );
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await? {
            ensure!(
                chunk.len() <= MAX_MESSAGE - bytes.len(),
                "oversized sandbox response"
            );
            bytes.extend_from_slice(&chunk);
        }
        let reply: Reply = serde_json::from_slice(&bytes)?;
        Self::validate_reply(operation, &reply)?;
        Ok(reply)
    }

    fn validate_reply(operation: &Request, reply: &Reply) -> Result<()> {
        let expected = match &operation.command {
            Command::Fork { destination } => destination,
            _ => &operation.name,
        };
        ensure!(
            reply.name == *expected && operation.expected_epoch.is_none_or(|e| reply.epoch == e),
            "sandbox acknowledgement mismatch"
        );
        match (&operation.command, &reply.result) {
            (Command::Download { .. }, Outcome::File { base64 }) => {
                ensure!(
                    STANDARD.decode(base64)?.len() <= MAX_PAYLOAD,
                    "oversized file"
                );
            }
            (
                Command::Exec { .. },
                Outcome::Executed {
                    stdout_base64,
                    stderr_base64,
                    ..
                },
            ) => {
                ensure!(
                    STANDARD.decode(stdout_base64)?.len() + STANDARD.decode(stderr_base64)?.len()
                        <= MAX_PAYLOAD,
                    "oversized command output"
                );
            }
            (Command::Destroy, Outcome::Destroyed)
            | (
                Command::Create
                | Command::Upload { .. }
                | Command::Inspect
                | Command::Fork { .. }
                | Command::Hibernate,
                Outcome::Ready,
            ) => {}
            _ => bail!("unexpected sandbox acknowledgement"),
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn client_checks_result_epoch_and_payload() -> Result<()> {
        let mut request = Request {
            name: "parent".into(),
            expected_epoch: Some(2),
            command: Command::Fork {
                destination: "child".into(),
            },
        };
        let mut reply = Reply {
            name: "child".into(),
            epoch: 2,
            generation: 1,
            resident: true,
            result: Outcome::Ready,
        };
        Client::validate_reply(&request, &reply)?;
        reply.epoch = 3;
        assert!(Client::validate_reply(&request, &reply).is_err());
        reply.epoch = 2;
        reply.name = "parent".into();
        assert!(Client::validate_reply(&request, &reply).is_err());
        request.command = Command::Exec {
            argv: vec!["true".into()],
        };
        assert!(Client::validate_reply(&request, &reply).is_err());
        reply.result = Outcome::Executed {
            exit_code: 0,
            stdout_base64: STANDARD.encode(vec![42; MAX_PAYLOAD]),
            stderr_base64: STANDARD.encode([1]),
        };
        assert!(Client::validate_reply(&request, &reply).is_err());
        Ok(())
    }
}
