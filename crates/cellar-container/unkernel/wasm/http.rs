// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! A bounded GET and POST service. Only aliases and upload bodies cross from
//! Linux. No guest-selected URLs, headers, redirects or direct sockets.
use super::{tty::Process, Guest};
use crate::{remote_http, unkernel::Endpoint};
use anyhow::{ensure, Result};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cellar::{asyncrt, sdk::Context};
use serde_json::json;
use std::{
    collections::{BTreeMap, HashSet},
    future::Future,
};

const SERVICE: &str = r#"umask 077
mkdir /tmp/.cellar-http
cd /tmp/.cellar-http
mkfifo request response
cat > get <<'SH'
#!/bin/sh
set -eu
cd /tmp/.cellar-http
printf 'GET %s\n' "$1" > request
base64 -d < response
SH
cat > post <<'SH'
#!/bin/sh
set -eu
cd /tmp/.cellar-http
{
    printf 'POST %s ' "$1"
    head -c 65537 | base64 | tr -d '\n'
    printf '\n'
} > request
base64 -d < response
SH
chmod 700 get post
printf 'ready\n'
while IFS= read -r name < request; do
    printf '%s\n' "$name"
    IFS= read -r data
    printf '%s\n' "$data" > response
done
"#;

const MAX_POST: usize = 64 * 1024;
const MAX_LINE: usize = MAX_POST.div_ceil(3) * 4 + 71;

async fn line(pipe: &Process) -> Result<String> {
    let mut data = Vec::new();
    loop {
        let part = pipe.read(false, MAX_LINE).await?;
        ensure!(
            !part.is_empty() && data.len() + part.len() <= MAX_LINE,
            "invalid HTTP route"
        );
        data.extend(part);
        if data.last() == Some(&b'\n') {
            data.pop();
            return Ok(String::from_utf8(data)?);
        }
    }
}

impl Guest {
    pub(in crate::unkernel) async fn with_http<T>(
        &self,
        context: &Context,
        routes: &BTreeMap<String, Endpoint>,
        command: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        let authority = context.container_provider_authority()?;
        authority.before_effect(context).await?;
        let pipe = Process::spawn(
            &self.client,
            &Default::default(),
            &json!({"cmd":["/bin/sh","-ec",SERVICE]}),
            false,
        )
        .await?;
        ensure!(
            line(&pipe).await? == "ready",
            "guest HTTP helper unavailable"
        );
        let serve = async {
            let mut remaining = super::super::MAX_BYTES;
            let mut posted = HashSet::new();
            for _ in 0..8 {
                let request = line(&pipe).await?;
                let mut fields = request.splitn(3, ' ');
                let method = fields.next().unwrap_or_default();
                let name = fields.next().unwrap_or_default();
                let (url, headers, body) = match (method, routes.get(name), fields.next()) {
                    ("GET", Some(Endpoint::Get(url)), None) => (url, Vec::new(), None),
                    ("POST", Some(Endpoint::Post { url }), Some(encoded)) => {
                        ensure!(posted.insert(name.to_owned()), "duplicate guest POST");
                        let bytes = STANDARD.decode(encoded)?;
                        ensure!(bytes.len() <= MAX_POST, "guest POST exceeds 64 KiB");
                        (
                            url,
                            vec![("content-type".into(), "application/octet-stream".into())],
                            Some(bytes),
                        )
                    }
                    _ => anyhow::bail!("guest HTTP route denied"),
                };
                authority.before_effect(context).await?;
                let reply = remote_http::request(
                    context,
                    url.clone(),
                    method,
                    headers,
                    body,
                    remaining.min(256 * 1024),
                    5000,
                )
                .await?;
                authority.check(context)?;
                ensure!(
                    (200..300).contains(&reply.status),
                    "guest HTTP status {}",
                    reply.status
                );
                remaining -= reply.body.len();
                let mut encoded = STANDARD.encode(reply.body);
                encoded.push('\n');
                pipe.write(encoded.as_bytes()).await?;
            }
            line(&pipe).await?;
            anyhow::bail!("guest HTTP request budget exhausted")
        };
        asyncrt::select_biased! {
            "stop servicing requests when the guest command exits";
            result = command => result,
            error = serve => error,
        }
    }
}
