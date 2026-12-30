// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Guest-selected aliases map only to the host's explicit HTTP and TCP grants.
use super::{tty::Process, Guest};
use crate::{remote_http, unkernel::Endpoint};
use anyhow::{ensure, Result};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cellule::{asyncrt, sdk::Context};
use serde_json::json;
use std::{
    collections::{BTreeMap, HashSet},
    future::Future,
};

const SERVICE: &str = r#"umask 077
mkdir /tmp/.cellule-http
cd /tmp/.cellule-http
mkfifo request response
cat > get <<'SH'
#!/bin/sh
set -eu
cd /tmp/.cellule-http
printf 'GET %s\n' "$1" > request
base64 -d < response
SH
cat > post <<'SH'
#!/bin/sh
set -eu
cd /tmp/.cellule-http
{
    case "$0" in */tcp) method=TCP ;; *) method=POST ;; esac
    printf '%s %s ' "$method" "$1"
    head -c 65537 | base64 | tr -d '\n'
    printf '\n'
} > request
base64 -d < response
SH
cp post tcp
chmod 700 get post tcp
printf 'ready\n'
while IFS= read -r name < request; do
    printf '%s\n' "$name"
    IFS= read -r data
    printf '%s\n' "$data" > response
done
"#;

const MAX_UPLOAD: usize = 64 * 1024;
const MAX_LINE: usize = MAX_UPLOAD.div_ceil(3) * 4 + 71;

async fn line(pipe: &Process) -> Result<String> {
    let mut data = Vec::new();
    loop {
        let part = pipe.read(false, MAX_LINE).await?;
        ensure!(
            !part.is_empty() && data.len() + part.len() <= MAX_LINE,
            "invalid egress route"
        );
        data.extend(part);
        if data.last() == Some(&b'\n') {
            data.pop();
            return Ok(String::from_utf8(data)?);
        }
    }
}

async fn exchange(
    context: &Context,
    address: std::net::SocketAddr,
    request: &[u8],
    limit: usize,
) -> Result<Vec<u8>> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let authority = context.container_provider_authority()?;
    authority.before_effect(context).await?;
    asyncrt::timeout(std::time::Duration::from_secs(5), async {
        let mut stream = tokio::net::TcpStream::connect(address).await?;
        authority.before_effect(context).await?;
        stream.write_all(request).await?;
        stream.shutdown().await?;
        let mut response = Vec::new();
        stream
            .take(limit as u64 + 1)
            .read_to_end(&mut response)
            .await?;
        ensure!(response.len() <= limit, "guest TCP response exceeds limit");
        Ok(response)
    })
    .await?
}

impl Guest {
    pub(in crate::unkernel) async fn with_egress<T>(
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
            "guest egress helper unavailable"
        );
        let serve = async {
            let mut remaining = super::super::MAX_BYTES;
            let mut posted = HashSet::new();
            for _ in 0..8 {
                let request = line(&pipe).await?;
                let mut fields = request.splitn(3, ' ');
                let method = fields.next().unwrap_or_default();
                let name = fields.next().unwrap_or_default();
                let limit = remaining.min(256 * 1024);
                ensure!(limit > 0, "guest egress byte budget exhausted");
                let upload = fields.next();
                let route = routes.get(name);
                let decode = |data: &str| -> Result<Vec<u8>> {
                    let bytes = STANDARD.decode(data)?;
                    ensure!(bytes.len() <= MAX_UPLOAD, "guest {method} exceeds 64 KiB");
                    Ok(bytes)
                };
                let bytes = match (method, route, upload) {
                    ("TCP", Some(Endpoint::Tcp { address }), Some(data)) => {
                        ensure!(posted.insert(name.to_owned()), "duplicate guest TCP");
                        exchange(context, *address, &decode(data)?, limit).await?
                    }
                    _ => {
                        let (url, headers, body) = match (method, route, upload) {
                            ("GET", Some(Endpoint::Get(url)), None) => (url, Vec::new(), None),
                            ("POST", Some(Endpoint::Post { url }), Some(data)) => {
                                ensure!(posted.insert(name.to_owned()), "duplicate guest POST");
                                (
                                    url,
                                    vec![(
                                        "content-type".into(),
                                        "application/octet-stream".into(),
                                    )],
                                    Some(decode(data)?),
                                )
                            }
                            _ => anyhow::bail!("guest egress route denied"),
                        };
                        authority.before_effect(context).await?;
                        let reply = remote_http::request(
                            context,
                            url.clone(),
                            method,
                            headers,
                            body,
                            limit,
                            5000,
                        )
                        .await?;
                        ensure!(
                            (200..300).contains(&reply.status),
                            "guest HTTP status {}",
                            reply.status
                        );
                        reply.body
                    }
                };
                authority.check(context)?;
                remaining -= bytes.len();
                let mut encoded = STANDARD.encode(bytes);
                encoded.push('\n');
                pipe.write(encoded.as_bytes()).await?;
            }
            line(&pipe).await?;
            anyhow::bail!("guest egress request budget exhausted")
        };
        asyncrt::select_biased! {
            "stop servicing requests when the guest command exits";
            result = command => result,
            error = serve => error,
        }
    }
}
