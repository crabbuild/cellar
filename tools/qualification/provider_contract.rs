// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Test-only wire observations from synthetic HTTP peers. Compare distinct
//! shapes, not timing-dependent repetitions. The owning scenarios separately
//! assert mutation counts and reconciliation after lost responses.
#![allow(clippy::disallowed_methods)] // Test-only, repository fixtures outside the node filesystem.
use anyhow::{ensure, Context as _, Result};
use serde_json::{json, Value};
use std::{collections::BTreeSet, path::Path};

#[derive(Default)]
pub struct Contract {
    requests: BTreeSet<String>,
    invalid: bool,
}

// Route literals are explicit. Neither a new route nor a caller-selected ID
// can silently become a new literal in the recorded fixture.
fn route(path: &str) -> Option<&'static str> {
    const ROUTES: &[&str] = &[
        "/info",
        "/version",
        "/volumes",
        "/volumes/create",
        "/volumes/:volume",
        "/images/load",
        "/images/:image/json",
        "/containers/json",
        "/containers/create",
        "/containers/:container",
        "/containers/:container/json",
        "/containers/:container/start",
        "/containers/:container/stop",
        "/containers/:container/kill",
        "/containers/:container/wait",
        "/containers/:container/rename",
        "/containers/:container/archive",
        "/containers/:container/exec",
        "/exec/:exec/start",
        "/exec/:exec/resize",
        "/exec/:exec/json",
        "/networks/create",
        "/networks/:network",
        "/networks/:network/connect",
        "/networks/:network/disconnect",
        "/v1/network-policies/:policy",
        "/v1/devboxes",
        "/v1/devboxes/:id",
        "/v1/devboxes/:id/execute_sync",
        "/v1/devboxes/:id/shutdown",
        "/v1/sandboxes/:id",
        "/v1/sandboxes/:id/exec",
        "/v1/sandboxes/:id/snapshots",
        "/v1/sandboxes/:id/ports/:port/wait",
        "/sandbox",
        "/sandbox/:id",
        "/toolbox/:id/process/execute",
        "/toolbox/:id/files/download",
        "/v2/sandboxes",
        "/sandboxes/:id",
        "/envd/files",
        "/envd/process.Process/Start",
        "/envd/process.Process/SendInput",
        "/envd/process.Process/CloseStdin",
        "/envd/filesystem.Filesystem/Stat",
        "/envd/filesystem.Filesystem/ListDir",
        "/v3/sandboxes",
        "/v2/sandboxes/:name",
        "/v2/sandboxes/sessions/:session/cmd",
        "/v2/sandboxes/sessions/:session/cmd/:command/stdin",
        "/v2/sandboxes/sessions/:session/fs/read",
    ];
    ROUTES.iter().copied().find(|pattern| {
        let mut parts = path.split('/');
        pattern.split('/').all(|segment| {
            parts.next().is_some_and(|actual| {
                if segment.starts_with(':') {
                    !actual.is_empty()
                } else {
                    actual == segment
                }
            })
        }) && parts.next().is_none()
    })
}

fn shape(field: &str, value: &Value) -> Value {
    match value {
        // These maps contain user-selected keys, not protocol field names.
        Value::Object(_)
            if matches!(
                field,
                "env"
                    | "envs"
                    | "envVars"
                    | "environment"
                    | "environment_variables"
                    | "tags"
                    | "headers"
                    | "metadata"
                    | "labels"
            ) =>
        {
            json!("<map>")
        }
        Value::Object(map) => Value::Object(
            map.iter()
                .map(|(key, value)| {
                    let name = if key.ends_with("/tcp") {
                        ":port/tcp"
                    } else {
                        key
                    };
                    (name.to_owned(), shape(key, value))
                })
                .collect(),
        ),
        Value::Array(entries) => {
            let mut items = entries.iter().map(|v| shape(field, v)).collect::<Vec<_>>();
            items.sort_by_cached_key(Value::to_string);
            items.dedup();
            Value::Array(items)
        }
        Value::String(s) if field == "mode" && matches!(s.as_str(), "allow-all" | "deny-all") => {
            value.clone()
        }
        Value::String(s)
            if field == "com.docker.network.bridge.enable_icc"
                && matches!(s.as_str(), "true" | "false") =>
        {
            value.clone()
        }
        Value::String(s)
            if field == "NetworkMode"
                && matches!(s.as_str(), "none" | "bridge" | "host" | "default") =>
        {
            value.clone()
        }
        Value::String(s)
            if matches!(
                field,
                "SecurityOpt"
                    | "CapDrop"
                    | "CapAdd"
                    | "Type"
                    | "Target"
                    | "HostIp"
                    | "User"
                    | "Runtime"
            ) && matches!(
                s.as_str(),
                "ALL"
                    | "all"
                    | "NET_ADMIN"
                    | "runc"
                    | "runsc"
                    | "test-runtime"
                    | "updated-runtime"
                    | "no-new-privileges"
                    | "no-new-privileges:true"
                    | "volume"
                    | "bind"
                    | "/workspace"
                    | "127.0.0.1"
                    | "0.0.0.0"
                    | "root"
                    | "0"
            ) =>
        {
            value.clone()
        }
        Value::String(_) => json!("<string>"),
        Value::Number(_)
            if matches!(
                field,
                "vcpus"
                    | "Memory"
                    | "MemorySwap"
                    | "NanoCpus"
                    | "PidsLimit"
                    | "ttlMinutes"
                    | "lifetime_ms"
                    | "lifetime_seconds"
                    | "keep_alive_time_seconds"
                    | "timeout"
            ) =>
        {
            value.clone()
        }
        Value::Number(_) => json!("<number>"),
        // Cellule publishes host ports only on non-Linux development hosts.
        Value::Bool(enabled)
            if field == "PublishAllPorts" && *enabled != cfg!(target_os = "linux") =>
        {
            json!("<platform-default>")
        }
        Value::Bool(_) | Value::Null => value.clone(),
    }
}

impl Contract {
    pub fn observe(
        &mut self,
        method: &str,
        path: &str,
        query: &str,
        headers: &hyper::HeaderMap,
        body: &Value,
    ) {
        let Some(route) = route(path) else {
            self.invalid = true;
            return;
        };
        let mut fields = url::form_urlencoded::parse(query.as_bytes())
            .map(|(key, value)| {
                if key == "filters" {
                    // Preserve the selector field names but discard tenant values.
                    let filter = serde_json::from_str::<Value>(&value).unwrap_or_default();
                    let names = filter["label"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(Value::as_str)
                        .map(|value| value.split('=').next().unwrap_or_default())
                        .collect::<BTreeSet<_>>();
                    format!("filters={names:?}")
                } else if matches!(
                    key.as_ref(),
                    "force" | "v" | "all" | "deleteOrphanSnapshots" | "quiet"
                ) && matches!(value.as_ref(), "true" | "false" | "0" | "1")
                {
                    format!("{key}={value}")
                } else {
                    key.into_owned()
                }
            })
            .collect::<Vec<_>>();
        fields.sort();
        // Even in record mode never emit tokens, proofs, cookies or request IDs.
        let headers = headers
            .keys()
            .map(|key| key.as_str())
            .filter(|key| {
                !matches!(
                    *key,
                    "host"
                        | "content-length"
                        | "user-agent"
                        | "accept-encoding"
                        | "transfer-encoding"
                )
            })
            .collect::<BTreeSet<_>>();
        let mut request = json!({
            "method":method, "path":route, "query":fields, "headers":headers,
            "body":shape("",body)
        });
        request.sort_all_objects();
        self.requests.insert(request.to_string());
    }

    pub fn canonical(&self) -> String {
        self.requests
            .iter()
            .map(|line| format!("{line}\n"))
            .collect()
    }

    pub fn verify(&self, profile: &str) -> Result<()> {
        ensure!(!self.invalid, "{profile}: unrecognized request route");
        ensure!(!self.requests.is_empty(), "{profile}: no observed requests");
        let file = format!("{profile}.jsonl");
        let observed = self.canonical();
        if let Some(output) = std::env::var_os("CELLULE_PROVIDER_RECORD_DIR") {
            use std::io::Write as _;
            std::fs::File::create_new(Path::new(&output).join(&file))?
                .write_all(observed.as_bytes())?;
        }
        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../tools/qualification/providers")
            .join(file);
        let expected = std::fs::read_to_string(path)
            .with_context(|| format!("read {profile} request manifest"))?;
        if observed != expected {
            let wanted = expected.lines().map(str::to_owned).collect::<BTreeSet<_>>();
            anyhow::bail!(
                "{profile} provider contract changed. Missing {:?}, unexpected {:?}",
                wanted.difference(&self.requests).collect::<Vec<_>>(),
                self.requests.difference(&wanted).collect::<Vec<_>>()
            );
        }
        Ok(())
    }
}
