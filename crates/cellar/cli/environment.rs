// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Modified for Cellar.

//! Strict runtime environment parsing.
//!
//! An unset variable selects its caller's documented default. A supplied
//! variable must contain a valid value, so a typo cannot silently change the
//! configuration of a running node.

use anyhow::{anyhow, bail};

pub const DEFAULT_SHUTDOWN_TOTAL_MS: u64 = 40_000;

/// Shared by deployment assembly, managed deployment validation and serving
/// nodes. Operators must configure the same policy on all three paths.
pub fn max_asset_file_bytes() -> anyhow::Result<u64> {
    positive_or("CELLAR_MAX_ASSET_FILE_BYTES", 25 * 1024 * 1024)
}

/// One process stop budget and the internal waits derived from it.
/// The absolute deadline also bounds progress extensions, so neither wait
/// grants time beyond the supervisor-facing process budget.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ShutdownTiming {
    pub total_ms: u64,
    pub drain_token_wait_ms: u64,
    pub drain_no_progress_ms: u64,
}

impl ShutdownTiming {
    fn from_total_ms(total_ms: u64) -> Self {
        // Preserve the 30-second token wait and 25-second no-progress window
        // at the default 40-second bound. Derive both when that bound changes:
        // independent defaults made a shorter supervisor grace fail startup.
        // Split the arithmetic so even the largest accepted u64 cannot wrap.
        let drain_token_wait_ms = (total_ms / 4) * 3 + (total_ms % 4) * 3 / 4;
        let drain_no_progress_ms = ((total_ms / 8) * 5 + (total_ms % 8) * 5 / 8).max(1);
        Self {
            total_ms,
            drain_token_wait_ms,
            drain_no_progress_ms,
        }
    }
}

/// A variable cellar no longer reads, and the sentence that names what an
/// operator must write instead.
///
/// The lists below enumerate the names cellar knows, so a name that is not on
/// one of them is never looked at and never reported. That is correct for a
/// name cellar never had, but wrong for one it removed: the operator set the
/// removed name on purpose, and the behaviour it bought is gone. A node whose
/// unit file still carries the name would boot clean, log nothing, and serve a
/// deployment that no longer has the binding, so the defect would surface as a
/// `TypeError` in a request handler on a node the operator believes they just
/// configured. Refusing the boot moves that failure to the moment the operator
/// can still read the unit file.
struct Removed {
    name: &'static str,
    /// What the operator must write in place of the line they delete.
    replacement: &'static str,
    /// Whether the removed reader ignored an empty value. Only a value that
    /// once changed the node is stale, so this decides whether `NAME=` is a
    /// line to delete or a line that never did anything. It is a property of
    /// the reader that went away, so each entry must state it for itself: a
    /// removed variable whose reader treated `NAME=` as meaningful sets
    /// `false`, and an operator who templated it to an empty string then still
    /// gets the refusal they need.
    empty_was_inert: bool,
}

const REMOVED: &[Removed] = &[
    Removed {
        name: "CELLAR_TEST_OTEL_SWEEP_MS",
        replacement: "remove this setting; cellar manages the telemetry retention cadence",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLAR_OTEL_SINK",
        replacement:
            "set CELLAR_OTEL=1 for the fleet bucket or CELLAR_OTEL=<collector URL> for OTLP",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLAR_AI_BINDING",
        replacement: "remove this setting; call the AI provider from application code",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLAR_AI_URL",
        replacement: "remove this setting; call the AI provider from application code",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLAR_PACED_HANDOFF",
        replacement:
            "remove this setting; cellar hands off ownership within CELLAR_SHUTDOWN_TOTAL_MS",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLAR_LOG_GROUP_COMMIT_MS",
        replacement: "remove this setting; cellar uses its built-in Queue batching policy",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLAR_QUEUE_PRODUCER_GROUP_MS",
        replacement: "remove this setting; cellar uses its built-in Queue batching policy",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLAR_LOG_BUNDLE",
        replacement: "remove this setting; fleet durability uses bundled tiering",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLAR_PRESENCE_SHADOW",
        replacement:
            "remove this setting; managed presence no longer compares a shadow lease report",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLAR_STORAGE_PROBE",
        replacement: "remove this setting; cellar checks the storage contract before serving",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLAR_EVICTIONS",
        replacement: "remove this setting; cellar uses its built-in scheduling limits",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLAR_LOG_CAPTURE_WORKERS",
        replacement: "remove this setting; cellar uses its built-in scheduling limits",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLAR_REBALANCE_BATCH_CELLS",
        replacement: "remove this setting; cellar uses its built-in scheduling limits",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLAR_CLOUD_RESTART_ON_DEPLOY",
        replacement: "remove this setting; managed deployments are adopted in place",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLAR_OUTPUT_GATE",
        replacement: "remove this setting; cellar always waits for durability proof",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLAR_DRAIN_TOKEN_WAIT_MS",
        replacement: "set only CELLAR_SHUTDOWN_TOTAL_MS; cellar derives the drain-token wait",
        // Zero disabled the token wait, and an empty value failed parsing.
        empty_was_inert: false,
    },
    Removed {
        name: "CELLAR_SHUTDOWN_DRAIN_MS",
        replacement:
            "set only CELLAR_SHUTDOWN_TOTAL_MS; cellar derives the handoff no-progress interval",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLAR_MAX_DYNAMIC_WORKER_CODE_BYTES",
        replacement: "remove this setting; Cellar loads compiled Rust applications",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLAR_MAX_LOADED_WORKERS",
        replacement: "set CELLAR_LOADER_MAX_WORKERS and CELLAR_LOADER_MAX_WORKERS_PER_PRINCIPAL",
        // Even an empty value failed in the old typed reader. Refuse it rather
        // than silently changing the operator's configured admission policy.
        empty_was_inert: false,
    },
    Removed {
        name: "CELLAR_WORKER_LOADER",
        replacement: "declare `worker_loaders` in the project config",
        // The reader this replaced was
        // `var("CELLAR_WORKER_LOADER").ok().filter(|name| !name.is_empty())`, so
        // an empty value never bound a loader. A deployment system that
        // templates every known name to an empty string must not lose an
        // upgrade on a node that never used the feature.
        empty_was_inert: true,
    },
    Removed {
        name: "CELLAR_VARS_FILE",
        replacement: "set `vars` in the Wrangler config, or `.dev.vars` for `cellar dev`",
        // The former reader used the path verbatim, so `CELLAR_VARS_FILE=`
        // selected an empty path and failed instead of doing nothing. An
        // operator must therefore delete the empty setting.
        empty_was_inert: false,
    },
];

/// The removed `CELLAR_VAR_<NAME>` family. It is a prefix and not a name, so
/// the table above cannot hold it: cellar never knew which names an operator
/// used. A node started with any of them would run with no override at all,
/// which reads inside a Worker as a missing secret with nothing in the log.
const REMOVED_PREFIX: (&str, &str) = (
    "CELLAR_VAR_",
    "set `vars` in the Wrangler config, or `.dev.vars` for `cellar dev`",
);

/// Settings that are `0` or `1`.
const FLAGS: &[&str] = &[
    "CELLAR_CLOUD",
    "CELLAR_EXPOSE_ERRORS",
    "CELLAR_LTX_COMPACTION",
    "CELLAR_LTX_DELETE_REPLACED",
    "CELLAR_LTX_PAGED",
    "CELLAR_TRUST_FORWARDED_HEADERS",
    "CELLAR_UNSAFE_PUBLIC_ADVERTISE",
];

/// Whole numbers above zero.
const POSITIVE: &[&str] = &[
    "CELLAR_ACTIVATIONS",
    "CELLAR_DEPLOY_POLL_S",
    "CELLAR_FETCH_TIMEOUT_S",
    "CELLAR_HANDLER_BUDGET_S",
    "CELLAR_IDLE_EVICT_S",
    "CELLAR_LOG_PIPELINE",
    "CELLAR_LTX_COMPACTIONS",
    "CELLAR_LTX_COMPACTION_MIN_TXIDS",
    "CELLAR_LTX_DURABILITY_TIMEOUT_SECS",
    "CELLAR_MAX_ASSET_FILE_BYTES",
    "CELLAR_MAX_CELL_REQUESTS",
    "CELLAR_MAX_OUTBOUND_WEBSOCKETS",
    "CELLAR_MAX_REQUESTS",
    "CELLAR_MAX_REQUEST_BODY_BYTES",
    "CELLAR_MAX_STATELESS_ISOLATES",
    "CELLAR_OPERATION_DEADLINE_MS",
    "CELLAR_PLACEMENT_WEIGHT",
    "CELLAR_RECOVERY_RETRIES",
    "CELLAR_RECOVERY_RETRY_MS",
    "CELLAR_RELEASES",
    "CELLAR_TOKIO_THREADS",
    "CELLAR_TTL_MS",
    "CELLAR_WAKER_TICK_MS",
];

/// Whole numbers that can be zero.
const OPTIONAL: &[&str] = &[
    "CELLAR_ADMISSION_WAIT_MS",
    "CELLAR_ALARM_RESIDENT_MS",
    "CELLAR_ASSET_CACHE_BYTES",
    "CELLAR_DEPLOY_MAX_AGE_S",
    "CELLAR_LOCAL_CACHE_MAX_BYTES",
    "CELLAR_LOG_HEDGE_MS",
    "CELLAR_LOG_WINDOW",
    "CELLAR_LOG_WINDOW_BYTES",
    "CELLAR_LTX_COVERAGE_CACHE_ENTRIES",
    "CELLAR_LTX_RETENTION_SECS",
    "CELLAR_LTX_TRUNCATE_PAGES",
    "CELLAR_MAX_RESIDENT_CELLS",
    "CELLAR_MAX_RSS_MB",
    "CELLAR_READY_FLEET_GATE_MS",
    "CELLAR_REBALANCE_INTERVAL_MS",
];

/// Every other name that Cellar reads: text, values that their reader parses,
/// names that one Cellar process sets for another, and build settings. A test
/// compares these lists with the source.
const OTHER: &[&str] = &[
    "CELLAR_LOG_TRANSPORT",
    "CELLAR_NODE",
    "CELLAR_NODE_INVENTORY",
    "CELLAR_PRESENCE_HEARTBEAT_MS",
    "CELLAR_PRESSURE_OWNERSHIP",
    "CELLAR_PYTHON_BUILD_LAYOUT",
    "CELLAR_PYTHON_INVENTORY",
    "CELLAR_SHUTDOWN_TOTAL_MS",
    "CELLAR_ADDR",
    "CELLAR_ADMIN_TOKEN",
    "CELLAR_ADMIN_URL",
    "CELLAR_ADVERTISE",
    "CELLAR_ASSET_CACHE_DIR",
    "CELLAR_BUCKET",
    "CELLAR_CONFIG_DIR",
    "CELLAR_CONTAINER_DNS",
    "CELLAR_CONTAINER_PLATFORM",
    "CELLAR_CONTAINER_RUNTIME",
    "CELLAR_CONTROL_URL",
    "CELLAR_DOCKER",
    "CELLAR_DRAIN_ACCEPT_FAILURE_CHILD",
    "CELLAR_DRAIN_ACCEPT_FAILURE_LISTEN",
    "CELLAR_DURABILITY",
    "CELLAR_ENV",
    "CELLAR_ESBUILD",
    "CELLAR_FLEET_POLICY",
    "CELLAR_FLEET_RECOVERY_ONLY",
    "CELLAR_INSTANCE_NAME",
    "CELLAR_LOADER_MAX_ENV_BYTES",
    "CELLAR_LOADER_MAX_PROPS_BYTES",
    "CELLAR_LOADER_MAX_WORKERS",
    "CELLAR_LOADER_MAX_WORKERS_PER_PRINCIPAL",
    "CELLAR_LOCAL_KV_BINDINGS",
    "CELLAR_LOCAL_QUEUE_BINDINGS",
    "CELLAR_LOCAL_WORKFLOW_BINDINGS",
    "CELLAR_LOCK",
    "CELLAR_LOG_EVICT_BACKSTOP_MS",
    "CELLAR_LOG_EVICT_BUDGET_MS",
    "CELLAR_LOG_EVICT_QUARANTINE_MS",
    "CELLAR_LOG_EVICT_SUSTAIN_MS",
    "CELLAR_LOG_FLUSH_MS",
    "CELLAR_LTX_COMPACTION_MIN_MB",
    "CELLAR_LTX_HYDRATE_MBPS",
    "CELLAR_LTX_PAGED_MIN_MB",
    "CELLAR_MAX_CACHED_ROUTES",
    "CELLAR_MAX_INBOUND_RPC_BYTES",
    "CELLAR_MAX_INBOUND_RPC_REQUESTS",
    "CELLAR_MAX_INBOUND_RPC_TUNNELS",
    "CELLAR_MAX_NATIVE_RPC_DECODE_BYTES",
    "CELLAR_MAX_NATIVE_RPC_STACK_BYTES",
    "CELLAR_MAX_OUTBOUND_RPC_BYTES",
    "CELLAR_MAX_OUTBOUND_RPC_REQUESTS",
    "CELLAR_MAX_RPC_RESPONSE_BYTES",
    "CELLAR_MAX_RPC_TUNNELS_PER_PEER",
    "CELLAR_NATIVE_DEV",
    "CELLAR_NATIVE_FLEET",
    "CELLAR_NATIVE_TARGET",
    "CELLAR_OTEL",
    "CELLAR_OTEL_BUCKET",
    "CELLAR_OTEL_FLUSH_BYTES",
    "CELLAR_OTEL_FLUSH_MS",
    "CELLAR_OTEL_RETENTION",
    "CELLAR_PORT_RELAY",
    "CELLAR_PYTHON_RUNTIME_DIR",
    "CELLAR_REEXEC_PROBE_SIGNING_KEY",
    "CELLAR_RPC_TUNNEL_IDLE_MS",
    "CELLAR_SANDBOX_GRANTS_FILE",
    "CELLAR_SANDBOX_KERNEL",
    "CELLAR_SANDBOX_KEY",
    "CELLAR_SANDBOX_KEY_FILE",
    "CELLAR_SANDBOX_PORT",
    "CELLAR_SANDBOX_TLS_BIND",
    "CELLAR_SANDBOX_TLS_CERT_FILE",
    "CELLAR_SANDBOX_TLS_KEY_FILE",
    "CELLAR_SANDBOX_TOKEN",
    "CELLAR_SANDBOX_TOKEN_FILE",
    "CELLAR_SANDBOX_WORKER",
    "CELLAR_SHUTDOWN_REPORT_JSON",
    "CELLAR_SUPERVISOR_INSTANCE",
    "CELLAR_UNKERNEL_CACHE",
    "CELLAR_WATCH",
];

/// Names for this repository's own test and development processes.
const INTERNAL: &[&str] = &["CELLAR_CONFORMANCE_", "CELLAR_INTERNAL_", "CELLAR_TEST_"];

/// The `CELLAR_` variables of this process that no part of Cellar reads. A
/// misspelled limit is one of them, and would otherwise look as if it applied.
pub fn unread() -> Vec<String> {
    let mut names: Vec<_> = std::env::vars_os()
        .map(|(name, _)| name.to_string_lossy().into_owned())
        .filter(|name| name.starts_with("CELLAR_") && !is_read(name))
        .collect();
    names.sort();
    names
}

fn is_read(name: &str) -> bool {
    [FLAGS, POSITIVE, OPTIONAL, OTHER]
        .iter()
        .any(|names| names.contains(&name))
        || REMOVED.iter().any(|removed| removed.name == name)
        || name.starts_with(REMOVED_PREFIX.0)
        || INTERNAL.iter().any(|prefix| name.starts_with(prefix))
}

/// Validate every typed production variable before the runtime starts.
///
/// Some consumers cache a value or read it from a synchronous callback, so
/// they cannot return a configuration error at the point of use. This pass
/// makes those reads infallible without giving malformed values a default.
pub fn validate() -> anyhow::Result<()> {
    // Each entry carries its own empty-value rule, because whether `NAME=` was
    // inert is a property of the reader that went away and not of removal.
    for removed in REMOVED {
        let Some(value) = std::env::var_os(removed.name) else {
            continue;
        };
        if removed.empty_was_inert && value.is_empty() {
            continue;
        }
        bail!("{} is removed; {}", removed.name, removed.replacement);
    }
    let (prefix, replacement) = REMOVED_PREFIX;
    if let Some(name) = std::env::vars_os().find_map(|(name, _)| {
        let name = name.to_string_lossy().into_owned();
        name.starts_with(prefix).then_some(name)
    }) {
        bail!("{name} is removed; {replacement}");
    }

    for name in FLAGS {
        flag(name, false)?;
    }

    for name in POSITIVE {
        positive::<u64>(name)?;
    }

    for name in OPTIONAL {
        optional::<u64>(name)?;
    }

    shutdown_timing()?;

    crate::loader_policy::LoaderPolicy::from_env()?;

    if let Some(value) = optional::<u64>("CELLAR_PRESENCE_HEARTBEAT_MS")? {
        if !(50..=30_000).contains(&value) {
            bail!("CELLAR_PRESENCE_HEARTBEAT_MS must be between 50 and 30000, not {value}");
        }
    }

    if let Some(value) = value("CELLAR_LOG_TRANSPORT")? {
        if !matches!(value.as_str(), "http" | "stream") {
            bail!("CELLAR_LOG_TRANSPORT must be http or stream, not {value:?}");
        }
    }

    if let Some(value) = value("CELLAR_PRESSURE_OWNERSHIP")? {
        if !matches!(value.as_str(), "release" | "sticky") {
            bail!("CELLAR_PRESSURE_OWNERSHIP must be release or sticky, not {value:?}");
        }
    }
    if let Some(node) = value("CELLAR_NODE")? {
        crate::machine::validate_node_name(&node)
            .map_err(|error| anyhow!("CELLAR_NODE {error}"))?;
    }
    Ok(())
}

/// Resolve all shutdown timing from the operator's complete process bound.
/// Token acquisition consumes at most three quarters of that bound. The
/// no-progress interval is five eighths, with a one-millisecond minimum.
/// The process deadline still caps every shutdown phase and progress reset.
pub fn shutdown_timing() -> anyhow::Result<ShutdownTiming> {
    let total_ms = positive("CELLAR_SHUTDOWN_TOTAL_MS")?.unwrap_or(DEFAULT_SHUTDOWN_TOTAL_MS);
    Ok(ShutdownTiming::from_total_ms(total_ms))
}

pub fn value(name: &str) -> anyhow::Result<Option<String>> {
    match std::env::var(name) {
        Ok(value) => Ok(Some(value)),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(error) => Err(anyhow!("read {name}: {error}")),
    }
}

pub fn flag(name: &str, default: bool) -> anyhow::Result<bool> {
    let value = value(name)?;
    parse_flag(name, value.as_deref(), default)
}

pub fn parse_flag(name: &str, value: Option<&str>, default: bool) -> anyhow::Result<bool> {
    match value {
        None => Ok(default),
        Some("0") => Ok(false),
        Some("1") => Ok(true),
        Some(other) => bail!("{name} must be 0 or 1, not {other:?}"),
    }
}

pub fn optional<T>(name: &str) -> anyhow::Result<Option<T>>
where
    T: std::str::FromStr,
    T::Err: std::fmt::Display,
{
    parse_optional(name, value(name)?)
}

pub fn parse_optional<T>(name: &str, value: Option<String>) -> anyhow::Result<Option<T>>
where
    T: std::str::FromStr,
    T::Err: std::fmt::Display,
{
    value
        .map(|value| {
            value
                .parse::<T>()
                .map_err(|error| anyhow!("{name} has invalid value {value:?}: {error}"))
        })
        .transpose()
}

pub fn with_default<T>(name: &str, default: T) -> anyhow::Result<T>
where
    T: std::str::FromStr,
    T::Err: std::fmt::Display,
{
    Ok(optional(name)?.unwrap_or(default))
}

pub fn positive<T>(name: &str) -> anyhow::Result<Option<T>>
where
    T: std::str::FromStr + Default + PartialOrd + std::fmt::Display,
    T::Err: std::fmt::Display,
{
    parse_positive(name, value(name)?)
}

pub fn parse_positive<T>(name: &str, value: Option<String>) -> anyhow::Result<Option<T>>
where
    T: std::str::FromStr + Default + PartialOrd + std::fmt::Display,
    T::Err: std::fmt::Display,
{
    let Some(value) = parse_optional::<T>(name, value)? else {
        return Ok(None);
    };
    if value <= T::default() {
        bail!("{name} must be greater than zero, not {value}");
    }
    Ok(Some(value))
}

pub fn positive_or<T>(name: &str, default: T) -> anyhow::Result<T>
where
    T: std::str::FromStr + Default + PartialOrd + std::fmt::Display,
    T::Err: std::fmt::Display,
{
    Ok(positive(name)?.unwrap_or(default))
}

#[cfg(test)]
#[allow(clippy::disallowed_methods)]
mod tests {
    use super::*;
    use std::path::Path;

    fn sources(directory: &Path, files: &mut Vec<std::path::PathBuf>) {
        for entry in std::fs::read_dir(directory).unwrap() {
            let path = entry.unwrap().path();
            let name = path.file_name().unwrap().to_string_lossy().into_owned();
            if path.is_dir() {
                if !matches!(
                    name.as_str(),
                    "tests" | "examples" | "target" | "node_modules"
                ) {
                    sources(&path, files);
                }
            } else if name.ends_with(".rs") && !name.ends_with("tests.rs") && name != "build.rs" {
                files.push(path);
            }
        }
    }

    #[test]
    fn every_name_in_the_source_is_listed() {
        let mut files = Vec::new();
        for name in [
            "cellar",
            "cellar-ltx",
            "cellar-container",
            "cellar-egress",
            "cellar-guest",
            "cellar-javascript",
            "cellar-python",
        ] {
            // A published package has no sibling crates.
            let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("..").join(name);
            if root.is_dir() {
                sources(&root, &mut files);
            }
        }
        let mut missing = std::collections::BTreeSet::new();
        for path in files {
            let text = std::fs::read_to_string(&path).unwrap();
            missing.extend(
                text.split('"')
                    .filter(|name| name.starts_with("CELLAR_") && !name.ends_with('_'))
                    .filter(|name| {
                        name.bytes().all(|byte| {
                            byte.is_ascii_uppercase() || byte.is_ascii_digit() || byte == b'_'
                        })
                    })
                    .filter(|name| !is_read(name))
                    .map(str::to_owned),
            );
        }
        assert!(missing.is_empty(), "add to the lists: {missing:?}");
    }

    #[test]
    fn a_misspelled_name_is_not_read() {
        assert!(is_read("CELLAR_MAX_RSS_MB") && is_read("CELLAR_BUCKET"));
        // Built from parts, so the source scan above does not take them as names.
        assert!(!is_read(concat!("CELLAR_", "MAX_RSS")));
        assert!(!is_read(concat!("CELLAR_", "BUKET")));
    }
}
