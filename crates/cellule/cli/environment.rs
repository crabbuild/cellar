// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Modified for Cellule.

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
    positive_or("CELLULE_MAX_ASSET_FILE_BYTES", 25 * 1024 * 1024)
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

/// A variable cellule no longer reads, and the sentence that names what an
/// operator must write instead.
///
/// The lists below enumerate the names cellule knows, so a name that is not on
/// one of them is never looked at and never reported. That is correct for a
/// name cellule never had, but wrong for one it removed: the operator set the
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
        name: "CELLULE_TEST_OTEL_SWEEP_MS",
        replacement: "remove this setting; cellule manages the telemetry retention cadence",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLULE_OTEL_SINK",
        replacement:
            "set CELLULE_OTEL=1 for the fleet bucket or CELLULE_OTEL=<collector URL> for OTLP",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLULE_AI_BINDING",
        replacement: "remove this setting; call the AI provider from application code",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLULE_AI_URL",
        replacement: "remove this setting; call the AI provider from application code",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLULE_PACED_HANDOFF",
        replacement:
            "remove this setting; cellule hands off ownership within CELLULE_SHUTDOWN_TOTAL_MS",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLULE_LOG_GROUP_COMMIT_MS",
        replacement: "remove this setting; cellule uses its built-in Queue batching policy",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLULE_QUEUE_PRODUCER_GROUP_MS",
        replacement: "remove this setting; cellule uses its built-in Queue batching policy",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLULE_LOG_BUNDLE",
        replacement: "remove this setting; fleet durability uses bundled tiering",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLULE_PRESENCE_SHADOW",
        replacement:
            "remove this setting; managed presence no longer compares a shadow lease report",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLULE_STORAGE_PROBE",
        replacement: "remove this setting; cellule checks the storage contract before serving",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLULE_EVICTIONS",
        replacement: "remove this setting; cellule uses its built-in scheduling limits",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLULE_LOG_CAPTURE_WORKERS",
        replacement: "remove this setting; cellule uses its built-in scheduling limits",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLULE_REBALANCE_BATCH_CELLS",
        replacement: "remove this setting; cellule uses its built-in scheduling limits",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLULE_CLOUD_RESTART_ON_DEPLOY",
        replacement: "remove this setting; managed deployments are adopted in place",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLULE_OUTPUT_GATE",
        replacement: "remove this setting; cellule always waits for durability proof",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLULE_DRAIN_TOKEN_WAIT_MS",
        replacement: "set only CELLULE_SHUTDOWN_TOTAL_MS; cellule derives the drain-token wait",
        // Zero disabled the token wait, and an empty value failed parsing.
        empty_was_inert: false,
    },
    Removed {
        name: "CELLULE_SHUTDOWN_DRAIN_MS",
        replacement:
            "set only CELLULE_SHUTDOWN_TOTAL_MS; cellule derives the handoff no-progress interval",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLULE_MAX_DYNAMIC_WORKER_CODE_BYTES",
        replacement: "remove this setting; Cellule loads compiled Rust applications",
        empty_was_inert: false,
    },
    Removed {
        name: "CELLULE_MAX_LOADED_WORKERS",
        replacement: "set CELLULE_LOADER_MAX_WORKERS and CELLULE_LOADER_MAX_WORKERS_PER_PRINCIPAL",
        // Even an empty value failed in the old typed reader. Refuse it rather
        // than silently changing the operator's configured admission policy.
        empty_was_inert: false,
    },
    Removed {
        name: "CELLULE_WORKER_LOADER",
        replacement: "declare `worker_loaders` in the project config",
        // The reader this replaced was
        // `var("CELLULE_WORKER_LOADER").ok().filter(|name| !name.is_empty())`, so
        // an empty value never bound a loader. A deployment system that
        // templates every known name to an empty string must not lose an
        // upgrade on a node that never used the feature.
        empty_was_inert: true,
    },
    Removed {
        name: "CELLULE_VARS_FILE",
        replacement: "set `vars` in the Wrangler config, or `.dev.vars` for `cellule dev`",
        // The former reader used the path verbatim, so `CELLULE_VARS_FILE=`
        // selected an empty path and failed instead of doing nothing. An
        // operator must therefore delete the empty setting.
        empty_was_inert: false,
    },
];

/// The removed `CELLULE_VAR_<NAME>` family. It is a prefix and not a name, so
/// the table above cannot hold it: cellule never knew which names an operator
/// used. A node started with any of them would run with no override at all,
/// which reads inside a Worker as a missing secret with nothing in the log.
const REMOVED_PREFIX: (&str, &str) = (
    "CELLULE_VAR_",
    "set `vars` in the Wrangler config, or `.dev.vars` for `cellule dev`",
);

/// Settings that are `0` or `1`.
const FLAGS: &[&str] = &[
    "CELLULE_CLOUD",
    "CELLULE_EXPOSE_ERRORS",
    "CELLULE_LTX_COMPACTION",
    "CELLULE_LTX_DELETE_REPLACED",
    "CELLULE_LTX_PAGED",
    "CELLULE_TRUST_FORWARDED_HEADERS",
    "CELLULE_UNSAFE_PUBLIC_ADVERTISE",
];

/// Whole numbers above zero.
const POSITIVE: &[&str] = &[
    "CELLULE_ACTIVATIONS",
    "CELLULE_DEPLOY_POLL_S",
    "CELLULE_FETCH_TIMEOUT_S",
    "CELLULE_HANDLER_BUDGET_S",
    "CELLULE_IDLE_EVICT_S",
    "CELLULE_LOG_PIPELINE",
    "CELLULE_LTX_COMPACTIONS",
    "CELLULE_LTX_COMPACTION_MIN_TXIDS",
    "CELLULE_LTX_DURABILITY_TIMEOUT_SECS",
    "CELLULE_MAX_ASSET_FILE_BYTES",
    "CELLULE_MAX_CELL_REQUESTS",
    "CELLULE_MAX_OUTBOUND_WEBSOCKETS",
    "CELLULE_MAX_REQUESTS",
    "CELLULE_MAX_REQUEST_BODY_BYTES",
    "CELLULE_MAX_STATELESS_ISOLATES",
    "CELLULE_OPERATION_DEADLINE_MS",
    "CELLULE_PLACEMENT_WEIGHT",
    "CELLULE_RECOVERY_RETRIES",
    "CELLULE_RECOVERY_RETRY_MS",
    "CELLULE_RELEASES",
    "CELLULE_TOKIO_THREADS",
    "CELLULE_TTL_MS",
    "CELLULE_WAKER_TICK_MS",
];

/// Whole numbers that can be zero.
const OPTIONAL: &[&str] = &[
    "CELLULE_ADMISSION_WAIT_MS",
    "CELLULE_ALARM_RESIDENT_MS",
    "CELLULE_ASSET_CACHE_BYTES",
    "CELLULE_DEPLOY_MAX_AGE_S",
    "CELLULE_LOCAL_CACHE_MAX_BYTES",
    "CELLULE_LOG_HEDGE_MS",
    "CELLULE_LOG_WINDOW",
    "CELLULE_LOG_WINDOW_BYTES",
    "CELLULE_LTX_COVERAGE_CACHE_ENTRIES",
    "CELLULE_LTX_RETENTION_SECS",
    "CELLULE_LTX_TRUNCATE_PAGES",
    "CELLULE_MAX_RESIDENT_CELLS",
    "CELLULE_MAX_RSS_MB",
    "CELLULE_READY_FLEET_GATE_MS",
    "CELLULE_REBALANCE_INTERVAL_MS",
];

/// Every other name that Cellule reads: text, values that their reader parses,
/// names that one Cellule process sets for another, and build settings. A test
/// compares these lists with the source.
const OTHER: &[&str] = &[
    "CELLULE_LOG_TRANSPORT",
    "CELLULE_NODE",
    "CELLULE_NODE_INVENTORY",
    "CELLULE_PRESENCE_HEARTBEAT_MS",
    "CELLULE_PRESSURE_OWNERSHIP",
    "CELLULE_PYTHON_BUILD_LAYOUT",
    "CELLULE_PYTHON_INVENTORY",
    "CELLULE_SHUTDOWN_TOTAL_MS",
    "CELLULE_ADDR",
    "CELLULE_ADMIN_TOKEN",
    "CELLULE_ADMIN_URL",
    "CELLULE_ADVERTISE",
    "CELLULE_ASSET_CACHE_DIR",
    "CELLULE_BUCKET",
    "CELLULE_CONFIG_DIR",
    "CELLULE_CONTAINER_DNS",
    "CELLULE_CONTAINER_PLATFORM",
    "CELLULE_CONTAINER_RUNTIME",
    "CELLULE_CONTROL_URL",
    "CELLULE_DOCKER",
    "CELLULE_DRAIN_ACCEPT_FAILURE_CHILD",
    "CELLULE_DRAIN_ACCEPT_FAILURE_LISTEN",
    "CELLULE_DURABILITY",
    "CELLULE_ENV",
    "CELLULE_ESBUILD",
    "CELLULE_FLEET_POLICY",
    "CELLULE_FLEET_RECOVERY_ONLY",
    "CELLULE_INSTANCE_NAME",
    "CELLULE_LOADER_MAX_ENV_BYTES",
    "CELLULE_LOADER_MAX_PROPS_BYTES",
    "CELLULE_LOADER_MAX_WORKERS",
    "CELLULE_LOADER_MAX_WORKERS_PER_PRINCIPAL",
    "CELLULE_LOCAL_KV_BINDINGS",
    "CELLULE_LOCAL_QUEUE_BINDINGS",
    "CELLULE_LOCAL_WORKFLOW_BINDINGS",
    "CELLULE_LOCK",
    "CELLULE_LOG_EVICT_BACKSTOP_MS",
    "CELLULE_LOG_EVICT_BUDGET_MS",
    "CELLULE_LOG_EVICT_QUARANTINE_MS",
    "CELLULE_LOG_EVICT_SUSTAIN_MS",
    "CELLULE_LOG_FLUSH_MS",
    "CELLULE_LTX_COMPACTION_MIN_MB",
    "CELLULE_LTX_HYDRATE_MBPS",
    "CELLULE_LTX_PAGED_MIN_MB",
    "CELLULE_MAX_CACHED_ROUTES",
    "CELLULE_MAX_INBOUND_RPC_BYTES",
    "CELLULE_MAX_INBOUND_RPC_REQUESTS",
    "CELLULE_MAX_INBOUND_RPC_TUNNELS",
    "CELLULE_MAX_NATIVE_RPC_DECODE_BYTES",
    "CELLULE_MAX_NATIVE_RPC_STACK_BYTES",
    "CELLULE_MAX_OUTBOUND_RPC_BYTES",
    "CELLULE_MAX_OUTBOUND_RPC_REQUESTS",
    "CELLULE_MAX_RPC_RESPONSE_BYTES",
    "CELLULE_MAX_RPC_TUNNELS_PER_PEER",
    "CELLULE_NATIVE_DEV",
    "CELLULE_NATIVE_FLEET",
    "CELLULE_NATIVE_TARGET",
    "CELLULE_OTEL",
    "CELLULE_OTEL_BUCKET",
    "CELLULE_OTEL_FLUSH_BYTES",
    "CELLULE_OTEL_FLUSH_MS",
    "CELLULE_OTEL_RETENTION",
    "CELLULE_PORT_RELAY",
    "CELLULE_PYTHON_RUNTIME_DIR",
    "CELLULE_REEXEC_PROBE_SIGNING_KEY",
    "CELLULE_RPC_TUNNEL_IDLE_MS",
    "CELLULE_SANDBOX_GRANTS_FILE",
    "CELLULE_SANDBOX_KERNEL",
    "CELLULE_SANDBOX_KEY",
    "CELLULE_SANDBOX_KEY_FILE",
    "CELLULE_SANDBOX_PORT",
    "CELLULE_SANDBOX_TLS_BIND",
    "CELLULE_SANDBOX_TLS_CERT_FILE",
    "CELLULE_SANDBOX_TLS_KEY_FILE",
    "CELLULE_SANDBOX_TOKEN",
    "CELLULE_SANDBOX_TOKEN_FILE",
    "CELLULE_SANDBOX_WORKER",
    "CELLULE_SHUTDOWN_REPORT_JSON",
    "CELLULE_SUPERVISOR_INSTANCE",
    "CELLULE_UNKERNEL_CACHE",
    "CELLULE_WATCH",
];

/// Names for this repository's own test and development processes.
const INTERNAL: &[&str] = &["CELLULE_CONFORMANCE_", "CELLULE_INTERNAL_", "CELLULE_TEST_"];

/// The `CELLULE_` variables of this process that no part of Cellule reads. A
/// misspelled limit is one of them, and would otherwise look as if it applied.
pub fn unread() -> Vec<String> {
    let mut names: Vec<_> = std::env::vars_os()
        .map(|(name, _)| name.to_string_lossy().into_owned())
        .filter(|name| name.starts_with("CELLULE_") && !is_read(name))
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

    if let Some(value) = optional::<u64>("CELLULE_PRESENCE_HEARTBEAT_MS")? {
        if !(50..=30_000).contains(&value) {
            bail!("CELLULE_PRESENCE_HEARTBEAT_MS must be between 50 and 30000, not {value}");
        }
    }

    if let Some(value) = value("CELLULE_LOG_TRANSPORT")? {
        if !matches!(value.as_str(), "http" | "stream") {
            bail!("CELLULE_LOG_TRANSPORT must be http or stream, not {value:?}");
        }
    }

    if let Some(value) = value("CELLULE_PRESSURE_OWNERSHIP")? {
        if !matches!(value.as_str(), "release" | "sticky") {
            bail!("CELLULE_PRESSURE_OWNERSHIP must be release or sticky, not {value:?}");
        }
    }
    if let Some(node) = value("CELLULE_NODE")? {
        crate::machine::validate_node_name(&node)
            .map_err(|error| anyhow!("CELLULE_NODE {error}"))?;
    }
    Ok(())
}

/// Resolve all shutdown timing from the operator's complete process bound.
/// Token acquisition consumes at most three quarters of that bound. The
/// no-progress interval is five eighths, with a one-millisecond minimum.
/// The process deadline still caps every shutdown phase and progress reset.
pub fn shutdown_timing() -> anyhow::Result<ShutdownTiming> {
    let total_ms = positive("CELLULE_SHUTDOWN_TOTAL_MS")?.unwrap_or(DEFAULT_SHUTDOWN_TOTAL_MS);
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
            "cellule",
            "cellule-ltx",
            "cellule-container",
            "cellule-egress",
            "cellule-guest",
            "cellule-javascript",
            "cellule-python",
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
                    .filter(|name| name.starts_with("CELLULE_") && !name.ends_with('_'))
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
        assert!(is_read("CELLULE_MAX_RSS_MB") && is_read("CELLULE_BUCKET"));
        // Built from parts, so the source scan above does not take them as names.
        assert!(!is_read(concat!("CELLULE_", "MAX_RSS")));
        assert!(!is_read(concat!("CELLULE_", "BUKET")));
    }
}
