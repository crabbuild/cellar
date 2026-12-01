// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! CG-17 evidence for one primitive coverage cell.
//!
//! One test execution covers exactly one cell. The runner owns the physical
//! facts: it starts the constrained voter processes, hashes the executables and
//! names the cell. It writes a format-1 run context, passes its path in
//! [`RUN_ENV`] and an empty output directory in [`DIR_ENV`]. The test exercises
//! the cell's public operations, reconciles each in the ledger, records its
//! groups and fault events, and calls [`Evidence::finish`]. That writes
//! `observations.json`, `ledger.json` and restored payloads, then prints the
//! `cellar_primitive_evidence` marker binding their hashes. The runner cites
//! those files in its report; `primitive_coverage.py check-run` verifies one
//! run before assembly.
//!
//! Without a run context the test still runs and emits nothing, so a named pass
//! alone never becomes evidence.
// The artifacts live in the runner's report directory, not in cellar node
// storage, so they use the host filesystem directly.
#![allow(clippy::disallowed_methods)]
use anyhow::{ensure, Context as _, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
};

/// Path of the runner's format-1 run context.
pub const RUN_ENV: &str = "CELLAR_PRIMITIVE_RUN";
/// Empty directory for this run's artifacts.
pub const DIR_ENV: &str = "CELLAR_PRIMITIVE_EVIDENCE_DIR";
/// Prefix of the provenance line the independent verifier reads.
pub const MARKER: &str = "cellar_primitive_evidence";

const OBSERVATIONS: &str = "observations.json";
const LEDGER: &str = "ledger.json";
const ROLES: [&str; 4] = ["application", "cli", "test", "voter"];
const PROOFS: [&str; 6] = ["none", "quorum", "s3", "fleet", "bucket", "provider"];

/// One coverage configuration, exactly as the reviewed matrix names it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Configuration {
    pub backend: String,
    pub feature: String,
    pub image: String,
    pub namespace: String,
    pub minimum: String,
    pub occupancy: u64,
    pub path: String,
    pub provider: String,
}

/// One constrained voter process the runner started and observed.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Process {
    pub id: String,
    pub disk: String,
    pub cgroup: String,
    pub cpu_millis: u64,
    pub memory_bytes: u64,
    pub voter_sha256: String,
}

/// The runner's description of the one cell this execution covers.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunContext {
    pub format: u64,
    pub cell: String,
    pub entry: String,
    pub scenario: String,
    pub case: String,
    pub source_revision: String,
    pub configuration: Configuration,
    /// Fault kinds the scenario requires the observations to contain.
    pub faults: Vec<String>,
    /// SHA-256 of each executable role: application, cli, test and voter.
    pub binaries: BTreeMap<String, String>,
    pub processes: Vec<Process>,
    /// Report-root-relative path of the output directory, for payload items.
    pub artifact_prefix: String,
}

impl RunContext {
    /// The cell identity the verifier derives from entry, scenario and axes.
    pub fn derived_cell(&self) -> String {
        let c = &self.configuration;
        [
            self.entry.as_str(),
            &self.scenario,
            &c.backend,
            &c.feature,
            &c.image,
            &c.namespace,
            &c.minimum,
            &c.occupancy.to_string(),
            &c.path,
            &c.provider,
        ]
        .join("/")
    }

    fn validate(&self, case: &str) -> Result<()> {
        ensure!(self.format == 1, "unsupported primitive run context format");
        ensure!(self.case == case, "run context names case {}", self.case);
        ensure!(
            self.cell == self.derived_cell(),
            "run context cell {} does not match its entry, scenario and configuration",
            self.cell
        );
        ensure!(
            is_revision(&self.source_revision),
            "invalid source revision"
        );
        ensure!(
            self.binaries.keys().map(String::as_str).eq(ROLES)
                && self.binaries.values().all(|digest| is_sha256(digest)),
            "run context must hash exactly the application, cli, test and voter executables"
        );
        let mut ids = BTreeSet::new();
        for process in &self.processes {
            ensure!(
                is_sha256(&process.id) && ids.insert(process.id.as_str()),
                "invalid or duplicate voter process"
            );
            ensure!(
                process.voter_sha256 == self.binaries["voter"],
                "voter process runs an unlisted executable"
            );
        }
        ensure!(
            !self.artifact_prefix.is_empty()
                && !Path::new(&self.artifact_prefix).is_absolute()
                && !self.artifact_prefix.split('/').any(|part| part == ".."),
            "artifact prefix must be report-relative"
        );
        Ok(())
    }
}

/// A primitive operation's outcome as its contract defines it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum OutcomeKind {
    Committed,
    Observed,
    Refused,
    Unresolved,
}

/// Outcome, exact result and resulting state of one operation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Outcome {
    pub outcome: OutcomeKind,
    pub result_sha256: String,
    pub state_sha256: String,
    pub error_code: Option<String>,
}

impl Outcome {
    /// Hash the exact result and state bytes. `error_code` is only for refusals.
    pub fn new(
        outcome: OutcomeKind,
        result: &[u8],
        state: &[u8],
        error_code: Option<&str>,
    ) -> Self {
        Self {
            outcome,
            result_sha256: sha256(result),
            state_sha256: sha256(state),
            error_code: error_code.map(str::to_owned),
        }
    }
}

#[derive(Debug, Serialize)]
struct Record {
    symbol: String,
    identity: String,
    expected: Outcome,
    observed: Outcome,
    proof: String,
    duplicate_commits: u64,
}

#[derive(Debug, Serialize)]
struct Artifact {
    path: String,
    sha256: String,
}

#[derive(Debug, Serialize)]
struct Payload {
    expected_sha256: String,
    restored: Artifact,
}

#[derive(Debug, Serialize)]
struct Group {
    history: String,
    voters: Vec<String>,
    cells: u64,
}

#[derive(Debug, Serialize)]
struct Event {
    sequence: u64,
    kind: String,
    subjects: Vec<String>,
}

#[derive(Serialize)]
struct Observations<'a> {
    format: u64,
    source_revision: &'a str,
    case: &'a str,
    configuration: &'a Configuration,
    binaries: &'a BTreeMap<String, String>,
    groups: &'a [Group],
    processes: &'a [Process],
    events: &'a [Event],
}

#[derive(Serialize)]
struct Ledger<'a> {
    format: u64,
    source_revision: &'a str,
    case: &'a str,
    configuration: &'a Configuration,
    records: &'a [Record],
    payloads: &'a [Payload],
}

/// The provenance line binding this run's artifacts.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Marker {
    pub cell: String,
    pub source_revision: String,
    pub configuration: Configuration,
    pub observations_sha256: String,
    pub ledger_sha256: String,
}

impl Marker {
    pub fn line(&self) -> Result<String> {
        Ok(format!("{MARKER} {}", serde_json::to_string(self)?))
    }
}

/// Evidence for the one cell named by the runner's context.
pub struct Evidence {
    context: RunContext,
    directory: PathBuf,
    symbols: BTreeSet<String>,
    records: Vec<Record>,
    identities: BTreeSet<String>,
    payloads: Vec<Payload>,
    groups: Vec<Group>,
    events: Vec<Event>,
}

impl Evidence {
    /// Load the runner's context for `case`. Returns `None` when no runner
    /// started this execution; a context naming another case is an error.
    pub fn from_env(case: &str) -> Result<Option<Self>> {
        let Some(context) = std::env::var_os(RUN_ENV) else {
            return Ok(None);
        };
        let directory =
            std::env::var_os(DIR_ENV).context("primitive run without an evidence directory")?;
        let context: RunContext = serde_json::from_slice(
            &std::fs::read(&context).context("read the primitive run context")?,
        )?;
        Self::open(context, case, PathBuf::from(directory)).map(Some)
    }

    /// Open evidence for `context`, writing into the empty `directory`.
    pub fn open(context: RunContext, case: &str, directory: PathBuf) -> Result<Self> {
        context.validate(case)?;
        ensure!(
            std::fs::read_dir(&directory)
                .context("open the evidence directory")?
                .next()
                .is_none(),
            "evidence directory must start empty"
        );
        let symbols = inventory_symbols(&context.entry)?;
        Ok(Self {
            context,
            directory,
            symbols,
            records: Vec::new(),
            identities: BTreeSet::new(),
            payloads: Vec::new(),
            groups: Vec::new(),
            events: Vec::new(),
        })
    }

    pub fn configuration(&self) -> &Configuration {
        &self.context.configuration
    }

    pub fn context(&self) -> &RunContext {
        &self.context
    }

    /// Reconcile one public operation by its original identity. `observed`
    /// must come from the run itself; the verifier compares it with `expected`.
    pub fn record(
        &mut self,
        symbol: &str,
        identity: &str,
        expected: Outcome,
        observed: Outcome,
        proof: &str,
        duplicate_commits: u64,
    ) -> Result<()> {
        ensure!(
            self.symbols.contains(symbol),
            "{symbol} is not a public symbol of entry {}",
            self.context.entry
        );
        ensure!(
            !identity.trim().is_empty() && self.identities.insert(identity.to_owned()),
            "operation identity must be nonempty and unique"
        );
        ensure!(PROOFS.contains(&proof), "unknown proof kind {proof}");
        self.records.push(Record {
            symbol: symbol.to_owned(),
            identity: identity.to_owned(),
            expected,
            observed,
            proof: proof.to_owned(),
            duplicate_commits,
        });
        Ok(())
    }

    /// Keep the actually restored bytes for a payload with a known digest.
    pub fn payload(&mut self, expected_sha256: &str, restored: &[u8]) -> Result<()> {
        ensure!(
            is_sha256(expected_sha256),
            "invalid expected payload digest"
        );
        let name = format!("payload-{}.bin", self.payloads.len());
        std::fs::write(self.directory.join(&name), restored)?;
        self.payloads.push(Payload {
            expected_sha256: expected_sha256.to_owned(),
            restored: Artifact {
                path: format!(
                    "{}/{name}",
                    self.context.artifact_prefix.trim_end_matches('/')
                ),
                sha256: sha256(restored),
            },
        });
        Ok(())
    }

    /// One replicated group history and the voter processes that host it.
    pub fn group(&mut self, history: &str, voters: &[&str], cells: u64) -> Result<()> {
        ensure!(!history.trim().is_empty(), "empty group history");
        let processes: BTreeSet<_> = self
            .context
            .processes
            .iter()
            .map(|p| p.id.as_str())
            .collect();
        ensure!(
            voters.iter().all(|voter| processes.contains(voter)),
            "group names an unobserved voter process"
        );
        self.groups.push(Group {
            history: history.to_owned(),
            voters: voters.iter().map(|voter| (*voter).to_owned()).collect(),
            cells,
        });
        Ok(())
    }

    /// Append one fault the run actually caused or observed, in order.
    pub fn event(&mut self, kind: &str, subjects: &[&str]) -> Result<()> {
        ensure!(!subjects.is_empty(), "fault event without subjects");
        self.events.push(Event {
            sequence: self.events.len() as u64 + 1,
            kind: kind.to_owned(),
            subjects: subjects
                .iter()
                .map(|subject| (*subject).to_owned())
                .collect(),
        });
        Ok(())
    }

    /// Write the artifacts and print the provenance marker for the runner.
    pub fn finish(self) -> Result<Marker> {
        let marker = self.seal()?;
        // The verifier reads this exact line from the test's own output.
        std::io::Write::write_all(
            &mut std::io::stdout(),
            format!("{}\n", marker.line()?).as_bytes(),
        )?;
        Ok(marker)
    }

    /// Write the artifacts and return their provenance without printing it.
    /// Refuses a ledger that omits a symbol of the entry or misses a required
    /// fault, so an incomplete run fails here instead of producing evidence.
    pub fn seal(self) -> Result<Marker> {
        let reconciled: BTreeSet<_> = self.records.iter().map(|r| r.symbol.clone()).collect();
        let missing: Vec<_> = self.symbols.difference(&reconciled).collect();
        ensure!(
            missing.is_empty(),
            "ledger omits public operations of {}: {missing:?}",
            self.context.entry
        );
        let seen: BTreeSet<_> = self.events.iter().map(|e| e.kind.as_str()).collect();
        let absent: Vec<_> = self
            .context
            .faults
            .iter()
            .filter(|fault| !seen.contains(fault.as_str()))
            .collect();
        ensure!(
            absent.is_empty(),
            "missing required fault observations: {absent:?}"
        );
        let c = &self.context;
        let observations = serde_json::to_vec(&Observations {
            format: 1,
            source_revision: &c.source_revision,
            case: &c.case,
            configuration: &c.configuration,
            binaries: &c.binaries,
            groups: &self.groups,
            processes: &c.processes,
            events: &self.events,
        })?;
        let ledger = serde_json::to_vec(&Ledger {
            format: 1,
            source_revision: &c.source_revision,
            case: &c.case,
            configuration: &c.configuration,
            records: &self.records,
            payloads: &self.payloads,
        })?;
        std::fs::write(self.directory.join(OBSERVATIONS), &observations)?;
        std::fs::write(self.directory.join(LEDGER), &ledger)?;
        Ok(Marker {
            cell: c.cell.clone(),
            source_revision: c.source_revision.clone(),
            configuration: c.configuration.clone(),
            observations_sha256: sha256(&observations),
            ledger_sha256: sha256(&ledger),
        })
    }
}

/// Public symbols of one entry in the reviewed inventory at this source.
pub fn inventory_symbols(entry: &str) -> Result<BTreeSet<String>> {
    let path = super::acceptance::repository()
        .join("docs/design/multi-raft/cell-groups/primitive-inventory.json");
    let inventory: serde_json::Value = serde_json::from_slice(&std::fs::read(&path)?)?;
    let symbols = inventory["entries"]
        .as_array()
        .context("inventory entries")?
        .iter()
        .find(|candidate| candidate["id"] == entry)
        .with_context(|| format!("unknown primitive inventory entry {entry}"))?["symbols"]
        .as_array()
        .context("inventory entry symbols")?
        .iter()
        .map(|symbol| symbol.as_str().map(str::to_owned).context("symbol"))
        .collect::<Result<BTreeSet<_>>>()?;
    ensure!(
        !symbols.is_empty(),
        "inventory entry {entry} names no symbols"
    );
    Ok(symbols)
}

pub fn sha256(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

fn is_sha256(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn is_revision(value: &str) -> bool {
    value.len() == 40
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}
