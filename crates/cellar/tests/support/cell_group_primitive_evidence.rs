// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! CG-17 evidence for the primitive coverage cells of one execution.
//!
//! An execution runs one exact case once, on one deployment, and covers every
//! cell its plan lists. The runner owns the physical facts: it creates the
//! constrained voter processes, hashes the executables and names the cells. It
//! writes a format-1 [`Plan`] and one [`RunContext`] per cell, then passes the
//! plan's path in [`PLAN_ENV`] and the report root in [`REPORT_ENV`]. The test
//! exercises each cell's public operations, reconciles them in that cell's
//! ledger, records groups and fault events, and calls [`Execution::finish`].
//! That writes each cell's `observations.json`, `ledger.json` and restored
//! payloads under its artifact prefix, then prints one
//! `cellar_primitive_evidence` marker per cell binding their hashes. The
//! runner cites those files in its report; `primitive_coverage.py check-run`
//! verifies each cell before assembly.
//!
//! Without a plan the test still runs and emits nothing, so a named pass alone
//! never becomes evidence.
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

/// Absolute path of the runner's format-1 execution plan.
pub const PLAN_ENV: &str = "CELLAR_PRIMITIVE_PLAN";
/// Absolute report root; each cell writes under its context's artifact prefix.
pub const REPORT_ENV: &str = "CELLAR_PRIMITIVE_REPORT";
/// Private directory of the execution's credentials, outside the report root.
pub const SECRETS_ENV: &str = "CELLAR_PRIMITIVE_SECRETS";

/// Prefix of the provenance line the independent verifier reads.
pub const MARKER: &str = "cellar_primitive_evidence";

const OBSERVATIONS: &str = "observations.json";
const LEDGER: &str = "ledger.json";
const ROLES: [&str; 4] = ["application", "cli", "test", "voter"];
const PROOFS: [&str; 6] = ["none", "quorum", "s3", "fleet", "bucket", "provider"];

/// Read the private token written by the runner outside Cellar node storage.
pub(super) fn read_runner_token() -> Result<String> {
    let secrets = std::env::var_os(SECRETS_ENV).context("missing primitive secrets directory")?;
    std::fs::read_to_string(Path::new(&secrets).join("token"))
        .context("read primitive runner token")
}

/// Where the voters ran. Only constrained Docker voters are evidence; the
/// development platform checks a driver's flow and artifact shape.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Platform {
    Docker,
    Development,
}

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

/// The runner's description of one cell an execution covers.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunContext {
    pub format: u64,
    pub platform: Platform,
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
        validate_shared(&self.source_revision, &self.binaries, &self.processes)?;
        ensure!(
            report_relative(&self.artifact_prefix),
            "artifact prefix must be report-relative"
        );
        Ok(())
    }
}

/// How a driver reaches one process slot.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Endpoints {
    /// The public listener, serving both native and Axum routes.
    pub public: String,
    /// The application's canonical command ingress.
    pub command: String,
    /// The authenticated observation endpoint.
    pub observation: String,
    /// The node's peer listener.
    pub peer: String,
    /// The managed operator listener, on the first initial voter only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub admin: Option<String>,
}

/// One process slot the runner created before the test started.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Slot {
    pub slot: u64,
    pub role: String,
    /// The [`Process`] identity this slot runs.
    pub process: String,
    pub endpoints: Endpoints,
}

/// The execution's object store. Credentials stay in the secrets directory.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Rustfs {
    /// The labelled container on the Docker platform; none in development.
    pub container: Option<String>,
    pub endpoint: String,
    pub bucket: String,
    pub prefix: String,
}

/// The runner's description of one execution: one exact case on one fresh
/// deployment, covering every cell whose context it lists. Every context
/// repeats the plan's platform, source, executables and processes.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Plan {
    pub format: u64,
    pub execution: String,
    pub platform: Platform,
    pub case: String,
    pub source_revision: String,
    pub binaries: BTreeMap<String, String>,
    pub processes: Vec<Process>,
    /// Every process slot, with its role and endpoints.
    pub slots: Vec<Slot>,
    pub rustfs: Rustfs,
    /// Report-relative paths of the cells' run contexts.
    pub cells: Vec<String>,
}

impl Plan {
    fn validate(&self, case: &str) -> Result<()> {
        ensure!(self.format == 1, "unsupported primitive plan format");
        ensure!(self.case == case, "primitive plan names case {}", self.case);
        ensure!(
            (1..=64).contains(&self.execution.len())
                && self
                    .execution
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-'),
            "invalid execution identity"
        );
        validate_shared(&self.source_revision, &self.binaries, &self.processes)?;
        let processes: BTreeSet<_> = self.processes.iter().map(|p| p.id.as_str()).collect();
        let mut slots = BTreeSet::new();
        let mut assigned = BTreeSet::new();
        for slot in &self.slots {
            ensure!(
                slots.insert(slot.slot) && assigned.insert(slot.process.as_str()),
                "plan slot {} repeats or names an unlisted process",
                slot.slot
            );
        }
        ensure!(
            assigned == processes,
            "every planned process needs exactly one slot"
        );
        ensure!(!self.cells.is_empty(), "primitive plan names no cells");
        Ok(())
    }
}

/// Checks a plan and each of its contexts make about the same facts.
fn validate_shared(
    source_revision: &str,
    binaries: &BTreeMap<String, String>,
    processes: &[Process],
) -> Result<()> {
    ensure!(is_revision(source_revision), "invalid source revision");
    ensure!(
        binaries.keys().map(String::as_str).eq(ROLES)
            && binaries.values().all(|digest| is_sha256(digest)),
        "primitive run must hash exactly the application, cli, test and voter executables"
    );
    let mut ids = BTreeSet::new();
    for process in processes {
        ensure!(
            is_sha256(&process.id) && ids.insert(process.id.as_str()),
            "invalid or duplicate voter process"
        );
        ensure!(
            process.voter_sha256 == binaries["voter"],
            "voter process runs an unlisted executable"
        );
    }
    Ok(())
}

fn report_relative(path: &str) -> bool {
    !path.is_empty() && !Path::new(path).is_absolute() && !path.split('/').any(|part| part == "..")
}

/// A primitive operation's outcome as its contract defines it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum OutcomeKind {
    Committed,
    Observed,
    Refused,
    Unresolved,
    Interrupted,
}

/// Outcome, exact result and resulting state of one operation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Outcome {
    pub outcome: OutcomeKind,
    pub result_sha256: String,
    pub state_sha256: String,
    pub error_code: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub checkpoints: Option<std::num::NonZeroU64>,
}

impl Outcome {
    /// Hash the exact result and state bytes.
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
            checkpoints: None,
        }
    }

    pub fn interrupted(checkpoints: std::num::NonZeroU64, state: &[u8]) -> Self {
        let mut outcome = Self::new(OutcomeKind::Interrupted, b"", state, Some("Interrupted"));
        outcome.checkpoints = Some(checkpoints);
        outcome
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

#[derive(Clone, Debug, Serialize)]
pub(super) struct MembershipCut {
    pub history: String,
    pub responder: String,
    pub voters: Vec<String>,
    pub term: u64,
    pub index: u64,
    pub revision: u64,
}

#[derive(Clone, Debug, Serialize)]
pub(super) struct Replacement {
    pub initial: MembershipCut,
    pub joined: MembershipCut,
    pub retained: MembershipCut,
}

#[derive(Debug, Serialize)]
struct Group {
    history: String,
    voters: Vec<String>,
    cells: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    replacement: Option<Replacement>,
}

#[derive(Clone, Copy, Debug, Serialize)]
pub(super) struct ClockCut {
    pub offset_before_ms: i64,
    pub offset_after_ms: i64,
    pub wall_before_ms: i64,
    pub wall_after_ms: i64,
    pub mono_before_ms: u64,
    pub mono_after_ms: u64,
}

#[derive(Clone, Debug, Serialize)]
pub(super) struct KvTtlReadback {
    pub voter: String,
    pub wall_before_ms: i64,
    pub wall_after_ms: i64,
    pub mono_before_ms: u64,
    pub mono_after_ms: u64,
    pub old_expiry_floor_ms: i64,
    pub new_expiry_floor_ms: Option<i64>,
    pub committed_expiry: Option<KvTtlExpiry>,
}

#[derive(Clone, Debug, Serialize)]
pub(super) struct KvTtlExpiry {
    pub history: String,
    pub prior_index: u64,
    pub observed_wall_ms: i64,
    pub observed_mono_ms: u64,
    pub witness: cellar::raft::verification::cell_groups::KvExpiryWitness,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct GuestArchiveCut {
    pub slot: usize,
    pub stage: String,
    pub cell: String,
    pub group: String,
    pub incarnation: String,
    pub index: u64,
    pub term: u64,
    pub membership_revision: u64,
    pub cut_sha256: String,
    pub image: String,
    pub cells: u32,
    pub count: i64,
    pub writes: usize,
}

#[derive(Clone, Debug, Serialize)]
pub(super) struct GuestArchiveEvidence {
    pub observer: String,
    pub operation: &'static str,
    pub cut: GuestArchiveCut,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct GuestChildArchiveWitness {
    pub covered_index: u64,
    pub covered_term: u64,
    pub cell_sequence: u64,
    pub cell_proposal: [u8; 16],
    pub archive_index: u64,
    pub archive_term: u64,
    pub membership_revision: u64,
    pub manifest_sha256: [u8; 32],
    pub result_sha256: [u8; 32],
    pub token_sha256: [u8; 32],
    pub request_sha256: [u8; 32],
    pub target_history_sha256: [u8; 32],
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct GuestChildRestore {
    pub slot: usize,
    pub history: String,
    pub cell: String,
    pub cell_incarnation: String,
    pub cell_sequence: u64,
    pub cell_proposal: [u8; 16],
    pub index: u64,
    pub term: u64,
    pub membership_revision: u64,
    pub manifest_sha256: [u8; 32],
    pub image: String,
    pub cells: u32,
    pub client: String,
    pub sequence: u64,
    pub result_sha256: String,
    pub request_sha256: [u8; 32],
    pub target_history_sha256: [u8; 32],
}

#[derive(Clone, Debug, Serialize)]
pub(super) struct GuestChildS3Evidence {
    pub observer: String,
    pub origin_token_sha256: [u8; 32],
    pub drop: GuestChildArchiveWitness,
    pub receipt: GuestChildArchiveWitness,
    pub restored: GuestChildRestore,
}

#[derive(Clone, Debug, Serialize)]
pub(super) struct GuestBindingChildEvidence {
    pub client: String,
    pub sequence: u64,
    pub source: String,
    pub target: String,
    pub plan_sha256: String,
    pub result_sha256: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub s3: Option<Box<GuestChildS3Evidence>>,
}

#[derive(Clone, Debug, Serialize)]
pub(super) struct GuestNamedChildEvidence {
    #[serde(flatten)]
    pub child: GuestBindingChildEvidence,
    pub observer: String,
    pub source_term: u64,
    pub target_term: u64,
}

/// The guest's original Queue send receipt, read by `observer` without a new
/// command. Reconciliation adds the guest's delivery records beside both
/// brokers' pinned peeks.
#[derive(Clone, Debug, Serialize)]
pub(super) struct GuestQueueEvidence {
    pub observer: String,
    pub receipt: serde_json::Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub settlement: Option<serde_json::Value>,
}

/// The runner's redeploy of the three original voters: the selection it
/// wrote and the wall times at which it stopped the first voter, started the
/// first voter and saw all three serve.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RedeployTiming {
    pub selection: String,
    pub stopped_ns: u64,
    pub started_ns: u64,
    pub ready_ns: u64,
}

/// One voter's own view after a redeploy: the resource its activated binding
/// resolved, that resource's catalog state and the class schema digests the
/// voter admitted.
#[derive(Clone, Debug, Serialize)]
pub(super) struct RedeployedVoter {
    pub process: String,
    pub resource: String,
    pub state: String,
    pub schemas: serde_json::Value,
}

/// A redeploy that selected the declared successor of a retired resource.
#[derive(Clone, Debug, Serialize)]
pub(super) struct RedeployCut {
    #[serde(flatten)]
    pub timing: RedeployTiming,
    pub retired: String,
    pub selected: String,
    /// The class schemas every voter admitted before the restart.
    pub admitted: serde_json::Value,
    pub voters: Vec<RedeployedVoter>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(untagged)]
pub(super) enum EventEvidence {
    Clock {
        clock: ClockCut,
    },
    KvTtl {
        kv_ttl: KvTtlReadback,
    },
    GuestArchive {
        guest_archive: GuestArchiveEvidence,
    },
    GuestSqlChild {
        guest_sql_child: GuestBindingChildEvidence,
    },
    GuestNamedChild {
        guest_named_child: GuestNamedChildEvidence,
    },
    GuestQueue {
        guest_queue: GuestQueueEvidence,
    },
    Redeploy {
        redeploy: RedeployCut,
    },
}

#[derive(Debug, Serialize)]
struct Event {
    sequence: u64,
    kind: String,
    subjects: Vec<String>,
    #[serde(flatten)]
    evidence: Option<EventEvidence>,
}

#[derive(Serialize)]
struct Observations<'a> {
    format: u64,
    platform: Platform,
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

/// Evidence for every cell of one execution.
pub struct Execution {
    plan: Plan,
    cells: Vec<Evidence>,
}

impl Execution {
    /// Load the runner's plan for `case`. Returns `None` when no runner started
    /// this execution; a plan naming another case is an error.
    pub fn from_env(case: &str) -> Result<Option<Self>> {
        let Some(plan) = std::env::var_os(PLAN_ENV) else {
            return Ok(None);
        };
        let report =
            std::env::var_os(REPORT_ENV).context("primitive plan without a report root")?;
        Self::open(Path::new(&plan), Path::new(&report), case).map(Some)
    }

    /// Open every cell the plan at `plan` lists, resolving context paths and
    /// artifact prefixes against `report`.
    pub fn open(plan: &Path, report: &Path, case: &str) -> Result<Self> {
        let plan: Plan =
            serde_json::from_slice(&std::fs::read(plan).context("read the primitive plan")?)?;
        plan.validate(case)?;
        let (mut cells, mut names, mut prefixes) = (Vec::new(), BTreeSet::new(), BTreeSet::new());
        for path in &plan.cells {
            ensure!(
                report_relative(path),
                "cell context path {path} must be report-relative"
            );
            let context: RunContext = serde_json::from_slice(
                &std::fs::read(report.join(path))
                    .with_context(|| format!("read the run context {path}"))?,
            )?;
            ensure!(
                context.platform == plan.platform
                    && context.source_revision == plan.source_revision
                    && context.binaries == plan.binaries
                    && context.processes == plan.processes,
                "run context {path} differs from its execution plan"
            );
            ensure!(
                names.insert(context.cell.clone())
                    && prefixes.insert(context.artifact_prefix.clone()),
                "execution plan repeats cell {} or its artifact prefix",
                context.cell
            );
            let directory = report.join(&context.artifact_prefix);
            cells.push(Evidence::open(context, case, directory)?);
        }
        Ok(Self { plan, cells })
    }

    pub fn plan(&self) -> &Plan {
        &self.plan
    }

    pub fn cells(&self) -> &[Evidence] {
        &self.cells
    }

    pub fn cells_mut(&mut self) -> &mut [Evidence] {
        &mut self.cells
    }

    /// Append one fault the execution caused to every cell, in order.
    pub fn event(&mut self, kind: &str, subjects: &[&str]) -> Result<()> {
        self.cells
            .iter_mut()
            .try_for_each(|cell| cell.event(kind, subjects))
    }

    /// Write every cell's artifacts and return their provenance without
    /// printing it. Fails if any cell's ledger or fault schedule is incomplete.
    pub fn seal(self) -> Result<Vec<Marker>> {
        self.cells.into_iter().map(Evidence::seal).collect()
    }

    /// Seal every cell, then print one marker per cell. A cell that cannot
    /// seal fails the execution before any marker is printed.
    pub fn finish(self) -> Result<Vec<Marker>> {
        let markers = self.seal()?;
        let mut lines = String::new();
        for marker in &markers {
            lines.push_str(&marker.line()?);
            lines.push('\n');
        }
        // The verifier reads these exact lines from the test's own output.
        std::io::Write::write_all(&mut std::io::stdout(), lines.as_bytes())?;
        Ok(markers)
    }
}

/// Evidence for one cell named by the runner's context.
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
            replacement: None,
        });
        Ok(())
    }

    /// Attach the three quorum membership observations to their group history.
    pub(super) fn replacement(&mut self, proof: &Replacement) -> Result<()> {
        let group = self
            .groups
            .iter_mut()
            .find(|group| group.history == proof.initial.history)
            .context("replacement without an observed group")?;
        ensure!(group.replacement.is_none(), "duplicate group replacement");
        group.replacement = Some(proof.clone());
        Ok(())
    }

    /// Append one fault the run actually caused or observed, in order.
    pub fn event(&mut self, kind: &str, subjects: &[&str]) -> Result<()> {
        self.event_with_evidence(kind, subjects, None)
    }

    pub(super) fn event_with_evidence(
        &mut self,
        kind: &str,
        subjects: &[&str],
        evidence: Option<EventEvidence>,
    ) -> Result<()> {
        ensure!(!subjects.is_empty(), "fault event without subjects");
        self.events.push(Event {
            sequence: self.events.len() as u64 + 1,
            kind: kind.to_owned(),
            subjects: subjects
                .iter()
                .map(|subject| (*subject).to_owned())
                .collect(),
            evidence,
        });
        Ok(())
    }

    /// Write the artifacts and return their provenance without printing it;
    /// [`Execution::finish`] prints every cell's marker.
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
            platform: c.platform,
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

/// The reviewed inventory at this source, compiled into the test executable:
/// on the Docker platform it runs outside any repository checkout.
pub const INVENTORY: &[u8] =
    include_bytes!("../../../../docs/design/multi-raft/cell-groups/primitive-inventory.json");

/// Public symbols of one entry in the reviewed inventory at this source.
pub fn inventory_symbols(entry: &str) -> Result<BTreeSet<String>> {
    let inventory: serde_json::Value = serde_json::from_slice(INVENTORY)?;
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

pub(super) fn is_sha256(value: &str) -> bool {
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
