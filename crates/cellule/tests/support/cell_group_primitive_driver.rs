// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! CG-17 case orchestration over family drivers.
//!
//! A case function opens the runner's plan, connects to the deployment the
//! runner started, verifies its groups and occupancy, lets each family driver
//! run the scenario on every public path, and records each cell's ledger,
//! groups and faults. Without a plan it only checks that each driver covers
//! every public symbol of the entries it serves, and emits nothing.
// Runner-owned host paths and the test process's own clock, outside every
// node's execution domain.
#![allow(clippy::disallowed_methods)]
use super::{
    evidence, primitive_docker_lab, primitive_leader, primitive_operator::Operator,
    primitive_replacement, primitive_sql,
};
use anyhow::{ensure, Context as _, Result};
use futures_util::future::BoxFuture;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

/// How a driver's request reaches the application code under test.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Path {
    /// A canonical command to a registered Raft cell, through command ingress.
    Sdk,
    /// A native fetch handler on the public listener.
    Native,
    /// An `AxumApplication` handler on the same listener.
    Axum,
    /// The peer-authenticated operator entrance on the node listener.
    Admin,
}

impl Path {
    pub const APPLICATION: [Self; 3] = [Self::Sdk, Self::Native, Self::Axum];

    pub fn name(self) -> &'static str {
        match self {
            Self::Sdk => "sdk",
            Self::Native => "native",
            Self::Axum => "axum",
            Self::Admin => "admin",
        }
    }

    pub fn parse(name: &str) -> Result<Self> {
        Self::APPLICATION
            .into_iter()
            .chain([Self::Admin])
            .find(|path| path.name() == name)
            .with_context(|| format!("no driver path {name}"))
    }
}

/// Steps around a reply loss, with an optional physical fault between them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    /// Create resources and run every symbol's baseline operation.
    Baseline,
    /// Lose a committed reply. The leader scenario supplies the serving slot.
    LoseReplies { leader: Option<usize> },
    /// Observe refusal before either of the unavailable voters returns.
    Minority { survivor: usize },
    /// Reconcile the original identity. After replacement, use the joined voter.
    Reconcile { joined: Option<usize> },
}

/// One ledger record, before it is written into its cell.
#[derive(Clone, Debug)]
pub struct Record {
    pub symbol: &'static str,
    pub identity: String,
    pub expected: evidence::Outcome,
    pub observed: evidence::Outcome,
    pub proof: String,
    pub duplicate_commits: u64,
}

/// Faults in execution order. Process controls affect all public paths.
#[derive(Default)]
pub struct Faults {
    events: Vec<Fault>,
}

struct Fault {
    path: Option<Path>,
    kind: &'static str,
    subjects: Vec<String>,
    evidence: Option<evidence::EventEvidence>,
}

impl Faults {
    /// Write the physical events and those of `path` into one cell, in order.
    pub(super) fn write(&self, cell: &mut evidence::Evidence, path: Path) -> Result<()> {
        for event in self
            .events
            .iter()
            .filter(|event| event.path.is_none_or(|other| other == path))
        {
            let subjects: Vec<_> = event.subjects.iter().map(String::as_str).collect();
            cell.event_with_evidence(event.kind, &subjects, event.evidence.clone())?;
        }
        Ok(())
    }

    pub fn push(&mut self, path: Path, kind: &'static str, subject: &str) {
        self.events.push(Fault {
            path: Some(path),
            kind,
            subjects: vec![subject.to_owned()],
            evidence: None,
        });
    }

    pub(super) fn physical(&mut self, kind: &'static str, subjects: &[&Slot]) {
        self.events.push(Fault {
            path: None,
            kind,
            subjects: subjects.iter().map(|slot| slot.process.clone()).collect(),
            evidence: None,
        });
    }

    pub(super) fn clock(&mut self, slot: &Slot, cut: evidence::ClockCut) {
        let kind = if cut.offset_after_ms > cut.offset_before_ms {
            "clock-forward"
        } else {
            "clock-backward"
        };
        self.events.push(Fault {
            path: None,
            kind,
            subjects: vec![slot.process.clone()],
            evidence: Some(evidence::EventEvidence::Clock { clock: cut }),
        });
    }

    /// The successor deployment every original voter activated, attached to
    /// every cell because the runner restarted all three.
    pub(super) fn redeploy(&mut self, cut: evidence::RedeployCut) {
        self.events.push(Fault {
            path: None,
            kind: "successor-selected",
            subjects: cut
                .voters
                .iter()
                .map(|voter| voter.process.clone())
                .collect(),
            evidence: Some(evidence::EventEvidence::Redeploy { redeploy: cut }),
        });
    }

    pub(super) fn kv_ttl(
        &mut self,
        path: Path,
        kind: &'static str,
        key: &str,
        kv_ttl: evidence::KvTtlReadback,
    ) {
        self.events.push(Fault {
            path: Some(path),
            kind,
            subjects: vec![key.to_owned()],
            evidence: Some(evidence::EventEvidence::KvTtl { kv_ttl }),
        });
    }
}

pub trait FamilyDriver: Send {
    /// The inventory entries this driver serves.
    fn entries(&self) -> &'static [&'static str];

    /// Each public symbol the driver exercises, with the paths that do so.
    fn coverage(&self) -> Vec<(&'static str, Vec<Path>)>;

    /// Create the driver's resource cells.
    fn prepare<'a>(&'a mut self, deployment: &'a Deployment) -> BoxFuture<'a, Result<()>>;

    fn phase<'a>(
        &'a mut self,
        phase: Phase,
        deployment: &'a Deployment,
        faults: &'a mut Faults,
    ) -> BoxFuture<'a, Result<()>>;

    fn hold_child<'a>(
        &'a mut self,
        _deployment: &'a Deployment,
        _leader: usize,
        _faults: &'a mut Faults,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn recover_child<'a>(
        &'a mut self,
        _deployment: &'a Deployment,
        _leader: usize,
        _faults: &'a mut Faults,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn lifecycle<'a>(
        &'a mut self,
        _scenario: &'a str,
        _plan: &'a evidence::Plan,
        _deployment: &'a Deployment,
        _faults: &'a mut Faults,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { anyhow::bail!("no lifecycle driver for this entry") })
    }

    fn clock<'a>(
        &'a mut self,
        _plan: &'a evidence::Plan,
        _deployment: &'a Deployment,
        _faults: &'a mut Faults,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { anyhow::bail!("this family has no durable clock driver") })
    }

    fn verify_retry_recovery<'a>(
        &'a mut self,
        _plan: &'a evidence::Plan,
        _deployment: &'a Deployment,
        _faults: &'a mut Faults,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Ok(()) })
    }

    /// The records for one cell's public path.
    fn records(&mut self, path: Path) -> Result<Vec<Record>>;
}

/// Refuse a driver whose coverage misses a public symbol of its entries, on
/// any of the entries' public paths.
pub fn check_coverage(driver: &dyn FamilyDriver) -> Result<()> {
    let coverage = driver.coverage();
    for entry in driver.entries() {
        let symbols = evidence::inventory_symbols(entry)?;
        let paths = inventory_paths(entry)?;
        let covered: BTreeSet<_> = coverage
            .iter()
            .filter(|(_, covered)| paths.iter().all(|path| covered.contains(path)))
            .map(|(symbol, _)| (*symbol).to_owned())
            .collect();
        let missing: Vec<_> = symbols.difference(&covered).collect();
        ensure!(
            missing.is_empty(),
            "{entry} driver misses public symbols on some paths: {missing:?}"
        );
        let foreign: Vec<_> = covered.difference(&symbols).collect();
        ensure!(
            foreign.is_empty(),
            "{entry} driver claims symbols outside its entry: {foreign:?}"
        );
    }
    Ok(())
}

fn inventory_paths(entry: &str) -> Result<Vec<Path>> {
    let inventory: Value = serde_json::from_slice(evidence::INVENTORY)?;
    inventory["entries"]
        .as_array()
        .context("inventory entries")?
        .iter()
        .find(|candidate| candidate["id"] == entry)
        .with_context(|| format!("unknown inventory entry {entry}"))?["paths"]
        .as_array()
        .context("inventory entry paths")?
        .iter()
        .map(|path| Path::parse(path.as_str().context("path")?))
        .collect()
}

/// One voter slot of the deployment, as the runner's plan names it.
#[derive(Clone)]
pub struct Slot {
    pub index: usize,
    pub process: String,
    pub public: String,
    pub command: String,
    pub observation: String,
}

impl From<&evidence::Slot> for Slot {
    fn from(slot: &evidence::Slot) -> Self {
        Self {
            index: slot.slot as usize,
            process: slot.process.clone(),
            public: slot.endpoints.public.clone(),
            command: slot.endpoints.command.clone(),
            observation: slot.endpoints.observation.clone(),
        }
    }
}

/// The deployment an execution runs against, and its shared configuration.
pub struct Deployment {
    pub slots: Vec<Slot>,
    pub token: String,
    pub client: reqwest::Client,
    pub configuration: evidence::Configuration,
    pub execution: String,
    operator: Option<Operator>,
    pub(super) standby: Option<Slot>,
    pub(super) admin: Option<String>,
}

/// One replicated group as every voter observes it.
#[derive(Debug)]
pub struct ObservedGroup {
    pub history: String,
    pub voters: Vec<String>,
    pub cells: u64,
    pub(super) namespace: String,
    pub(super) leader_slot: usize,
    pub(super) term: u64,
    pub(super) membership_revision: u64,
    pub(super) members: BTreeMap<usize, u64>,
    caught_up: bool,
}

impl Deployment {
    pub(super) fn restored(&self) -> Result<Self> {
        ensure!(self.slots.len() == 6 && self.operator.is_none());
        Ok(Deployment {
            slots: self.slots[3..].to_vec(),
            token: self.token.clone(),
            client: self.client.clone(),
            configuration: self.configuration.clone(),
            execution: self.execution.clone(),
            operator: None,
            standby: None,
            admin: None,
        })
    }

    pub async fn enroll_probes(&self, timeout: Duration) -> Result<()> {
        let cells = self.configuration.occupancy;
        ensure!((1..=2).contains(&cells), "occupancy {cells} is not served");
        for cell in 0..cells {
            self.enroll_probe(&format!("p{cell}"), 0x30 + cell as u8, timeout)
                .await?;
        }
        Ok(())
    }

    pub(super) async fn enroll_probe(
        &self,
        name: &str,
        creation: u8,
        timeout: Duration,
    ) -> Result<()> {
        for attempt in 0..30 {
            let slot = &self.slots[attempt % 3];
            let response = self
                .client
                .post(format!("{}/enroll/{name}", slot.command))
                .bearer_auth(&self.token)
                .header("x-creation-id", hex::encode([creation; 16]))
                .header("x-command-timeout-ms", timeout.as_millis().to_string())
                .send()
                .await;
            match response {
                Ok(reply) if reply.status() == 200 => return Ok(()),
                Ok(_) => (),
                // No connection was established. Keep the same creation ID
                // and bounded attempt count while the next peer comes up.
                Err(error) if error.is_connect() && attempt < 29 => (),
                Err(error) => return Err(error.into()),
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        anyhow::bail!("probe cell {name} did not enroll");
    }

    pub(super) async fn open(
        execution: &evidence::Execution,
        leader: bool,
        use_operator: bool,
    ) -> Result<Self> {
        let plan = execution.plan();
        let token = evidence::read_runner_token()?.trim().to_owned();
        let mut slots: Vec<_> = plan.slots.iter().map(Slot::from).collect();
        slots.sort_by_key(|slot| slot.index);
        ensure!(
            slots.len()
                == (if execution
                    .cells()
                    .first()
                    .is_some_and(|c| c.context().scenario == "disaster")
                {
                    6
                } else if leader {
                    4
                } else {
                    3
                })
                && slots.iter().enumerate().all(|(n, slot)| slot.index == n)
                && plan
                    .slots
                    .iter()
                    .all(|slot| slot.role == if slot.slot < 3 { "voter" } else { "standby" }),
            "invalid initial voters or standby for the scenario"
        );
        let mut configurations = execution.cells().iter().map(|cell| cell.configuration());
        let first = configurations.next().context("execution without cells")?;
        let mut shared = first.clone();
        shared.path = String::new();
        for configuration in configurations {
            let mut other = configuration.clone();
            other.path = String::new();
            ensure!(
                other == shared,
                "an execution's cells must share every axis but the path"
            );
        }
        let operator = if use_operator {
            Some(Operator::open(plan).await?)
        } else {
            None
        };
        Ok(Self {
            slots,
            token,
            // One request per connection, so the relay sees one exchange.
            client: reqwest::Client::builder()
                .no_proxy()
                .pool_max_idle_per_host(0)
                .timeout(Duration::from_secs(45))
                .build()?,
            configuration: shared,
            execution: plan.execution.clone(),
            operator,
            standby: plan
                .slots
                .iter()
                .find(|slot| slot.role == "standby")
                .map(Slot::from),
            admin: plan
                .slots
                .iter()
                .find(|slot| slot.slot == 0)
                .and_then(|slot| slot.endpoints.admin.clone()),
        })
    }

    pub(super) fn operator(&self) -> Result<&Operator> {
        self.operator
            .as_ref()
            .context("execution has no signed operator access")
    }

    pub async fn get(&self, url: &str) -> Result<(u16, Value)> {
        let response = self.client.get(url).bearer_auth(&self.token).send().await?;
        let status = response.status().as_u16();
        Ok((status, response.json().await.unwrap_or(Value::Null)))
    }

    pub(super) async fn post(&self, url: &str, body: &Value) -> Result<(u16, Value)> {
        let response = self
            .client
            .post(url)
            .bearer_auth(&self.token)
            .json(body)
            .send()
            .await?;
        Ok((response.status().as_u16(), response.json().await?))
    }

    /// Observe every slot until each planned group has one ready leader in one term
    /// and every replica holds exactly `cells` cells.
    pub async fn groups(
        &self,
        namespaces: &[&str],
        cells: u64,
        timeout: Duration,
    ) -> Result<Vec<ObservedGroup>> {
        let deadline = Instant::now() + timeout;
        let slots: Vec<_> = self.slots[..3].iter().collect();
        loop {
            let mut observed = Vec::new();
            for slot in &self.slots[..3] {
                let (status, body) = self.get(&slot.observation).await?;
                ensure!(
                    status == 200,
                    "slot {} observation: {status} {body}",
                    slot.index
                );
                ensure!(
                    body["slot"] == slot.index
                        && body["deployment"]["mode"] == self.configuration.namespace
                        && body["deployment"]["image"] == self.configuration.image
                        && body["deployment"]["minimum"] == self.configuration.minimum,
                    "slot {} serves another deployment: {body}",
                    slot.index
                );
                observed.push(body);
            }
            if let Some(groups) = settled(&observed, &slots, namespaces, cells)? {
                return Ok(groups);
            }
            ensure!(
                Instant::now() < deadline,
                "groups did not settle at {cells} cells per group: {observed:?}"
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    /// Co-locate both groups' leaders away from the fleet operator at slot 0.
    /// Accepting a handoff does not establish that the target won the election.
    async fn align_leaders(
        &self,
        initial: &[ObservedGroup],
    ) -> Result<(usize, Vec<ObservedGroup>)> {
        let target = if initial.iter().all(|group| group.leader_slot == 1) {
            2
        } else {
            1
        };
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            ensure!(
                !remaining.is_zero(),
                "both groups must elect slot {target} before the cut"
            );
            let groups = self
                .groups(&["probe", "sql"], self.configuration.occupancy, remaining)
                .await?;
            require_same_groups(initial, &groups)?;
            let Some(group) = groups.iter().find(|group| group.leader_slot != target) else {
                return Ok((target, groups));
            };
            self.handoff(group, target, remaining).await?;
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    /// Ask `group`'s leader to hand leadership to the voter at `target`. A
    /// refused or accepted handoff proves no election; callers observe again.
    pub(super) async fn handoff(
        &self,
        group: &ObservedGroup,
        target: usize,
        remaining: Duration,
    ) -> Result<()> {
        let target_member = *group
            .members
            .get(&target)
            .context("target member is missing")?;
        let base = &self.slots[group.leader_slot].command;
        let response = self
            .client
            .post(format!("{base}/transfer/{}", group.namespace))
            .bearer_auth(&self.token)
            .timeout(remaining.min(Duration::from_secs(6)))
            .json(&json!({
                "member": target_member,
                "term": group.term,
                "revision": group.membership_revision,
            }))
            .send()
            .await?;
        let status = response.status().as_u16();
        let reply: Value = response.json().await?;
        match status {
            202 => ensure!(
                reply["member"] == target_member,
                "handoff accepted another voter"
            ),
            409 | 503 => ensure!(
                reply["failure"].is_string(),
                "unexpected handoff reply: {reply}"
            ),
            _ => anyhow::bail!(
                "leadership handoff on {} returned {status}: {reply}",
                group.history
            ),
        }
        Ok(())
    }

    /// Both survivors must agree, then catch the follower up to their leader's
    /// observed commit index. An HTTP response alone proves no replicated state.
    async fn caught_up(&self, stopped: Option<usize>) -> Result<Vec<ObservedGroup>> {
        let slots: Vec<_> = self
            .slots
            .iter()
            .filter(|slot| slot.index < 3 && Some(slot.index) != stopped)
            .collect();
        self.caught_up_on(&slots).await
    }

    pub(super) async fn caught_up_on(&self, slots: &[&Slot]) -> Result<Vec<ObservedGroup>> {
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            let mut observed = Vec::new();
            for slot in slots {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if let Ok(Ok((200, body))) =
                    tokio::time::timeout(remaining, self.get(&slot.observation)).await
                {
                    ensure!(
                        body["slot"] == slot.index,
                        "unexpected voter at slot {}",
                        slot.index
                    );
                    observed.push(body);
                }
            }
            if observed.len() == slots.len() {
                if let Some(groups) = settled(
                    &observed,
                    slots,
                    &["probe", "sql"],
                    self.configuration.occupancy,
                )? {
                    if groups.iter().all(|group| group.caught_up) {
                        return Ok(groups);
                    }
                }
            }
            ensure!(
                Instant::now() < deadline,
                "voters have not caught up: {observed:?}"
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
}

/// Exercise the pre-replacement steps on a runner-owned deployment without
/// minting evidence for the full leader scenario.
pub(super) async fn probe_leader(case: &str, replace: bool) -> Result<()> {
    let mut sql = primitive_sql::SqlBinding::default();
    check_coverage(&sql)?;
    let Some(execution) = evidence::Execution::from_env(case)? else {
        return Ok(());
    };
    ensure!(
        execution.cells().iter().all(|cell| {
            cell.context().scenario == "leader" && cell.context().entry == "sql-binding"
        }),
        "the minority probe requires SQL leader cells"
    );
    let deployment = Deployment::open(&execution, replace, false).await?;
    ensure!(
        !replace || deployment.configuration.namespace == "managed",
        "the replacement probe requires a managed namespace"
    );
    let lab = primitive_docker_lab::Lab::new(execution.plan())?;
    sql.prepare(&deployment).await?;
    sql.phase(Phase::Baseline, &deployment, &mut Faults::default())
        .await?;
    let initial = deployment
        .groups(
            &["probe", "sql"],
            deployment.configuration.occupancy,
            Duration::from_secs(60),
        )
        .await?;
    let (leader, aligned) = deployment.align_leaders(&initial).await?;
    let follower = if leader == 1 { 2 } else { 1 };
    lab.act(leader, primitive_docker_lab::Action::Kill).await?;
    lab.act(follower, primitive_docker_lab::Action::Disconnect)
        .await?;
    sql.assert_minority_refuses(&deployment, 0).await?;
    lab.act(follower, primitive_docker_lab::Action::Connect)
        .await?;
    let caught_up = deployment.caught_up(Some(leader)).await?;
    require_same_groups(&aligned, &caught_up)?;
    ensure!(
        aligned
            .iter()
            .zip(&caught_up)
            .all(|(before, after)| after.term > before.term),
        "every group needs a successor term after physical leader loss"
    );
    sql.assert_recovered_state(&deployment, follower).await?;
    if replace {
        primitive_replacement::replace(&deployment, &lab, leader, follower, &caught_up).await?;
        sql.assert_recovered_state(&deployment, leader).await?;
        eprintln!("managed SQL replacement preserved both groups and their original state");
        return Ok(());
    }
    lab.act(leader, primitive_docker_lab::Action::Start).await?;
    require_same_groups(&aligned, &deployment.caught_up(None).await?)?;
    sql.assert_recovered_state(&deployment, leader).await?;
    eprintln!("SQL probe observed minority refusal on all paths and recovered the original state after catch-up");
    Ok(())
}

fn require_same_groups(before: &[ObservedGroup], after: &[ObservedGroup]) -> Result<()> {
    ensure!(
        before
            .iter()
            .map(|group| (&group.history, group.membership_revision))
            .eq(after
                .iter()
                .map(|group| (&group.history, group.membership_revision))),
        "the fault probe changed the original group histories or membership"
    );
    Ok(())
}

/// Every group with one agreed ready leader and `cells` cells on each replica.
fn settled(
    observed: &[Value],
    slots: &[&Slot],
    namespaces: &[&str],
    cells: u64,
) -> Result<Option<Vec<ObservedGroup>>> {
    let mut histories: BTreeMap<String, Vec<&Value>> = BTreeMap::new();
    for body in observed {
        for group in body["groups"].as_array().context("observed groups")? {
            let history = format!(
                "{}/{}/{}",
                group["namespace"].as_str().context("namespace")?,
                group["group"].as_str().context("group")?,
                group["incarnation"].as_str().context("incarnation")?
            );
            histories.entry(history).or_default().push(group);
        }
    }
    let seen: BTreeSet<_> = histories
        .keys()
        .filter_map(|history| history.split_once('/').map(|(name, _)| name))
        .collect();
    ensure!(
        histories.len() == namespaces.len() && seen == namespaces.iter().copied().collect(),
        "expected groups {namespaces:?}: {histories:?}"
    );
    let mut groups = Vec::new();
    for (history, replicas) in histories {
        ensure!(replicas.len() == slots.len(), "{history} lacks a replica");
        let leader = &replicas[0]["leader"];
        let leaders = replicas
            .iter()
            .filter(|replica| replica["leader"] == *leader && replica["member"] == *leader)
            .count();
        let agreed = !leader.is_null()
            && leaders == 1
            && replicas.iter().all(|replica| {
                replica["leader"] == *leader
                    && replica["term"] == replicas[0]["term"]
                    && replica["membership_revision"] == replicas[0]["membership_revision"]
                    && replica["cells"] == cells
                    && (replica["member"] != *leader || replica["ready"] == true)
            });
        if !agreed {
            return Ok(None);
        }
        let leader_index = replicas
            .iter()
            .position(|replica| replica["member"] == *leader)
            .context("no local observation of the agreed leader")?;
        let leader = replicas[leader_index];
        let committed = leader["committed"]
            .as_u64()
            .context("leader commit index")?;
        let members = slots
            .iter()
            .zip(&replicas)
            .map(|(slot, replica)| {
                Ok((
                    slot.index,
                    replica["member"].as_u64().context("voter member ID")?,
                ))
            })
            .collect::<Result<_>>()?;
        groups.push(ObservedGroup {
            history,
            voters: slots.iter().map(|slot| slot.process.clone()).collect(),
            cells,
            namespace: leader["namespace"]
                .as_str()
                .context("leader namespace")?
                .to_owned(),
            leader_slot: slots[leader_index].index,
            term: leader["term"].as_u64().context("leader term")?,
            membership_revision: leader["membership_revision"]
                .as_u64()
                .context("membership revision")?,
            members,
            caught_up: replicas.iter().all(|replica| {
                replica["applied"]
                    .as_u64()
                    .is_some_and(|applied| applied >= committed)
            }),
        });
    }
    Ok(Some(groups))
}

/// Run one case over its family drivers.
pub async fn run_case(case: &str, drivers: Vec<Box<dyn FamilyDriver>>) -> Result<()> {
    run_execution(case, drivers, evidence::Execution::from_env(case)?).await
}

pub(super) async fn run_execution(
    case: &str,
    mut drivers: Vec<Box<dyn FamilyDriver>>,
    execution: Option<evidence::Execution>,
) -> Result<()> {
    let Some(mut execution) = execution else {
        // Not evidence: no marker is printed.
        for driver in &drivers {
            check_coverage(driver.as_ref())?;
        }
        return Ok(());
    };
    let entries: BTreeSet<_> = execution
        .cells()
        .iter()
        .map(|cell| cell.context().entry.clone())
        .collect();
    let served: BTreeSet<_> = drivers
        .iter()
        .flat_map(|driver| driver.entries().iter().map(|entry| (*entry).to_owned()))
        .collect();
    let unserved: Vec<_> = entries.difference(&served).collect();
    ensure!(
        unserved.is_empty(),
        "the plan names entries with no driver in {case}: {unserved:?}"
    );
    let scenario = execution.cells()[0].context().scenario.clone();
    ensure!(
        (matches!(scenario.as_str(), "retry" | "leader" | "clock")
            || (matches!(
                scenario.as_str(),
                "bounds"
                    | "compatibility"
                    | "callback"
                    | "nested"
                    | "shutdown"
                    | "redeploy"
                    | "movement"
                    | "disaster"
                    | "due-work"
                    | "archive"
            ) && entries.len() == 1
                && entries.contains("cell-queue")))
            && execution
                .cells()
                .iter()
                .all(|cell| cell.context().scenario == scenario),
        "expected a single deployed scenario"
    );
    drivers.retain(|driver| {
        driver
            .entries()
            .iter()
            .any(|entry| entries.contains(*entry))
    });
    for driver in &drivers {
        check_coverage(driver.as_ref())?;
    }
    let leader = scenario == "leader";
    // The Queue drivers read leases and dead letters, and the catalog driver
    // reads EventStream catalogs, through the signed operator.
    let use_operator = entries.contains("kv-operator-revisions")
        || entries.contains("queue")
        || entries.contains("event-catalog");
    let deployment =
        Deployment::open(&execution, leader || scenario == "movement", use_operator).await?;
    let mut faults = Faults::default();
    for driver in &mut drivers {
        driver.prepare(&deployment).await?;
    }
    // Occupancy is verified by observation before any scenario step.
    let namespaces: &[&str] = if entries.contains("queue") {
        &["probe", "queue", "dlq"]
    } else if entries.contains("outbox-inbox")
        || entries.contains("cell-queue")
        || entries.contains("cell-kv-sql")
        || entries.contains("cell-storage")
        || entries.contains("cell-event-log")
        || entries.contains("event-stream")
        || entries.contains("event-catalog")
    {
        &["probe", "events", "catalog"]
    } else if entries.contains("sql-binding") {
        &["probe", "sql"]
    } else {
        &["probe", "kv"]
    };
    let groups = deployment
        .groups(
            namespaces,
            deployment.configuration.occupancy,
            Duration::from_secs(60),
        )
        .await?;
    phase(&mut drivers, Phase::Baseline, &deployment, &mut faults).await?;
    let replacements = if leader {
        primitive_leader::run(
            execution.plan(),
            &deployment,
            namespaces,
            &mut drivers,
            &mut faults,
        )
        .await?
    } else if matches!(
        scenario.as_str(),
        "callback"
            | "nested"
            | "shutdown"
            | "redeploy"
            | "due-work"
            | "archive"
            | "movement"
            | "disaster"
    ) {
        for driver in &mut drivers {
            driver
                .lifecycle(&scenario, execution.plan(), &deployment, &mut faults)
                .await?;
        }
        Vec::new()
    } else if scenario == "clock" {
        for driver in &mut drivers {
            driver
                .clock(execution.plan(), &deployment, &mut faults)
                .await?;
        }
        Vec::new()
    } else {
        phase(
            &mut drivers,
            Phase::LoseReplies { leader: None },
            &deployment,
            &mut faults,
        )
        .await?;
        phase(
            &mut drivers,
            Phase::Reconcile { joined: None },
            &deployment,
            &mut faults,
        )
        .await?;
        for driver in &mut drivers {
            driver
                .verify_retry_recovery(execution.plan(), &deployment, &mut faults)
                .await?;
        }
        Vec::new()
    };
    for cell in execution.cells_mut() {
        for group in &groups {
            let voters: Vec<_> = group.voters.iter().map(String::as_str).collect();
            cell.group(&group.history, &voters, group.cells)?;
        }
        for replacement in &replacements {
            cell.replacement(replacement)?;
        }
        let path = Path::parse(&cell.configuration().path)?;
        faults.write(cell, path)?;
        let entry = cell.context().entry.clone();
        let driver = drivers
            .iter_mut()
            .find(|driver| driver.entries().contains(&entry.as_str()))
            .context("cell without a driver")?;
        for record in driver.records(path)? {
            cell.record(
                record.symbol,
                &record.identity,
                record.expected,
                record.observed,
                &record.proof,
                record.duplicate_commits,
            )?;
        }
    }
    execution.finish()?;
    Ok(())
}

pub(super) async fn phase(
    drivers: &mut [Box<dyn FamilyDriver>],
    phase: Phase,
    deployment: &Deployment,
    faults: &mut Faults,
) -> Result<()> {
    for driver in drivers {
        driver.phase(phase, deployment, faults).await?;
    }
    Ok(())
}
