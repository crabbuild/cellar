// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Activation-owned child cells using the ordinary host turn and stream gates.
//! Pass the current event context to every operation, including operations on
//! handles retained by a constructor. Startup callbacks run once, on first use.

use super::concurrency::{CallTask, Cancellation};
use super::*;
use crate::host_facets::{self, FacetHost, FacetStart};
use crate::host_gates::{await_egress_gate, egress_gate_request, EgressGate};
use crate::http_streams::RequestBodyGuard;
use crate::storage::{facet_incarnations, StorageIdentity};
use cellule_native::clone::{encode, Object, StructuredValue, Value};
use futures_util::FutureExt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Weak;
use tokio::sync::watch;

#[path = "facets_shared.rs"]
mod shared;
pub(crate) use shared::{
    deliver_alarm as deliver_shared_alarm, FactoryMap, Owner as SharedOwner, State as SharedState,
};

/// An exported cell class and its copied startup properties. A class with a
/// storage migration must be addressed through its namespace instead.
#[derive(Clone)]
pub struct Class {
    name: String,
    slot: Weak<crate::pool::Slot>,
    props: Arc<Vec<u8>>,
    loaded: Option<super::loader::Worker>,
    service: Option<Weak<dyn host_facets::FacetService>>,
    props_limit: usize,
    shared: Option<shared::FactoryToken>,
}

impl Class {
    pub(crate) fn loaded(worker: super::loader::Worker, name: String) -> Self {
        let props_limit = worker.props_limit();
        Self {
            name,
            props_limit,
            slot: Weak::new(),
            props: Arc::new(Vec::new()),
            loaded: Some(worker),
            service: None,
            shared: None,
        }
    }

    pub fn with_props(&self, props: &StructuredValue) -> Result<Self> {
        // Loaded entrypoints/classes accept every clonable value. The local
        // ctx.exports specialization below retains its object-only contract.
        if self.loaded.is_some() {
            return Ok(Self {
                props: Arc::new(super::loader::props_bytes(props, self.props_limit)?),
                ..self.clone()
            });
        }
        let default_props;
        let props = if props.root == Value::Undefined {
            default_props = StructuredValue::from_json(serde_json::json!({}))?;
            &default_props
        } else {
            anyhow::ensure!(
                matches!(props.root, Value::Reference(_)),
                "DurableObjectClass props must be an object."
            );
            props
        };
        let bytes = super::loader::props_bytes(props, self.props_limit)?;
        Ok(Self {
            props: Arc::new(bytes),
            ..self.clone()
        })
    }

    fn host(&self, caller: &Weak<crate::pool::Slot>) -> Result<FacetHost> {
        if let Some(worker) = &self.loaded {
            return Ok(match worker.capture()? {
                Some(state) => FacetHost::Loaded(state),
                None => FacetHost::NativeLoaded(worker.clone()),
            });
        }
        let service = self
            .service
            .as_ref()
            .and_then(Weak::upgrade)
            .ok_or_else(|| anyhow!("facet class execution domain has retired"))?;
        host_facets::check_facet_service(&service).map_err(anyhow::Error::msg)?;
        let slot = self
            .slot
            .upgrade()
            .ok_or_else(|| anyhow!("facet class worker has retired"))?;
        Ok(if Weak::ptr_eq(caller, &self.slot) {
            FacetHost::Own(slot)
        } else {
            FacetHost::Referenced(slot)
        })
    }
}

pub struct Startup {
    pub class: Class,
    /// A cloned literal string or `[class, id, name]` Durable Object ID tuple.
    /// Omission inherits the parent's identity, including its name and kind.
    pub id: Option<StructuredValue>,
}

impl Startup {
    pub fn new(class: Class) -> Self {
        Self { class, id: None }
    }
}

/// The original structured reason supplied to `Facets::abort`.
#[derive(Clone, Debug)]
pub struct AbortError {
    pub reason: Arc<StructuredValue>,
}

impl std::fmt::Display for AbortError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.reason.root {
            Value::String(text) => f.write_str(&String::from_utf16_lossy(text)),
            _ => f.write_str("Durable Object facet was aborted"),
        }
    }
}

impl std::error::Error for AbortError {}

/// A shared startup or lifecycle failure, with its original Rust error and
/// source chain retained across callers rather than reduced to its message.
#[derive(Clone, Debug)]
pub struct CompletionError {
    pub cause: Arc<anyhow::Error>,
}

impl std::fmt::Display for CompletionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.cause, f)
    }
}

impl std::error::Error for CompletionError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.cause.as_ref().as_ref())
    }
}

fn completion_error(cause: Arc<anyhow::Error>) -> anyhow::Error {
    CompletionError { cause }.into()
}

#[derive(Clone)]
struct Completion<T: Clone> {
    receiver: watch::Receiver<Option<std::result::Result<T, Arc<anyhow::Error>>>>,
}

impl<T: Clone> Completion<T> {
    async fn wait(mut self) -> std::result::Result<T, Arc<anyhow::Error>> {
        loop {
            if let Some(value) = self.receiver.borrow().clone() {
                return value;
            }
            if self.receiver.changed().await.is_err() {
                return Err(Arc::new(anyhow!(
                    "facet startup event retired before completion"
                )));
            }
        }
    }
}

type Callback = Box<dyn FnOnce(Context) -> HandlerFuture<Startup> + Send>;

struct Started {
    class: Class,
    id: Vec<u8>,
}

struct Starting {
    callback: Option<Callback>,
    completion: Option<Completion<Arc<Started>>>,
}

struct Record {
    storage_name: String,
    /// What the latest deletion of the name recorded, if it was ever deleted.
    incarnation: Option<String>,
    name: String,
    owner: String,
    aborted: Mutex<Option<Arc<StructuredValue>>>,
    /// Set with `aborted`, for the host, which must not open this record's
    /// database once its replacement can.
    closed: Arc<AtomicBool>,
    starting: Mutex<Starting>,
    barrier: Option<Barrier>,
}

/// The latest stop or deletion of a name. The name's next facet waits for it.
#[derive(Clone)]
struct Barrier {
    serial: u64,
    end: Completion<()>,
    /// The parent recorded this deletion, so the next facet has a place of its
    /// own, and rows that the deletion failed to erase are not in its way.
    recorded: bool,
}

impl Barrier {
    async fn pass(self) -> Result<()> {
        match self.end.wait().await {
            Err(failure) if !self.recorded => Err(completion_error(failure)),
            _ => Ok(()),
        }
    }
}

#[derive(Default)]
struct Entries {
    running: HashMap<String, Arc<Record>>,
    barriers: HashMap<String, Barrier>,
    next: u64,
}

pub(crate) struct State {
    source_generation: u64,
    activation: Weak<Activation>,
    slot: Weak<crate::pool::Slot>,
    scope: String,
    owner: u64,
    entries: Mutex<Entries>,
}

/// One manager per cell activation, shared by its events and constructor.
#[derive(Clone)]
pub struct Facets(FacetManager);

#[derive(Clone)]
enum FacetManager {
    Fleet(Arc<State>),
    Shared(shared::Manager),
}

#[derive(Clone)]
pub struct Facet {
    inner: FacetHandle,
}

#[derive(Clone)]
enum FacetHandle {
    Fleet(FleetFacet),
    Shared(shared::Handle),
}

#[derive(Clone)]
struct FleetFacet {
    state: Arc<State>,
    record: Arc<Record>,
}

impl Context {
    pub fn exported_cell_class(&self, name: &str) -> Result<Class> {
        if self.raft_storage.is_some() {
            return shared::exported(self, name);
        }
        self.check_turn()?;
        anyhow::ensure!(
            !self
                .worker_config
                .do_classes
                .iter()
                .any(|class| class == name),
            "a class with a storage migration cannot supply a facet"
        );
        anyhow::ensure!(
            self.worker_config
                .native_application
                .as_ref()
                .is_some_and(|application| application.supports_cell(name)),
            "no native cell class named {name}"
        );
        let slot = crate::pool::current_slot()
            .ok_or_else(|| anyhow!("facet class: no worker runs this turn"))?;
        Ok(Class {
            name: name.into(),
            slot: Arc::downgrade(&slot),
            props: Arc::new(super::loader::props_bytes(
                &StructuredValue::from_json(serde_json::json!({}))?,
                self.io.host_services().loader_policy().max_props_bytes,
            )?),
            loaded: None,
            service: Some(Arc::downgrade(&self.io.host_services().facets())),
            props_limit: self.io.host_services().loader_policy().max_props_bytes,
            shared: None,
        })
    }

    pub fn facets(&self) -> Result<Facets> {
        if self.raft_storage.is_some() {
            return Ok(Facets(FacetManager::Shared(shared::Manager::new(self)?)));
        }
        self.check_turn()?;
        let activation =
            self.io.native_activation.as_ref().ok_or_else(|| {
                anyhow!("facets are available only inside a Durable Object event")
            })?;
        let slot = crate::pool::current_slot()
            .ok_or_else(|| anyhow!("facets: no worker runs this turn"))?;
        let mut stored = activation.resources.facets.lock().unwrap();
        Ok(Facets(FacetManager::Fleet(
            stored
                .get_or_insert_with(|| {
                    Arc::new(State {
                        source_generation: self.io.source_generation,
                        activation: Arc::downgrade(activation),
                        slot: Arc::downgrade(&slot),
                        scope: activation.scope.clone(),
                        owner: self.io.host_services().facets().next_manager(),
                        entries: Mutex::new(Entries::default()),
                    })
                })
                .clone(),
        )))
    }
}

impl State {
    fn check(&self, context: &Context) -> Result<Arc<Activation>> {
        context.check_turn()?;
        let activation = self
            .activation
            .upgrade()
            .ok_or_else(|| anyhow!("facet manager activation has retired"))?;
        anyhow::ensure!(
            context
                .io
                .native_activation
                .as_ref()
                .is_some_and(|current| Arc::ptr_eq(current, &activation)),
            "facet handle belongs to another cell activation"
        );
        anyhow::ensure!(
            self.source_generation
                == activation
                    .resources
                    .source_generation
                    .load(Ordering::Acquire),
            "facet manager belongs to a retired source incarnation"
        );
        Ok(activation)
    }
}

impl State {
    fn storage_name(&self, context: &Context, name: &str) -> Result<String> {
        if context.facet().is_some() || self.source_generation == 0 {
            return Ok(name.into());
        }
        let rows = context.storage()?.system_sql(
            "SELECT incarnation FROM __sys_event_source WHERE singleton=1",
            &[],
        )?;
        let incarnation = match rows.first().and_then(|row| row.get("incarnation")) {
            Some(super::storage::SqlValue::Text(value)) => value,
            _ => return Err(anyhow!("recreated source lacks its durable incarnation")),
        };
        use sha2::Digest;
        let encoded = serde_json::to_vec(&("source-facet-v1", incarnation, name))?;
        Ok(format!(
            "source-{}",
            hex::encode(sha2::Sha256::digest(encoded))
        ))
    }
}

fn valid_name(name: &str) -> Result<()> {
    anyhow::ensure!(
        name.len() <= 256,
        "Facet name is too long (max 256 characters)."
    );
    Ok(())
}

fn inherited_id(context: &Context) -> Result<StructuredValue> {
    if let Some(facet) = context.facet() {
        return Ok(facet.id.clone());
    }
    let identity = context
        .identity()
        .ok_or_else(|| anyhow!("facet parent has no identity"))?;
    let (_, id) = identity
        .scope
        .split_once(':')
        .ok_or_else(|| anyhow!("facet parent scope has no class"))?;
    Ok(StructuredValue {
        root: Value::Reference(0),
        objects: vec![Object::DenseArray {
            elements: vec![
                Value::from(identity.class.as_str()),
                Value::from(id),
                identity
                    .name
                    .as_deref()
                    .map(Value::from)
                    .unwrap_or(Value::Undefined),
            ],
            properties: Vec::new(),
        }],
    })
}

impl Record {
    /// Where the host keeps this facet: the parent and the name below it. A
    /// recreated facet lives in its incarnation, one level below its name, so
    /// one prefix still covers every database that the name ever had.
    fn place(&self, mut parent: StorageIdentity) -> (StorageIdentity, String) {
        match &self.incarnation {
            Some(incarnation) => {
                parent.facet_path.push(self.storage_name.clone());
                (parent, incarnation.clone())
            }
            None => (parent, self.storage_name.clone()),
        }
    }

    fn check(&self) -> Result<()> {
        if let Some(reason) = self.aborted.lock().unwrap().clone() {
            return Err(AbortError { reason }.into());
        }
        Ok(())
    }

    fn start(&self, context: &Context) -> Result<Completion<Arc<Started>>> {
        self.check()?;
        let mut starting = self.starting.lock().unwrap();
        if let Some(completion) = &starting.completion {
            return Ok(completion.clone());
        }
        let callback = starting
            .callback
            .take()
            .expect("facet callback is consumed once");
        let (sender, receiver) = watch::channel(None);
        let completion = Completion { receiver };
        starting.completion = Some(completion.clone());
        drop(starting);
        let barrier = self.barrier.clone();
        let callback_context = context.clone();
        context.wait_until(async move {
            let result = std::panic::AssertUnwindSafe(async move {
                if let Some(barrier) = barrier {
                    barrier.pass().await?;
                }
                callback_context.check_turn()?;
                let startup = callback(callback_context.clone()).await?;
                callback_context.check_turn()?;
                let id = startup.id.unwrap_or(inherited_id(&callback_context)?);
                Ok::<_, anyhow::Error>(Arc::new(Started {
                    class: startup.class,
                    id: encode(&id)?,
                }))
            })
            .catch_unwind()
            .await
            .unwrap_or_else(|panic| Err(crate::native_worker::panic_error(panic)))
            .map_err(Arc::new);
            sender.send_replace(Some(result));
            Ok(())
        })?;
        Ok(completion)
    }
}

impl Facets {
    pub fn get(
        &self,
        context: &Context,
        name: impl Into<String>,
        callback: impl FnOnce(Context) -> HandlerFuture<Startup> + Send + 'static,
    ) -> Result<Facet> {
        let name = name.into();
        valid_name(&name)?;
        match &self.0 {
            FacetManager::Fleet(state) => {
                state
                    .get(context, name, Box::new(callback))
                    .map(|facet| Facet {
                        inner: FacetHandle::Fleet(facet),
                    })
            }
            FacetManager::Shared(manager) => {
                manager
                    .get(context, name, Box::new(callback))
                    .map(|facet| Facet {
                        inner: FacetHandle::Shared(facet),
                    })
            }
        }
    }

    /// Atomically replace a shared facet's registered implementation and
    /// properties if the current binding matches `expected`. Keeps its identity,
    /// database, descendants and alarms. Reopen with the replacement after
    /// success. Both classes must belong to this parent deployment.
    pub fn upgrade(
        &self,
        context: &Context,
        name: &str,
        expected: Class,
        replacement: Class,
    ) -> Result<()> {
        match &self.0 {
            FacetManager::Shared(manager) => manager.upgrade(context, name, expected, replacement),
            FacetManager::Fleet(_) => {
                Err(crate::application::consensus::CommandFailure::UnsupportedCapability.into())
            }
        }
    }

    /// Retire the live facet and keep its durable database.
    pub fn abort(
        &self,
        context: &Context,
        name: &str,
        reason: StructuredValue,
    ) -> HandlerFuture<()> {
        self.lifecycle(context, name, reason, false)
    }

    /// Retire the live facet and delete its durable subtree. The deletion is
    /// durable before any of it goes, so a facet is never left with a part of
    /// its rows, and a later facet of the same name starts empty. Call it
    /// outside a storage transaction, which could still roll back. After an
    /// error call it again: some of the deleted rows may still be stored.
    pub fn delete(&self, context: &Context, name: &str) -> HandlerFuture<()> {
        self.lifecycle(
            context,
            name,
            StructuredValue {
                root: Value::from("Facet was deleted."),
                objects: Vec::new(),
            },
            true,
        )
    }

    fn lifecycle(
        &self,
        context: &Context,
        name: &str,
        reason: StructuredValue,
        delete: bool,
    ) -> HandlerFuture<()> {
        match &self.0 {
            FacetManager::Fleet(state) => state.lifecycle(context, name, reason, delete),
            FacetManager::Shared(manager) => manager.lifecycle(context, name, reason, delete),
        }
    }
}

impl State {
    fn get(
        self: &Arc<Self>,
        context: &Context,
        name: String,
        callback: Callback,
    ) -> Result<FleetFacet> {
        self.check(context)?;
        anyhow::ensure!(context.facet().map_or(0, |facet| facet.depth) < 3, "Facet nesting depth limit exceeded. The maximum depth including the root Durable Object is 4.");
        let mut entries = self.entries.lock().unwrap();
        if let Some(record) = entries.running.get(&name).cloned() {
            drop(entries);
            return Ok(FleetFacet {
                state: self.clone(),
                record,
            });
        }
        let storage_name = self.storage_name(context, &name)?;
        let incarnation = facet_incarnations::current(&self.scope, &storage_name)?;
        if context.facet().is_none() {
            context.storage()?.tx(|tx| {
                tx.system_sql(
                    "INSERT OR IGNORE INTO __sys_cell_facet_names(name) VALUES(?)",
                    &[storage_name.clone().into()],
                )?;
                Ok(())
            })?;
        }
        entries.next += 1;
        let record = Arc::new(Record {
            storage_name,
            incarnation,
            name: name.clone(),
            owner: format!("{}:{}", self.owner, entries.next),
            aborted: Mutex::new(None),
            closed: Arc::default(),
            starting: Mutex::new(Starting {
                callback: Some(callback),
                completion: None,
            }),
            barrier: entries.barriers.get(&name).cloned(),
        });
        entries.running.insert(name, record.clone());
        Ok(FleetFacet {
            state: self.clone(),
            record,
        })
    }

    /// Record a deletion in the parent, and answer the gate that proves it.
    ///
    /// Without a replicated stream nothing of a deleted facet can come back,
    /// so the name keeps its place and no proof is needed.
    fn record_deletion(
        &self,
        context: &Context,
        parent: &StorageIdentity,
        storage_name: &str,
    ) -> Result<Option<EgressGate>> {
        // Answers for the event's authority over the parent's storage.
        context.storage()?.scope()?;
        if !host_facets::has_replicated_facets(parent) {
            facet_incarnations::ensure_no_transaction(&self.scope)?;
            return Ok(None);
        }
        facet_incarnations::replace(&self.scope, storage_name)?;
        let gate = egress_gate_request(&context.io, cellule_logic::Channel::CellRpc);
        anyhow::ensure!(
            !matches!(gate, EgressGate::NoCell),
            "facets.delete: no running cell event can prove the deletion"
        );
        Ok(Some(gate))
    }

    fn lifecycle(
        self: &Arc<Self>,
        context: &Context,
        name: &str,
        reason: StructuredValue,
        delete: bool,
    ) -> HandlerFuture<()> {
        let prepared = (|| -> Result<_> {
            let authority = self.check(context)?;
            valid_name(name)?;
            let storage_name = self.storage_name(context, name)?;
            let parent = crate::storage::storage_lifecycle_identity(&self.scope)
                .ok_or_else(|| anyhow!("facet parent storage has retired"))?;
            let owner = self
                .slot
                .upgrade()
                .ok_or_else(|| anyhow!("facet parent worker has retired"))?;
            // This event already holds the worker turn. Retain its executor
            // through host work without reserving another request admission.
            let pin = owner.retain_worker();
            // A refused write leaves the facet as it is.
            let recorded = if delete {
                self.record_deletion(context, &parent, &storage_name)?
            } else {
                None
            };
            let mut entries = self.entries.lock().unwrap();
            let record = entries.running.remove(name);
            if let Some(record) = &record {
                *record.aborted.lock().unwrap() = Some(Arc::new(reason));
                record.closed.store(true, Ordering::Release);
            }
            let (sender, receiver) = watch::channel(None);
            let completion = Completion { receiver };
            entries.next += 1;
            let serial = entries.next;
            let barrier = Barrier {
                serial,
                end: completion.clone(),
                recorded: recorded.is_some(),
            };
            let previous = entries.barriers.insert(name.into(), barrier);
            drop(entries);
            Ok((
                authority,
                parent,
                owner,
                pin,
                record,
                previous,
                sender,
                completion,
                serial,
                storage_name,
                recorded,
            ))
        })();
        let (
            authority,
            parent,
            owner,
            pin,
            record,
            previous,
            sender,
            completion,
            serial,
            storage_name,
            recorded,
        ) = match prepared {
            Ok(prepared) => prepared,
            Err(error) => return Box::pin(async move { Err(error) }),
        };
        let state = Arc::downgrade(self);
        let slot = self.slot.clone();
        let scope = self.scope.clone();
        let name = name.to_string();
        let own_place = recorded.is_some();
        crate::asyncrt::spawn(async move {
            let operation = async {
                if let Some(previous) = previous {
                    let _ = previous.end.wait().await;
                }
                if let Some(record) = record {
                    let starting = record.starting.lock().unwrap().completion.clone();
                    if let Some(starting) = starting {
                        if let Ok(started) = starting.wait().await {
                            let host = started.class.host(&slot)?;
                            let (place, name) = record.place(parent.clone());
                            let scope = host_facets::facet_scope(
                                &started.class.name,
                                &scope,
                                &record.owner,
                                &name,
                            );
                            let mut path = place.facet_path;
                            path.push(name);
                            host_facets::abort_facet(
                                host,
                                scope,
                                Some((place.root_scope, place.epoch, path)),
                            )
                            .await
                            .map_err(anyhow::Error::msg)?;
                        }
                    }
                }
                if delete {
                    if let Some(recorded) = recorded {
                        await_egress_gate(recorded)
                            .await
                            .map_err(anyhow::Error::msg)?;
                    }
                    delete_native_facet(owner, authority, parent, storage_name.clone()).await?;
                }
                Ok::<(), anyhow::Error>(())
            };
            let result = std::panic::AssertUnwindSafe(operation)
                .catch_unwind()
                .await
                .unwrap_or_else(|panic| Err(crate::native_worker::panic_error(panic)))
                .map_err(Arc::new);
            drop(pin);
            let clear = !delete || own_place || result.is_ok();
            sender.send_replace(Some(result));
            if clear {
                if let Some(state) = state.upgrade() {
                    let mut entries = state.entries.lock().unwrap();
                    if entries
                        .barriers
                        .get(&name)
                        .is_some_and(|current| current.serial == serial)
                    {
                        entries.barriers.remove(&name);
                    }
                }
            }
        })
        .detach();
        Box::pin(async move { completion.wait().await.map_err(completion_error) })
    }
}

pub(crate) async fn delete_native_facet(
    owner: Arc<crate::pool::Slot>,
    authority: Arc<super::Activation>,
    parent: StorageIdentity,
    name: String,
) -> Result<()> {
    let deletion = owner
        .turn(|_| {
            anyhow::ensure!(
                !authority.resources.retired.load(Ordering::Acquire)
                    && authority.resources.failure.lock().unwrap().is_none(),
                "facet parent activation has retired"
            );
            Ok::<_, anyhow::Error>(host_facets::delete_facet_files(parent, name))
        })
        .await?;
    deletion.await.map_err(anyhow::Error::msg)
}

impl Facet {
    pub fn fetch(&self, context: &Context, request: Request) -> HandlerFuture<HttpResponse> {
        match &self.inner {
            FacetHandle::Fleet(facet) => facet.fetch(context, request),
            FacetHandle::Shared(facet) => facet.fetch(context, request),
        }
    }

    pub fn rpc(
        &self,
        context: &Context,
        method: impl Into<String>,
        args: RpcData,
    ) -> HandlerFuture<RpcData> {
        let method = method.into();
        match &self.inner {
            FacetHandle::Fleet(facet) => facet.rpc(context, method, args),
            FacetHandle::Shared(facet) => facet.rpc(context, method, args),
        }
    }
}

impl FleetFacet {
    fn check(&self, context: &Context) -> Result<Arc<Activation>> {
        let authority = self.state.check(context)?;
        self.record.check()?;
        Ok(authority)
    }

    pub fn fetch(&self, context: &Context, request: Request) -> HandlerFuture<HttpResponse> {
        let prepared = (|| -> Result<_> {
            self.check(context)?;
            anyhow::ensure!(
                request.entrypoint.is_none(),
                "facet fetch has no entrypoint selection"
            );
            context.io.charge_subrequest().map_err(anyhow::Error::msg)?;
            let body_guard = match request.body.stream_id() {
                Some(stream) => context
                    .io
                    .transfer_body_stream(stream)
                    .ok_or_else(|| anyhow!("facet request body is not owned by this event"))?,
                None => RequestBodyGuard::of(&request.body),
            };
            let order = context.io.call_chains.enter_with_owner(
                &format!("facet:{}:{}", self.state.owner, self.record.name),
                context.io.clone(),
            );
            Ok((self.record.start(context)?, body_guard, order))
        })();
        let facet = self.clone();
        let context = context.clone();
        let lifetime = crate::runtime::RequestCancellationLifetime::stateless();
        let mut cancellation = Cancellation {
            lifetime,
            armed: true,
        };
        Box::pin(async move {
            let (starting, body_guard, order) = prepared?;
            let started = starting.wait().await.map_err(completion_error)?;
            let authority = facet.check(&context)?;
            let parent = crate::storage::storage_identity(&facet.state.scope)?
                .ok_or_else(|| anyhow!("facet parent storage has retired"))?;
            let host = started.class.host(&facet.state.slot)?;
            let (parent, name) = facet.record.place(parent);
            let prepared = host_facets::prepare_native_facet(
                host,
                FacetStart {
                    source_generation: facet.state.source_generation,
                    class_name: started.class.name.clone(),
                    parent_scope: facet.state.scope.clone(),
                    owner: facet.record.owner.clone(),
                    name,
                    id_sc: started.id.clone(),
                    props_sc: (*started.class.props).clone(),
                    parent,
                    closed: facet.record.closed.clone(),
                },
                authority,
            );
            let gate = egress_gate_request(&context.io, cellule_logic::Channel::CellRpc);
            let lifetime = cancellation.lifetime.clone();
            let trace = context.trace;
            let task = crate::asyncrt::spawn(async move {
                await_egress_gate(gate).await?;
                let facet = prepared.await?;
                facet
                    .fetch(request, body_guard, Some(lifetime), trace, Some(order))
                    .await
            });
            let task = CallTask {
                task,
                lifetime: cancellation.lifetime.clone(),
                finished: false,
            };
            let result = task
                .await
                .map_err(anyhow::Error::from)?
                .map_err(anyhow::Error::msg);
            cancellation.disarm();
            facet.record.check()?;
            result
        })
    }

    pub fn rpc(
        &self,
        context: &Context,
        method: impl Into<String>,
        args: RpcData,
    ) -> HandlerFuture<RpcData> {
        let prepared = self
            .check(context)
            .and_then(|_| context.io.charge_subrequest().map_err(anyhow::Error::msg))
            .and_then(|_| self.record.start(context));
        let facet = self.clone();
        let context = context.clone();
        let method = method.into();
        let lifetime = crate::runtime::RequestCancellationLifetime::stateless();
        let mut cancellation = Cancellation {
            lifetime,
            armed: true,
        };
        Box::pin(async move {
            let started = prepared?.wait().await.map_err(completion_error)?;
            let authority = facet.check(&context)?;
            let parent = crate::storage::storage_identity(&facet.state.scope)?
                .ok_or_else(|| anyhow!("facet parent storage has retired"))?;
            let host = started.class.host(&facet.state.slot)?;
            let (parent, name) = facet.record.place(parent);
            let prepared = host_facets::prepare_native_facet(
                host,
                FacetStart {
                    source_generation: facet.state.source_generation,
                    class_name: started.class.name.clone(),
                    parent_scope: facet.state.scope.clone(),
                    owner: facet.record.owner.clone(),
                    name,
                    id_sc: started.id.clone(),
                    props_sc: (*started.class.props).clone(),
                    parent,
                    closed: facet.record.closed.clone(),
                },
                authority,
            );
            let gate = egress_gate_request(&context.io, cellule_logic::Channel::CellRpc);
            let lifetime = cancellation.lifetime.clone();
            let trace = context.trace;
            let task = crate::asyncrt::spawn(async move {
                await_egress_gate(gate).await?;
                let facet = prepared.await?;
                facet.rpc(method, args, Some(lifetime), trace).await
            });
            let task = CallTask {
                task,
                lifetime: cancellation.lifetime.clone(),
                finished: false,
            };
            let result = task
                .await
                .map_err(anyhow::Error::from)?
                .map_err(anyhow::Error::msg);
            cancellation.disarm();
            facet.record.check()?;
            result
        })
    }
}
