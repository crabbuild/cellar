// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Native shared-group facets. The parent invocation polls every child turn.

use super::*;
use crate::application::{
    consensus::CommandFailure,
    rpc::{Lease, LeaseRevocation},
    storage::{RaftStorageAuthority, Resources},
};
use crate::storage::raft_facet_turn as sql;
use crate::storage::raft_facets::FactoryStartup;
use anyhow::ensure;
use std::{collections::BTreeMap, future::poll_fn, sync::atomic::AtomicBool, task::Waker};

pub(crate) type FactoryMap = BTreeMap<String, ([u8; 32], Factory)>;

#[derive(Clone)]
pub(super) struct FactoryToken(Weak<FactoryMap>);

#[derive(Clone)]
pub(crate) struct Owner {
    root: Weak<Resources>,
    path: Vec<String>,
}

#[derive(Default)]
pub(crate) struct State {
    entries: Mutex<BTreeMap<Vec<String>, Arc<Entry>>>,
}

#[derive(Clone)]
pub(super) struct Manager(Owner);

#[derive(Clone)]
pub(super) struct Handle {
    manager: Manager,
    path: Vec<String>,
    entry: Arc<Entry>,
}

struct Entry {
    resources: Arc<Resources>,
    state: Mutex<EntryState>,
    busy: AtomicBool,
    wake: Mutex<Option<Waker>>,
    leases: Mutex<Vec<LeaseRevocation>>,
}

enum EntryState {
    Unopened(Option<Callback>),
    Recover,
    Started(Arc<Opened>),
    Aborted(Arc<StructuredValue>),
}

enum Transition<'a> {
    Abort,
    Delete,
    Upgrade(&'a Class, &'a Class),
}

struct Opened {
    binding: [u8; 32],
    generation: u64,
    class: String,
    identity: FacetContext,
    scope: String,
    cell: Arc<dyn Cell>,
}

struct Busy(Arc<Entry>);

impl Drop for Busy {
    fn drop(&mut self) {
        self.0.busy.store(false, Ordering::Release);
        self.0.wake.lock().unwrap().take();
    }
}

impl Entry {
    fn check(&self) -> Result<()> {
        if let EntryState::Aborted(reason) = &*self.state.lock().unwrap() {
            return Err(AbortError {
                reason: reason.clone(),
            }
            .into());
        }
        ensure!(
            !self.resources.retired.load(Ordering::Acquire),
            CommandFailure::Unavailable
        );
        Ok(())
    }

    fn retain_lease(&self, lease: &Lease) -> Result<()> {
        sql::retain_lease(lease)?;
        let mut leases = self.leases.lock().unwrap();
        leases.retain(LeaseRevocation::is_live);
        if !leases.iter().any(|held| held.owns(lease)) {
            ensure!(
                leases.len() < crate::storage::raft_facets::CHILDREN,
                CommandFailure::Overloaded
            );
            leases.push(lease.control().revoke_on_drop());
        }
        Ok(())
    }

    fn retire(&self, reason: Arc<StructuredValue>) {
        self.resources.retired.store(true, Ordering::Release);
        if let Some(loader) = self.resources.loader.get() {
            loader.retire();
        }
        let old = std::mem::replace(
            &mut *self.state.lock().unwrap(),
            EntryState::Aborted(reason),
        );
        let leases = std::mem::take(&mut *self.leases.lock().unwrap());
        drop(leases);
        if let Some(wake) = self.wake.lock().unwrap().take() {
            wake.wake();
        }
        drop(old);
    }
}

impl Owner {
    pub(crate) fn depth(&self) -> usize {
        self.path.len()
    }
}

pub(super) fn exported(context: &Context, name: &str) -> Result<Class> {
    let authority = context
        .raft_storage
        .as_ref()
        .ok_or(CommandFailure::UnsupportedCapability)?;
    sql::available(authority)?;
    let factories = authority
        .resources
        .facet_factories
        .get()
        .ok_or(CommandFailure::UnsupportedCapability)?;
    ensure!(
        factories.contains_key(name),
        CommandFailure::UnsupportedCapability
    );
    let props_limit = context.io.host_services().loader_policy().max_props_bytes;
    Ok(Class {
        name: name.into(),
        slot: Weak::new(),
        props: Arc::new(super::super::loader::props_bytes(
            &StructuredValue::from_json(serde_json::json!({}))?,
            props_limit,
        )?),
        loaded: None,
        service: None,
        props_limit,
        shared: Some(FactoryToken(Arc::downgrade(factories))),
    })
}

fn startup_id(context: &Context) -> Result<StructuredValue> {
    if context.facet().is_some() {
        return inherited_id(context);
    }
    let identity = context.identity().ok_or(CommandFailure::Unavailable)?;
    let (_, id) = identity
        .scope
        .split_once(':')
        .filter(|(class, _)| *class == identity.class)
        .unwrap_or(("", identity.scope.as_str()));
    Ok(StructuredValue {
        root: Value::Reference(0),
        objects: vec![Object::DenseArray {
            elements: vec![
                Value::from(identity.class.as_str()),
                Value::from(id),
                identity
                    .name
                    .as_deref()
                    .map_or(Value::Undefined, Value::from),
            ],
            properties: Vec::new(),
        }],
    })
}

impl Manager {
    pub(super) fn new(context: &Context) -> Result<Self> {
        let authority = context
            .raft_storage
            .as_ref()
            .ok_or(CommandFailure::UnsupportedCapability)?;
        sql::available(authority)?;
        ensure!(
            authority.facet == sql::polling(),
            CommandFailure::UnsupportedCapability
        );
        ensure!(
            authority.resources.facet_factories.get().is_some(),
            CommandFailure::UnsupportedCapability
        );
        let owner = authority
            .resources
            .facet_owner
            .get()
            .cloned()
            .unwrap_or_else(|| Owner {
                root: Arc::downgrade(&authority.resources),
                path: Vec::new(),
            });
        Ok(Self(owner))
    }

    fn authority<'a>(
        &self,
        context: &'a Context,
    ) -> Result<(&'a RaftStorageAuthority, Arc<Resources>)> {
        let current = Self::new(context)?;
        ensure!(
            self.0.root.ptr_eq(&current.0.root) && self.0.path == current.0.path,
            CommandFailure::UnsupportedCapability
        );
        let root = self.0.root.upgrade().ok_or(CommandFailure::Unavailable)?;
        ensure!(
            !root.retired.load(Ordering::Acquire),
            CommandFailure::Unavailable
        );
        Ok((
            context
                .raft_storage
                .as_ref()
                .ok_or(CommandFailure::Unavailable)?,
            root,
        ))
    }

    fn path(&self, name: String) -> Result<Vec<String>> {
        valid_name(&name)?;
        ensure!(self.0.path.len() < 3, CommandFailure::UnsupportedCapability);
        let mut path = self.0.path.clone();
        path.push(name);
        Ok(path)
    }

    pub(super) fn get(
        &self,
        context: &Context,
        name: String,
        callback: Callback,
    ) -> Result<Handle> {
        let (_, root) = self.authority(context)?;
        let path = self.path(name)?;
        self.entry(&root, path, EntryState::Unopened(Some(callback)))
    }

    fn entry(
        &self,
        root: &Arc<Resources>,
        path: Vec<String>,
        initial: EntryState,
    ) -> Result<Handle> {
        let state = root.shared_facets.get_or_init(Arc::default);
        let mut entries = state.entries.lock().unwrap();
        if let Some(entry) = entries
            .get(&path)
            .filter(|entry| !entry.resources.retired.load(Ordering::Acquire))
        {
            return Ok(Handle {
                manager: self.clone(),
                path,
                entry: entry.clone(),
            });
        }
        entries.remove(&path);
        ensure!(
            entries.len() < crate::storage::raft_facets::CHILDREN,
            CommandFailure::Overloaded
        );
        let resources = Arc::new(Resources::default());
        resources
            .facet_factories
            .set(
                root.facet_factories
                    .get()
                    .ok_or(CommandFailure::Unavailable)?
                    .clone(),
            )
            .map_err(|_| CommandFailure::CorruptState)?;
        resources
            .facet_owner
            .set(Owner {
                root: self.0.root.clone(),
                path: path.clone(),
            })
            .map_err(|_| CommandFailure::CorruptState)?;
        resources.delete_all_deletes_alarm.store(
            root.delete_all_deletes_alarm.load(Ordering::Acquire),
            Ordering::Release,
        );
        let entry = Arc::new(Entry {
            resources,
            state: Mutex::new(initial),
            busy: AtomicBool::new(false),
            wake: Mutex::new(None),
            leases: Mutex::new(Vec::new()),
        });
        entries.insert(path.clone(), entry.clone());
        Ok(Handle {
            manager: self.clone(),
            path,
            entry,
        })
    }

    pub(super) fn upgrade(
        &self,
        context: &Context,
        name: &str,
        expected: Class,
        replacement: Class,
    ) -> Result<()> {
        let reason = StructuredValue::from_json(serde_json::json!("Facet was upgraded."))?;
        self.transition(
            context,
            name,
            reason,
            Transition::Upgrade(&expected, &replacement),
        )
    }

    pub(super) fn lifecycle(
        &self,
        context: &Context,
        name: &str,
        reason: StructuredValue,
        delete: bool,
    ) -> HandlerFuture<()> {
        let result = self.transition(
            context,
            name,
            reason,
            if delete {
                Transition::Delete
            } else {
                Transition::Abort
            },
        );
        Box::pin(async move { result })
    }

    fn transition(
        &self,
        context: &Context,
        name: &str,
        reason: StructuredValue,
        operation: Transition<'_>,
    ) -> Result<()> {
        let (authority, root) = self.authority(context)?;
        let path = self.path(name.into())?;
        let names: Vec<_> = path.iter().map(String::as_str).collect();
        let state = root.shared_facets.get_or_init(Arc::default);
        let retired = {
            let mut entries = state.entries.lock().unwrap();
            if !matches!(operation, Transition::Abort) {
                ensure!(
                    !entries
                        .iter()
                        .any(|(entry_path, entry)| entry_path.starts_with(&path)
                            && entry.busy.load(Ordering::Acquire)),
                    CommandFailure::Unavailable
                );
                if let Transition::Upgrade(old, new) = operation {
                    let factories = root
                        .facet_factories
                        .get()
                        .ok_or(CommandFailure::Unavailable)?;
                    let schema = |class: &Class| -> Result<[u8; 32]> {
                        ensure!(
                            class
                                .shared
                                .as_ref()
                                .is_some_and(|token| token.0.ptr_eq(&Arc::downgrade(factories))),
                            CommandFailure::UnsupportedCapability
                        );
                        Ok(factories
                            .get(&class.name)
                            .ok_or(CommandFailure::UnsupportedCapability)?
                            .0)
                    };
                    sql::upgrade(
                        authority,
                        &names,
                        (&old.name, &old.props, &schema(old)?),
                        (&new.name, &new.props, &schema(new)?),
                    )?;
                } else {
                    sql::delete(authority, &names)?;
                }
            }
            let paths: Vec<_> = entries
                .keys()
                .filter(|entry| entry.starts_with(&path))
                .cloned()
                .collect();
            paths
                .into_iter()
                .filter_map(|path| entries.remove(&path))
                .collect::<Vec<_>>()
        };
        let reason = Arc::new(reason);
        for entry in retired {
            entry.retire(reason.clone());
        }
        Ok(())
    }
}

pub(crate) async fn deliver_alarm(
    context: Context,
    generation: u64,
    scheduled_ms: i64,
) -> Result<()> {
    let manager = Manager::new(&context)?;
    let (authority, root) = manager.authority(&context)?;
    let path = sql::alarm_path(authority, generation)?;
    let handle = manager.entry(&root, path, EntryState::Recover)?;
    let output = handle
        .invocation(&context, Invocation::Alarm { scheduled_ms }, false)
        .await?;
    ensure!(matches!(output, Output::Done), CommandFailure::CorruptState);
    Ok(())
}

impl State {
    pub(crate) fn retire(&self) {
        let entries = std::mem::take(&mut *self.entries.lock().unwrap());
        let reason = Arc::new(StructuredValue {
            root: Value::from("Facet activation retired."),
            objects: Vec::new(),
        });
        for (_, entry) in entries {
            entry.retire(reason.clone());
        }
    }
}

impl Handle {
    fn invocation(
        &self,
        context: &Context,
        invocation: Invocation,
        charge: bool,
    ) -> HandlerFuture<Output> {
        let prepared = (|| -> Result<()> {
            self.manager.authority(context)?;
            self.entry.check()?;
            if charge {
                context.io.charge_subrequest().map_err(anyhow::Error::msg)?;
            }
            let authority = context
                .raft_storage
                .as_ref()
                .ok_or(CommandFailure::Unavailable)?;
            ensure!(
                invocation_bytes(&invocation)? <= sql::result_limit(authority)?,
                CommandFailure::Overloaded
            );
            Ok(())
        })();
        let parent = context.clone();
        let handle = self.clone();
        Box::pin(async move {
            prepared?;
            handle.entry.check()?;
            ensure!(
                !handle.entry.busy.swap(true, Ordering::AcqRel),
                CommandFailure::Overloaded
            );
            let _busy = Busy(handle.entry.clone());
            handle.run(parent, invocation).await
        })
    }

    async fn run(&self, parent: Context, invocation: Invocation) -> Result<Output> {
        let (authority, root) = self.manager.authority(&parent)?;
        let savepoint = sql::savepoint(authority)?;
        let mut revoke = RevokeOnDrop {
            root,
            path: &self.path,
            entry: self.entry.clone(),
            complete: false,
        };
        if let Invocation::CellRpc {
            args: RpcData::Leased { lease, .. },
            ..
        } = &invocation
        {
            self.entry.retain_lease(lease)?;
        }
        let result = self.run_child(parent, invocation).await;
        savepoint.close(result.is_err())?;
        if result.is_ok() {
            revoke.complete = true;
        }
        result
    }

    async fn run_child(&self, parent: Context, invocation: Invocation) -> Result<Output> {
        let fetch = matches!(&invocation, Invocation::Fetch(_));
        let alarm = matches!(&invocation, Invocation::Alarm { .. });
        let (authority, root) = self.manager.authority(&parent)?;
        let names: Vec<_> = self.path.iter().map(String::as_str).collect();
        self.entry.check()?;
        let child_authority = sql::bind_child(authority, self.entry.resources.clone())?;
        let active = {
            let mut state = self.entry.state.lock().unwrap();
            match &mut *state {
                EntryState::Started(opened) => Ok(opened.clone()),
                EntryState::Unopened(_) if alarm => Err(None),
                EntryState::Unopened(callback) => {
                    Err(Some(callback.take().ok_or(CommandFailure::Unavailable)?))
                }
                EntryState::Recover => Err(None),
                EntryState::Aborted(reason) => {
                    return Err(AbortError {
                        reason: reason.clone(),
                    }
                    .into())
                }
            }
        };
        let (opened, permit, new) = match active {
            Ok(opened) => {
                if sql::generation(authority, &names)? != Some(opened.generation) {
                    return Err(CommandFailure::Unavailable.into());
                }
                let permit = sql::start(
                    authority,
                    &child_authority,
                    &names,
                    opened.generation,
                    &opened.binding,
                )?;
                (opened, permit, false)
            }
            Err(start) => {
                let factories = root
                    .facet_factories
                    .get()
                    .ok_or(CommandFailure::UnsupportedCapability)?;
                let (startup, generation, binding) = if let Some(start) = start {
                    let startup = self.startup(&parent, factories, start).await?;
                    let (schema, _) = factories
                        .get(&startup.class)
                        .ok_or(CommandFailure::UnsupportedCapability)?;
                    let digest = startup.digest(schema);
                    let generation = sql::enroll(authority, &names, &startup, &digest)?;
                    (startup, generation, digest)
                } else {
                    let generation =
                        sql::generation(authority, &names)?.ok_or(CommandFailure::Unavailable)?;
                    let (startup, digest) = sql::startup(authority, &names, generation)?;
                    let (schema, _) = factories
                        .get(&startup.class)
                        .ok_or(CommandFailure::UnsupportedCapability)?;
                    ensure!(
                        startup.digest(schema) == digest,
                        CommandFailure::CorruptState
                    );
                    (startup, generation, digest)
                };
                let (_, factory) = factories
                    .get(&startup.class)
                    .ok_or(CommandFailure::UnsupportedCapability)?;
                let scope = self.scope(&parent, authority, &names, generation)?;
                let permit = sql::start(authority, &child_authority, &names, generation, &binding)?;
                let facet = FacetContext {
                    id: cellule_native::clone::decode(&startup.identity)?,
                    props: cellule_native::clone::decode(&startup.props)?,
                    depth: self.path.len(),
                };
                let constructor = self.context(
                    &parent,
                    child_authority.activation(),
                    &startup.class,
                    &facet,
                    &scope,
                )?;
                let identity = constructor
                    .identity
                    .clone()
                    .ok_or(CommandFailure::CorruptState)?;
                let cell = sql::construct(&permit, || factory(constructor, &identity))?;
                let opened = Arc::new(Opened {
                    binding,
                    generation,
                    class: startup.class,
                    identity: facet,
                    scope,
                    cell,
                });
                (opened, permit, true)
            }
        };
        let context = self.context(
            &parent,
            child_authority,
            &opened.class,
            &opened.identity,
            &opened.scope,
        )?;
        let mut input = Some((context, invocation));
        let mut future: Option<HandlerFuture<Output>> = None;
        let mut output = None;
        let limit = sql::result_limit(authority)?;
        let result = poll_fn(|cx| {
            self.entry.check()?;
            self.manager.authority(&parent)?;
            *self.entry.wake.lock().unwrap() = Some(cx.waker().clone());
            sql::poll(&permit, || {
                if let Some((context, invocation)) = input.take() {
                    let cell = opened.cell.clone();
                    future = Some(
                        async move {
                            match cell.invoke(context, invocation).await? {
                                Output::Http(response) if fetch && response.stream.is_some() => {
                                    super::super::http::buffer(response, Some(limit))
                                        .await
                                        .map(Output::Http)
                                }
                                output => Ok(output),
                            }
                        }
                        .boxed(),
                    );
                }
                // A nested facet can request a checkpoint during this poll.
                // Let its owning SQL turn service that request even when this
                // facet has already raised a stream producer or returned.
                if output.is_none() {
                    let callback = future.as_mut().ok_or(CommandFailure::CorruptState)?;
                    if let std::task::Poll::Ready(value) = callback.as_mut().poll(cx) {
                        output = Some(value?);
                        future = None;
                    }
                }
                if sql::checkpoint_pending()? || sql::poll_streams(cx)? {
                    return std::task::Poll::Pending;
                }
                match output.take() {
                    Some(output) => std::task::Poll::Ready(Ok(output)),
                    None => std::task::Poll::Pending,
                }
            })
        })
        .await;
        let output = result?;
        let size = match &output {
            Output::Done if alarm => 0,
            Output::Rpc(data) if !fetch && !alarm => rpc_bytes(data)?,
            Output::Http(response)
                if fetch && response.websocket.is_none() && response.stream.is_none() =>
            {
                header_bytes(response.body.len(), &response.headers)
            }
            _ => return Err(CommandFailure::UnsupportedCapability.into()),
        };
        ensure!(size <= limit, CommandFailure::Overloaded);
        if let Output::Rpc(RpcData::Leased { lease, .. }) = &output {
            self.entry.retain_lease(lease)?;
        }
        sql::finish(&permit)?;
        if new {
            *self.entry.state.lock().unwrap() = EntryState::Started(opened);
        }
        Ok(output)
    }

    async fn startup(
        &self,
        parent: &Context,
        factories: &Arc<FactoryMap>,
        start: Callback,
    ) -> Result<FactoryStartup> {
        let mut startup = start(parent.clone());
        let startup = poll_fn(|cx| {
            self.entry.check()?;
            self.manager.authority(parent)?;
            *self.entry.wake.lock().unwrap() = Some(cx.waker().clone());
            startup.as_mut().poll(cx)
        })
        .await?;
        self.entry.check()?;
        self.manager.authority(parent)?;
        let class = startup.class;
        ensure!(
            class
                .shared
                .as_ref()
                .is_some_and(|token| token.0.ptr_eq(&Arc::downgrade(factories))),
            CommandFailure::UnsupportedCapability
        );
        let id = match startup.id {
            Some(id) => id,
            None => startup_id(parent)?,
        };
        crate::native_worker::facet_identity_name(&id)?;
        let identity = encode(&id)?;
        ensure!(
            identity.len() <= class.props_limit,
            CommandFailure::Overloaded
        );
        Ok(FactoryStartup {
            class: class.name,
            identity,
            props: (*class.props).clone(),
        })
    }

    fn scope(
        &self,
        parent: &Context,
        authority: &RaftStorageAuthority,
        names: &[&str],
        generation: u64,
    ) -> Result<String> {
        use std::fmt::Write;
        let mut scope = parent
            .identity()
            .ok_or(CommandFailure::Unavailable)?
            .scope
            .clone();
        for length in self.manager.0.depth() + 1..names.len() {
            let ancestor = sql::generation(authority, &names[..length])?
                .ok_or(CommandFailure::CorruptState)?;
            write!(scope, ":facet:{ancestor}")?;
        }
        write!(scope, ":facet:{generation}")?;
        Ok(scope)
    }

    fn context(
        &self,
        parent: &Context,
        authority: RaftStorageAuthority,
        class: &str,
        facet: &FacetContext,
        scope: &str,
    ) -> Result<Context> {
        let identity = parent.identity().ok_or(CommandFailure::Unavailable)?;
        let mut context = parent.clone();
        context.raft_storage = Some(authority);
        context.identity = Some(CellIdentity {
            class: class.into(),
            scope: scope.into(),
            name: crate::native_worker::facet_identity_name(&facet.id)?,
            epoch: identity.epoch,
        });
        context.facet = Some(Arc::new(facet.clone()));
        context.state = Arc::new(EventState::default());
        context.container_supervision = None;
        context.event_authority = None;
        context.name_authority = None;
        context.catalog_authority = None;
        context.sandbox_authority = None;
        context.sql_bindings = Arc::default();
        context.kv_bindings = Arc::default();
        context.queue_bindings = Arc::default();
        context.workflow_bindings = Arc::default();
        context.blob_bindings = Arc::default();
        context.asset_binding = None;
        context.loader_owner = None;
        context.loaded_environment = None;
        Ok(context)
    }

    pub(super) fn rpc(
        &self,
        context: &Context,
        method: String,
        args: RpcData,
    ) -> HandlerFuture<RpcData> {
        let call = self.invocation(context, Invocation::CellRpc { method, args }, true);
        Box::pin(async move {
            match call.await? {
                Output::Rpc(value) => Ok(value),
                _ => Err(CommandFailure::UnsupportedCapability.into()),
            }
        })
    }

    pub(super) fn fetch(
        &self,
        context: &Context,
        mut request: Request,
    ) -> HandlerFuture<HttpResponse> {
        let prepared = (|| -> Result<_> {
            let (authority, _) = self.manager.authority(context)?;
            self.entry.check()?;
            ensure!(
                request.entrypoint.is_none(),
                CommandFailure::UnsupportedCapability
            );
            context.io.charge_subrequest().map_err(anyhow::Error::msg)?;
            sql::result_limit(authority)
        })();
        let context = context.clone();
        let handle = self.clone();
        Box::pin(async move {
            let limit = prepared?;
            if let Some(id) = request.body.stream_id() {
                let (authority, _) = handle.manager.authority(&context)?;
                handle.entry.check()?;
                let overhead = header_bytes(
                    request.method.len().saturating_add(request.url.len()),
                    &request.headers,
                );
                let body_limit = limit
                    .checked_sub(overhead)
                    .ok_or(CommandFailure::Overloaded)?;
                let remaining = sql::remaining_timeout(authority)?;
                request.body =
                    super::super::http::materialize_stream(&context, id, body_limit, remaining)
                        .await?;
            }
            match handle
                .invocation(&context, Invocation::Fetch(request), false)
                .await?
            {
                Output::Http(response)
                    if response.websocket.is_none() && response.stream.is_none() =>
                {
                    Ok(response)
                }
                _ => Err(CommandFailure::UnsupportedCapability.into()),
            }
        })
    }
}

fn header_bytes(bytes: usize, headers: &[(String, String)]) -> usize {
    headers.iter().fold(bytes, |size, (name, value)| {
        size.saturating_add(name.len()).saturating_add(value.len())
    })
}

fn invocation_bytes(invocation: &Invocation) -> Result<usize> {
    match invocation {
        Invocation::Alarm { .. } => Ok(0),
        Invocation::CellRpc { method, args } => Ok(method.len().saturating_add(rpc_bytes(args)?)),
        Invocation::Fetch(request)
            if request.entrypoint.is_none() && request.body.stream_id().is_none() =>
        {
            let bytes = request
                .url
                .len()
                .saturating_add(request.method.len())
                .saturating_add(request.body.bytes().len());
            Ok(header_bytes(bytes, &request.headers))
        }
        _ => Err(CommandFailure::UnsupportedCapability.into()),
    }
}

fn rpc_bytes(data: &RpcData) -> Result<usize> {
    let value = match data {
        RpcData::Leased { value, .. } => value.as_ref(),
        value => value,
    };
    match value {
        RpcData::Json(value) => Ok(value.len()),
        RpcData::Structured(value) => Ok(value.len()),
        RpcData::Leased { .. } => Err(CommandFailure::UnsupportedCapability.into()),
    }
}

struct RevokeOnDrop<'a> {
    root: Arc<Resources>,
    path: &'a [String],
    entry: Arc<Entry>,
    complete: bool,
}

impl Drop for RevokeOnDrop<'_> {
    fn drop(&mut self) {
        if !self.complete && self.entry.check().is_ok() {
            let reason = Arc::new(StructuredValue {
                root: Value::from("Facet invocation failed."),
                objects: Vec::new(),
            });
            self.entry.retire(reason.clone());
            if let Some(state) = self.root.shared_facets.get() {
                let descendants = {
                    let mut entries = state.entries.lock().unwrap();
                    let paths: Vec<_> = entries
                        .keys()
                        .filter(|path| path.len() > self.path.len() && path.starts_with(self.path))
                        .cloned()
                        .collect();
                    paths
                        .into_iter()
                        .filter_map(|path| entries.remove(&path))
                        .collect::<Vec<_>>()
                };
                for entry in descendants {
                    entry.retire(reason.clone());
                }
            }
        }
    }
}
