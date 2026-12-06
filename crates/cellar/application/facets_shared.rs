// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Native shared-group facets. The parent invocation polls every child turn.

use super::*;
use crate::application::{
    consensus::CommandFailure,
    storage::{RaftStorageAuthority, Resources},
};
use crate::storage::raft_facet_turn as sql;
use anyhow::ensure;
use sha2::{Digest, Sha256};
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
}

enum EntryState {
    Unopened(Option<Callback>),
    Started(Arc<Opened>),
    Aborted(Arc<StructuredValue>),
}

struct Opened {
    generation: u64,
    class: String,
    identity: FacetContext,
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

    fn retire(&self, reason: Arc<StructuredValue>) {
        self.resources.retired.store(true, Ordering::Release);
        if let Some(loader) = self.resources.loader.get() {
            loader.retire();
        }
        let old = std::mem::replace(
            &mut *self.state.lock().unwrap(),
            EntryState::Aborted(reason),
        );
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
        let entry = Arc::new(Entry {
            resources,
            state: Mutex::new(EntryState::Unopened(Some(callback))),
            busy: AtomicBool::new(false),
            wake: Mutex::new(None),
        });
        entries.insert(path.clone(), entry.clone());
        Ok(Handle {
            manager: self.clone(),
            path,
            entry,
        })
    }

    pub(super) fn lifecycle(
        &self,
        context: &Context,
        name: &str,
        reason: StructuredValue,
        delete: bool,
    ) -> HandlerFuture<()> {
        let result = (|| {
            let (authority, root) = self.authority(context)?;
            let path = self.path(name.into())?;
            let names: Vec<_> = path.iter().map(String::as_str).collect();
            let state = root.shared_facets.get_or_init(Arc::default);
            let retired = {
                let mut entries = state.entries.lock().unwrap();
                if delete {
                    ensure!(
                        !entries
                            .iter()
                            .any(|(entry_path, entry)| entry_path.starts_with(&path)
                                && entry.busy.load(Ordering::Acquire)),
                        CommandFailure::Unavailable
                    );
                    sql::delete(authority, &names)?;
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
        })();
        Box::pin(async move { result })
    }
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
    fn invocation(&self, context: &Context, invocation: Invocation) -> HandlerFuture<Output> {
        let prepared = (|| -> Result<()> {
            self.manager.authority(context)?;
            self.entry.check()?;
            context.io.charge_subrequest().map_err(anyhow::Error::msg)?;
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
        let result = self.run_child(parent, invocation).await;
        savepoint.close(result.is_err())?;
        if result.is_ok() {
            revoke.complete = true;
        }
        result
    }

    async fn run_child(&self, parent: Context, invocation: Invocation) -> Result<Output> {
        let fetch = matches!(&invocation, Invocation::Fetch(_));
        let (authority, root) = self.manager.authority(&parent)?;
        let names: Vec<_> = self.path.iter().map(String::as_str).collect();
        self.entry.check()?;
        let child_authority = sql::bind_child(authority, self.entry.resources.clone())?;
        let active = {
            let mut state = self.entry.state.lock().unwrap();
            match &mut *state {
                EntryState::Started(opened) => Ok(opened.clone()),
                EntryState::Unopened(callback) => {
                    Err(callback.take().ok_or(CommandFailure::Unavailable)?)
                }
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
                ensure!(
                    sql::generation(authority, &names)? == Some(opened.generation),
                    CommandFailure::Unavailable
                );
                let permit = sql::start(authority, &child_authority, &names, opened.generation)?;
                (opened, permit, false)
            }
            Err(start) => {
                let mut startup = start(parent.clone());
                let startup = poll_fn(|cx| {
                    self.entry.check()?;
                    self.manager.authority(&parent)?;
                    *self.entry.wake.lock().unwrap() = Some(cx.waker().clone());
                    startup.as_mut().poll(cx)
                })
                .await?;
                self.entry.check()?;
                self.manager.authority(&parent)?;
                let factories = root
                    .facet_factories
                    .get()
                    .ok_or(CommandFailure::UnsupportedCapability)?;
                let class = startup.class;
                ensure!(
                    class
                        .shared
                        .as_ref()
                        .is_some_and(|token| token.0.ptr_eq(&Arc::downgrade(factories))),
                    CommandFailure::UnsupportedCapability
                );
                let (schema, factory) = factories
                    .get(&class.name)
                    .ok_or(CommandFailure::UnsupportedCapability)?;
                let id = match startup.id {
                    Some(id) => id,
                    None => startup_id(&parent)?,
                };
                crate::native_worker::facet_identity_name(&id)?;
                let id_bytes = encode(&id)?;
                ensure!(
                    id_bytes.len() <= class.props_limit,
                    CommandFailure::Overloaded
                );
                let props = cellar_native::clone::decode(&class.props)?;
                let mut hash = Sha256::new();
                hash.update(b"shared-facet-factory-1");
                hash.update((class.name.len() as u16).to_be_bytes());
                hash.update(class.name.as_bytes());
                hash.update(schema);
                hash.update((id_bytes.len() as u64).to_be_bytes());
                hash.update(&id_bytes);
                hash.update(&*class.props);
                let generation = sql::enroll(authority, &names, &hash.finalize().into())?;
                let permit = sql::start(authority, &child_authority, &names, generation)?;
                let facet = FacetContext {
                    id,
                    props,
                    depth: self.path.len(),
                };
                let constructor = self.context(
                    &parent,
                    child_authority.activation(),
                    &class.name,
                    &facet,
                    generation,
                )?;
                let identity = constructor
                    .identity
                    .clone()
                    .ok_or(CommandFailure::CorruptState)?;
                let cell = sql::construct(&permit, || factory(constructor, &identity))?;
                let opened = Arc::new(Opened {
                    generation,
                    class: class.name,
                    identity: facet,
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
            opened.generation,
        )?;
        let mut input = Some((context, invocation));
        let mut future = None;
        let result = poll_fn(|cx| {
            self.entry.check()?;
            self.manager.authority(&parent)?;
            *self.entry.wake.lock().unwrap() = Some(cx.waker().clone());
            sql::poll(&permit, || {
                if let Some((context, invocation)) = input.take() {
                    future = Some(opened.cell.clone().invoke(context, invocation));
                }
                future
                    .as_mut()
                    .ok_or(CommandFailure::CorruptState)?
                    .as_mut()
                    .poll(cx)
            })
        })
        .await;
        let output = result?;
        let size = match &output {
            Output::Rpc(data @ (RpcData::Json(_) | RpcData::Structured(_))) if !fetch => {
                data.payload_bytes()
            }
            Output::Http(response)
                if fetch && response.websocket.is_none() && response.stream.is_none() =>
            {
                header_bytes(response.body.len(), &response.headers)
            }
            _ => return Err(CommandFailure::UnsupportedCapability.into()),
        };
        ensure!(
            size <= sql::result_limit(authority)?,
            CommandFailure::Overloaded
        );
        sql::finish(&permit)?;
        if new {
            *self.entry.state.lock().unwrap() = EntryState::Started(opened);
        }
        Ok(output)
    }

    fn context(
        &self,
        parent: &Context,
        authority: RaftStorageAuthority,
        class: &str,
        facet: &FacetContext,
        generation: u64,
    ) -> Result<Context> {
        let identity = parent.identity().ok_or(CommandFailure::Unavailable)?;
        let mut context = parent.clone();
        context.raft_storage = Some(authority);
        context.identity = Some(CellIdentity {
            class: class.into(),
            scope: format!("{}:facet:{generation}", identity.scope),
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
        let call = self.invocation(context, Invocation::CellRpc { method, args });
        Box::pin(async move {
            match call.await? {
                Output::Rpc(value) => Ok(value),
                _ => Err(CommandFailure::UnsupportedCapability.into()),
            }
        })
    }

    pub(super) fn fetch(&self, context: &Context, request: Request) -> HandlerFuture<HttpResponse> {
        let call = self.invocation(context, Invocation::Fetch(request));
        Box::pin(async move {
            match call.await? {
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
        Invocation::CellRpc {
            method,
            args: args @ (RpcData::Json(_) | RpcData::Structured(_)),
        } => Ok(method.len().saturating_add(args.payload_bytes())),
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
