// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Host-minted service routes and outbound authority for native applications.
use super::*;
use crate::host_channels::{begin_call_cancellation, SvcCallReq, SvcRpcReq};
use crate::host_gates::{egress_gate_request, EgressGate};
use crate::http_streams::RequestBodyGuard;
use crate::worker_config::{EgressPolicy, LoaderEnvRoute, OutboundBroker};
use cellule_native::clone::{Object, StructuredValue, Value};
use tokio::sync::oneshot;
mod persistent;
pub(in crate::application) mod shared;
pub(crate) use persistent::{HttpHandler, Persistent};

pub(crate) const MAX_DEPLOYED_ROUTE_BYTES: usize = 64 * 1024;
pub(crate) const ENV_SERVICE_MARKER: &str = "__cellule$loaderSvc";
const DENIED: &str = "This worker is not permitted to access the internet via global functions like fetch(). It must use capabilities (such as bindings in 'env') to talk to the outside world.";

#[derive(Clone)]
/// A service route minted from a declared binding or a supplied capability.
/// Its deployment generation remains the origin of every routed call.
/// Loaded loopback handles follow their loader or original facet activation.
pub struct Fetcher {
    pub(crate) generation: crate::generation::GenerationId,
    script: String,
    entrypoint: Option<crate::WorkerFetchEntrypoint>,
    // A derived loader lifetime or weak activation authority; no Slot cycle.
    loaded: Option<super::loader::CallOrigin>,
    host: std::sync::Weak<crate::host_services::HostServices>,
    props_limit: usize,
}

impl Fetcher {
    fn shared_route_bytes(&self) -> Result<usize> {
        self.script
            .len()
            .checked_add(self.entrypoint.as_ref().map_or(0, |entry| {
                entry.name.len().saturating_add(entry.props.len())
            }))
            .ok_or_else(|| consensus::CommandFailure::Overloaded.into())
    }

    /// Capture only deployment route values. No event, activation or guest
    /// callback may become the authority of a later container request.
    pub(crate) fn persistent(&self, context: &Context) -> Result<Persistent> {
        Persistent::capture(self, context)
    }

    pub(in crate::application) fn deployed_route(
        &self,
        context: &Context,
    ) -> Result<(crate::generation::GenerationId, LoaderEnvRoute)> {
        self.check_context(context)?;
        context.container_provider_authority()?.check(context)?;
        anyhow::ensure!(
            self.loaded.is_none(),
            "persistent container routes require a deployed Worker"
        );
        anyhow::ensure!(
            self.generation != 0 && self.generation == context.service_generation()?,
            "persistent container routes require the current explicit deployment generation"
        );
        let mut remaining = MAX_DEPLOYED_ROUTE_BYTES;
        Ok((self.generation, self.route(&mut remaining)?))
    }

    pub(crate) fn from_route(
        generation: crate::generation::GenerationId,
        route: &LoaderEnvRoute,
        host: &Arc<crate::host_services::HostServices>,
    ) -> Self {
        Self {
            generation,
            script: route.script.clone(),
            loaded: None,
            host: Arc::downgrade(host),
            props_limit: host.loader_policy().max_props_bytes,
            entrypoint: route
                .entrypoint
                .clone()
                .map(|name| crate::WorkerFetchEntrypoint {
                    name,
                    props: route.props.clone(),
                }),
        }
    }

    /// Charge the copied route fields before allocating their copies.
    pub(crate) fn route(&self, remaining: &mut usize) -> Result<LoaderEnvRoute> {
        let bytes = self
            .script
            .len()
            .checked_add(self.entrypoint.as_ref().map_or(0, |e| e.name.len()))
            .and_then(|n| n.checked_add(self.entrypoint.as_ref().map_or(0, |e| e.props.len())))
            .ok_or_else(|| anyhow!("worker loader: environment exceeds size limit"))?;
        *remaining = remaining
            .checked_sub(bytes)
            .ok_or_else(|| anyhow!("worker loader: environment exceeds size limit"))?;
        Ok(LoaderEnvRoute {
            script: self.script.clone(),
            entrypoint: self.entrypoint.as_ref().map(|e| e.name.clone()),
            props: self
                .entrypoint
                .as_ref()
                .map(|e| e.props.clone())
                .unwrap_or_default(),
        })
    }

    pub(crate) fn broker(&self) -> OutboundBroker {
        OutboundBroker {
            generation: self.generation,
            script: self.script.clone(),
            entrypoint: self.entrypoint.clone(),
        }
    }

    pub(crate) fn check_context(&self, context: &Context) -> Result<()> {
        context.check_binding_turn()?;
        anyhow::ensure!(
            self.host.upgrade().is_some_and(
                |host| Arc::ptr_eq(&host, context.io.host_services()) && host.accepts_work()
            ),
            "service capability belongs to another or closed execution domain"
        );
        Ok(())
    }

    pub fn with_props(&self, props: &StructuredValue) -> Result<Self> {
        let name = self
            .entrypoint
            .as_ref()
            .map(|e| e.name.clone())
            .unwrap_or_else(|| "default".into());
        Ok(Self {
            entrypoint: Some(crate::WorkerFetchEntrypoint {
                name,
                props: super::loader::props_bytes(props, self.props_limit)?,
            }),
            ..self.clone()
        })
    }

    pub fn fetch(&self, context: &Context, request: Request) -> HandlerFuture<HttpResponse> {
        self.fetch_scoped(context, request, None)
    }

    fn fetch_scoped(
        &self,
        context: &Context,
        mut request: Request,
        signal: Option<cellule_native::web::AbortSignal>,
    ) -> HandlerFuture<HttpResponse> {
        if let Err(error) = self.check_context(context) {
            return Box::pin(async move { Err(error) });
        }
        // Incoming dispatch metadata is not request-selected authority. A
        // forwarded request always uses this handle's target and properties.
        request.entrypoint = None;
        if let Some(worker) = &self.loaded {
            return worker
                .routed_entrypoint(self.entrypoint.as_ref())
                .fetch(context, request);
        }
        if context.raft_storage.is_some() && matches!(request.body, RequestBody::Stream(_)) {
            // Read a shared request's stream inside the invocation, within the
            // checkpoint bound, before the call proves its source.
            let prepared = (|| -> Result<_> {
                context.check_binding_turn()?;
                request.method = super::http::normalize_method(&request.method)?;
                shared::body_budget(
                    context,
                    &request.method,
                    &request.url,
                    &request.headers,
                    self.shared_route_bytes()?,
                )
            })();
            let fetcher = self.clone();
            let context = context.clone();
            return Box::pin(async move {
                request.body = super::http::materialize(&context, request.body, prepared?).await?;
                fetcher.fetch_scoped(&context, request, signal).await
            });
        }
        let prepared = (|| -> Result<_> {
            context.check_binding_turn()?;
            request.method = super::http::normalize_method(&request.method)?;
            context.io.charge_subrequest().map_err(anyhow::Error::msg)?;
            shared::request(
                context,
                &request.method,
                &request.url,
                &request.headers,
                Some(&request.body),
                self.shared_route_bytes()?,
            )?;
            let guard = body_guard(context, Some(&request.body))?;
            Ok((
                guard,
                egress_gate_request(&context.io, cellule_logic::Channel::Service),
            ))
        })();
        match prepared {
            Ok((guard, gate)) => self.fetch_prepared(context, request, guard, gate, signal),
            Err(error) => Box::pin(async move { Err(error) }),
        }
    }

    /// `signal` lets a shared group's owned I/O end the call on abort.
    pub(crate) fn fetch_prepared(
        &self,
        context: &Context,
        request: Request,
        guard: RequestBodyGuard,
        gate: EgressGate,
        signal: Option<cellule_native::web::AbortSignal>,
    ) -> HandlerFuture<HttpResponse> {
        if let Err(error) = self.check_context(context) {
            return Box::pin(async move { Err(error) });
        }
        if let Some(worker) = &self.loaded {
            return worker
                .routed_entrypoint(self.entrypoint.as_ref())
                .fetch_prepared(context, request, guard, gate);
        }
        let fetcher = self.clone();
        let context = context.clone();
        shared::call(&context.clone(), signal.as_ref(), move |limit| async move {
            let (_, cancel, mut cancellation) = begin_call_cancellation();
            let (reply, receive) = oneshot::channel();
            let result = crate::host_service::fetch(
                gate,
                SvcCallReq {
                    cancel: Some(cancel),
                    generation: fetcher.generation,
                    script: fetcher.script,
                    entrypoint: fetcher.entrypoint,
                    url: request.url,
                    method: request.method,
                    body: request.body,
                    body_guard: guard,
                    headers: request.headers,
                    reply,
                },
                receive,
            )
            .await;
            cancellation.disarm();
            super::http::buffer(result?, limit).await
        })
    }

    pub fn rpc(
        &self,
        context: &Context,
        operation: crate::WorkerRpcOperation,
    ) -> HandlerFuture<Vec<u8>> {
        self.rpc_scoped(context, operation, None)
    }

    fn rpc_scoped(
        &self,
        context: &Context,
        operation: crate::WorkerRpcOperation,
        signal: Option<cellule_native::web::AbortSignal>,
    ) -> HandlerFuture<Vec<u8>> {
        if let Err(error) = self.check_context(context) {
            return Box::pin(async move { Err(error) });
        }
        if let Some(worker) = &self.loaded {
            return worker
                .routed_entrypoint(self.entrypoint.as_ref())
                .rpc(context, operation);
        }
        let prepared = context
            .check_binding_turn()
            .and_then(|_| context.io.charge_subrequest().map_err(anyhow::Error::msg))
            .and_then(|_| shared::rpc_request(context, &operation, self.shared_route_bytes()?))
            .map(|_| egress_gate_request(&context.io, cellule_logic::Channel::Service));
        let gate = match prepared {
            Ok(gate) => gate,
            Err(error) => return Box::pin(async move { Err(error) }),
        };
        let fetcher = self.clone();
        let context = context.clone();
        shared::call(&context.clone(), signal.as_ref(), move |limit| async move {
            let (reply, receive) = oneshot::channel();
            let entry = fetcher.entrypoint.unwrap_or(crate::WorkerFetchEntrypoint {
                name: "default".into(),
                props: Vec::new(),
            });
            let bytes = crate::host_service::rpc(
                gate,
                SvcRpcReq {
                    cancel: None,
                    generation: fetcher.generation,
                    script: fetcher.script,
                    entrypoint: entry.name,
                    props: entry.props,
                    operation,
                    reply,
                },
                receive,
            )
            .await?;
            if let Some(limit) = limit {
                anyhow::ensure!(bytes.len() <= limit, consensus::CommandFailure::Overloaded);
            }
            Ok(bytes)
        })
    }

    /// Abort an unfinished service or loaded-worker RPC without invalidating
    /// this reusable handle. The original abort reason reaches the caller.
    pub fn rpc_with_signal(
        &self,
        context: &Context,
        operation: crate::WorkerRpcOperation,
        signal: cellule_native::web::AbortSignal,
    ) -> HandlerFuture<Vec<u8>> {
        if let Err(reason) = signal.throw_if_aborted() {
            return Box::pin(async move { Err(reason.into()) });
        }
        let call = self.rpc_scoped(context, operation, Some(signal.clone()));
        Box::pin(async move {
            crate::asyncrt::select_biased! { "a service RPC caller abort wins an undelivered reply";
                reason=signal.cancelled()=>Err(reason.into()),result=call=>result,
            }
        })
    }

    pub fn fetch_with_signal(
        &self,
        context: &Context,
        request: Request,
        signal: cellule_native::web::AbortSignal,
    ) -> HandlerFuture<HttpResponse> {
        if let Err(reason) = signal.throw_if_aborted() {
            return Box::pin(async move { Err(reason.into()) });
        }
        let call = self.fetch_scoped(context, request, Some(signal.clone()));
        Box::pin(async move {
            crate::asyncrt::select_biased! { "a service caller abort wins an undelivered reply";
                reason=signal.cancelled()=>Err(reason.into()),result=call=>result,
            }
        })
    }
}

pub(super) fn body_guard(
    context: &Context,
    body: Option<&RequestBody>,
) -> Result<RequestBodyGuard> {
    match body.and_then(RequestBody::stream_id) {
        Some(id) => context
            .io
            .transfer_body_stream(id)
            .ok_or_else(|| anyhow!("fetch: body stream is not owned")),
        None => Ok(RequestBodyGuard(None)),
    }
}

impl Context {
    /// Resolve a declared service in this invocation's deployment. An explicit
    /// Fleet target also requires a matching host grant in that generation.
    pub fn service(&self, name: &str) -> Result<Fetcher> {
        self.check_binding_turn()?;
        let (_, script, entrypoint) = self
            .worker_config
            .services
            .iter()
            .find(|(binding, _, _)| binding == name)
            .ok_or_else(|| anyhow!("no service binding named {name}"))?;
        Ok(Fetcher {
            generation: self.service_generation()?,
            script: script.clone(),
            loaded: None,
            host: Arc::downgrade(self.io.host_services()),
            props_limit: self.io.host_services().loader_policy().max_props_bytes,
            entrypoint: entrypoint
                .as_ref()
                .map(|name| crate::WorkerFetchEntrypoint {
                    name: name.clone(),
                    props: Vec::new(),
                }),
        })
    }

    /// The deployment generation that serves this invocation's service calls.
    /// A shared invocation resolves it from its class and source schema.
    pub(crate) fn service_generation(&self) -> Result<crate::generation::GenerationId> {
        if self.raft_storage.is_none() {
            return Ok(self.generation);
        }
        self.io.host_services().raft_service_generation(
            &self.worker_config.script_name,
            &self
                .identity
                .as_ref()
                .ok_or(consensus::CommandFailure::Unavailable)?
                .class,
            crate::storage::capture_raft_dispatch()?
                .ok_or(consensus::CommandFailure::Unavailable)?
                .source_schema()?,
        )
    }

    pub fn exported_entrypoint(&self, name: impl Into<String>) -> Result<Fetcher> {
        self.check_turn()?;
        let loaded = match self.worker_config.origin {
            crate::worker_config::WorkerOrigin::Deployment => None,
            crate::worker_config::WorkerOrigin::Dynamic => {
                Some(super::loader::CallOrigin::for_context(self)?)
            }
        };
        Ok(Fetcher {
            generation: self.generation,
            script: self.worker_config.script_name.clone(),
            loaded,
            host: Arc::downgrade(self.io.host_services()),
            props_limit: self.io.host_services().loader_policy().max_props_bytes,
            entrypoint: Some(crate::WorkerFetchEntrypoint {
                name: name.into(),
                props: Vec::new(),
            }),
        })
    }

    pub fn environment_fetcher(&self, value: &Value) -> Result<Fetcher> {
        self.check_turn()?;
        let Value::Reference(index) = value else {
            return Err(anyhow!("environment value is not a service capability"));
        };
        let graph = self
            .loaded_environment
            .as_ref()
            .ok_or_else(|| anyhow!("this worker has no loaded environment"))?;
        let Some(Object::Object(fields)) = graph.objects.get(*index as usize) else {
            return Err(anyhow!("environment value is not a service capability"));
        };
        let key = Value::from(ENV_SERVICE_MARKER);
        let route = fields
            .iter()
            .find_map(|(name, value)| (name == &key).then_some(value))
            .ok_or_else(|| anyhow!("environment value is not a service capability"))?;
        let Value::Number(route) = route else {
            return Err(anyhow!("invalid environment service capability"));
        };
        anyhow::ensure!(
            route.is_finite() && *route >= 0.0 && route.fract() == 0.0,
            "invalid environment service capability"
        );
        let index = *route as usize;
        let env = self
            .worker_config
            .loader_env
            .as_ref()
            .ok_or_else(|| anyhow!("missing environment route table"))?;
        let route = env
            .routes
            .get(index)
            .ok_or_else(|| anyhow!("environment service capability has no supplied route"))?;
        if let Some(fetcher) = self.worker_config.native_environment_fetchers.get(index) {
            return Ok(fetcher.clone());
        }
        Ok(Fetcher::from_route(
            self.generation,
            route,
            self.io.host_services(),
        ))
    }

    /// Perform SDK outbound HTTP through this worker's configured authority.
    /// This policy does not sandbox arbitrary Rust network access.
    ///
    /// On a shared group a streamed request body is read inside the
    /// invocation, within the source checkpoint bound and the original
    /// deadline, before the call proves its source.
    pub fn fetch(&self, request: super::http::OutboundRequest) -> HandlerFuture<HttpResponse> {
        self.fetch_scoped(request, None)
    }

    fn fetch_scoped(
        &self,
        mut request: super::http::OutboundRequest,
        signal: Option<cellule_native::web::AbortSignal>,
    ) -> HandlerFuture<HttpResponse> {
        if self.raft_storage.is_some() && matches!(request.body, Some(RequestBody::Stream(_))) {
            let prepared = (|| -> Result<_> {
                self.check_binding_turn()?;
                request.method = super::http::normalize_method(&request.method)?;
                let limit =
                    shared::body_budget(self, &request.method, &request.url, &request.headers, 0)?;
                let body = request
                    .body
                    .take()
                    .ok_or(consensus::CommandFailure::UnsupportedCapability)?;
                Ok((body, limit))
            })();
            let context = self.clone();
            return Box::pin(async move {
                let (body, limit) = prepared?;
                request.body = Some(super::http::materialize(&context, body, limit).await?);
                context.fetch_scoped(request, signal).await
            });
        }
        let prepared = (|| -> Result<_> {
            self.check_binding_turn()?;
            request.method = super::http::normalize_method(&request.method)?;
            self.io.charge_subrequest().map_err(anyhow::Error::msg)?;
            anyhow::ensure!(self.worker_config.egress != EgressPolicy::Deny, "{DENIED}");
            shared::request(
                self,
                &request.method,
                &request.url,
                &request.headers,
                request.body.as_ref(),
                0,
            )?;
            let guard = body_guard(self, request.body.as_ref())?;
            Ok((
                guard,
                egress_gate_request(&self.io, cellule_logic::Channel::Fetch),
            ))
        })();
        let (guard, gate) = match prepared {
            Ok(prepared) => prepared,
            Err(error) => return Box::pin(async move { Err(error) }),
        };
        if let Some(fetcher) = &self.worker_config.native_outbound_broker {
            return fetcher.fetch_prepared(
                self,
                Request {
                    url: request.url,
                    method: request.method,
                    headers: request.headers,
                    body: request.body.unwrap_or_else(|| Vec::new().into()),
                    entrypoint: None,
                },
                guard,
                gate,
                signal,
            );
        }
        let context = self.clone();
        shared::call(&context.clone(), signal.as_ref(), move |limit| async move {
            let (_, cancel, mut cancellation) = begin_call_cancellation();
            let result = match context.worker_config.egress.clone() {
                EgressPolicy::Broker(broker) => {
                    let (reply, receive) = oneshot::channel();
                    crate::host_service::fetch(
                        gate,
                        SvcCallReq {
                            cancel: Some(cancel),
                            generation: broker.generation,
                            script: broker.script,
                            entrypoint: broker.entrypoint,
                            url: request.url,
                            method: request.method,
                            body: request.body.unwrap_or_else(|| Vec::new().into()),
                            body_guard: guard,
                            headers: request.headers,
                            reply,
                        },
                        receive,
                    )
                    .await
                }
                EgressPolicy::Allow => {
                    let head = crate::host_fetch::fetch(
                        context.io.clone(),
                        request.method,
                        request.url,
                        request.body,
                        request.headers,
                        request.redirect.as_str(),
                        guard,
                        gate,
                        Some(cancel),
                        context.trace,
                    )
                    .await
                    .map_err(anyhow::Error::msg)?;
                    head.into_http().map_err(anyhow::Error::msg)
                }
                EgressPolicy::Deny => {
                    unreachable!("outbound authority was checked before suspension")
                }
            };
            cancellation.disarm();
            super::http::buffer(result?, limit).await
        })
    }

    pub fn fetch_with_signal(
        &self,
        request: super::http::OutboundRequest,
        signal: cellule_native::web::AbortSignal,
    ) -> HandlerFuture<HttpResponse> {
        if let Err(reason) = signal.throw_if_aborted() {
            return Box::pin(async move { Err(reason.into()) });
        }
        // On a shared group the owned I/O also observes the signal, so an
        // abort ends a call whose writer is parked.
        let call = self.fetch_scoped(request, Some(signal.clone()));
        Box::pin(async move {
            crate::asyncrt::select_biased! { "an outbound caller abort wins an undelivered reply";
                reason=signal.cancelled()=>Err(reason.into()),result=call=>result,
            }
        })
    }
}
