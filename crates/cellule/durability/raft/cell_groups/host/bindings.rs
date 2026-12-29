// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A declared script/class namespace selects one physical routing capability.

use super::*;
use crate::application::cell_bindings::{Host, Route};

#[derive(Clone, Copy)]
enum Access {
    Binding,
    SqlOperator,
    QueueOperator,
    KvOperator,
    WorkflowOperator,
    Operator,
    Event,
}

impl CellGroupHost {
    pub(crate) fn sandbox_configuration(
        &self,
        source: &CellHistory,
        configuration: [u8; 32],
        scope: &str,
    ) -> Result<String, CellDispatchError> {
        self.inner.check_lifecycle()?;
        let key = (source.cluster, source.namespace);
        let owner = self
            .inner
            .namespaces
            .get(&key)
            .ok_or(CellDispatchError::runtime(RuntimeError::NotFound))?;
        if owner.class.cell_configuration_digest() != Some(configuration)
            || !owner.class.has_sandbox_catalog()
            || !owner.class.allows_cell_binding(scope)
        {
            return Err(CellDispatchError::Invalid("sandbox parent configuration"));
        }
        let class = scope
            .split_once(':')
            .ok_or(CellDispatchError::Invalid("sandbox target scope"))?
            .0;
        let (_, target) = select(&self.inner.namespaces, key, configuration, class)?;
        target
            .class
            .sandbox_configuration()
            .map(str::to_owned)
            .ok_or(CellDispatchError::Invalid(
                "sandbox target is not an execution namespace",
            ))
    }

    pub(crate) fn enrolled_event_configuration(
        &self,
        history: &CellHistory,
        request: CellEnrollmentRequest,
        enrollment: &CellEnrollmentResponse,
        input: &[u8],
    ) -> anyhow::Result<Option<serde_json::Value>> {
        self.inner.check_lifecycle()?;
        let binding = self
            .inner
            .namespaces
            .get(&(history.cluster, history.namespace))
            .ok_or(CellDispatchError::runtime(RuntimeError::NotFound))?;
        binding
            .class
            .enrolled_event_configuration(history, request, enrollment, input)
    }

    pub(crate) fn event_sources(
        &self,
    ) -> Result<Vec<Arc<crate::application::storage::EventSourceConfiguration>>, CellDispatchError>
    {
        self.inner.check_lifecycle()?;
        let mut sources = Vec::new();
        for binding in self.inner.namespaces.values() {
            if let Some(source) = binding.class.event_source_configuration() {
                if !sources.iter().any(|old| Arc::ptr_eq(old, &source)) {
                    sources.push(source);
                }
            }
        }
        Ok(sources)
    }

    pub(crate) fn event_binding_route(
        &self,
        source: &CellHistory,
        configuration: [u8; 32],
        scope: &str,
        method: &str,
        authority: &crate::application::consensus::native_event_rpc::Authority,
        log: &crate::raft::storage::ReplicaLog,
    ) -> Result<Route, CellDispatchError> {
        self.inner.check_lifecycle()?;
        let owner = self
            .inner
            .namespaces
            .get(&(source.cluster, source.namespace))
            .ok_or(CellDispatchError::runtime(RuntimeError::NotFound))?;
        if owner.class.cell_configuration_digest() != Some(configuration) {
            return Err(CellDispatchError::Registration(
                RegistrationError::ContractMismatch,
            ));
        }
        if let crate::application::consensus::native_event_rpc::Authority::Sandbox(caller) =
            authority
        {
            if !caller.source.matches(source)
                || !owner.class.has_sandbox_catalog()
                || !owner.class.allows_cell_binding(scope)
            {
                return Err(CellDispatchError::Invalid("sandbox parent admission"));
            }
            caller
                .target_name(scope, method)
                .map_err(|_| CellDispatchError::Invalid("sandbox target authority"))?;
            let class = scope
                .split_once(':')
                .ok_or(CellDispatchError::Invalid("sandbox target scope"))?
                .0;
            let (key, target) = select(
                &self.inner.namespaces,
                (source.cluster, source.namespace),
                configuration,
                class,
            )?;
            if target.class.sandbox_configuration() != Some(caller.configuration()) {
                return Err(CellDispatchError::Invalid(
                    "sandbox execution configuration",
                ));
            }
            let mut selected = route(key, target, scope, method, Access::Event)?;
            selected.history_hint = target
                .dispatcher
                .applied_history_hint(log, &selected.cell)?;
            return Ok(selected);
        }
        let mut selected =
            self.select_event_route(Some(source.cluster), scope, method, authority, log)?;
        if crate::application::consensus::native_event_query::is_metadata(method) {
            let class = scope
                .split_once(':')
                .ok_or(CellDispatchError::Invalid("event metadata scope"))?
                .0;
            selected.contract = crate::application::consensus::native_event_query::contract(class);
        }
        Ok(selected)
    }

    pub(crate) fn event_ingress_route(
        &self,
        scope: &str,
        method: &str,
        authority: &crate::application::consensus::native_event_rpc::Authority,
        log: &crate::raft::storage::ReplicaLog,
    ) -> Result<Route, CellDispatchError> {
        self.inner.check_lifecycle()?;
        self.select_event_route(None, scope, method, authority, log)
    }

    pub(crate) fn event_query_route(
        &self,
        scope: &str,
        method: &str,
        authority: &crate::application::consensus::native_event_rpc::Authority,
        log: &crate::raft::storage::ReplicaLog,
    ) -> Result<Route, CellDispatchError> {
        if !crate::application::consensus::native_event_query::is_metadata(method) {
            return Err(CellDispatchError::Invalid("event metadata method"));
        }
        let mut selected = self.event_ingress_route(scope, method, authority, log)?;
        let class = scope
            .split_once(':')
            .ok_or(CellDispatchError::Invalid("event metadata scope"))?
            .0;
        selected.contract = crate::application::consensus::native_event_query::contract(class);
        Ok(selected)
    }

    fn select_event_route(
        &self,
        cluster: Option<cellule_logic::consensus::ClusterId>,
        scope: &str,
        method: &str,
        authority: &crate::application::consensus::native_event_rpc::Authority,
        log: &crate::raft::storage::ReplicaLog,
    ) -> Result<Route, CellDispatchError> {
        if matches!(
            authority,
            crate::application::consensus::native_event_rpc::Authority::Sandbox(_)
        ) {
            return Err(CellDispatchError::Invalid(
                "sandbox requires an authenticated parent binding",
            ));
        }
        if let crate::application::consensus::native_event_rpc::Authority::Source(caller) =
            authority
        {
            if cluster.is_some() {
                return Err(CellDispatchError::Invalid(
                    "source administration is not a cell binding",
                ));
            }
            caller
                .validate_target(scope, method)
                .map_err(|_| CellDispatchError::Invalid("source operator authority"))?;
            return self.source_operator_route(scope, log);
        }
        authority
            .target_name(scope, method)
            .map_err(|_| CellDispatchError::Invalid("event binding authority"))?;
        let (key, target) = select_event(&self.inner.namespaces, cluster, scope)?;
        let mut selected = route(key, target, scope, method, Access::Event)?;
        selected.history_hint = target
            .dispatcher
            .applied_history_hint(log, &selected.cell)?;
        Ok(selected)
    }

    pub(crate) fn prepare_binding_kv_payload(
        &self,
        source: &CellHistory,
        configuration: [u8; 32],
        scope: &str,
        digest: [u8; 32],
        length: u64,
        log: &crate::raft::storage::ReplicaLog,
    ) -> Result<Option<(CellHistory, CellGroupPayloadReference)>, CellDispatchError> {
        let route = self.binding_route(
            source,
            configuration,
            scope,
            crate::application::kv::raft_wire::PREPARE,
            log,
        )?;
        self.prepare_kv_payload(&route, digest, length, log)
    }

    pub(crate) fn prepare_ingress_kv_payload(
        &self,
        scope: &str,
        digest: [u8; 32],
        length: u64,
        log: &crate::raft::storage::ReplicaLog,
    ) -> Result<Option<(CellHistory, CellGroupPayloadReference)>, CellDispatchError> {
        let route = self.kv_route(
            scope,
            crate::application::kv::raft_wire::PREPARE,
            log,
            Access::Binding,
        )?;
        self.prepare_kv_payload(&route, digest, length, log)
    }

    fn prepare_kv_payload(
        &self,
        route: &Route,
        digest: [u8; 32],
        length: u64,
        log: &crate::raft::storage::ReplicaLog,
    ) -> Result<Option<(CellHistory, CellGroupPayloadReference)>, CellDispatchError> {
        let Some(history) = &route.history_hint else {
            return Ok(None);
        };
        // This observation may select only immutable data keys. Publication
        // still follows source-proof admission; the actual write independently
        // resolves/fences its current history and verifies complete bytes.
        let store = self.kv_store_for_route(history, route)?;
        let reference = store
            .prepare_reference(history, digest, length)
            .map_err(|error| {
                CellDispatchError::Invalid(match error {
                    crate::raft::cell_groups::CellGroupPayloadError::Invalid(reason) => reason,
                    _ => "KV payload preparation",
                })
            })?;
        log.performance().increment(
            crate::raft::performance::Counter::CellKvLocalPayloadPreparations,
            1,
        );
        Ok(Some((history.clone(), reference)))
    }

    pub(crate) fn kv_binding_payload_store(
        &self,
        source: &CellHistory,
        configuration: [u8; 32],
        target: &CellHistory,
        log: &crate::raft::storage::ReplicaLog,
    ) -> Result<CellGroupPayloadStore, CellDispatchError> {
        let route = self.binding_route(
            source,
            configuration,
            target.cell.as_str(),
            crate::application::kv::raft_wire::PREPARE,
            log,
        )?;
        self.kv_store_for_route(target, &route)
    }

    pub(crate) fn kv_ingress_payload_store(
        &self,
        target: &CellHistory,
        log: &crate::raft::storage::ReplicaLog,
    ) -> Result<CellGroupPayloadStore, CellDispatchError> {
        let route = self.kv_route(
            target.cell.as_str(),
            crate::application::kv::raft_wire::PREPARE,
            log,
            Access::Binding,
        )?;
        self.kv_store_for_route(target, &route)
    }

    fn kv_store_for_route(
        &self,
        target: &CellHistory,
        route: &Route,
    ) -> Result<CellGroupPayloadStore, CellDispatchError> {
        if route.cluster != target.cluster
            || route.namespace != target.namespace
            || route.cell != target.cell
        {
            return Err(CellDispatchError::Invalid("KV payload route differs"));
        }
        let binding = self
            .inner
            .namespaces
            .get(&(target.cluster, target.namespace))
            .ok_or(CellDispatchError::runtime(RuntimeError::NotFound))?;
        if binding.class.name() != crate::deploy::KV_CLASS {
            return Err(CellDispatchError::Invalid("KV payload class"));
        }
        let pool = self
            .inner
            .payloads
            .as_ref()
            .ok_or(CellDispatchError::Invalid(
                "KV payload owner is unavailable",
            ))?;
        binding
            .dispatcher
            .directory()
            .namespace()
            .cell_payloads(pool)
            .map_err(|_| CellDispatchError::Invalid("KV payload namespace"))
    }

    pub(crate) fn kv_payload_store(
        &self,
        source: &CellHistory,
        configuration: [u8; 32],
    ) -> Result<CellGroupPayloadStore, CellDispatchError> {
        self.inner.check_lifecycle()?;
        let binding = self
            .inner
            .namespaces
            .get(&(source.cluster, source.namespace))
            .ok_or(CellDispatchError::runtime(RuntimeError::NotFound))?;
        if binding.class.name() != crate::deploy::KV_CLASS
            || binding.class.cell_configuration_digest() != Some(configuration)
        {
            return Err(CellDispatchError::Registration(
                RegistrationError::ContractMismatch,
            ));
        }
        let pool = self
            .inner
            .payloads
            .as_ref()
            .ok_or(CellDispatchError::Invalid(
                "KV payload owner is unavailable",
            ))?;
        binding
            .dispatcher
            .directory()
            .namespace()
            .cell_payloads(pool)
            .map_err(|_| CellDispatchError::Invalid("KV payload namespace"))
    }

    pub(crate) fn install_binding_host(
        &self,
        host: Arc<dyn Host>,
    ) -> Result<(), CellDispatchError> {
        self.inner.check_lifecycle()?;
        for binding in self.inner.namespaces.values() {
            binding
                .dispatcher
                .bindings
                .set(host.clone())
                .map_err(|_| CellDispatchError::runtime(RuntimeError::AlreadyAttached))?;
        }
        Ok(())
    }

    pub(crate) fn binding_route(
        &self,
        source: &CellHistory,
        configuration: [u8; 32],
        scope: &str,
        method: &str,
        log: &crate::raft::storage::ReplicaLog,
    ) -> Result<Route, CellDispatchError> {
        self.inner.check_lifecycle()?;
        let key = (source.cluster, source.namespace);
        let owner = self
            .inner
            .namespaces
            .get(&key)
            .ok_or(CellDispatchError::runtime(RuntimeError::NotFound))?;
        if owner.class.cell_configuration_digest() != Some(configuration) {
            return Err(CellDispatchError::Registration(
                RegistrationError::ContractMismatch,
            ));
        }
        let (class, _) = scope
            .split_once(':')
            .ok_or(CellDispatchError::Invalid("cell binding scope"))?;
        if !owner.class.allows_cell_binding(scope) {
            return Err(CellDispatchError::execution(
                crate::raft::execution::ExecutionError::Refused(
                    cellule_logic::consensus::CommandFailure::UnsupportedCapability,
                ),
            ));
        }
        let (target_key, target) = if crate::application::event_stream::is_event_scope(scope) {
            select_event(&self.inner.namespaces, Some(source.cluster), scope)?
        } else if class == crate::deploy::QUEUE_CLASS {
            select_queue(&self.inner.namespaces, Some(source.cluster), scope)?
        } else {
            select(&self.inner.namespaces, key, configuration, class)?
        };
        let mut route = route(target_key, target, scope, method, Access::Binding)?;
        route.history_hint = target.dispatcher.applied_history_hint(log, &route.cell)?;
        Ok(route)
    }

    /// Admit broker redrive along the destination consumer's declared DLQ edge.
    /// This capability is separate from ordinary application binding lookup.
    pub(crate) fn queue_redrive_route(
        &self,
        source: &CellHistory,
        configuration: [u8; 32],
        scope: &str,
        log: &crate::raft::storage::ReplicaLog,
    ) -> Result<Route, CellDispatchError> {
        self.inner.check_lifecycle()?;
        let namespaces = &self.inner.namespaces;
        let (source_key, owner) =
            select_queue(namespaces, Some(source.cluster), source.cell.as_str())?;
        if source_key != (source.cluster, source.namespace)
            || owner.class.cell_configuration_digest() != Some(configuration)
        {
            return Err(CellDispatchError::Registration(
                RegistrationError::ContractMismatch,
            ));
        }
        let (target_key, target) = select_queue(namespaces, Some(source.cluster), scope)?;
        if !owner.class.allows_cell_binding(scope)
            && !target
                .class
                .queue_redrives_from(scope, source.cell.as_str())
        {
            return Err(CellDispatchError::execution(
                crate::raft::execution::ExecutionError::Refused(
                    cellule_logic::consensus::CommandFailure::UnsupportedCapability,
                ),
            ));
        }
        let mut route = route(
            target_key,
            target,
            scope,
            crate::application::queue::ACCEPT_TRANSFER,
            Access::Binding,
        )?;
        route.history_hint = target.dispatcher.applied_history_hint(log, &route.cell)?;
        Ok(route)
    }

    /// A stateless native caller can select only its immutable deployment's
    /// declared factory. Multiple loaded namespaces remain ambiguous.
    pub(crate) fn native_ingress_route(
        &self,
        configuration: [u8; 32],
        scope: &str,
        method: &str,
        log: &crate::raft::storage::ReplicaLog,
    ) -> Result<Route, CellDispatchError> {
        self.inner.check_lifecycle()?;
        let class = scope
            .split_once(':')
            .map(|(class, _)| class)
            .ok_or(CellDispatchError::Invalid("native ingress scope"))?;
        let mut candidates = self.inner.namespaces.iter().filter(|(_, binding)| {
            binding.class.name() == class
                && binding.class.cell_configuration_digest() == Some(configuration)
                && binding.class.has_native_ingress()
        });
        let (key, target) = candidates.next().ok_or(CellDispatchError::Invalid(
            "declared native namespace is missing",
        ))?;
        if candidates.next().is_some() {
            return Err(CellDispatchError::Invalid(
                "declared native namespace is ambiguous",
            ));
        }
        let mut selected = route(*key, target, scope, method, Access::Binding)?;
        selected.history_hint = target
            .dispatcher
            .applied_history_hint(log, &selected.cell)?;
        Ok(selected)
    }

    /// Reuse the exact binding/configuration authorization before selecting a
    /// pure resource query. No constructor or enrollment may run on this path.
    pub(crate) fn resource_read_route(
        &self,
        source: Option<&CellHistory>,
        configuration: Option<[u8; 32]>,
        scope: &str,
        method: &str,
        log: &crate::raft::storage::ReplicaLog,
    ) -> Result<Route, CellDispatchError> {
        let operation = crate::application::cell_bindings::read_operation(scope, method)
            .ok_or(CellDispatchError::Invalid("resource read operation"))?;
        let (class, _) = scope
            .split_once(':')
            .ok_or(CellDispatchError::Invalid("resource read scope"))?;
        let mut selected = match (source, configuration) {
            (Some(source), Some(configuration)) => {
                self.binding_route(source, configuration, scope, method, log)?
            }
            (None, _) if class == crate::deploy::SQL_CLASS => {
                self.sql_ingress_route(scope, method, log)?
            }
            (None, Some(configuration)) => {
                self.native_ingress_route(configuration, scope, method, log)?
            }
            _ => return Err(CellDispatchError::Invalid("resource read authorization")),
        };
        let target = self
            .inner
            .namespaces
            .get(&(selected.cluster, selected.namespace))
            .ok_or(CellDispatchError::runtime(RuntimeError::NotFound))?;
        if target.class.name() != class
            || !(class == crate::deploy::SQL_CLASS || crate::deploy::is_workflow_class(class))
        {
            return Err(CellDispatchError::Invalid("resource read class"));
        }
        selected.contract = target
            .class
            .contract(operation)
            .filter(|contract| contract.kind == crate::application::consensus::OperationKind::Query)
            .ok_or(CellDispatchError::Invalid("resource query contract"))?;
        Ok(selected)
    }

    /// A metrics reader retains the same compiled Queue binding authorization
    /// as its old RPC. The private query contract adds no operator capability.
    pub(crate) fn queue_metrics_route(
        &self,
        source: Option<&CellHistory>,
        configuration: Option<[u8; 32]>,
        scope: &str,
        log: &crate::raft::storage::ReplicaLog,
    ) -> Result<Route, CellDispatchError> {
        let mut selected = match (source, configuration) {
            (Some(source), Some(configuration)) => {
                self.binding_route(source, configuration, scope, "__queueMetrics", log)?
            }
            (Some(_), None) => {
                return Err(CellDispatchError::Invalid(
                    "Queue metrics source configuration",
                ))
            }
            (None, Some(configuration)) => {
                self.native_ingress_route(configuration, scope, "__queueMetrics", log)?
            }
            (None, None) => self.sql_ingress_route(scope, "__queueMetrics", log)?,
        };
        let target = self
            .inner
            .namespaces
            .get(&(selected.cluster, selected.namespace))
            .ok_or(CellDispatchError::runtime(RuntimeError::NotFound))?;
        selected.contract = target
            .class
            .queue_metrics_query_contract()
            .ok_or(CellDispatchError::Invalid("Queue metrics query contract"))?;
        Ok(selected)
    }

    /// Stateless SQL has no source namespace. A global database identity must
    /// select exactly one loaded SQL service; multiple clusters are ambiguous.
    pub(crate) fn sql_ingress_route(
        &self,
        scope: &str,
        method: &str,
        log: &crate::raft::storage::ReplicaLog,
    ) -> Result<Route, CellDispatchError> {
        let class = scope
            .split_once(':')
            .map(|(class, _)| class)
            .ok_or(CellDispatchError::Invalid("builtin binding scope"))?;
        if crate::application::event_stream::is_event_scope(scope) {
            let (key, target) = select_event(&self.inner.namespaces, None, scope)?;
            let mut route = route(key, target, scope, method, Access::Binding)?;
            route.history_hint = target.dispatcher.applied_history_hint(log, &route.cell)?;
            return Ok(route);
        }
        if class == crate::deploy::SQL_CLASS {
            return self.sql_route(scope, method, log, Access::Binding);
        }
        if class == crate::deploy::KV_CLASS {
            return self.kv_route(scope, method, log, Access::Binding);
        }
        if class != crate::deploy::QUEUE_CLASS {
            return Err(CellDispatchError::Invalid("builtin binding class"));
        }
        self.queue_route(scope, method, log, Access::Binding)
    }

    pub(crate) fn queue_operator_route(
        &self,
        scope: &str,
        log: &crate::raft::storage::ReplicaLog,
    ) -> Result<Route, CellDispatchError> {
        self.queue_route(
            scope,
            crate::application::queue::OPERATOR,
            log,
            Access::QueueOperator,
        )
    }

    /// Reuse a stateless KV read's already authorized route without consuming a
    /// second request. The caller still performs ordinary history selection
    /// before using this query route; this metadata grants no serving authority.
    pub(crate) fn kv_inline_read_route(
        &self,
        selected: &Route,
        method: &str,
    ) -> Result<Option<Route>, CellDispatchError> {
        self.inner.check_lifecycle()?;
        let target = self
            .inner
            .namespaces
            .get(&(selected.cluster, selected.namespace))
            .ok_or(CellDispatchError::runtime(RuntimeError::NotFound))?;
        let Some(contract) = target.class.kv_inline_read_contract(method) else {
            return Ok(None);
        };
        if target.class.binding_contract(method).as_ref() != Some(&selected.contract) {
            return Ok(None);
        }
        if contract.kind != crate::application::consensus::OperationKind::Query {
            return Err(CellDispatchError::Invalid("KV inline query contract"));
        }
        let mut read = selected.clone();
        read.contract = contract;
        Ok(Some(read))
    }

    pub(crate) fn workflow_operator_route(
        &self,
        scope: &str,
        log: &crate::raft::storage::ReplicaLog,
    ) -> Result<Route, CellDispatchError> {
        self.inner.check_lifecycle()?;
        let class = scope
            .split_once(':')
            .map(|(class, _)| class)
            .filter(|class| crate::deploy::is_workflow_class(class))
            .ok_or(CellDispatchError::Invalid("Workflow operator scope"))?;
        let mut candidates = self
            .inner
            .namespaces
            .iter()
            .filter(|(_, b)| b.class.name() == class);
        let (key, target) = candidates
            .next()
            .ok_or(CellDispatchError::Invalid("Workflow namespace is missing"))?;
        if candidates.next().is_some() {
            return Err(CellDispatchError::Invalid(
                "Workflow namespace is ambiguous",
            ));
        }
        let mut selected = route(
            *key,
            target,
            scope,
            crate::application::workflow::OPERATOR,
            Access::WorkflowOperator,
        )?;
        selected.history_hint = target
            .dispatcher
            .applied_history_hint(log, &selected.cell)?;
        Ok(selected)
    }

    /// The one loaded namespace of the scope's class. Inspection never
    /// selects or enrolls another cell.
    pub(crate) fn operator_route(
        &self,
        scope: &str,
        log: &crate::raft::storage::ReplicaLog,
    ) -> Result<Route, CellDispatchError> {
        self.inner.check_lifecycle()?;
        let (key, target) = select_class_owner(&self.inner.namespaces, scope, |binding| {
            binding.class.operator_query_contract().is_some()
        })?;
        let contract = crate::application::consensus::native_operator_query::contract();
        let mut selected = route(key, target, scope, &contract.operation, Access::Operator)?;
        selected.history_hint = target
            .dispatcher
            .applied_history_hint(log, &selected.cell)?;
        Ok(selected)
    }

    /// Outbox administration of an existing source cell. It enters the
    /// owning turn through the private event command and never enrolls one.
    pub(crate) fn source_operator_route(
        &self,
        scope: &str,
        log: &crate::raft::storage::ReplicaLog,
    ) -> Result<Route, CellDispatchError> {
        self.inner.check_lifecycle()?;
        let (key, target) = select_class_owner(&self.inner.namespaces, scope, |binding| {
            binding.class.event_source_configuration().is_some()
                && binding.class.event_contract().is_some()
        })?;
        let contract =
            crate::application::consensus::native_event_rpc::contract(target.class.name());
        let mut selected = route(key, target, scope, &contract.operation, Access::Event)?;
        selected.history_hint = target
            .dispatcher
            .applied_history_hint(log, &selected.cell)?;
        if selected.history_hint.is_none() {
            return Err(CellDispatchError::runtime(RuntimeError::NotFound));
        }
        Ok(selected)
    }

    pub(crate) fn kv_operator_route(
        &self,
        scope: &str,
        log: &crate::raft::storage::ReplicaLog,
    ) -> Result<Route, CellDispatchError> {
        self.kv_route(
            scope,
            crate::application::kv::OPERATOR,
            log,
            Access::KvOperator,
        )
    }

    fn kv_route(
        &self,
        scope: &str,
        method: &str,
        log: &crate::raft::storage::ReplicaLog,
        access: Access,
    ) -> Result<Route, CellDispatchError> {
        self.inner.check_lifecycle()?;
        let mut services = self
            .inner
            .namespaces
            .iter()
            .filter(|(_, binding)| binding.class.name() == crate::deploy::KV_CLASS);
        let (key, target) = services.next().ok_or(CellDispatchError::Invalid(
            "declared KV namespace is missing",
        ))?;
        if services.next().is_some() {
            return Err(CellDispatchError::Invalid(
                "declared KV namespace is ambiguous",
            ));
        }
        let mut route = route(*key, target, scope, method, access)?;
        route.history_hint = target.dispatcher.applied_history_hint(log, &route.cell)?;
        Ok(route)
    }

    fn queue_route(
        &self,
        scope: &str,
        method: &str,
        log: &crate::raft::storage::ReplicaLog,
        access: Access,
    ) -> Result<Route, CellDispatchError> {
        self.inner.check_lifecycle()?;
        let (key, target) = select_queue(&self.inner.namespaces, None, scope)?;
        let mut route = route(key, target, scope, method, access)?;
        route.history_hint = target.dispatcher.applied_history_hint(log, &route.cell)?;
        Ok(route)
    }

    pub(crate) fn sql_operator_route(
        &self,
        scope: &str,
        log: &crate::raft::storage::ReplicaLog,
    ) -> Result<Route, CellDispatchError> {
        self.sql_route(
            scope,
            crate::application::sql::operator::METHOD,
            log,
            Access::SqlOperator,
        )
    }

    fn sql_route(
        &self,
        scope: &str,
        method: &str,
        log: &crate::raft::storage::ReplicaLog,
        access: Access,
    ) -> Result<Route, CellDispatchError> {
        self.inner.check_lifecycle()?;
        let mut services = self
            .inner
            .namespaces
            .iter()
            .filter(|(_, binding)| binding.class.name() == crate::deploy::SQL_CLASS);
        let (key, target) = services.next().ok_or(CellDispatchError::Invalid(
            "declared SQL namespace is missing",
        ))?;
        if services.next().is_some() {
            return Err(CellDispatchError::Invalid(
                "declared SQL namespace is ambiguous",
            ));
        }
        let mut route = route(*key, target, scope, method, access)?;
        route.history_hint = target.dispatcher.applied_history_hint(log, &route.cell)?;
        Ok(route)
    }
}

fn route(
    target_key: (ClusterId, NamespaceId),
    target: &Binding,
    scope: &str,
    method: &str,
    access: Access,
) -> Result<Route, CellDispatchError> {
    let (config, _, _) = target.dispatcher.host_binding()?;
    let limits = target
        .storage
        .lock()
        .map_err(|_| CellDispatchError::runtime(RuntimeError::Closed))?
        .as_ref()
        .ok_or(CellDispatchError::runtime(RuntimeError::Closed))?
        .options_limits();
    let contract = match access {
        Access::Binding => target.class.binding_contract(method),
        Access::SqlOperator => target.class.sql_operator_contract(),
        Access::QueueOperator => target.class.queue_operator_contract(),
        Access::KvOperator => target.class.kv_operator_contract(),
        Access::WorkflowOperator => target.class.workflow_operator_contract(),
        Access::Operator => target.class.operator_query_contract(),
        Access::Event => target.class.event_contract(),
    }
    .ok_or_else(|| {
        CellDispatchError::Registration(RegistrationError::UnknownOperation(method.into()))
    })?;
    Ok(Route {
        cluster: target_key.0,
        namespace: target_key.1,
        cell: cellule_logic::cell_group::CellId::new(scope)
            .map_err(|_| CellDispatchError::Invalid("cell binding identity"))?,
        schema: config.schema_digest,
        contract,
        admission: if matches!(access, Access::Event) {
            crate::application::consensus::CommandAdmission::Event
        } else {
            crate::application::consensus::CommandAdmission::Public
        },
        durability: config.minimum_durability,
        history_hint: None,
        max_input_bytes: target.dispatcher.input_limit(),
        max_result_bytes: limits.max_result_bytes,
        max_retry_window_ms: limits.max_retry_window_ms,
        json_only: if matches!(access, Access::Event | Access::Operator) {
            false
        } else {
            target
                .class
                .binding_json_only(method)
                .ok_or(CellDispatchError::Invalid("cell binding codec"))?
        },
    })
}

pub(super) fn validate(
    namespaces: &BTreeMap<(ClusterId, NamespaceId), Arc<Binding>>,
) -> Result<(), CellDispatchError> {
    for (key, source) in namespaces {
        let Some(configuration) = source.class.cell_configuration_digest() else {
            continue;
        };
        for class in source.class.cell_binding_classes().into_iter().flatten() {
            if class == crate::deploy::EVENT_STREAM_CLASS
                || class == crate::deploy::EVENT_CATALOG_CLASS
            {
                for scope in source
                    .class
                    .cell_event_scopes()
                    .into_iter()
                    .flatten()
                    .filter(|scope| {
                        scope.split_once(':').is_some_and(|(owner, _)| {
                            owner == class
                                || (class == crate::deploy::EVENT_STREAM_CLASS
                                    && owner == crate::deploy::EVENT_CATALOG_CLASS)
                        })
                    })
                {
                    select_event_owner(namespaces, Some(key.0), class, scope)?;
                }
            } else if class == crate::deploy::QUEUE_CLASS {
                for scope in source.class.cell_queue_scopes().into_iter().flatten() {
                    select_queue(namespaces, Some(key.0), scope)?;
                }
            } else {
                select(namespaces, *key, configuration, class)?;
            }
        }
    }
    Ok(())
}

fn select_event<'a>(
    namespaces: &'a BTreeMap<(ClusterId, NamespaceId), Arc<Binding>>,
    cluster: Option<ClusterId>,
    scope: &str,
) -> Result<((ClusterId, NamespaceId), &'a Binding), CellDispatchError> {
    let class = scope
        .split_once(':')
        .ok_or(CellDispatchError::Invalid("event scope"))?
        .0;
    select_event_owner(namespaces, cluster, class, scope)
}

fn select_event_owner<'a>(
    namespaces: &'a BTreeMap<(ClusterId, NamespaceId), Arc<Binding>>,
    cluster: Option<ClusterId>,
    class: &str,
    scope: &str,
) -> Result<((ClusterId, NamespaceId), &'a Binding), CellDispatchError> {
    let mut owners = namespaces.iter().filter(|(key, binding)| {
        cluster.is_none_or(|cluster| key.0 == cluster)
            && binding.class.name() == class
            && binding.class.event_contract().is_some()
            && binding
                .class
                .cell_event_scopes()
                .is_some_and(|scopes| scopes.contains(scope))
    });
    let (key, binding) = owners.next().ok_or(CellDispatchError::Invalid(
        "event service namespace is missing",
    ))?;
    if owners.next().is_some() {
        return Err(CellDispatchError::Invalid(
            "event service namespace is ambiguous",
        ));
    }
    Ok((*key, binding.as_ref()))
}

/// The one loaded namespace of a scope's class that `admits` an operator path.
fn select_class_owner<'a>(
    namespaces: &'a BTreeMap<(ClusterId, NamespaceId), Arc<Binding>>,
    scope: &str,
    admits: impl Fn(&Binding) -> bool,
) -> Result<((ClusterId, NamespaceId), &'a Binding), CellDispatchError> {
    let class = scope
        .split_once(':')
        .ok_or(CellDispatchError::Invalid("operator cell scope"))?
        .0;
    let mut owners = namespaces
        .iter()
        .filter(|(_, binding)| binding.class.name() == class && admits(binding));
    let (key, binding) = owners.next().ok_or(CellDispatchError::Invalid(
        "no loaded namespace admits this operator path",
    ))?;
    if owners.next().is_some() {
        return Err(CellDispatchError::Invalid(
            "operator namespace is ambiguous",
        ));
    }
    Ok((*key, binding.as_ref()))
}

/// Namespace declarations are the durable ownership catalogue. Loading another
/// producer cannot relocate a Queue; conflicting explicit owners fail closed.
fn select_queue<'a>(
    namespaces: &'a BTreeMap<(ClusterId, NamespaceId), Arc<Binding>>,
    cluster: Option<ClusterId>,
    scope: &str,
) -> Result<((ClusterId, NamespaceId), &'a Binding), CellDispatchError> {
    let mut explicit = None;
    let mut implicit = None;
    let mut ambiguous_implicit = false;
    for (key, binding) in namespaces {
        if cluster.is_some_and(|cluster| key.0 != cluster)
            || binding.class.name() != crate::deploy::QUEUE_CLASS
        {
            continue;
        }
        match binding.class.queue_ownership(scope) {
            Some(true) => {
                if explicit.replace((*key, binding.as_ref())).is_some() {
                    return Err(CellDispatchError::Invalid(
                        "declared Queue owner is ambiguous",
                    ));
                }
            }
            Some(false) => {
                ambiguous_implicit |= implicit.replace((*key, binding.as_ref())).is_some();
            }
            None => (),
        }
    }
    explicit
        .or_else(|| (!ambiguous_implicit).then_some(implicit).flatten())
        .ok_or(CellDispatchError::Invalid(
            "declared Queue owner is missing or ambiguous",
        ))
}

fn select<'a>(
    namespaces: &'a BTreeMap<(ClusterId, NamespaceId), Arc<Binding>>,
    source: (ClusterId, NamespaceId),
    configuration: [u8; 32],
    class: &str,
) -> Result<((ClusterId, NamespaceId), &'a Binding), CellDispatchError> {
    let current = namespaces
        .get(&source)
        .ok_or(CellDispatchError::runtime(RuntimeError::NotFound))?;
    if current.class.name() == class {
        return Ok((source, current));
    }
    let mut matches = namespaces.iter().filter(|(key, binding)| {
        key.0 == source.0
            && binding.class.name() == class
            && (class == crate::deploy::SQL_CLASS
                || class == crate::deploy::KV_CLASS
                || binding.class.cell_configuration_digest() == Some(configuration))
    });
    let (key, binding) = matches.next().ok_or(CellDispatchError::Invalid(
        "declared cell binding namespace is missing",
    ))?;
    if matches.next().is_some() {
        return Err(CellDispatchError::Invalid(
            "declared cell binding namespace is ambiguous",
        ));
    }
    Ok((*key, binding))
}

impl CellGroupCellHandle {
    pub(crate) fn verify_binding_recovery_schema(
        &self,
        schema: [u8; 32],
    ) -> Result<(), CellDispatchError> {
        if self.binding.class.schema_digest() != schema
            || !self.binding.class.has_binding_maintenance()
        {
            return Err(CellDispatchError::Registration(
                RegistrationError::ContractMismatch,
            ));
        }
        Ok(())
    }

    pub(crate) async fn binding_target(
        &self,
        transport: &crate::raft::transport::RaftTransport,
        schema: [u8; 32],
        operation: crate::raft::execution::binding_seal::TargetOperation,
        timeout: std::time::Duration,
    ) -> Result<crate::raft::execution::binding_seal::TargetReceipt, CellDispatchError> {
        self.host.check_open()?;
        let options = self.binding.options(&self.history)?;
        self.host
            .controller
            .binding_target_routed(
                &self.binding.dispatcher,
                transport,
                options,
                (
                    self.history.clone(),
                    schema,
                    operation,
                    CellRoutingLimits {
                        timeout,
                        max_attempts: 4,
                    },
                ),
            )
            .await
    }
}
