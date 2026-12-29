// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Immutable deployment values admitted before ordinary Raft cell construction.

use super::RegistrationError;
use crate::engine_api::{Compat, WorkerConfigOptions};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

/// Entries in each binding, class or consumer list of one deployment. Sized
/// for one thousand-cell namespace population of SQL, KV or Queue services;
/// only the admitted values' digest enters the replicated class schema.
pub(crate) const MAX_CONFIGURATION_ENTRIES: usize = 1024;
/// Variables remain limited separately from service bindings.
pub(crate) const MAX_CONFIGURATION_VARS: usize = 256;
/// Total admitted names, identities, variables and encoded consumer/stream
/// declarations. The configuration is held in memory and digested; it is
/// never carried in a Raft entry, receipt or command envelope.
pub(crate) const MAX_CONFIGURATION_BYTES: usize = 256 * 1024;

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct NativeQueueBinding {
    environment: String,
    queue: String,
    #[serde(default)]
    delivery_delay: u32,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct NativeWorkflowBinding {
    pub environment: String,
    pub workflow: String,
    pub class: String,
    #[serde(default)]
    pub settings: crate::application::workflow::BindingSettings,
}

/// Provisioning carries the same values as the daemon's deployment. Node-local
/// identity is deliberately excluded from the namespace's immutable definition.
#[derive(Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct NativeCellConfiguration {
    pub(crate) workflow_bindings: Vec<NativeWorkflowBinding>,
    pub(crate) vars: Vec<(String, String)>,
    pub(crate) compat: Compat,
    pub(crate) do_classes: Vec<String>,
    pub(crate) bindings: Vec<(String, String)>,
    pub(crate) sql_bindings: Vec<(String, String)>,
    pub(crate) kv_bindings: Vec<(String, String)>,
    pub(crate) blob_bindings: Vec<(String, String)>,
    pub(crate) queue_bindings: Vec<NativeQueueBinding>,
    pub(crate) queue_consumers: Vec<crate::protocol::QueueConsumerConfig>,
    pub(crate) stream_bindings: Vec<crate::application::event_stream::BindingConfig>,
    pub(crate) services: Vec<(String, String, Option<String>)>,
    pub(crate) asset_binding: Option<String>,
    pub(crate) crons: Vec<String>,
    pub(crate) cron_history: Option<crate::application::cron::HistoryConfiguration>,
}

impl NativeCellConfiguration {
    pub(crate) fn options(&self, script: &str) -> WorkerConfigOptions {
        WorkerConfigOptions {
            script_name: script.into(),
            src: String::new(),
            do_classes: self.do_classes.clone(),
            bindings: self.bindings.clone(),
            blob_bindings: self.blob_bindings.clone(),
            sql_bindings: self.sql_bindings.clone(),
            kv_bindings: self.kv_bindings.clone(),
            queue_bindings: self
                .queue_bindings
                .iter()
                .map(|b| crate::engine_api::QueueBinding {
                    environment: b.environment.clone(),
                    queue: b.queue.clone(),
                    delivery_delay: b.delivery_delay,
                })
                .collect(),
            stream_bindings: self.stream_bindings.clone(),
            queue_consumers: self.queue_consumers.clone(),
            workflow_bindings: self
                .workflow_bindings
                .iter()
                .map(|b| crate::engine_api::WorkflowBinding {
                    environment: b.environment.clone(),
                    workflow: b.workflow.clone(),
                    class: b.class.clone(),
                    settings: b.settings.clone(),
                })
                .collect(),
            vars: self.vars.clone(),
            node: String::new(),
            modules: Vec::new(),
            compat: self.compat,
        }
    }
}

#[derive(Clone)]
pub(in crate::application) struct AdmittedCellConfiguration {
    pub(in crate::application) services: Vec<(String, String, Option<String>)>,
    pub(in crate::application) asset_binding: Option<String>,
    /// Worker Loader bindings, sorted. Each names a loader that the cell's
    /// shared activation owns.
    pub(in crate::application) loaders: Vec<String>,
    pub(in crate::application) rpc: Arc<crate::application::rpc::Catalog>,
    pub(in crate::application) workflow_bindings: Arc<BTreeMap<String, NativeWorkflowBinding>>,
    pub(in crate::application) script: String,
    pub(in crate::application) vars: Arc<BTreeMap<String, String>>,
    pub(in crate::application) compat: Compat,
    pub(in crate::application) classes: Arc<BTreeSet<String>>,
    pub(in crate::application) bindings: Arc<BTreeMap<String, String>>,
    pub(in crate::application) sql_bindings: Arc<BTreeMap<String, String>>,
    pub(in crate::application) kv_bindings: Arc<BTreeMap<String, String>>,
    pub(in crate::application) blob_bindings: Arc<BTreeMap<String, String>>,
    pub(in crate::application) queue_bindings: Arc<BTreeMap<String, (String, u32)>>,
    pub(in crate::application) queue_consumers:
        Arc<BTreeMap<String, crate::protocol::QueueConsumerConfig>>,
    pub(in crate::application) stream_bindings:
        Arc<BTreeMap<String, crate::application::event_stream::BindingConfig>>,
}

impl AdmittedCellConfiguration {
    pub(in crate::application) fn from_options(
        options: &WorkerConfigOptions,
    ) -> Result<Self, RegistrationError> {
        // Do not turn a declared provider into an empty binding map. Each
        // adapter must first acquire shared execution and settlement authority.
        if !options.src.is_empty() || !options.modules.is_empty() {
            return Err(RegistrationError::Invalid(
                "unimplemented Raft cell bindings",
            ));
        }
        if options.compat.sqlite_vec {
            return Err(RegistrationError::Invalid(
                "unimplemented Raft SQLite extension",
            ));
        }
        if options.script_name.is_empty() || options.script_name.chars().any(char::is_control) {
            return Err(RegistrationError::Invalid("Raft cell script"));
        }
        if options.vars.len() > MAX_CONFIGURATION_VARS {
            return Err(RegistrationError::Limit);
        }
        let mut bytes = options.script_name.len();
        let mut vars = BTreeMap::new();
        for (name, value) in &options.vars {
            if name.is_empty() || name.len() > 256 || name.chars().any(char::is_control) {
                return Err(RegistrationError::Invalid("Raft cell variable name"));
            }
            bytes = bytes
                .checked_add(name.len())
                .and_then(|bytes| bytes.checked_add(value.len()))
                .ok_or(RegistrationError::Limit)?;
            if bytes > MAX_CONFIGURATION_BYTES {
                return Err(RegistrationError::Limit);
            }
            if vars.insert(name.clone(), value.clone()).is_some() {
                // Variable values may contain secrets. Never print them in
                // admission errors or retain a second, ambiguous definition.
                return Err(RegistrationError::Invalid("duplicate Raft cell variable"));
            }
        }
        if bytes > MAX_CONFIGURATION_BYTES {
            return Err(RegistrationError::Limit);
        }
        if [
            options.do_classes.len(),
            options.bindings.len(),
            options.sql_bindings.len(),
            options.kv_bindings.len(),
            options.blob_bindings.len(),
            options.queue_bindings.len(),
            options.queue_consumers.len(),
            options.stream_bindings.len(),
            options.workflow_bindings.len(),
        ]
        .into_iter()
        .any(|entries| entries > MAX_CONFIGURATION_ENTRIES)
        {
            return Err(RegistrationError::Limit);
        }
        let mut classes = BTreeSet::new();
        let mut bindings = BTreeMap::new();
        for class in &options.do_classes {
            super::class::validate_name(class)?;
            bytes = bytes
                .checked_add(class.len())
                .ok_or(RegistrationError::Limit)?;
            if !classes.insert(class.clone()) {
                return Err(RegistrationError::Invalid("duplicate Raft exported class"));
            }
        }
        for (name, class) in &options.bindings {
            super::class::validate_name(class)?;
            if name.is_empty() || name.len() > 256 || name.chars().any(char::is_control) {
                return Err(RegistrationError::Invalid("Raft cell binding name"));
            }
            bytes = bytes
                .checked_add(name.len())
                .and_then(|n| n.checked_add(class.len()))
                .ok_or(RegistrationError::Limit)?;
            if bindings.insert(name.clone(), class.clone()).is_some() {
                return Err(RegistrationError::Invalid("duplicate Raft cell binding"));
            }
        }
        let mut sql_bindings = BTreeMap::new();
        for (name, identity) in &options.sql_bindings {
            if name.is_empty()
                || name.len() > 256
                || name.chars().any(char::is_control)
                || identity.is_empty()
                || identity.len() > 1024
                || identity.chars().any(char::is_control)
            {
                return Err(RegistrationError::Invalid("Raft SQL binding"));
            }
            bytes = bytes
                .checked_add(name.len())
                .and_then(|n| n.checked_add(identity.len()))
                .ok_or(RegistrationError::Limit)?;
            if sql_bindings
                .insert(name.clone(), identity.clone())
                .is_some()
            {
                return Err(RegistrationError::Invalid("duplicate Raft SQL binding"));
            }
        }
        if bytes > MAX_CONFIGURATION_BYTES {
            return Err(RegistrationError::Limit);
        }
        let valid_name = |name: &str| {
            !name.is_empty() && name.len() <= 256 && !name.chars().any(char::is_control)
        };
        let mut queue_bindings = BTreeMap::new();
        let mut kv_bindings = BTreeMap::new();
        let mut blob_bindings = BTreeMap::new();
        for (name, identity) in &options.blob_bindings {
            if !valid_name(name)
                || identity.is_empty()
                || identity.len() > 1024
                || identity.chars().any(char::is_control)
                || blob_bindings
                    .insert(name.clone(), identity.clone())
                    .is_some()
            {
                return Err(RegistrationError::Invalid("Raft Blob binding"));
            }
            bytes = bytes
                .checked_add(name.len() + identity.len())
                .ok_or(RegistrationError::Limit)?;
        }
        for (name, identity) in &options.kv_bindings {
            if !valid_name(name)
                || identity.is_empty()
                || identity.len() > cellule_logic::cell_group::MAX_CELL_ID_BYTES - 2
                || identity.chars().any(char::is_control)
                || kv_bindings.insert(name.clone(), identity.clone()).is_some()
            {
                return Err(RegistrationError::Invalid("Raft KV binding"));
            }
            bytes = bytes
                .checked_add(name.len() + identity.len())
                .ok_or(RegistrationError::Limit)?;
        }
        for binding in &options.queue_bindings {
            if !valid_name(&binding.environment)
                || !cellule_logic::cell::valid_cell_scope(&binding.queue)
                || binding.queue.len() > 1024
                || binding.delivery_delay
                    > cellule_logic::queue::Limits::default().max_delay_seconds
                || queue_bindings
                    .insert(
                        binding.environment.clone(),
                        (binding.queue.clone(), binding.delivery_delay),
                    )
                    .is_some()
            {
                return Err(RegistrationError::Invalid("Raft Queue binding"));
            }
            bytes = bytes
                .checked_add(binding.environment.len() + binding.queue.len() + 4)
                .ok_or(RegistrationError::Limit)?;
        }
        let mut queue_consumers = BTreeMap::new();
        for consumer in &options.queue_consumers {
            let config = cellule_logic::queue::QueueConfig {
                max_batch_size: consumer.max_batch_size,
                max_batch_timeout_seconds: consumer.max_batch_timeout,
                max_retries: consumer.max_retries,
                max_concurrency: consumer.max_concurrency,
                delivery_delay_seconds: 0,
                retry_delay_seconds: consumer.retry_delay,
            };
            if !cellule_logic::cell::valid_cell_scope(&consumer.queue)
                || consumer.queue.len() > 1024
                || consumer.dead_letter_queue.as_ref().is_some_and(|q| {
                    q == &consumer.queue
                        || q.len() > 1024
                        || !cellule_logic::cell::valid_cell_scope(q)
                })
                || cellule_logic::queue::validate_config_with_limits(
                    &config,
                    &cellule_logic::queue::Limits::default(),
                )
                .is_err()
                || queue_consumers
                    .insert(consumer.queue.clone(), consumer.clone())
                    .is_some()
            {
                return Err(RegistrationError::Invalid("Raft Queue consumer"));
            }
            bytes = bytes
                .checked_add(
                    serde_json::to_vec(consumer)
                        .expect("Queue configuration")
                        .len(),
                )
                .ok_or(RegistrationError::Limit)?;
        }
        let mut workflow_bindings = BTreeMap::new();
        let mut workflow_classes = BTreeMap::new();
        for binding in &options.workflow_bindings {
            if !valid_name(&binding.environment)
                || !valid_name(&binding.workflow)
                || !valid_name(&binding.class)
                || binding.settings.validate().is_err()
            {
                return Err(RegistrationError::Invalid(
                    "Raft Workflow binding or schedule",
                ));
            }
            let admitted = NativeWorkflowBinding {
                environment: binding.environment.clone(),
                workflow: binding.workflow.clone(),
                class: binding.class.clone(),
                settings: binding.settings.clone(),
            };
            let identity = serde_json::to_vec(&(&admitted.class, &admitted.settings))
                .map_err(|_| RegistrationError::Invalid("Workflow configuration"))?;
            if workflow_classes
                .insert(binding.workflow.clone(), identity.clone())
                .is_some_and(|old| old != identity)
                || workflow_bindings
                    .insert(binding.environment.clone(), admitted)
                    .is_some()
            {
                return Err(RegistrationError::Invalid(
                    "conflicting Raft Workflow binding",
                ));
            }
            bytes = bytes
                .checked_add(binding.environment.len() + binding.workflow.len() + identity.len())
                .ok_or(RegistrationError::Limit)?;
        }
        let mut stream_bindings = BTreeMap::new();
        let occupied = vars
            .keys()
            .chain(bindings.keys())
            .chain(sql_bindings.keys())
            .chain(kv_bindings.keys())
            .chain(queue_bindings.keys())
            .chain(workflow_bindings.keys())
            .collect::<BTreeSet<_>>();
        for binding in &options.stream_bindings {
            binding
                .validate()
                .map_err(|_| RegistrationError::Invalid("Raft EventStream binding"))?;
            if binding.principal != options.script_name
                || occupied.contains(&binding.environment)
                || binding.environment.chars().any(char::is_control)
                || stream_bindings
                    .insert(binding.environment.clone(), binding.clone())
                    .is_some()
            {
                return Err(RegistrationError::Invalid(
                    "Raft EventStream principal or duplicate binding",
                ));
            }
            bytes = bytes
                .checked_add(
                    serde_json::to_vec(binding)
                        .map_err(|_| RegistrationError::Invalid("Raft EventStream binding"))?
                        .len(),
                )
                .ok_or(RegistrationError::Limit)?;
        }
        if bytes > MAX_CONFIGURATION_BYTES {
            return Err(RegistrationError::Limit);
        }
        Ok(Self {
            services: Vec::new(),
            asset_binding: None,
            loaders: Vec::new(),
            rpc: Arc::new(crate::application::rpc::Catalog::new()),
            workflow_bindings: Arc::new(workflow_bindings),
            script: options.script_name.clone(),
            vars: Arc::new(vars),
            compat: options.compat,
            classes: Arc::new(classes),
            bindings: Arc::new(bindings),
            sql_bindings: Arc::new(sql_bindings),
            kv_bindings: Arc::new(kv_bindings),
            blob_bindings: Arc::new(blob_bindings),
            queue_bindings: Arc::new(queue_bindings),
            queue_consumers: Arc::new(queue_consumers),
            stream_bindings: Arc::new(stream_bindings),
        })
    }

    pub(in crate::application) fn with_adapters(
        mut self,
        services: &[(String, String, Option<String>)],
        rpc: &crate::application::rpc::Catalog,
    ) -> Result<Self, RegistrationError> {
        if services.len() > 256 {
            return Err(RegistrationError::Limit);
        }
        let mut names = BTreeSet::new();
        let mut bytes = 0usize;
        for (binding, script, entrypoint) in services {
            if binding.is_empty()
                || script.is_empty()
                || [
                    Some(binding.as_str()),
                    Some(script.as_str()),
                    entrypoint.as_deref(),
                ]
                .into_iter()
                .flatten()
                .any(|value| {
                    value.is_empty() || value.len() > 256 || value.chars().any(char::is_control)
                })
                || !names.insert(binding.clone())
            {
                return Err(RegistrationError::Invalid("Raft service binding"));
            }
            bytes += binding.len() + script.len() + entrypoint.as_ref().map_or(0, String::len);
        }
        if bytes > 64 * 1024 {
            return Err(RegistrationError::Limit);
        }
        self.services = services.to_vec();
        self.services.sort();
        self.rpc = Arc::new(rpc.clone());
        Ok(self)
    }

    pub(in crate::application) fn with_assets(
        mut self,
        binding: Option<&str>,
    ) -> Result<Self, RegistrationError> {
        if let Some(name) = binding {
            if !self.free_name(name) {
                return Err(RegistrationError::Invalid("Raft assets binding"));
            }
        }
        self.asset_binding = binding.map(str::to_owned);
        Ok(self)
    }

    pub(in crate::application) fn with_loaders(
        mut self,
        bindings: &[String],
    ) -> Result<Self, RegistrationError> {
        if bindings.len() > 256 {
            return Err(RegistrationError::Limit);
        }
        let mut loaders = BTreeSet::new();
        for name in bindings {
            if !self.free_name(name) || !loaders.insert(name.clone()) {
                return Err(RegistrationError::Invalid("Raft Worker Loader binding"));
            }
        }
        self.loaders = loaders.into_iter().collect();
        Ok(self)
    }

    /// A valid environment name that no other binding or var declares.
    fn free_name(&self, name: &str) -> bool {
        !name.is_empty()
            && name.len() <= 256
            && !name.chars().any(char::is_control)
            && !self.vars.contains_key(name)
            && !self.bindings.contains_key(name)
            && !self.sql_bindings.contains_key(name)
            && !self.kv_bindings.contains_key(name)
            && !self.blob_bindings.contains_key(name)
            && !self.queue_bindings.contains_key(name)
            && !self.workflow_bindings.contains_key(name)
            && !self.stream_bindings.contains_key(name)
            && !self.services.iter().any(|(binding, _, _)| binding == name)
            && self.asset_binding.as_deref() != Some(name)
            && !self.loaders.iter().any(|loader| loader == name)
    }

    pub(in crate::application) fn digest(&self) -> [u8; 32] {
        let mut hash = Sha256::new();
        hash.update(b"cellule-raft-cell-configuration-1");
        hash.update(b"bounded-native-http-services-typed-rpc-1");
        hash.update(serde_json::to_vec(&self.services).expect("bounded service configuration"));
        hash.update(self.rpc.configuration_digest());
        if let Some(binding) = &self.asset_binding {
            hash.update(b"generation-owned-bounded-assets-1");
            hash.update(serde_json::to_vec(binding).expect("bounded assets binding"));
        }
        if !self.loaders.is_empty() {
            hash.update(b"activation-owned-worker-loaders-1");
            for name in &self.loaders {
                hash.update((name.len() as u64).to_le_bytes());
                hash.update(name.as_bytes());
            }
        }
        // BTree order and all compatibility switches participate, independent
        // of declaration order. Serialization of these bounded values is total.
        hash.update(
            serde_json::to_vec(&(&self.script, self.vars.as_ref(), self.compat))
                .expect("serializable cell configuration"),
        );
        if self.has_cell_bindings() {
            hash.update(b"cell-bindings-claimed-recovery-1");
            hash.update(
                serde_json::to_vec(&(self.classes.as_ref(), self.bindings.as_ref()))
                    .expect("serializable cell bindings"),
            );
        }
        if !self.sql_bindings.is_empty() {
            hash.update(b"sql-bindings-1");
            hash.update(
                serde_json::to_vec(self.sql_bindings.as_ref()).expect("serializable SQL bindings"),
            );
        }
        if !self.queue_bindings.is_empty() || !self.queue_consumers.is_empty() {
            hash.update(b"queue-bindings-callbacks-1");
            hash.update(
                serde_json::to_vec(&(self.queue_bindings.as_ref(), self.queue_consumers.as_ref()))
                    .expect("Queue configuration"),
            );
        }
        if !self.stream_bindings.is_empty() {
            hash.update(b"event-stream-bindings-work-1");
            hash.update(
                serde_json::to_vec(self.stream_bindings.as_ref()).expect("stream configuration"),
            );
        }
        if !self.kv_bindings.is_empty() {
            hash.update(b"kv-bindings-owned-payload-roots-callbacks-1");
            hash.update(serde_json::to_vec(self.kv_bindings.as_ref()).expect("KV configuration"));
        }
        if !self.blob_bindings.is_empty() {
            hash.update(b"blob-bindings-provider-proof-1");
            hash.update(
                serde_json::to_vec(self.blob_bindings.as_ref()).expect("Blob configuration"),
            );
        }
        if !self.workflow_bindings.is_empty() {
            hash.update(b"workflow-bindings-quorum-journal-1");
            hash.update(
                serde_json::to_vec(self.workflow_bindings.as_ref())
                    .expect("Workflow configuration"),
            );
        }
        if !self.stream_bindings.is_empty() {
            hash.update(b"event-stream-bindings-1");
            hash.update(
                serde_json::to_vec(self.stream_bindings.as_ref())
                    .expect("EventStream configuration"),
            );
        }
        hash.finalize().into()
    }

    pub(in crate::application) fn has_cell_bindings(&self) -> bool {
        !self.classes.is_empty()
            || !self.bindings.is_empty()
            || !self.sql_bindings.is_empty()
            || !self.kv_bindings.is_empty()
            || !self.blob_bindings.is_empty()
            || !self.queue_bindings.is_empty()
            || !self.queue_consumers.is_empty()
            || !self.stream_bindings.is_empty()
            || !self.workflow_bindings.is_empty()
            || !self.stream_bindings.is_empty()
    }

    pub(in crate::application) fn options(&self) -> WorkerConfigOptions {
        NativeCellConfiguration {
            workflow_bindings: self.workflow_bindings.values().cloned().collect(),
            vars: self
                .vars
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
            compat: self.compat,
            do_classes: self.classes.iter().cloned().collect(),
            bindings: self
                .bindings
                .iter()
                .map(|(name, class)| (name.clone(), class.clone()))
                .collect(),
            queue_bindings: self
                .queue_bindings
                .iter()
                .map(
                    |(environment, (queue, delivery_delay))| NativeQueueBinding {
                        environment: environment.clone(),
                        queue: queue.clone(),
                        delivery_delay: *delivery_delay,
                    },
                )
                .collect(),
            queue_consumers: self.queue_consumers.values().cloned().collect(),
            stream_bindings: self.stream_bindings.values().cloned().collect(),
            services: self.services.clone(),
            asset_binding: self.asset_binding.clone(),
            crons: Vec::new(),
            cron_history: None,
            sql_bindings: self
                .sql_bindings
                .iter()
                .map(|(name, identity)| (name.clone(), identity.clone()))
                .collect(),
            kv_bindings: self
                .kv_bindings
                .iter()
                .map(|(name, identity)| (name.clone(), identity.clone()))
                .collect(),
            blob_bindings: self
                .blob_bindings
                .iter()
                .map(|(name, identity)| (name.clone(), identity.clone()))
                .collect(),
        }
        .options(&self.script)
    }
}

#[cfg(test)]
#[path = "native_configuration_tests.rs"]
mod tests;
