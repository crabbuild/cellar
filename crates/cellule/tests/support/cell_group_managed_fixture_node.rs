// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Managed namespace capability and actual node startup fixture.

use super::*;
use cellule::raft::hosting::{
    Catalog, CatalogOptions, CellGroupCheckpointPolicy, CellGroupControllerLimits,
    CellGroupHostLimits, CellGroupNodeLimits, CellGroupPayloadLimits, CellGroupProvisionLimits,
    CellSqlLimits, DirectoryLimits, FleetCatalog, FleetMovementServiceOptions, FleetNodeSpec,
    FleetRequestIdentity, LogOpenMode, ManifestLimits, NodeRaftConfig, RaftCellsConfig,
    RaftCellsServices, RaftHostOptions, RaftManagedHostOptions, RaftNamespaceConfig,
    RaftNamespaceRegistration, RaftNodeDirectoryOptions, RaftNodeProfile, RaftPeerNode,
    RaftRuntimeOptions, RaftTls, ReplicaLogOptions, TransportOptions, VersionKeys,
    VersionSigningKey,
};
use object_store::list::*;

/// A suspended discovery listener must reclaim its published address. Keep
/// the fixture's ports below the default macOS and Linux ephemeral ranges so
/// an outbound connection cannot claim the port while the listener is down.
/// Only pre-publication allocation may choose a different port.
pub(crate) async fn discovery_listener() -> std::io::Result<tokio::net::TcpListener> {
    use std::{
        io::ErrorKind,
        net::Ipv4Addr,
        sync::atomic::{AtomicUsize, Ordering},
    };

    static NEXT: AtomicUsize = AtomicUsize::new(0);
    const PORTS: usize = 12_000;
    for _ in 0..PORTS {
        let offset = NEXT
            .fetch_add(1, Ordering::Relaxed)
            .wrapping_add(std::process::id() as usize);
        let port = 19_000 + (offset % PORTS) as u16;
        match tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, port)).await {
            Err(error) if error.kind() == ErrorKind::AddrInUse => continue,
            result => return result,
        }
    }
    Err(std::io::Error::new(
        ErrorKind::AddrNotAvailable,
        "fixture discovery ports exhausted",
    ))
}

pub struct NoListing;

#[async_trait::async_trait]
impl PaginatedListStore for NoListing {
    async fn list_paginated(
        &self,
        _: Option<&str>,
        _: PaginatedListOptions,
    ) -> object_store::Result<PaginatedListResult> {
        Err(object_store::Error::NotSupported {
            source: "managed discovery never lists".into(),
        })
    }
}

#[derive(Clone)]
pub struct Fixture {
    pub(crate) discovery: Option<Arc<rcgen::CertifiedIssuer<'static, rcgen::KeyPair>>>,
    pub(crate) rotation: Arc<std::sync::Mutex<Option<cellule::raft::hosting::RaftFocaRotation>>>,
    pub(super) peer_ports: Arc<super::peer_ports::PeerPorts>,
    pub domain: Arc<ExecutionDomain>,
    pub store: Arc<fault::Store>,
    /// Optional fault adapter for this host over the shared backing store.
    pub host_store: Option<Arc<fault::Store>>,
    pub catalog: FleetCatalog,
    pub declaration: RaftNamespaceRegistration,
    pub additional_namespaces: Vec<RaftNamespaceRegistration>,
    pub application: Arc<dyn Application>,
    /// One deployed application declaration, independent of each voter label.
    pub configuration: Option<cellule::engine_api::WorkerConfigOptions>,
    pub services: Vec<(String, String, Option<String>)>,
    /// Worker Loader bindings of the deployed application.
    pub loaders: Vec<String>,
    pub assets: Option<cellule::assets::AssetResolver>,
    pub crons: Vec<String>,
    pub event_streams: Vec<cellule::sdk::event_stream::Definition>,
    pub cohosted: Vec<(
        cellule::engine_api::WorkerConfigOptions,
        Arc<dyn Application>,
    )>,
    pub external_http: Option<Arc<http::Owner>>,
    /// Captured physical I/O provider for the initial node owner.
    pub filesystem: Arc<dyn cellule_ltx::FileSystem>,
    /// Optional independent UTC sources for clock-discontinuity tests. The
    /// invocation and transport timeout clocks remain monotonic.
    pub wall_clocks: std::collections::BTreeMap<NodeId, Arc<cellule::asyncrt::WallClock>>,
    /// Optional wall source installed before the node's execution domain starts.
    pub wall_clock: Option<Arc<cellule::asyncrt::WallClock>>,
    /// An explicit node lease TTL for clock-step drills, in place of 1 s.
    pub node_lease_ttl_ms: Option<u64>,
    pub fleet_buckets: Option<(Bucket, Bucket)>,
    pub effects: Option<RaftEffectOptions>,
    pub cell_limits: cellule::application::limits::CellLimits,
    pub sql_workers: usize,
    pub warm_writers: Option<usize>,
    pub ordinary_admission: Option<(usize, usize)>,
    /// Write every entry's files before it serves, so a held file write leaves
    /// that entry committed but unapplied in both image modes.
    pub written_applies: bool,
    pub max_dispatch_invocations: Option<usize>,
    pub max_pending_transactions: usize,
    pub max_client_identities: usize,
    pub max_retained_receipts: Option<usize>,
    pub max_input_bytes: usize,
    /// An explicit, shorter source-observation lifetime for expiry drills.
    pub stale_source_timeout_ms: Option<u64>,
    pub small_segments: bool,
    pub settle_periodic_purges: bool,
    /// Explicit cache profile within the unchanged node namespace bank.
    pub directory_cache_bytes: Option<usize>,
    pub payloads: Option<CellGroupPayloadLimits>,
    pub blob_bucket: Option<Bucket>,
    pub image_bytes: u64,
    pub max_cell_image_bytes: Option<u64>,
    pub max_capture_pages: Option<u64>,
    /// Logical admission only; physical attestations and engine/image limits stay unchanged.
    pub logical_byte_capacity: Option<u64>,
    /// Declared fixture labels only; these do not prove independent hosts.
    pub placement_domains: Option<std::collections::BTreeMap<NodeId, (String, String)>>,
    pub spec: FleetNodeSpec,
}

impl Fixture {
    pub fn version_keys() -> Result<VersionKeys> {
        Ok(VersionKeys::new(
            VersionSigningKey::new([31; 32], u64::MAX)?,
            vec![],
            Duration::from_secs(86400),
        )?)
    }

    pub async fn new(rooted: bool) -> Result<Self> {
        Box::pin(Self::with_class(
            rooted,
            RaftClass::new("Counter", 1, [81; 32])?,
        ))
        .await
    }

    pub async fn with_class(rooted: bool, class: RaftClass) -> Result<Self> {
        Box::pin(Self::with_store(
            rooted,
            class,
            Arc::new(fault::Store::default()),
        ))
        .await
    }

    pub async fn with_store(
        rooted: bool,
        class: RaftClass,
        store: Arc<fault::Store>,
    ) -> Result<Self> {
        Box::pin(Self::with_store_policy(
            rooted,
            class,
            Durability::Quorum,
            store,
        ))
        .await
    }

    pub async fn with_store_policy(
        rooted: bool,
        class: RaftClass,
        minimum: Durability,
        store: Arc<fault::Store>,
    ) -> Result<Self> {
        let name = class.name().to_owned();
        let application: Arc<dyn Application> =
            Arc::new(Registry::new(|_, _| Box::pin(async { Ok(Output::Done) })).raft_class(class)?);
        let class = application.resolve_raft_class(&name)?;
        Box::pin(Self::with_definition_policies(
            rooted,
            vec![(class, minimum)],
            application,
            store,
        ))
        .await
    }

    pub async fn with_application(
        rooted: bool,
        name: &str,
        application: Arc<dyn Application>,
        store: Arc<fault::Store>,
    ) -> Result<Self> {
        Box::pin(Self::with_namespaces(rooted, &[name], application, store)).await
    }

    pub async fn with_namespaces(
        rooted: bool,
        names: &[&str],
        application: Arc<dyn Application>,
        store: Arc<fault::Store>,
    ) -> Result<Self> {
        let definitions = names
            .iter()
            .map(|name| application.resolve_raft_class(name))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        Self::with_definitions(rooted, definitions, application, store).await
    }

    pub async fn with_definitions(
        rooted: bool,
        definitions: Vec<Arc<RaftClass>>,
        application: Arc<dyn Application>,
        store: Arc<fault::Store>,
    ) -> Result<Self> {
        Self::with_definition_policies(
            rooted,
            definitions
                .into_iter()
                .map(|class| (class, Durability::Quorum))
                .collect(),
            application,
            store,
        )
        .await
    }

    pub async fn with_definition_policies(
        rooted: bool,
        definitions: Vec<(Arc<RaftClass>, Durability)>,
        application: Arc<dyn Application>,
        store: Arc<fault::Store>,
    ) -> Result<Self> {
        Self::with_discovery_partitions(
            rooted,
            definitions,
            application,
            store,
            std::num::NonZeroU16::MIN,
        )
        .await
    }

    pub async fn with_discovery_partitions(
        rooted: bool,
        definitions: Vec<(Arc<RaftClass>, Durability)>,
        application: Arc<dyn Application>,
        store: Arc<fault::Store>,
        partitions: std::num::NonZeroU16,
    ) -> Result<Self> {
        ensure!(!definitions.is_empty());
        let domain = Arc::new(ExecutionDomain::new(tokio::runtime::Handle::current()));
        let catalog = Self::open_catalog(&domain, store.clone(), ClusterId::new([1; 16])?)?;
        catalog
            .initialize_with_discovery_partitions(
                cellule::raft::hosting::FleetReplicaSeparation::PhysicalHosts,
                partitions,
                TIMEOUT,
            )
            .await?;
        let namespace_catalog = Catalog::new(
            store.clone(),
            CatalogOptions {
                prefix: "managed/".into(),
                ..Default::default()
            },
        )?;
        let mut declarations = Vec::new();
        for (index, (class, minimum)) in definitions.iter().enumerate() {
            let namespace = NamespaceId::new(
                [if index == 0 {
                    2
                } else {
                    180 + u8::try_from(index)?
                }; 16],
            )?;
            let cut = catalog.read(TIMEOUT).await?;
            let identity = request(
                if index == 0 {
                    1
                } else {
                    200 + u8::try_from(index)?
                },
                cut.revision(),
            );
            let mut config = NamespaceConfig::new(
                ClusterId::new([1; 16])?,
                namespace,
                NamespaceMode::Raft,
                class.schema_digest(),
            );
            config.minimum_durability = *minimum;
            if rooted {
                config.image_storage = RaftImageStorage::Extents;
            }
            declarations.push(
                catalog
                    .provision_managed_namespace(
                        &identity,
                        &namespace_catalog,
                        config,
                        class,
                        DirectoryLimits::default(),
                        TIMEOUT,
                    )
                    .await?,
            );
        }
        let declaration = declarations[0].clone();
        let spec = FleetNodeSpec {
            node: NodeId::new([4; 16])?,
            disk: DiskLineage::new([14; 16])?,
            physical_host: IncarnationId::new([90; 16])?,
            label: "shared-managed".into(),
            server_name: "localhost".into(),
            capability_digest: RaftManagedHostOptions::capability_digest(&declarations)?,
            storage_instance: None,
        };
        let cut = catalog.read(TIMEOUT).await?;
        catalog
            .register_node(&cut, &request(2, cut.revision()), &spec, TIMEOUT)
            .await?;
        Ok(Self {
            discovery: None,
            rotation: Default::default(),
            peer_ports: Arc::new(super::peer_ports::PeerPorts::default()),
            domain,
            store,
            host_store: None,
            catalog,
            declaration,
            additional_namespaces: declarations.into_iter().skip(1).collect(),
            application,
            configuration: None,
            services: Vec::new(),
            loaders: Vec::new(),
            assets: None,
            crons: Vec::new(),
            event_streams: Vec::new(),
            cohosted: Vec::new(),
            external_http: None,
            filesystem: Arc::new(cellule_ltx::DirectFileSystem),
            wall_clocks: Default::default(),
            wall_clock: None,
            node_lease_ttl_ms: None,
            fleet_buckets: None,
            effects: None,
            cell_limits: Default::default(),
            sql_workers: 2,
            warm_writers: None,
            ordinary_admission: None,
            written_applies: false,
            max_dispatch_invocations: None,
            max_pending_transactions: 32,
            max_client_identities: 1024,
            max_retained_receipts: None,
            max_input_bytes: 1024,
            stale_source_timeout_ms: None,
            small_segments: false,
            settle_periodic_purges: false,
            directory_cache_bytes: None,
            payloads: None,
            blob_bucket: None,
            image_bytes: 256 * 1024 * 1024,
            max_cell_image_bytes: None,
            max_capture_pages: None,
            logical_byte_capacity: None,
            placement_domains: None,
            spec,
        })
    }

    pub async fn start_node(&self, directory: &Path) -> Result<Node> {
        Box::pin(start_configured_node(
            directory,
            self.application.clone(),
            &self.spec.label,
            self.filesystem.clone(),
            Frontend {
                options: self.configuration.clone(),
                services: self.services.clone(),
                loaders: self.loaders.clone(),
                assets: self.assets.clone(),
                crons: self.crons.clone(),
                event_streams: self.event_streams.clone(),
                external_http: self.external_http.clone(),
                cell_limits: self.cell_limits,
                cohosted: self.cohosted.clone(),
                blob_bucket: self.blob_bucket.clone(),
                wall_clock: self
                    .wall_clocks
                    .get(&self.spec.node)
                    .cloned()
                    .or_else(|| self.wall_clock.clone()),
                node_lease_ttl_ms: self.node_lease_ttl_ms,
                fleet_buckets: self.fleet_buckets.clone(),
            },
        ))
        .await
    }

    pub fn open_catalog(
        domain: &ExecutionDomain,
        store: Arc<fault::Store>,
        cluster: ClusterId,
    ) -> Result<FleetCatalog> {
        let bucket = Bucket::from_clients(
            store.clone(),
            store,
            Arc::new(NoListing),
            StorageBackend::S3,
            "managed-component".into(),
            "tenant/".into(),
        )?;
        Ok(FleetCatalog::new(
            domain,
            bucket,
            cluster,
            IncarnationId::new([80; 16])?,
            "hosts/",
        )?)
    }

    pub async fn config(
        &self,
        node: &Node,
        mode: LogOpenMode,
        generation: u8,
    ) -> Result<(RaftCellsConfig, RaftCellsServices)> {
        self.config_with_control_candidate(node, mode, generation, None)
            .await
    }

    pub fn rejected_peer_addresses(&self) -> usize {
        self.peer_ports.rejections()
    }

    pub async fn config_with_control_candidate(
        &self,
        node: &Node,
        mode: LogOpenMode,
        generation: u8,
        candidate: Option<tokio::net::TcpListener>,
    ) -> Result<(RaftCellsConfig, RaftCellsServices)> {
        self.config_for_root(&node.info().data_dir, mode, generation, candidate)
            .await
    }

    /// Finish catalog reads, peer binding and TLS setup before starting the
    /// lease-bearing actor. NodeRaft still verifies the actual locked root and
    /// current Fleet authorization when the caller installs the host.
    pub async fn start_voter(
        &self,
        directory: &Path,
        mode: LogOpenMode,
        generation: u8,
    ) -> Result<(Node, RaftCellsConfig, RaftCellsServices)> {
        let root = directory.canonicalize()?;
        let (config, services) = self
            .config_for_root(&root, mode, generation, None)
            .await
            .context("prepare Raft voter")?;
        let node = self.start_node(&root).await?;
        Ok((node, config, services))
    }

    async fn config_for_root(
        &self,
        directory: &Path,
        mode: LogOpenMode,
        generation: u8,
        candidate: Option<tokio::net::TcpListener>,
    ) -> Result<(RaftCellsConfig, RaftCellsServices)> {
        let cut = self
            .catalog
            .read(TIMEOUT)
            .await
            .context("read the Fleet head for host authorization")?;
        let authorization = self
            .catalog
            .authorize_host(&cut, self.spec.node, TIMEOUT)
            .await
            .context("authorize the host against the Fleet head")?;
        let listeners = self.peer_ports.bind(self.spec.node, candidate).await?;
        let process = ProcessGeneration::new([generation; 16])?;
        let peer = RaftPeerNode {
            node: self.spec.node,
            disk: self.spec.disk,
            process,
            label: self.spec.label.clone(),
            server_name: "localhost".into(),
            control_address: listeners.control.local_addr()?,
            data_address: listeners.data.local_addr()?,
            query_address: listeners.query.local_addr()?,
        };
        let groups = (1 + self.additional_namespaces.len()).max(2);
        let mut host = RaftHostOptions {
            max_groups: groups,
            max_input_bytes: self.max_input_bytes,
            effects: self.effects,
            ..Default::default()
        };
        if let Some(timeout) = self.stale_source_timeout_ms {
            host.stale_source_timeout_ms = timeout;
        }
        // Keep two group reservations plus the attested existing usage inside
        // the fixture's unchanged 1-GiB platform budget. Tests can explicitly
        // restore the oversized image profile to qualify its capacity refusal.
        host.images.max_bytes = self.image_bytes;
        // Snapshot/current/private/apply/incoming ownership admits eight copies.
        host.execution.max_image_bytes = self.max_cell_image_bytes.unwrap_or(self.image_bytes / 8);
        if let Some(pages) = self.max_capture_pages {
            host.execution.envelope.max_pages = pages;
            host.archive.limits.envelope = host.execution.envelope;
        }
        host.execution.max_pending_transactions = self.max_pending_transactions;
        host.execution.max_client_identities = self.max_client_identities;
        if let Some(limit) = self.max_retained_receipts {
            host.execution.max_retained_receipts = limit;
        }
        let (region, zone) = self
            .placement_domains
            .as_ref()
            .and_then(|domains| domains.get(&self.spec.node))
            .cloned()
            .unwrap_or_else(|| ("local".into(), "node".into()));
        host.node_profile = Some(RaftNodeProfile {
            pool: "test".into(),
            region,
            zone,
            group_capacity: u32::try_from(groups)?,
            byte_capacity: self
                .logical_byte_capacity
                .unwrap_or(host.images.max_bytes * groups as u64),
            bytes_per_group: host.images.max_bytes,
            leader_capacity: u32::try_from(groups)?,
            draining: false,
        });
        host.node_directory = Some(RaftNodeDirectoryOptions::default());
        if let Some(ca) = &self.discovery {
            let key = rcgen::KeyPair::generate()?;
            let cert = rcgen::CertificateParams::new(vec![self.spec.server_name.clone()])?
                .signed_by(&key, ca.as_ref())?;
            let address = discovery_listener().await?.local_addr()?;
            let (options, handle) = cellule::raft::hosting::RaftFocaOptions::new(
                address,
                address,
                vec![ca.der().clone()],
                vec![cert.der().clone()],
                rustls::pki_types::PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
            )?
            .with_rotation();
            host.max_control_bytes = 32 * 1024 * 1024;
            host.foca = Some(options);
            host.targeted_directory = true;
            *self.rotation.lock().unwrap() = Some(handle);
        }
        host.managed = Some(RaftManagedHostOptions {
            authorization,
            namespaces: std::iter::once(self.declaration.clone())
                .chain(self.additional_namespaces.iter().cloned())
                .collect(),
        });
        if self.settle_periodic_purges {
            host.settle_periodic_raft_purges = true;
            host.member_cleanup = Some(FleetMovementServiceOptions {
                interval: Duration::from_millis(100),
                turn_timeout: TIMEOUT,
                ..Default::default()
            });
        }
        if self.declaration.namespace.image_storage == RaftImageStorage::Extents {
            host.extents = Some(Default::default());
        }
        if let Some(warm_writers) = self.warm_writers {
            host.warm_writers = warm_writers;
        }
        let mut log =
            ReplicaLogOptions::new(directory.join("raft"), peer.node, peer.disk, process, mode);
        log.max_groups = groups;
        if self.small_segments {
            log.target_file_bytes = 4096;
            log.purge_threshold_bytes = 8192;
            log.purge_interval_ms = None;
        }
        if self.settle_periodic_purges {
            log.purge_threshold_bytes = 64 * 1024;
            log.purge_interval_ms = Some(500);
        }
        let mut shared = limits();
        if self.max_capture_pages.is_some() {
            shared.entries.envelope = host.execution.envelope;
        }
        shared.payloads = self.payloads;
        shared.controller.max_groups = groups;
        if let Some((items, bytes)) = self.ordinary_admission {
            shared.controller.max_commands = items;
            shared.controller.max_command_bytes = bytes;
        }
        if let Some(items) = self.max_dispatch_invocations {
            shared.dispatch.max_invocations = items;
        }
        shared.namespaces.max_namespaces = 1 + self.additional_namespaces.len();
        if let Some(bytes) = self.directory_cache_bytes {
            shared.directory.max_cache_bytes = bytes;
        }
        shared.sql.workers = self.sql_workers;
        shared.dispatch.max_input_bytes = self.max_input_bytes;
        if self.small_segments {
            shared.controller.checkpoints = Some(CellGroupCheckpointPolicy {
                interval_entries: 1,
                max_parallel: 1,
            });
        }
        Ok((
            RaftCellsConfig {
                infrastructure: NodeRaftConfig {
                    log,
                    consensus: RaftRuntimeOptions {
                        max_groups: groups,
                        root_seal_interval_ms: self.written_applies.then_some(0),
                        ..Default::default()
                    },
                    transport: TransportOptions::default(),
                },
                catalog: CatalogOptions {
                    prefix: "managed/".into(),
                    ..Default::default()
                },
                namespaces: std::iter::once(&self.declaration)
                    .chain(self.additional_namespaces.iter())
                    .map(|declaration| RaftNamespaceConfig {
                        namespace: declaration.namespace.clone(),
                        class: declaration.class.clone(),
                        initialize: None,
                    })
                    .collect(),
                groups: vec![],
                peers: vec![peer],
                query_origins: vec![],
                command_origins: vec![],
                host,
                shared,
            },
            RaftCellsServices {
                recovery: None,
                listeners,
                tls: RaftTls::new(
                    vec![include_bytes!("../../transport/tcp/fixtures/ca.der")
                        .to_vec()
                        .into()],
                    vec![include_bytes!("../../transport/tcp/fixtures/server.der")
                        .to_vec()
                        .into()],
                    rustls::pki_types::PrivatePkcs8KeyDer::from(
                        include_bytes!("../../transport/tcp/fixtures/key.der").to_vec(),
                    )
                    .into(),
                )?,
                store: self.host_store.as_ref().unwrap_or(&self.store).clone(),
                application: self.application.clone(),
                versions: Self::version_keys()?,
            },
        ))
    }
}

pub fn request(id: u8, revision: u64) -> FleetRequestIdentity {
    FleetRequestIdentity {
        id: [id; 16],
        operation: [100; 16],
        principal: "managed-test".into(),
        expected_revision: revision,
    }
}

pub fn limits() -> CellGroupNodeLimits {
    CellGroupNodeLimits {
        payloads: None,
        namespaces: CellGroupHostLimits {
            max_namespaces: 1,
            namespace_bytes: 16 * 1024 * 1024,
        },
        controller: CellGroupControllerLimits {
            max_groups: 2,
            max_parallel_apply: 2,
            retry_interval_ms: 5,
            max_commands: 2,
            max_command_bytes: 64 * 1024,
            max_callbacks: 2,
            checkpoints: None,
        },
        sql: CellSqlLimits {
            workers: 2,
            queue_per_worker: 4,
            max_pending_cells: 8,
            group_pending_cells: 8,
            node_bytes: 512 * 1024 * 1024,
            group_bytes: 512 * 1024 * 1024,
        },
        provisioning: CellGroupProvisionLimits {
            max_preparations: 1,
            max_preparation_bytes: 512 * 1024 * 1024,
            max_parallel_preparations: 1,
            max_waiters: 2,
            peer_revision: 1,
        },
        directory: DirectoryLimits::default(),
        dispatch: CellDispatchLimits {
            max_cached_routes: 32,
            route_cache_bytes: 256 * 1024,
            max_invocations: 8,
            retained_bytes: 1024 * 1024,
            max_input_bytes: 1024,
        },
        manifest: ManifestLimits {
            max_cells: 32,
            max_depth: 16,
        },
        entries: Default::default(),
        manifest_pages: 1024,
        manifest_bytes: 16 * 1024 * 1024,
        retained_roots: 16,
        max_effect_rows: 100,
        checkpoints: None,
        archive: None,
    }
}

pub async fn start_node(
    directory: &Path,
    application: Arc<dyn Application>,
    label: &str,
) -> Result<Node> {
    Box::pin(start_node_with_filesystem(
        directory,
        application,
        label,
        Arc::new(cellule_ltx::DirectFileSystem),
    ))
    .await
}

pub async fn start_node_with_filesystem(
    directory: &Path,
    application: Arc<dyn Application>,
    label: &str,
    filesystem: Arc<dyn cellule_ltx::FileSystem>,
) -> Result<Node> {
    Box::pin(start_configured_node(
        directory,
        application,
        label,
        filesystem,
        Frontend::default(),
    ))
    .await
}

#[derive(Default)]
struct Frontend {
    assets: Option<cellule::assets::AssetResolver>,
    services: Vec<(String, String, Option<String>)>,
    loaders: Vec<String>,
    options: Option<cellule::engine_api::WorkerConfigOptions>,
    crons: Vec<String>,
    event_streams: Vec<cellule::sdk::event_stream::Definition>,
    external_http: Option<Arc<http::Owner>>,
    cell_limits: cellule::application::limits::CellLimits,
    cohosted: Vec<(
        cellule::engine_api::WorkerConfigOptions,
        Arc<dyn Application>,
    )>,
    blob_bucket: Option<Bucket>,
    wall_clock: Option<Arc<cellule::asyncrt::WallClock>>,
    node_lease_ttl_ms: Option<u64>,
    fleet_buckets: Option<(Bucket, Bucket)>,
}

async fn start_configured_node(
    directory: &Path,
    application: Arc<dyn Application>,
    label: &str,
    filesystem: Arc<dyn cellule_ltx::FileSystem>,
    frontend: Frontend,
) -> Result<Node> {
    let Frontend {
        services: service_bindings,
        loaders,
        assets,
        options,
        crons,
        event_streams,
        external_http,
        cell_limits,
        cohosted,
        blob_bucket,
        wall_clock,
        node_lease_ttl_ms,
        fleet_buckets,
    } = frontend;
    let classes = vec![];
    let shutdown = ShutdownPolicy::default();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let internal_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let probe_signer = Arc::new(PeerProbeSigner::generate());
    let mut config = NodeConfig::new(
        ActorIdentity {
            node: label.into(),
            advertise: internal_listener.local_addr()?.to_string(),
            region: "test".into(),
        },
        ActorOptions {
            core: ActorPolicy {
                max_resident: 16,
                max_cached_routes: 0,
                max_activations: 8,
                max_evictions: 4,
                max_releases: 4,
                max_outbound_websockets: 8,
                ownership_on_evict: OwnershipOnEvict::Sticky,
                require_node_lease: true,
                peer_protocol: cellule::peer_auth::PROTOCOL_VERSION,
                operation_deadline_ms: Some(3000),
                owner_log_recovery_backoff_ms: 50,
                owner_log_recovery_attempts: 3,
                alarm_resident_ms: 100,
                idle_evict_ms: None,
                pressure: Default::default(),
            },
            lease_ttl_ms: node_lease_ttl_ms.unwrap_or(1000),
            placement_weight: 1,
            generation: probe_signer.public_key_hex(),
            resume_generation: None,
        },
        directory.into(),
    );
    config.shutdown = shutdown;
    config.cell_limits = cell_limits;
    // The admission cases tell one refusal from another by the reply's text.
    config.expose_errors = true;
    let peer_http = reqwest::Client::builder().no_proxy().build()?;
    let peer_auth = Arc::new(PeerAuth::new([11; 32], label)?);
    let fleet = fleet_buckets
        .map(|(bucket, lease_bucket)| -> Result<NodeFleet> {
            Ok(NodeFleet {
                replica_storage: ReplicaStorage::new(
                    bucket.store.clone(),
                    ReplicaStorageOptions {
                        prefix: bucket.prefix.clone(),
                        ..Default::default()
                    },
                )?,
                bucket,
                lease_bucket,
                replication: ReplicationOptions::default(),
                log_transport: Arc::new(SignedPeerTransport::from_clients(
                    peer_http.clone(),
                    peer_http.clone(),
                    peer_auth.clone(),
                )),
                log: LogOptions::default(),
                fleet_durability: true,
            })
        })
        .transpose()?;
    let services = NodeServices {
        wall_clock,
        http_client: None,
        host_executor: tokio::runtime::Handle::current(),
        core_executor: tokio::runtime::Handle::current(),
        listener,
        internal_listener,
        peer_http,
        peer_auth,
        probe_signer,
        fleet,
        containers: None,
        metrics: None,
    };
    let script = options
        .as_ref()
        .map_or(label, |options| &options.script_name);
    let mut graph = graph::graph(script, "", classes);
    graph.primary.asset_binding = assets.as_ref().map(|_| "ASSETS".into());
    graph.primary.assets = assets;
    graph.primary.services = service_bindings;
    graph.primary.loader_bindings = loaders;
    graph.primary.crons = crons;
    graph.primary.event_streams = event_streams;
    if let Some(options) = options {
        graph.primary.options = options;
    }
    let mut compiled = CompiledApplications::default().register(
        &graph.primary.script_name,
        "test",
        move || Ok(application.clone()),
    )?;
    for (options, application) in cohosted {
        let script = options.script_name.clone();
        let mut deployment = graph::graph(&script, "", Vec::new()).primary;
        deployment.options = options;
        graph.cohosted.push(deployment);
        compiled = compiled.register(script, "test", move || Ok(application.clone()))?;
    }
    let node = if let Some(http) = external_http {
        let public_address = services.listener.local_addr()?;
        let (node, ingress) = Node::start_external(
            config,
            ExternalNodeServices {
                wall_clock: services.wall_clock,
                http_client: services.http_client,
                host_executor: services.host_executor,
                core_executor: services.core_executor,
                public_address,
                ingress_capacity: 16,
                internal_listener: services.internal_listener,
                peer_http: services.peer_http,
                peer_auth: services.peer_auth,
                probe_signer: services.probe_signer,
                fleet: services.fleet,
                containers: services.containers,
                metrics: services.metrics,
            },
            graph,
            compiled,
        )
        .await?;
        http.serve(services.listener, ingress);
        node
    } else {
        Node::start_with_filesystem(config, services, graph, compiled, filesystem).await?
    };
    if let Some(bucket) = blob_bucket {
        if let Err(error) = node.services().configure_blob_store(bucket).await {
            node.shutdown(ShutdownMode::Preserve).await?;
            return Err(error).context("install explicit shared-group Blob provider");
        }
    }
    Ok(node)
}
