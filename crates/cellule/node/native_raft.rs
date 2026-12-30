// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Compiled-application Raft startup at the process boundary.
use crate::application::consensus::RaftCells;
use crate::raft::hosting::{RaftCellsConfig, RaftCellsServices, RaftTls, VersionKeys};
use futures_util::future::BoxFuture;
use std::{path::PathBuf, sync::Arc};

/// Actual process identity and persistent storage selected by the node CLI.
/// Prepare peer listeners, TLS, catalog storage and explicit Raft policies here.
/// This context grants no authority to initialize a retained group history.
pub struct NativeRaftNode {
    pub node: String,
    pub data_dir: PathBuf,
    /// The active, validated application. Resolve namespace definitions through
    /// this instance so preparation uses the daemon's immutable configuration.
    pub application: Arc<dyn crate::application::Application>,
}

/// Explicit resources for one production cell host. The daemon supplies the
/// application instance from its active deployment, rather than constructing a
/// second instance for consensus. Create/resume and member placement stay explicit.
pub struct NativeRaftCells {
    pub config: RaftCellsConfig,
    pub listeners: super::NodeRaftListeners,
    pub tls: RaftTls,
    pub store: Arc<dyn object_store::ObjectStore>,
    pub versions: VersionKeys,
}

type Prepare =
    Box<dyn FnOnce(NativeRaftNode) -> BoxFuture<'static, anyhow::Result<NativeRaftCells>> + Send>;
type Bind = Box<dyn FnOnce(RaftCells) -> BoxFuture<'static, anyhow::Result<()>> + Send>;

pub(super) struct Startup {
    pub recovery: Option<
        Arc<
            dyn crate::raft::hosting::DisasterFenceAuthority<
                crate::raft::hosting::CellGroupDisasterFenceRequest,
            >,
        >,
    >,
    pub script: String,
    pub prepare: Prepare,
    pub bind: Bind,
}

impl Startup {
    pub async fn start(
        self,
        app: &super::AppHandle,
        data_dir: PathBuf,
        node: String,
        shared_peer_auth: bool,
    ) -> anyhow::Result<()> {
        let application = app
            .runtime
            .as_ref()
            .and_then(|runtime| {
                runtime
                    .generation()
                    .native_applications
                    .get(&self.script)
                    .cloned()
            })
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "Raft application {} is absent from the active deployment",
                    self.script
                )
            })?;
        // The namespace's immutable schema selects its deployment. Never pick
        // whichever application's reserved Queue class was loaded first.
        let generation = app
            .runtime
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("native runtime unavailable"))?
            .generation();
        let mut cohosted: Vec<_> = generation.native_applications.iter().collect();
        cohosted.sort_by_key(|(name, _)| *name);
        let application: Arc<dyn crate::application::Application> =
            Arc::new(crate::application::consensus::RaftApplications::new(
                application,
                cohosted.into_iter().map(|(_, app)| app.clone()),
            )?);
        let prepared = (self.prepare)(NativeRaftNode {
            node: node.clone(),
            data_dir: data_dir.clone(),
            application: application.clone(),
        })
        .await?;
        let local_node = prepared.config.infrastructure.log.node;
        let remote_routes = prepared
            .config
            .peers
            .iter()
            .any(|peer| peer.node != local_node)
            || prepared
                .config
                .query_origins
                .iter()
                .any(|origin| origin.peer.node != local_node)
            || prepared
                .config
                .host
                .inspection_origins
                .iter()
                .any(|origin| origin.peer.node != local_node);
        anyhow::ensure!(
            !(remote_routes || prepared.config.host.managed.is_some()) || shared_peer_auth,
            "multi-node Raft CLI startup requires a fleet bucket for shared peer authentication"
        );
        let services = crate::asyncrt::services();
        let service = super::raft_startup::Startup {
            domain: services
                .domain_token()
                .ok_or(crate::asyncrt::DomainClosed)?,
            data_dir: &data_dir,
            auth: app.peer_auth.clone(),
        }
        .start(
            prepared.config,
            RaftCellsServices {
                recovery: self.recovery,
                listeners: prepared.listeners,
                tls: prepared.tls,
                store: prepared.store,
                application,
                versions: prepared.versions,
            },
        )
        .await?;
        (self.bind)(service).await
    }
}
