// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use cellule_ltx::{host::DirectFileSystem, FileSystem as _};
use nix::{
    fcntl::{open, OFlag},
    sys::{
        stat::{futimens, Mode},
        time::TimeSpec,
    },
};
use object_store::{memory::InMemory, path::Path as ObjectPath, PutPayload};
use std::path::Path;

struct Fixture {
    root: tempfile::TempDir,
    domain: Arc<ExecutionDomain>,
    store: Arc<dyn ObjectStore>,
    custody: Arc<VolumeCustody>,
}

fn options(root: &Path) -> CustodyOptions {
    CustodyOptions {
        directory: root.join("journal"),
        volumes: root.join("volumes"),
        driver: "cellule-custody-test".into(),
        store_prefix: "custody-test".into(),
        ownership: None,
        profile: VolumeProfile {
            chunk_bytes: 4096,
            ..VolumeProfile::default()
        },
        limits: CustodyLimits::default(),
    }
}

impl Fixture {
    async fn new() -> Result<Self> {
        let root = tempfile::tempdir()?;
        DirectFileSystem.create_dir_all(&root.path().join("volumes"))?;
        let domain = Arc::new(ExecutionDomain::new(tokio::runtime::Handle::current()));
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let custody =
            VolumeCustody::create(domain.clone(), options(root.path()), store.clone()).await?;
        Ok(Self {
            root,
            domain,
            store,
            custody,
        })
    }

    /// Drop the authority and reopen its original journal, as after a crash.
    async fn reopen(self) -> Result<Self> {
        let Self {
            root,
            domain,
            store,
            custody,
        } = self;
        drop(custody);
        let custody =
            VolumeCustody::open(domain.clone(), options(root.path()), store.clone()).await?;
        Ok(Self {
            root,
            domain,
            store,
            custody,
        })
    }

    fn write(&self, instance: &[u8; 32], path: &str, bytes: &[u8]) -> Result<()> {
        DirectFileSystem.write(&self.custody.mountpoint(instance).join(path), bytes)?;
        Ok(())
    }

    fn read(&self, instance: &[u8; 32], path: &str) -> Result<Vec<u8>> {
        Ok(DirectFileSystem.read(&self.custody.mountpoint(instance).join(path))?)
    }
}

fn scope(history: &str) -> CheckpointScope {
    CheckpointScope {
        history: history.into(),
        binding: "workspace".into(),
        generation: 1,
        create_request: "create-1".into(),
        resource: "resource-1".into(),
        controller: "ab".repeat(32),
        durability: "s3".into(),
    }
}

fn deadline() -> u64 {
    unix_now().unwrap() + 600_000
}

fn checkpoint_request(
    custody: &VolumeCustody,
    operation: u8,
    instance: [u8; 32],
) -> CheckpointRequest {
    CheckpointRequest {
        operation: [operation; 16],
        volume: "workspace-vol".into(),
        instance,
        scope: scope("history-1"),
        profile: custody.options().profile.digest(),
        expires_unix_ms: deadline(),
    }
}

async fn attach(custody: &Arc<VolumeCustody>, instance: [u8; 32], mount: &str) -> Result<PathBuf> {
    custody
        .arm(
            "workspace-vol".into(),
            instance,
            "scaffold".into(),
            random::<16>(),
            unix_now()? + 30_000,
        )
        .await?;
    custody
        .plugin_mount("workspace-vol".into(), mount.into())
        .await
}

fn failure(error: &anyhow::Error) -> Option<CustodyFailure> {
    failure_of(error)
}

#[tokio::test(flavor = "multi_thread")]
async fn attachments_refuse_without_a_controller_lease_across_restarts() -> Result<()> {
    let fixture = Fixture::new().await?;
    let custody = fixture.custody.clone();
    let instance = custody
        .create_volume("workspace-vol".into(), [1; 16])
        .await?;
    assert_eq!(
        custody
            .create_volume("workspace-vol".into(), [1; 16])
            .await?,
        instance
    );
    // An unmanaged attachment while no lease is armed.
    assert!(custody
        .plugin_mount("workspace-vol".into(), "unmanaged".into())
        .await
        .is_err());
    let mountpoint = attach(&custody, instance, "scaffold-1").await?;
    assert_eq!(mountpoint, custody.mountpoint(&instance));
    custody
        .plugin_unmount("workspace-vol".into(), "scaffold-1".into())
        .await?;
    drop(custody);

    // The authority restarts with the controller offline: the identity is
    // unchanged and every attachment attempt still refuses and is counted.
    let fixture = fixture.reopen().await?;
    let custody = fixture.custody.clone();
    let inspection = custody.inspect("workspace-vol".into()).await?;
    assert_eq!(inspection.instance, instance);
    assert!(inspection.verified);
    assert!(custody
        .plugin_mount("workspace-vol".into(), "unmanaged".into())
        .await
        .is_err());
    let inspection = custody.inspect("workspace-vol".into()).await?;
    assert_eq!((inspection.attachments, inspection.refusals), (1, 2));
    assert!(inspection.mounts.is_empty());

    // Docker cannot create or delete a managed instance on its own, and it
    // names one only under the original create's token.
    assert!(custody
        .plugin_create("unknown".into(), BTreeMap::new())
        .await
        .is_err());
    assert!(custody.plugin_remove("workspace-vol".into()).await.is_err());
    assert!(custody
        .plugin_create("workspace-vol".into(), BTreeMap::new())
        .await
        .is_err());
    let mut options = BTreeMap::new();
    options.insert(plugin::TOKEN_OPTION.to_owned(), hex::encode([2u8; 16]));
    assert!(custody
        .plugin_create("workspace-vol".into(), options)
        .await
        .is_err());
    let mut options = BTreeMap::new();
    options.insert(plugin::TOKEN_OPTION.to_owned(), hex::encode([1u8; 16]));
    custody
        .plugin_create("workspace-vol".into(), options)
        .await?;

    // Deleting and recreating the same name yields a different instance;
    // the old identity can no longer arm an attachment.
    custody
        .remove_volume("workspace-vol".into(), instance)
        .await?;
    custody.plugin_remove("workspace-vol".into()).await?;
    let recreated = custody
        .create_volume("workspace-vol".into(), [1; 16])
        .await?;
    assert_ne!(recreated, instance);
    let stale = custody
        .arm(
            "workspace-vol".into(),
            instance,
            "scaffold".into(),
            [3; 16],
            unix_now()? + 1_000,
        )
        .await
        .unwrap_err();
    assert_eq!(failure(&stale), Some(CustodyFailure::InstanceChanged));
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn missing_instance_storage_refuses_attachment_and_capture() -> Result<()> {
    let fixture = Fixture::new().await?;
    let custody = fixture.custody.clone();
    let instance = custody
        .create_volume("workspace-vol".into(), [1; 16])
        .await?;
    // Replace the instance's storage with an empty directory of the same
    // name: the marker outside the mount no longer verifies it.
    let directory = fixture
        .root
        .path()
        .join("volumes")
        .join(hex::encode(instance));
    DirectFileSystem.remove_dir_all(&directory)?;
    DirectFileSystem.create_dir_all(&directory.join("data"))?;
    assert!(!custody.inspect("workspace-vol".into()).await?.verified);
    let refused = custody
        .arm(
            "workspace-vol".into(),
            instance,
            "scaffold".into(),
            [3; 16],
            unix_now()? + 1_000,
        )
        .await
        .unwrap_err();
    assert_eq!(failure(&refused), Some(CustodyFailure::Lost));
    let request = checkpoint_request(&custody, 1, instance);
    assert!(custody.checkpoint(request.clone()).await.is_err());
    // Admission stays closed under the original operation.
    assert_eq!(
        custody.checkpoint_status([1; 16]).await?,
        CheckpointStatus::Sealed
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn checkpoint_seals_after_attachments_drain_and_restores_in_isolation() -> Result<()> {
    let fixture = Fixture::new().await?;
    let custody = fixture.custody.clone();
    let instance = custody
        .create_volume("workspace-vol".into(), [1; 16])
        .await?;
    attach(&custody, instance, "scaffold-1").await?;
    // The running application writes files, including a provider-owned path.
    let large: Vec<u8> = (0..10_000u32).map(|value| (value % 251) as u8).collect();
    fixture.write(&instance, "a.txt", b"alpha")?;
    DirectFileSystem.create_dir_all(&custody.mountpoint(&instance).join("dir/empty"))?;
    fixture.write(&instance, "dir/b.bin", &large)?;
    fixture.write(&instance, profile::RESERVED_ROOT_NAMES[0], b"ca")?;
    let modified = TimeSpec::new(1_700_000_000, 123_456_789);
    let file = open(
        &custody.mountpoint(&instance).join("dir/b.bin"),
        OFlag::O_RDONLY | OFlag::O_CLOEXEC,
        Mode::empty(),
    )?;
    futimens(&file, &modified, &modified)?;
    drop(file);

    // Closing admission reports the attachment that must stop first.
    let request = checkpoint_request(&custody, 1, instance);
    assert_eq!(
        custody.checkpoint(request.clone()).await?,
        CheckpointStatus::Closed {
            mounts: vec!["scaffold-1".into()]
        }
    );
    let closed = custody
        .arm(
            "workspace-vol".into(),
            instance,
            "scaffold".into(),
            [4; 16],
            unix_now()? + 1_000,
        )
        .await
        .unwrap_err();
    assert_eq!(failure(&closed), Some(CustodyFailure::AdmissionClosed));
    assert!(custody
        .plugin_mount("workspace-vol".into(), "late".into())
        .await
        .is_err());
    // An archive request re-enters the running attachment without a lease.
    custody
        .plugin_mount("workspace-vol".into(), "scaffold-1".into())
        .await?;
    custody
        .plugin_unmount("workspace-vol".into(), "scaffold-1".into())
        .await?;
    custody
        .plugin_unmount("workspace-vol".into(), "scaffold-1".into())
        .await?;

    let CheckpointStatus::Captured { receipt } = custody.checkpoint(request.clone()).await? else {
        panic!("checkpoint did not capture");
    };
    assert_eq!(
        (receipt.entries, receipt.chunks, receipt.total_bytes),
        (4, 4, 10_005)
    );
    // A lost reply reconciles the same receipt; reused bytes refuse.
    assert_eq!(
        custody.checkpoint(request.clone()).await?,
        CheckpointStatus::Captured {
            receipt: receipt.clone()
        }
    );
    let mut altered = request.clone();
    altered.scope.generation = 2;
    assert_eq!(
        failure(&custody.checkpoint(altered).await.unwrap_err()),
        Some(CustodyFailure::Conflict)
    );
    let manifest = custody.store().get_manifest(&receipt.manifest).await?;
    assert!(manifest
        .entries
        .iter()
        .all(|entry| !profile::reserved(&entry.path)));

    // Restore into a fresh isolated instance for a different history.
    let restore = RestoreRequest {
        operation: [9; 16],
        volume: "restored-vol".into(),
        token: [5; 16],
        manifest: receipt.manifest,
        checkpoint: request.operation,
        source: request.scope.clone(),
        destination: scope("history-2"),
        expires_unix_ms: deadline(),
    };
    let RestoreStatus::Installed { receipt: installed } = custody.restore(restore.clone()).await?
    else {
        panic!("restore did not install");
    };
    assert_ne!(installed.instance, instance);
    assert_eq!(
        custody.restore(restore.clone()).await?,
        RestoreStatus::Installed {
            receipt: installed.clone()
        }
    );
    assert_eq!(fixture.read(&installed.instance, "a.txt")?, b"alpha");
    assert_eq!(fixture.read(&installed.instance, "dir/b.bin")?, large);
    let restored = custody.open_instance("restored-vol", &installed.instance)?;
    let recaptured = tree::capture(&restored, &custody.options().profile, &mut |_, _| Ok(()))?;
    assert_eq!(recaptured.entries, manifest.entries);
    // The restored instance stays closed until its binding activates it.
    let pending = custody
        .arm(
            "restored-vol".into(),
            installed.instance,
            "scaffold".into(),
            [6; 16],
            unix_now()? + 1_000,
        )
        .await
        .unwrap_err();
    assert_eq!(failure(&pending), Some(CustodyFailure::AdmissionClosed));
    assert_eq!(custody.activate([9; 16]).await?, installed);
    assert_eq!(custody.activate([9; 16]).await?, installed);
    custody
        .arm(
            "restored-vol".into(),
            installed.instance,
            "scaffold".into(),
            [6; 16],
            unix_now()? + 1_000,
        )
        .await?;

    // Publication evidence releases the source and reopens its admission.
    assert_eq!(custody.release([1; 16], "cut-7".into()).await?, receipt);
    attach(&custody, instance, "scaffold-2").await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn unsupported_entries_keep_admission_closed_until_abandoned() -> Result<()> {
    let fixture = Fixture::new().await?;
    let custody = fixture.custody.clone();
    let instance = custody
        .create_volume("workspace-vol".into(), [1; 16])
        .await?;
    std::os::unix::fs::symlink("/etc/passwd", custody.mountpoint(&instance).join("link"))?;
    let request = checkpoint_request(&custody, 1, instance);
    assert!(custody.checkpoint(request.clone()).await.is_err());
    assert_eq!(
        custody.checkpoint_status([1; 16]).await?,
        CheckpointStatus::Sealed
    );
    assert!(custody.release([1; 16], "cut-1".into()).await.is_err());
    custody.abandon([1; 16]).await?;
    assert_eq!(
        custody.checkpoint_status([1; 16]).await?,
        CheckpointStatus::Abandoned
    );
    attach(&custody, instance, "scaffold-1").await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn corrupt_chunks_refuse_install_and_the_retry_reuses_the_reservation() -> Result<()> {
    let fixture = Fixture::new().await?;
    let custody = fixture.custody.clone();
    let instance = custody
        .create_volume("workspace-vol".into(), [1; 16])
        .await?;
    fixture.write(&instance, "file", b"original bytes")?;
    let request = checkpoint_request(&custody, 1, instance);
    let CheckpointStatus::Captured { receipt } = custody.checkpoint(request.clone()).await? else {
        panic!("checkpoint did not capture");
    };
    let manifest = custody.store().get_manifest(&receipt.manifest).await?;
    let chunk = manifest.entries[0].chunks[0];
    let location = ObjectPath::from(format!("custody-test/chunks/{}", hex::encode(chunk.sha256)));
    fixture
        .store
        .put(&location, PutPayload::from_static(b"tampered bytes"))
        .await?;
    let restore = RestoreRequest {
        operation: [9; 16],
        volume: "restored-vol".into(),
        token: [5; 16],
        manifest: receipt.manifest,
        checkpoint: request.operation,
        source: request.scope.clone(),
        destination: scope("history-2"),
        expires_unix_ms: deadline(),
    };
    assert!(custody.restore(restore.clone()).await.is_err());
    let RestoreStatus::Reserved { instance: reserved } = custody.restore_status([9; 16]).await?
    else {
        panic!("restore reservation missing");
    };
    // The isolated instance is not registered while the install is unproven.
    assert_eq!(
        failure(&custody.inspect("restored-vol".into()).await.unwrap_err()),
        Some(CustodyFailure::UnknownVolume)
    );
    fixture
        .store
        .put(&location, PutPayload::from_static(b"original bytes"))
        .await?;
    let RestoreStatus::Installed { receipt: installed } = custody.restore(restore.clone()).await?
    else {
        panic!("restore did not install");
    };
    assert_eq!(installed.instance, reserved);
    assert_eq!(fixture.read(&reserved, "file")?, b"original bytes");

    // A manifest from another checkpoint refuses before any bytes.
    let mut other = restore.clone();
    other.operation = [10; 16];
    other.volume = "other-vol".into();
    other.checkpoint = [2; 16];
    assert_eq!(
        failure(&custody.restore(other).await.unwrap_err()),
        Some(CustodyFailure::Conflict)
    );
    custody.abandon_restore([10; 16]).await?;
    assert_eq!(
        custody.restore_status([10; 16]).await?,
        RestoreStatus::Abandoned
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn control_and_plugin_sockets_serve_the_same_authority() -> Result<()> {
    let fixture = Fixture::new().await?;
    let custody = fixture.custody.clone();
    let sockets = tempfile::Builder::new().prefix("cv").tempdir()?;
    let plugin_socket = sockets.path().join("plugin.sock");
    let control_socket = sockets.path().join("control.sock");
    let server = CustodyServer::start(
        custody.clone(),
        plugin_socket.clone(),
        control_socket.clone(),
    )
    .await?;
    let identity = CustodyClient::discover(&control_socket).await?;
    assert_eq!(identity.authority, custody.authority());
    let client = CustodyClient::new(&control_socket, identity.authority);
    let instance = client.create_volume("workspace-vol", [1; 16]).await?;
    assert_eq!(client.inspect("workspace-vol").await?.instance, instance);
    // A client pinned to another authority is refused with a typed failure.
    let stranger = CustodyClient::new(&control_socket, [0xee; 16]);
    assert_eq!(
        failure(&stranger.inspect("workspace-vol").await.unwrap_err()),
        Some(CustodyFailure::AuthorityChanged)
    );
    assert_eq!(
        failure(&client.inspect("missing").await.unwrap_err()),
        Some(CustodyFailure::UnknownVolume)
    );

    let refused = plugin_call(
        &plugin_socket,
        "/VolumeDriver.Mount",
        r#"{"Name":"workspace-vol","ID":"unmanaged"}"#,
    )
    .await?;
    assert!(refused["Err"]
        .as_str()
        .is_some_and(|error| error.contains("no controller lease")));
    client
        .arm(
            "workspace-vol",
            instance,
            "scaffold",
            [7; 16],
            unix_now()? + 30_000,
        )
        .await?;
    let admitted = plugin_call(
        &plugin_socket,
        "/VolumeDriver.Mount",
        r#"{"Name":"workspace-vol","ID":"scaffold-1"}"#,
    )
    .await?;
    assert_eq!(admitted["Err"], "");
    assert_eq!(
        admitted["Mountpoint"].as_str(),
        custody.mountpoint(&instance).to_str()
    );
    assert_eq!(
        client.disarm("workspace-vol", [7; 16]).await?,
        LeaseOutcome::Consumed
    );
    let activated = plugin_call(&plugin_socket, "/Plugin.Activate", "{}").await?;
    assert_eq!(activated["Implements"][0], "VolumeDriver");
    // Docker's lookups see a name only once the controller presents it.
    let listed = plugin_call(&plugin_socket, "/VolumeDriver.List", "{}").await?;
    assert_eq!(listed["Volumes"], serde_json::json!([]));
    let unseen = plugin_call(
        &plugin_socket,
        "/VolumeDriver.Get",
        r#"{"Name":"workspace-vol"}"#,
    )
    .await?;
    assert!(!unseen["Err"].as_str().unwrap_or_default().is_empty());
    assert!(!client.inspect("workspace-vol").await?.presented);
    assert_eq!(
        failure(
            &client
                .present("workspace-vol", [0xaa; 32])
                .await
                .unwrap_err()
        ),
        Some(CustodyFailure::InstanceChanged)
    );
    client.present("workspace-vol", instance).await?;
    client.present("workspace-vol", instance).await?;
    assert!(client.inspect("workspace-vol").await?.presented);
    let listed = plugin_call(&plugin_socket, "/VolumeDriver.List", "{}").await?;
    assert_eq!(listed["Volumes"][0]["Name"], "workspace-vol");
    let seen = plugin_call(
        &plugin_socket,
        "/VolumeDriver.Get",
        r#"{"Name":"workspace-vol"}"#,
    )
    .await?;
    assert_eq!(seen["Err"], "");
    assert_eq!(seen["Volume"]["Name"], "workspace-vol");

    // Docker looks a name up before removing it, and drops its record
    // without calling the driver if the lookup fails. A retired instance's
    // name therefore stays visible until Docker removes it.
    let detached = plugin_call(
        &plugin_socket,
        "/VolumeDriver.Unmount",
        r#"{"Name":"workspace-vol","ID":"scaffold-1"}"#,
    )
    .await?;
    assert_eq!(detached["Err"], "");
    client.remove_volume("workspace-vol", instance).await?;
    let retired = plugin_call(
        &plugin_socket,
        "/VolumeDriver.Get",
        r#"{"Name":"workspace-vol"}"#,
    )
    .await?;
    assert_eq!(retired["Err"], "");
    assert_eq!(retired["Volume"]["Name"], "workspace-vol");
    assert_eq!(retired["Volume"]["Mountpoint"], "");
    assert!(retired["Volume"]["Status"]["instance"].is_null());
    let listed = plugin_call(&plugin_socket, "/VolumeDriver.List", "{}").await?;
    assert_eq!(listed["Volumes"][0]["Name"], "workspace-vol");
    let removed = plugin_call(
        &plugin_socket,
        "/VolumeDriver.Remove",
        r#"{"Name":"workspace-vol"}"#,
    )
    .await?;
    assert_eq!(removed["Err"], "");
    let forgotten = plugin_call(
        &plugin_socket,
        "/VolumeDriver.Get",
        r#"{"Name":"workspace-vol"}"#,
    )
    .await?;
    assert!(!forgotten["Err"].as_str().unwrap_or_default().is_empty());
    let listed = plugin_call(&plugin_socket, "/VolumeDriver.List", "{}").await?;
    assert_eq!(listed["Volumes"], serde_json::json!([]));
    server.shutdown().await;
    assert!(CustodyClient::discover(&control_socket).await.is_err());
    Ok(())
}

async fn plugin_call(socket: &Path, path: &str, body: &'static str) -> Result<serde_json::Value> {
    use http_body_util::{BodyExt as _, Full};
    let stream = tokio::net::UnixStream::connect(socket).await?;
    let (mut sender, connection) =
        hyper::client::conn::http1::handshake(hyper_util::rt::TokioIo::new(stream)).await?;
    let request = hyper::Request::builder()
        .method("POST")
        .uri(path)
        .header(hyper::header::HOST, "plugin")
        .body(Full::new(Bytes::from_static(body.as_bytes())))?;
    let exchange = async move {
        let response = sender.send_request(request).await?;
        let bytes = response.into_body().collect().await?.to_bytes();
        drop(sender);
        Ok::<_, anyhow::Error>(bytes)
    };
    let (bytes, _) = futures_util::future::join(exchange, connection).await;
    Ok(serde_json::from_slice(&bytes?)?)
}

#[tokio::test(flavor = "multi_thread")]
async fn reopening_sweeps_storage_the_journal_no_longer_keeps() -> Result<()> {
    let fixture = Fixture::new().await?;
    let instance = fixture
        .custody
        .create_volume("workspace-vol".into(), [1; 16])
        .await?;
    fixture.write(&instance, "kept.txt", b"live")?;
    // Leftovers of an interrupted removal, and an entry that is no instance.
    let volumes = fixture.root.path().join("volumes");
    let orphan = volumes.join(hex::encode([9u8; 32])).join(DATA);
    DirectFileSystem.create_dir_all(&orphan)?;
    DirectFileSystem.write(&orphan.join("stale.txt"), b"stale")?;
    DirectFileSystem.create_dir_all(&volumes.join("operator-notes"))?;
    let fixture = fixture.reopen().await?;
    assert!(DirectFileSystem
        .metadata(&volumes.join(hex::encode([9u8; 32])))
        .is_err());
    assert!(DirectFileSystem
        .metadata(&volumes.join("operator-notes"))
        .is_ok());
    assert_eq!(fixture.read(&instance, "kept.txt")?, b"live");
    assert!(
        fixture
            .custody
            .inspect("workspace-vol".into())
            .await?
            .verified
    );
    Ok(())
}
