// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

#![cfg(any(feature = "unkernel", feature = "unkernel-wasmtime"))]
// Match cellule-container when proving Send for futures holding a fleet context.
#![recursion_limit = "256"]
#![allow(clippy::disallowed_methods)]

use anyhow::{ensure, Result};
use cellule::sdk::*;
use cellule_container::{
    unkernel::{Config, Job, JobState, Unkernel},
    Adapter, Limits, Operation, Ownership, Validation,
};
use serde_json::{json, Value};
use std::{path::PathBuf, sync::Arc, time::Duration};

#[cfg(feature = "unkernel-wasmtime")]
#[path = "support/gateway_resume.rs"]
mod gateway_resume;

#[cfg(feature = "unkernel-wasmtime")]
#[path = "support/wisp_guest.rs"]
mod wisp_guest;

#[cfg(feature = "unkernel-wasmtime")]
#[path = "support/governor.rs"]
mod governor;

#[cfg(feature = "unkernel-wasmtime")]
#[path = "support/wasi_command.rs"]
mod wasi_command;

#[cfg(feature = "unkernel-wasmtime")]
#[path = "support/shared_tree.rs"]
mod shared_tree;

#[path = "../../cellule-javascript/tests/support/native.rs"]
mod native;

#[cfg(feature = "unkernel-wasmtime")]
type Templates = Arc<std::sync::Mutex<Option<cellule_container::unkernel::Template>>>;

struct App(
    Arc<Unkernel>,
    #[cfg(feature = "unkernel-wasmtime")] Templates,
);

impl Application for App {
    fn invoke(self: Arc<Self>, context: Context, event: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let Invocation::Fetch(request) = event else {
                return Ok(Output::Done);
            };
            let name = if matches!(
                request.url.rsplit('/').next(),
                Some("full" | "reuse" | "busy" | "volume-other" | "template-other")
            ) {
                "bob"
            } else {
                match request.url.rsplit('/').next() {
                    Some("gateway-other") => "other",
                    Some(path) if path.starts_with("gateway-limits-") => "limited",
                    _ => "alice",
                }
            };
            let response = context
                .namespace("COUNTERS")?
                .get_by_name(name)
                .fetch(&context, request)
                .await?;
            Ok(Output::Http(response))
        })
    }

    fn supports_cell(&self, class: &str) -> bool {
        class == "Counter"
    }

    fn create_cell(&self, _: Context, _: &CellIdentity) -> Result<Arc<dyn Cell>> {
        Ok(Arc::new(Root(
            self.0.clone(),
            #[cfg(feature = "unkernel-wasmtime")]
            self.1.clone(),
            #[cfg(feature = "unkernel-wasmtime")]
            Default::default(),
        )))
    }
}

struct Root(
    Arc<Unkernel>,
    #[cfg(feature = "unkernel-wasmtime")] Templates,
    #[cfg(feature = "unkernel-wasmtime")]
    std::sync::Mutex<Option<cellule_container::unkernel::Workspace>>,
);

impl Cell for Root {
    fn invoke(self: Arc<Self>, context: Context, event: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            use Operation::*;
            let Invocation::Fetch(request) = event else {
                return Ok(Output::Done);
            };
            let session = Adapter::new(self.0.clone()).session();
            let limits = Limits {
                max_body_bytes: 8192,
            };
            let call = async |op: Operation, input: Value| {
                session.execute(&context, op, input, &limits).await
            };
            let start = async || call(Start, json!({"options":{}})).await;
            let file = "/tmp/data ' ?é";
            match request.url.rsplit('/').next().unwrap() {
                #[cfg(feature = "unkernel-wasmtime")]
                phase if phase.starts_with("governor-") => {
                    Box::pin(governor::invoke(&self.0, &context, phase)).await?;
                }
                #[cfg(feature = "unkernel-wasmtime")]
                phase if phase.starts_with("link-") => {
                    Box::pin(gateway_resume::invoke(&self, &context, phase)).await?;
                }
                #[cfg(feature = "unkernel-wasmtime")]
                "gateway-restored-usage" => {
                    ensure!(self.0.network_stats(&context)? == Default::default());
                    let usage = self.0.flush_network_stats(&context).await?;
                    ensure!(
                        usage.tcp_connections == 1 && usage.udp_flows == 1 && usage.denied >= 2
                    );
                    ensure!(usage.bytes_received > 70006 && usage.active_flows == 0);
                    ensure!(self.0.flush_network_stats(&context).await? == usage);
                }
                #[cfg(feature = "unkernel-wasmtime")]
                "gateway-other" => {
                    let denied = self.0.run(&context, Job::new(["true"]).gateway()).await;
                    ensure!(denied.unwrap_err().is::<Validation>());
                    ensure!(self.0.network_stats(&context).is_err());
                }
                #[cfg(feature = "unkernel-wasmtime")]
                phase if phase.starts_with("gateway-limits-") => {
                    let port = phase.rsplit('-').next().unwrap().parse::<u16>()?;
                    Box::pin(gateway_limits(&self.0, &context, port)).await?;
                }
                #[cfg(feature = "unkernel-wasmtime")]
                phase if phase.starts_with("gateway-") => {
                    Box::pin(gateway_job(&self.0, &context, phase)).await?;
                }
                name @ ("alpine" | "debian") => {
                    let job = Job::new([
                        "sh",
                        "-ec",
                        r#"test ! -e /etc/job-marker; touch /etc/job-marker; . /etc/os-release; printf %s "$ID""#,
                    ]);
                    let out = self.0.run(&context, job).await?;
                    ensure!(
                        out.exit_code == 0 && out.stdout == name.as_bytes(),
                        "{name} boot failed: {:?} {:?}",
                        out.stdout,
                        out.stderr
                    );
                }
                #[cfg(feature = "unkernel-wasmtime")]
                "ethernet" => {
                    let denied = self
                        .0
                        .run(&context, Job::new(["true"]).network("unknown"))
                        .await;
                    ensure!(denied.unwrap_err().is::<Validation>());
                    let offline = self
                        .0
                        .run(
                            &context,
                            Job::new(["test", "!", "-e", "/sys/class/net/eth0"]),
                        )
                        .await?;
                    ensure!(offline.exit_code == 0);
                    let listen = "ip link set eth0 up; ip addr add 192.0.2.1/24 dev eth0; \
                        echo cellule | timeout 7 nc -l -p 7000";
                    let connect = "ip link set eth0 up; ip addr add 192.0.2.2/24 dev eth0; \
                        for i in 1 2 3 4 5; do echo guest | nc -w 1 192.0.2.1 7000 && exit 0; \
                        sleep 0.2; done; exit 1";
                    let server = Job::new(["sh", "-ec", listen]).network("private");
                    let client = Job::new(["sh", "-ec", connect]).network("private");
                    let (a, b) = futures_util::join!(
                        self.0.run(&context, server),
                        self.0.run(&context, client)
                    );
                    let (a, b) = (a?, b?);
                    ensure!(
                        a.exit_code == 0
                            && b.exit_code == 0
                            && a.stdout == b"guest\n"
                            && b.stdout == b"cellule\n",
                        "server={:?} client={:?}",
                        String::from_utf8_lossy(&a.stderr),
                        String::from_utf8_lossy(&b.stderr)
                    );
                }
                #[cfg(feature = "unkernel-wasmtime")]
                "template-missing-root-marker" => {
                    // A trusted setup can change the root marker after the cold
                    // boot check. No user job may run on the resulting clone.
                    let setup = Job::new(["sh", "-ec", ": > /run/kw-base"]);
                    let template = self.0.prepare(&context, setup).await?;
                    ensure!(self.0.export_kwsnap1(&context, &template).await.is_err());
                    let error = self
                        .0
                        .run_prepared(&context, &template, Job::new(["true"]))
                        .await
                        .unwrap_err();
                    ensure!(
                        format!("{error:#}").contains("configured root failed to boot"),
                        "{error:#}"
                    );
                    ensure!(self.0.active_guests() == 0);
                }
                #[cfg(feature = "unkernel-wasmtime")]
                "template-budget" => {
                    use cellule_container::unkernel::TemplateMemoryLimit;
                    let failed = self.0.prepare(&context, Job::new(["false"])).await;
                    ensure!(matches!(failed, Err(e) if e.to_string().contains("status 1")));
                    let refused = self.0.prepare(&context, Job::new(["true"])).await;
                    ensure!(matches!(refused, Err(e)
                        if e.downcast_ref() == Some(&TemplateMemoryLimit::Cell)));
                    ensure!(self.0.retained_template_bytes() == 0);
                }
                #[cfg(feature = "unkernel-wasmtime")]
                "template-budget-save" => {
                    let mut ws = self.0.create_workspace(&context, "project").await?;
                    ensure!(ws.run(&context, Job::new(["true"])).await?.exit_code == 0);
                    ws.save_template(&context, "saved").await?;
                    ws.delete(&context).await?;
                    ensure!(self.0.retained_template_bytes() == 0);
                }
                #[cfg(feature = "unkernel-wasmtime")]
                "template-budget-load" => {
                    let refused = self.0.load_template(&context, "saved").await;
                    ensure!(matches!(refused, Err(e)
                        if e.is::<cellule_container::unkernel::TemplateMemoryLimit>()));
                    ensure!(self.0.retained_template_bytes() == 0);
                    // The refusal must leave the only durable reference intact.
                    self.0.delete_template(&context, "saved").await?;
                }
                #[cfg(feature = "unkernel-wasmtime")]
                "template-setup" => {
                    let failed = self
                        .0
                        .prepare(&context, Job::new(["sh", "-c", "exit 7"]))
                        .await;
                    ensure!(matches!(failed, Err(error) if error.to_string().contains("status 7")));
                    let setup = Job::new(["sh", "-ec", "echo pristine >/tmp/marker"]);
                    let template = self.0.prepare(&context, setup).await?;
                    ensure!(
                        (1..96 * 1024 * 1024).contains(&template.retained_bytes()),
                        "template did not skip free pages"
                    );
                    use sha2::{Digest, Sha256};
                    let bytes = self.0.export_kwsnap1(&context, &template).await?;
                    ensure!(bytes.starts_with(b"KWSNAP1\n"));
                    ensure!(self
                        .0
                        .import_kwsnap1(&context, bytes.clone(), [0; 32])
                        .await
                        .is_err());
                    // This test is both the trusted publisher and the consumer.
                    let digest = Sha256::digest(&bytes).into();
                    let exchanged = self.0.import_kwsnap1(&context, bytes, digest).await?;
                    ensure!(exchanged.retained_bytes() == template.retained_bytes());
                    let result = self
                        .0
                        .run_prepared(
                            &context,
                            &exchanged,
                            Job::new(["sh", "-ec", "test \"$(cat /tmp/marker)\" = pristine"]),
                        )
                        .await?;
                    ensure!(result.exit_code == 0);
                    exchanged.invalidate();
                    drop(exchanged);
                    let frame = self.0.export_kwsnap1_zstd(&context, &template).await?;
                    ensure!(frame.starts_with(&[0x28, 0xb5, 0x2f, 0xfd]));
                    let (frame, expected) = exchange_prepared_frame(frame).await?;
                    let digest = Sha256::digest(&frame).into();
                    let restored = self.0.import_kwsnap1(&context, frame, digest).await?;
                    let result = self
                        .0
                        .run_prepared(&context, &restored, Job::new(["cat", "/tmp/marker"]))
                        .await?;
                    ensure!(result.exit_code == 0 && result.stdout == expected);
                    restored.invalidate();
                    *self.1.lock().unwrap() = Some(template);
                }
                #[cfg(feature = "unkernel-wasmtime")]
                phase @ ("template-other" | "template-run") => {
                    let template = self.1.lock().unwrap().clone().unwrap();
                    let retained = template.retained_bytes();
                    ensure!(self.0.retained_template_bytes() == retained);
                    let run = |job| self.0.run_prepared(&context, &template, job);
                    if phase == "template-other" {
                        ensure!(self
                            .0
                            .export_kwsnap1(&context, &template)
                            .await
                            .unwrap_err()
                            .is::<Validation>());
                        ensure!(run(Job::new(["true"]))
                            .await
                            .unwrap_err()
                            .is::<Validation>());
                    } else {
                        for job in [
                            Job::new(["true"]).network("private"),
                            Job::new(["true"]).volume("disk"),
                            Job::new(["true"]).allow_get("remote"),
                        ] {
                            ensure!(run(job).await.unwrap_err().is::<Validation>());
                        }
                        let script = r#"test "$(cat /tmp/marker)" = pristine
                            echo changed >/tmp/marker
                            hostname; cat /proc/sys/kernel/random/uuid; cat /tmp/input"#;
                        let job =
                            |input: u8| Job::new(["sh", "-ec", script]).file("/tmp/input", [input]);
                        let (left, right) = futures_util::join!(run(job(b'a')), run(job(b'b')));
                        let mut names = std::collections::HashSet::new();
                        let mut uuids = std::collections::HashSet::new();
                        for (out, expected) in
                            [(left?, "a"), (right?, "b"), (run(job(b'c')).await?, "c")]
                        {
                            ensure!(
                                out.exit_code == 0,
                                "clone failed: {:?}",
                                String::from_utf8_lossy(&out.stderr)
                            );
                            let mut lines = std::str::from_utf8(&out.stdout)?.lines();
                            let name = lines.next().unwrap();
                            let uuid = lines.next().unwrap();
                            ensure!(
                                name.starts_with("cellule-") && names.insert(name.to_owned()),
                                "duplicate hostname"
                            );
                            ensure!(
                                uuid.len() == 36 && uuids.insert(uuid.to_owned()),
                                "duplicate guest random state"
                            );
                            ensure!(lines.next() == Some(expected) && lines.next().is_none());
                        }
                        let cancel = web::AbortController::new();
                        let work = run(Job::new(["sleep", "60"]).cancel_on(cancel.signal()));
                        let abort = async {
                            cellule::asyncrt::sleep(Duration::from_secs(1)).await;
                            cancel.abort(None).unwrap();
                        };
                        let (status, ()) = futures_util::join!(work, abort);
                        ensure!(status.unwrap_err().is::<cellule_container::Cancelled>());
                        ensure!(self.0.active_guests() == 0);
                        let start = cellule::asyncrt::instant();
                        let (failed, startup) = self
                            .0
                            .run_prepared_timed(&context, &template, Job::new(["false"]))
                            .await?;
                        ensure!(failed.exit_code != 0);
                        ensure!(!startup.is_zero() && startup <= start.elapsed());
                        ensure!(self.0.active_guests() == 0);
                        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
                        let stop = web::AbortController::new();
                        let job = Job::new(["sh", "-ec", "echo ready; sleep 60"])
                            .stream_to(tx)
                            .cancel_on(stop.signal());
                        let invalidate = async {
                            let started = rx.recv().await.is_some();
                            template.clone().invalidate();
                            let held = self.0.retained_template_bytes();
                            stop.abort(None).unwrap();
                            ensure!(started && held == retained);
                            Ok::<_, anyhow::Error>(())
                        };
                        let (cancelled, checked) = futures_util::join!(run(job), invalidate);
                        checked?;
                        ensure!(cancelled.unwrap_err().is::<cellule_container::Cancelled>());
                        ensure!(self.0.retained_template_bytes() == 0);
                        ensure!(template.retained_bytes() == 0);
                        ensure!(run(Job::new(["true"])).await.is_err());
                    }
                }
                #[cfg(feature = "unkernel-wasmtime")]
                "live" => {
                    for job in [
                        Job::new(["true"]).network("private"),
                        Job::new(["true"]).volume("disk"),
                    ] {
                        ensure!(
                            matches!(self.0.checkpoint(&context,job).await,Err(e) if e.is::<Validation>())
                        );
                    }
                    let setup = "sleep 1234 </dev/null >/dev/null 2>&1 & \
                        echo $! > /tmp/livepid; cat /tmp/livepid";
                    let (out, saved) = self
                        .0
                        .checkpoint(&context, Job::new(["sh", "-ec", setup]))
                        .await?;
                    ensure!(out.exit_code == 0 && !out.stdout.is_empty());
                    let verify = "pid=$(cat /tmp/livepid); kill -0 $pid; \
                        cat /proc/$pid/comm; cat /tmp/livepid";
                    let check = self
                        .0
                        .resume(&context, saved, Job::new(["sh", "-ec", verify]))
                        .await?;
                    ensure!(
                        check.exit_code == 0
                            && check.stdout == [b"sleep\n".to_vec(), out.stdout].concat(),
                        "{check:?}"
                    );
                }
                #[cfg(feature = "unkernel-wasmtime")]
                phase @ ("large-mismatch" | "large-seed" | "large-rollback" | "large-reopen"
                | "large-restore") => {
                    large_volume(&self.0, &context, phase).await?;
                }
                #[cfg(feature = "unkernel-wasmtime")]
                "jit-seed" | "jit-recover" => {
                    Box::pin(jit_workload(
                        &self.0,
                        &context,
                        request.url.ends_with("jit-recover"),
                    ))
                    .await?;
                }
                #[cfg(feature = "unkernel-wasmtime")]
                phase @ ("share-create" | "share-small" | "share-update" | "share-fail"
                | "share-reopen") => {
                    Box::pin(shared_tree::step(&self.0, &context, phase)).await?;
                }
                #[cfg(feature = "unkernel-wasmtime")]
                "mount-input" => {
                    use sha2::{Digest, Sha256};
                    let data = vec![7u8; (2 << 20) + 1];
                    let digest = format!("{:x}  /mnt/input/binary\n", Sha256::digest(&data));
                    let script="test ! -e /mnt/input/other; test \"$(ls /mnt/input)\" = binary; \
                        if echo change > /mnt/input/binary 2>/dev/null; then exit 7; fi; sha256sum /mnt/input/binary";
                    let input = |bytes: Vec<u8>| {
                        Job::new(["sh", "-ec", script])
                            .read_only_inputs([("binary".into(), bytes.into())])
                    };
                    let JobState::Completed(out) =
                        self.0.run_once(&context, "immutable", input(data)?).await?
                    else {
                        anyhow::bail!("missing immutable input receipt");
                    };
                    ensure!(
                        out.exit_code == 0 && out.stdout == digest.as_bytes(),
                        "{out:?}"
                    );
                    ensure!(self
                        .0
                        .run_once(&context, "immutable", input(vec![8])?)
                        .await
                        .is_err());
                    let clean = self
                        .0
                        .run(&context, Job::new(["test", "!", "-e", "/mnt/input/binary"]))
                        .await?;
                    ensure!(clean.exit_code == 0);
                    #[cfg(unix)]
                    {
                        let dir = tempfile::tempdir()?;
                        let file = dir.path().join("granted");
                        std::fs::write(&file, b"old-data")?;
                        std::fs::write(dir.path().join("other"), b"unlisted")?;
                        let nested = dir.path().join("reports/daily");
                        std::fs::create_dir_all(&nested)?;
                        std::fs::write(nested.join("count"), b"41")?;
                        std::fs::write(nested.join("other"), b"private")?;
                        let root = std::fs::File::open(dir.path())?;
                        let job = Job::new([
                            "sh",
                            "-ec",
                            "cd /mnt/input; test ! -e other; test $(cat granted) = old-data; \
                             printf new >granted; cd reports/daily; test ! -e other; \
                             test $(cat count) = 41; printf 42 >count",
                        ])
                        .host_files(
                            &root,
                            &["granted".into(), "reports/daily/count".into()],
                            true,
                        )?;
                        let moved = dir.path().join("saved");
                        std::fs::rename(&nested, &moved)?;
                        std::fs::create_dir(&nested)?;
                        std::fs::write(nested.join("count"), b"replacement")?;
                        ensure!(self
                            .0
                            .run_once(&context, "live", job.clone())
                            .await
                            .is_err());
                        let out = self.0.run(&context, job).await?;
                        ensure!(
                            out.exit_code == 0 && std::fs::read(file)? == b"new",
                            "{out:?}"
                        );
                        ensure!(std::fs::read(dir.path().join("other"))? == b"unlisted");
                        ensure!(std::fs::read(moved.join("count"))? == b"42");
                        ensure!(std::fs::read(moved.join("other"))? == b"private");
                        ensure!(std::fs::read(nested.join("count"))? == b"replacement");
                        std::fs::create_dir(nested.join("empty"))?;
                        let tree = Job::new(["sh","-ec","cd /mnt/input; test -d reports/daily/empty; test ! -e late; test $(cat saved/count) = 42; printf tree >reports/daily/count"]).host_directory(&root,true)?;
                        std::fs::write(dir.path().join("late"), b"later")?;
                        let result = self.0.run(&context, tree).await?;
                        ensure!(
                            result.exit_code == 0
                                && std::fs::read(nested.join("count"))? == b"tree"
                        );
                    }
                    for (cmd, status) in [
                        ("cd /mnt/input; mkdir -p src/nested; printf saved >src/nested/file; mv src dst", 0),
                        ("cd /mnt/input; rm dst/nested/file; exit 7", 7),
                        ("cd /mnt/input; test $(cat dst/nested/file) = saved; rm dst/nested/file; rmdir dst/nested", 0),
                        ("cd /mnt/input; test -d dst; test ! -e dst/nested; rmdir dst", 0),
                        ("printf retained >/mnt/input/report", 0),
                        ("printf lost >/mnt/input/report; exit 7", 7),
                        ("test $(cat /mnt/input/report) = retained", 0),
                        ("cd /mnt/input; mkdir links; ln -s ../report links/latest; mv links renamed", 0),
                        ("cd /mnt/input; rm renamed/latest; exit 7", 7),
                        ("cd /mnt/input; test -L renamed/latest; test $(readlink renamed/latest) = ../report; test $(cat renamed/latest) = retained; rm renamed/latest; rmdir renamed", 0),
                        ("cd /mnt/input; mkdir refs; ln report refs/a; printf shared >refs/a; test $(cat report) = shared; ln refs/a refs/b; chmod 751 refs/b; chmod 750 refs", 0),
                        ("cd /mnt/input; test $(stat -c %h report) = 3; test $(stat -c %a report) = 751; test $(stat -c %i refs/a) = $(stat -c %i report); rm report; mv refs moved", 0),
                        ("cd /mnt/input; printf failed >moved/a; chmod 600 moved/a; chmod 700 moved; rm moved/b; exit 7", 7),
                        ("cd /mnt/input; test $(cat moved/b) = shared; test $(stat -c %a moved) = 750; test $(stat -c %a moved/a) = 751; test $(stat -c %h moved/a) = 2; rm moved/a; printf final >moved/b", 0),
                        ("cd /mnt/input; test ! -e report; test $(cat moved/b) = final; test $(stat -c %a moved/b) = 751; test $(stat -c %h moved/b) = 1", 0),
                        ("cd /mnt/input; head -c 65553 /dev/zero >moved/b; printf tail >>moved/b; ln moved/b moved/c", 0),
                        ("cd /mnt/input; test $(wc -c <moved/c) = 65557; test $(tail -c 4 moved/c) = tail; printf short >moved/c; test $(cat moved/b) = short", 0),
                        ("cd /mnt/input; test $(wc -c <moved/b) = 5; test $(cat moved/c) = short; test $(stat -c %h moved/b) = 2", 0),
                    ] {
                        let out = self
                            .0
                            .run_shared(&context, "reports", Job::new(["sh", "-ec", cmd]))
                            .await?;
                        ensure!(out.exit_code == status, "{out:?}");
                    }
                }
                #[cfg(feature = "unkernel-wasmtime")]
                phase @ ("volume-seed" | "volume-reopen") => {
                    let job = Job::new([
                        "sh",
                        "-ec",
                        "touch /etc/disposable; echo one >> /data/file; cat /data/file",
                    ])
                    .volume("workspace");
                    let JobState::Completed(out) =
                        self.0.run_once(&context, "write-once", job.clone()).await?
                    else {
                        anyhow::bail!("volume receipt missing")
                    };
                    ensure!(out.exit_code == 0 && out.stdout == b"one\n");
                    ensure!(self
                        .0
                        .run_once(&context, "write-once", job.volume("different"))
                        .await
                        .is_err());
                    if phase == "volume-seed" {
                        Unkernel::snapshot_volume(&context, "workspace", "before").await?;
                        ensure!(Unkernel::snapshot_volume(&context, "workspace", "before")
                            .await
                            .is_err());
                    } else {
                        let out = self
                            .0
                            .run(
                                &context,
                                Job::new(["sh", "-ec", "test ! -e /etc/disposable; cat /data/file; echo two > /data/file"])
                                    .volume("workspace"),
                            )
                            .await?;
                        ensure!(out.exit_code == 0 && out.stdout == b"one\n");
                    }
                }
                #[cfg(feature = "unkernel-wasmtime")]
                "volume-restore" => {
                    let run = async |shell: &'static str| {
                        self.0
                            .run(&context, Job::new(["sh", "-ec", shell]).volume("workspace"))
                            .await
                    };
                    ensure!(run("echo lost > /data/file; exit 7").await?.exit_code == 7);
                    ensure!(run("cat /data/file").await?.stdout == b"two\n");
                    Unkernel::restore_volume(&context, "workspace", "before").await?;
                    ensure!(run("cat /data/file").await?.stdout == b"one\n");
                    context.storage()?.sql(
                        "UPDATE unkernel_volumes SET image='AAAA' WHERE snapshot='before'",
                        &[],
                    )?;
                    ensure!(Unkernel::restore_volume(&context, "workspace", "before")
                        .await
                        .is_err());
                    ensure!(run("cat /data/file").await?.stdout == b"one\n");
                    Unkernel::delete_snapshot(&context, "workspace", "before").await?;
                    ensure!(Unkernel::restore_volume(&context, "workspace", "before")
                        .await
                        .is_err());
                }
                #[cfg(feature = "unkernel-wasmtime")]
                "volume-other" => {
                    let out = self
                        .0
                        .run(
                            &context,
                            Job::new(["test", "!", "-e", "/data/file"]).volume("workspace"),
                        )
                        .await?;
                    ensure!(out.exit_code == 0);
                }
                #[cfg(feature = "unkernel-wasmtime")]
                "volume-race" => {
                    let job = Job::new(["sh", "-ec", "echo win >> /data/file"]).volume("workspace");
                    let (a, b) = futures_util::join!(
                        self.0.run(&context, job.clone()),
                        self.0.run(&context, job)
                    );
                    let ((Ok(out), Err(err)) | (Err(err), Ok(out))) = (a, b) else {
                        anyhow::bail!("expected exactly one successful writer")
                    };
                    ensure!(out.exit_code == 0 && format!("{err:#}").contains("volume changed"));
                    let out = self
                        .0
                        .run(
                            &context,
                            Job::new(["cat", "/data/file"]).volume("workspace"),
                        )
                        .await?;
                    ensure!(out.stdout == b"one\nwin\n");
                }
                phase @ ("reserve" | "recover") => {
                    let job = || {
                        Job::new(["sh", "-ec", "cat /tmp/in; printf failed >&2; exit 7"])
                            .file("/tmp/in", [0, 255])
                    };
                    if phase == "recover" {
                        ensure!(matches!(
                            Unkernel::job_state(&context, "orders")?,
                            Some(JobState::Completed(_))
                        ));
                        // All capacity is occupied: the only way to succeed is a stored receipt.
                        start().await?;
                    }
                    let JobState::Completed(out) =
                        self.0.run_once(&context, "orders", job()).await?
                    else {
                        anyhow::bail!("expected a completed job")
                    };
                    ensure!(
                        out.stdout == [0, 255] && out.stderr == b"failed" && out.exit_code == 7
                    );
                    ensure!(self
                        .0
                        .run_once(&context, "orders", job().file("/tmp/extra", []))
                        .await
                        .is_err());
                    let wait = || Job::new(["sleep", "30"]);
                    if phase == "reserve" {
                        let cancel = web::AbortController::new();
                        let work =
                            self.0
                                .run_once(&context, "aborted", wait().cancel_on(cancel.signal()));
                        let abort = async {
                            cellule::asyncrt::sleep(Duration::from_secs(1)).await;
                            cancel.abort(None).unwrap();
                        };
                        let (status, ()) = futures_util::join!(work, abort);
                        ensure!(matches!(status?, JobState::Cancelled));
                        ensure!(self.0.active_guests() == 0);
                        let interrupted = self.0.run_once(&context, "interrupted", wait());
                        ensure!(
                            cellule::asyncrt::timeout(Duration::from_secs(1), interrupted)
                                .await
                                .is_err()
                        );
                        cellule::asyncrt::timeout(Duration::from_secs(5), async {
                            while self.0.active_guests() != 0 {
                                cellule::asyncrt::sleep(Duration::from_millis(10)).await;
                            }
                        })
                        .await?;
                    } else {
                        ensure!(matches!(
                            self.0.run_once(&context, "aborted", wait()).await?,
                            JobState::Cancelled
                        ));
                        ensure!(matches!(
                            self.0.run_once(&context, "interrupted", wait()).await?,
                            JobState::Unresolved
                        ));
                        let verified = || containers::ExecOutput {
                            exit_code: 137,
                            stdout: Vec::new(),
                            stderr: Vec::new(),
                        };
                        ensure!(self
                            .0
                            .reconcile_job(&context, "interrupted", &job(), verified())
                            .await
                            .is_err());
                        self.0
                            .reconcile_job(&context, "interrupted", &wait(), verified())
                            .await?;
                        ensure!(self
                            .0
                            .reconcile_job(&context, "interrupted", &wait(), verified())
                            .await
                            .is_err());
                        ensure!(
                            matches!(self.0.run_once(&context,"interrupted",wait()).await?,JobState::Completed(out) if out.exit_code==137)
                        );
                        call(Destroy, json!({})).await?;
                    }
                }
                #[cfg(feature = "unkernel-wasmtime")]
                "tcp-job" => {
                    for denied in [
                        Job::new(["true"]).allow_tcp("missing"),
                        Job::new(["true"]).allow_get("echo"),
                        Job::new(["true"]).allow_tcp("first"),
                    ] {
                        ensure!(self
                            .0
                            .run(&context, denied)
                            .await
                            .unwrap_err()
                            .is::<Validation>());
                    }
                    let route = |script: &'static str| {
                        Job::new(["sh", "-ec", script])
                            .file("/tmp/binary", [0, 255, 1])
                            .allow_tcp("echo")
                    };
                    let ok = route(
                        "test ! -e /sys/class/net/eth0; /tmp/.cellule-http/tcp echo < /tmp/binary",
                    );
                    let out = self.0.run(&context, ok).await?;
                    ensure!(out.exit_code == 0 && out.stdout == [1, 255, 0], "{out:?}");
                    let denied = route("/tmp/.cellule-http/tcp other < /tmp/binary");
                    let err = self.0.run(&context, denied).await.unwrap_err();
                    ensure!(format!("{err:#}").contains("route denied"), "{err:#}");
                    let twice = route("/tmp/.cellule-http/tcp echo < /tmp/binary; /tmp/.cellule-http/tcp echo < /tmp/binary");
                    let err = self.0.run(&context, twice).await.unwrap_err();
                    ensure!(
                        format!("{err:#}").contains("duplicate guest TCP"),
                        "{err:#}"
                    );
                    let large = route("/tmp/.cellule-http/tcp echo < /tmp/binary");
                    let err = self.0.run(&context, large).await.unwrap_err();
                    ensure!(
                        format!("{err:#}").contains("response exceeds limit"),
                        "{err:#}"
                    );
                }
                #[cfg(feature = "unkernel-wasmtime")]
                "http-job" => {
                    let get = "/tmp/.cellule-http/get";
                    let cmd = Job::new([
                        "sh",
                        "-ec",
                        "/tmp/.cellule-http/get first; /tmp/.cellule-http/get second; /tmp/.cellule-http/post upload < /tmp/input",
                    ])
                    .allow_get("first")
                    .allow_get("second").allow_post("upload").file("/tmp/input",[0,255,1]);
                    let out = self.0.run(&context, cmd).await?;
                    ensure!(
                        out.exit_code == 0 && out.stdout == b"web\0tls\xffok",
                        "{out:?}"
                    );
                    for job in [
                        Job::new(["true"]).allow_get("upload"),
                        Job::new(["true"]).allow_post("second"),
                    ] {
                        ensure!(self
                            .0
                            .run(&context, job)
                            .await
                            .unwrap_err()
                            .is::<Validation>());
                    }
                    let denied = self
                        .0
                        .run(&context, Job::new([get, "second"]).allow_get("first"))
                        .await;
                    ensure!(format!("{:#}", denied.unwrap_err()).contains("route denied"));
                    let missing = self
                        .0
                        .run(&context, Job::new(["true"]).allow_get("missing"))
                        .await;
                    ensure!(missing.unwrap_err().is::<Validation>());
                    let oversize =
                        Job::new(["sh", "-ec", "/tmp/.cellule-http/post upload < /tmp/large"])
                            .allow_post("upload")
                            .file("/tmp/large", vec![1; 65537]);
                    let error = self.0.run(&context, oversize).await.unwrap_err();
                    ensure!(format!("{error:#}").contains("exceeds 64 KiB"));
                    let twice = Job::new([
                        "sh",
                        "-ec",
                        "/tmp/.cellule-http/post upload < /tmp/in; /tmp/.cellule-http/post upload < /tmp/in",
                    ])
                    .allow_post("upload")
                    .file("/tmp/in", [0, 255, 1]);
                    let error = self.0.run(&context, twice).await.unwrap_err();
                    ensure!(format!("{error:#}").contains("duplicate guest POST"));
                    let redirected = self
                        .0
                        .run(&context, Job::new([get, "redirect"]).allow_get("redirect"))
                        .await;
                    ensure!(format!("{:#}", redirected.unwrap_err()).contains("status 302"));
                }
                "job" => {
                    let job = Job::new([
                        "sh",
                        "-ec",
                        r#"cat "$1"; cat "$2" >&2; exit 9"#,
                        "test",
                        "/tmp/a b",
                        "/tmp/c",
                    ])
                    .file("/tmp/a b", [0, 255])
                    .file("/tmp/c", [128, 42])
                    .max_output_bytes(4);
                    let result = self.0.run(&context, job).await?;
                    ensure!(result.stdout == [0, 255] && result.stderr == [128, 42]);
                    ensure!(result.exit_code == 9);
                    let mut staged = Job::new([
                        "sh",
                        "-ec",
                        r#"
                        test ! -s '/tmp/an empty file'
                        test "$(stat -c %a /tmp/block)" = 600
                        test "$(wc -c </tmp/block)" -eq 65537
                        cat '/tmp/left side' /tmp/right
                    "#,
                    ]);
                    staged = staged
                        .file("/tmp/an empty file", [])
                        .file("/tmp/block", vec![7; 65537])
                        .file("/tmp/left side", [255, 0])
                        .file("/tmp/right", [42]);
                    let result = self.0.run(&context, staged).await?;
                    ensure!(
                        result.stdout == [255, 0, 42]
                            && result.stderr.is_empty()
                            && result.exit_code == 0
                    );
                }
                "job-errors" => {
                    let bad = Job::new(["cat"]).file("../bad", []);
                    ensure!(self
                        .0
                        .run(&context, bad)
                        .await
                        .unwrap_err()
                        .is::<Validation>());
                    let missing = Job::new(["true"]).file("/no-such-dir/data", b"x");
                    ensure!(self.0.run(&context, missing).await.is_err());
                    ensure!(self.0.active_guests() == 0);
                    let partial = Job::new(["true"])
                        .file("/tmp/first", [1])
                        .file("/no-such-dir/data", [])
                        .file("/tmp/third", [3])
                        .file("/tmp/fourth", [4]);
                    ensure!(self.0.run(&context, partial).await.is_err());
                    ensure!(self.0.active_guests() == 0);
                    let large =
                        Job::new(["sh", "-ec", "printf ab; printf cd >&2"]).max_output_bytes(3);
                    ensure!(self.0.run(&context, large).await.is_err());
                    ensure!(self.0.active_guests() == 0);
                    let clean = Job::new(["sh", "-ec", "test ! -e '/tmp/a b' && test ! -e /tmp/c"]);
                    ensure!(self.0.run(&context, clean).await?.exit_code == 0);
                }
                "job-cancel" => {
                    let work = self.0.run(&context, Job::new(["sleep", "30"]));
                    ensure!(cellule::asyncrt::timeout(Duration::from_secs(1), work)
                        .await
                        .is_err());
                    cellule::asyncrt::timeout(Duration::from_secs(5), async {
                        while self.0.active_guests() != 0 {
                            cellule::asyncrt::sleep(Duration::from_millis(10)).await;
                        }
                    })
                    .await?;
                }
                "job-full" => {
                    ensure!(session.running_snapshot(&context)?);
                    let denied = self.0.run(&context, Job::new(["true"])).await;
                    ensure!(denied.unwrap_err().is::<Validation>());
                    ensure!(session.running_snapshot(&context)?);
                }
                #[cfg(feature = "unkernel-wasmtime")]
                "wasi-scratch" => {
                    use cellule_container::unkernel::WasiProgram;
                    let approved = cellule::asyncrt::try_blocking(|| {
                        WasiProgram::compile_with_scratch(&wasi_command::scratch())
                    })?
                    .await??;
                    ensure!(self
                        .0
                        .run_wasi(&context, &approved, ["test"], vec![])
                        .await
                        .is_err());
                    ensure!(self
                        .0
                        .run_wasi_with_inputs(
                            &context,
                            &approved,
                            ["test"],
                            vec![],
                            [("a".into(), bytes::Bytes::new())]
                        )
                        .await
                        .is_err());
                    for limit in [0, (8 << 20) + 1] {
                        ensure!(self
                            .0
                            .run_wasi_with_scratch(&context, &approved, ["test"], vec![], [], limit)
                            .await
                            .is_err());
                    }
                    for _ in 0..2 {
                        let out = self
                            .0
                            .run_wasi_with_scratch(&context, &approved, ["test"], vec![], [], 4)
                            .await?;
                        ensure!(
                            out.exit_code == 0
                                && out.stdout == [1, 0, 255, 10]
                                && out.stderr.is_empty(),
                            "{out:?}"
                        );
                        ensure!(self.0.active_guests() == 0);
                    }
                }
                #[cfg(feature = "unkernel-wasmtime")]
                "wasi-input" => {
                    use cellule_container::unkernel::WasiProgram;
                    let approved = cellule::asyncrt::try_blocking(|| {
                        WasiProgram::compile_with_inputs(&wasi_command::input())
                    })?
                    .await??;
                    ensure!(self
                        .0
                        .run_wasi(&context, &approved, ["test"], vec![])
                        .await
                        .is_err());
                    for bytes in [vec![1, 0, 255, 10], vec![5, 90, 0]] {
                        let input = [
                            ("a/b".into(), bytes.clone().into()),
                            ("a/cd".into(), bytes::Bytes::new()),
                        ];
                        let out = self
                            .0
                            .run_wasi_with_inputs(&context, &approved, ["test"], vec![], input)
                            .await?;
                        ensure!(
                            out.exit_code == 0 && out.stdout == bytes[1..] && out.stderr.is_empty(),
                            "{out:?}"
                        );
                        ensure!(self.0.active_guests() == 0);
                    }
                }
                #[cfg(feature = "unkernel-wasmtime")]
                "wasi-stdio" => {
                    use cellule_container::unkernel::WasiProgram;
                    let program = cellule::asyncrt::try_blocking(|| {
                        WasiProgram::compile(&wasi_command::echo())
                    })?
                    .await??;
                    for bytes in [vec![0, 255, 10], vec![7, 8, 9, 0]] {
                        let out = self
                            .0
                            .run_wasi(&context, &program, ["binary"], bytes.clone())
                            .await?;
                        ensure!(out.exit_code == 7 && out.stdout == bytes && out.stderr == bytes);
                        ensure!(self.0.active_guests() == 0);
                    }
                    let threaded = cellule::asyncrt::try_blocking(|| {
                        WasiProgram::compile_threaded(&wasi_command::threads(false, false))
                    })?
                    .await??;
                    let output = self
                        .0
                        .run_wasi(&context, &threaded, Vec::<String>::new(), vec![])
                        .await?;
                    ensure!(output.exit_code == 18);
                    ensure!(self.0.active_guests() == 0);
                }
                "task-switch" => {
                    // Exercise fresh stores, parked tasks and register restoration
                    // with distinct shell variables and repeated pipe hand-offs.
                    let script = r#"worker() {
                        i=0
                        while [ "$i" -lt 16 ]; do
                            value=$(printf '%s' "$1:$i" | cat)
                            [ "$value" = "$1:$i" ] || exit 7
                            i=$((i + 1))
                        done
                        echo "$value" > "/tmp/$1"
                    }
                    worker left & child=$!
                    worker right
                    wait "$child"
                    cat /tmp/left /tmp/right"#;
                    let out = self
                        .0
                        .run(&context, Job::new(["sh", "-ec", script]))
                        .await?;
                    ensure!(out.exit_code == 0 && out.stderr.is_empty());
                    ensure!(out.stdout == b"left:15\nright:15\n");
                }
                "parallel" => {
                    let job = |data: u8| Job::new(["cat", "/tmp/data"]).file("/tmp/data", [data]);
                    let (a, b) = futures_util::join!(
                        self.0.run(&context, job(1)),
                        self.0.run(&context, job(2))
                    );
                    ensure!(a?.stdout == [1] && b?.stdout == [2]);
                }
                "start" => {
                    ensure!(!session.running_snapshot(&context)?);
                    for options in [
                        json!({"enable_internet":true}),
                        json!({"snapshot":"old"}),
                        json!({"entrypoint":[]}),
                    ] {
                        ensure!(call(Start, json!({"options":options}))
                            .await
                            .unwrap_err()
                            .is::<Validation>());
                    }
                    context.storage()?.put_json("progress", &json!(42))?;
                    ensure!(start().await?.is_string());
                    let output = call(ExecOutput, json!({"options":{"cmd":["sh","-c","ls /sys/class/net; printf err >&2; exit 7"]},"max_bytes":6})).await?;
                    ensure!(
                        output == json!({"exit_code":7,"stdout":"bG8K","stderr":"ZXJy"}),
                        "{output}"
                    );
                    call(WriteFile, json!({"path":file,"mode":416,"data":"AP8q"})).await?;
                    // A warm guest can outlive the invocation that opened a pipe.
                    let handle = call(Exec, json!({"options":{"cmd":["cat"]}})).await?;
                    context.storage()?.put_json("old_handle", &handle)?;
                }
                "full" => {
                    ensure!(!session.running_snapshot(&context)?);
                    ensure!(start().await.unwrap_err().is::<Validation>());
                }
                "restored" => {
                    ensure!(!session.running_snapshot(&context)?);
                    ensure!(context.storage()?.get_json("progress")? == Some(json!(42)));
                    start().await?;
                    let command = ["sh", "-c", r#"test ! -e "$1" && uname -s"#, "check", file];
                    let result = call(
                        ExecOutput,
                        json!({"options":{"cmd":command},"max_bytes":32}),
                    )
                    .await?;
                    ensure!(
                        result["exit_code"] == 0 && result["stdout"] == "TGludXgK",
                        "{result}"
                    );
                    call(Destroy, json!({})).await?;
                }
                "expiry" => {
                    start().await?;
                    ensure!(session.running_snapshot(&context)?);
                    ensure!(call(Monitor, json!({})).await? == 137);
                    ensure!(!session.running_snapshot(&context)?);
                }
                "reuse" => {
                    start().await?;
                    ensure!(call(WaitPort, json!({"port":8081,"timeout_ms":50}))
                        .await
                        .is_err());
                    let listener = call(
                        Exec,
                        json!({"options":{"cmd":["nc","-l","-p","8081","127.0.0.1"]}}),
                    )
                    .await?;
                    call(WaitPort, json!({"port":8081,"timeout_ms":2000})).await?;
                    call(Release, json!({"id":listener})).await?;
                    call(Destroy, json!({})).await?;
                }
                "files" => {
                    ensure!(session.running_snapshot(&context)?);
                    let old = context.storage()?.get_json("old_handle")?.unwrap();
                    ensure!(call(ExecInfo, json!({"id":old})).await.is_err());
                    ensure!(call(ReadFile, json!({"path":file,"max_bytes":3})).await? == "AP8q");
                    let stat = call(StatFile, json!({"path":file})).await?;
                    ensure!(stat["mode"] == 416 && stat["size"] == 3);
                    let list = call(
                        ListFiles,
                        json!({"path":"/tmp","max_entries":16,"max_bytes":4096}),
                    )
                    .await?;
                    ensure!(list.as_array().unwrap().contains(&stat));
                    ensure!(!call(ReadFile, json!({"path":file,"max_bytes":2}))
                        .await
                        .unwrap_err()
                        .is::<Validation>());
                    ensure!(call(ExecOutput,json!({"options":{"cmd":["sh","-c","printf abc; printf def >&2"]},"max_bytes":5})).await.is_err());
                    call(Signal, json!({"signal":15})).await?;
                    ensure!(call(Monitor, json!({})).await? == 143);
                }
                "replace" => {
                    ensure!(call(Reconcile, json!({})).await?["state"] == "stopped");
                    start().await?;
                    ensure!(context.storage()?.get_json("progress")? == Some(json!(42)));
                    let output = call(
                        ExecOutput,
                        json!({"options":{"cmd":["test","!","-e",file]},"max_bytes":32}),
                    )
                    .await?;
                    ensure!(output["exit_code"] == 0);
                    let id = call(Exec, json!({"options":{"cmd":["cat"]}})).await?;
                    call(WriteStdin, json!({"id":id,"data":"AP8q"})).await?;
                    call(CloseStdin, json!({"id":id})).await?;
                    ensure!(call(ReadStdout, json!({"id":id})).await? == "AP8q");
                    ensure!(call(ReadStdout, json!({"id":id})).await? == "");
                    ensure!(call(ReadStderr, json!({"id":id})).await? == "");
                    ensure!(call(WaitExec, json!({"id":id})).await? == 0);
                    call(Release, json!({"id":id})).await?;
                    let tty = call(Exec,json!({"options":{"cmd":["sh","-c","stty size; exec cat"],"pty":{"cols":83,"rows":32}}})).await?;
                    ensure!(call(ExecInfo, json!({"id":tty})).await?["is_pty"] == true);
                    ensure!(call(ReadStdout, json!({"id":tty})).await? == "MzIgODMNCg==");
                    call(ResizeExec, json!({"id":tty,"cols":100,"rows":40})).await?;
                    call(KillExec, json!({"id":tty,"signal":9})).await?;
                    ensure!(call(ReadStdout, json!({"id":tty})).await? == "");
                    ensure!(call(WaitExec, json!({"id":tty})).await? == 137);
                    call(Release, json!({"id":tty})).await?;
                    let old = call(Exec, json!({"options":{"cmd":["cat"]}})).await?;
                    start().await?;
                    ensure!(call(ExecInfo, json!({"id":old})).await.is_err());
                    call(Destroy, json!({})).await?;
                    ensure!(!session.running_snapshot(&context)?);
                }
                "busy" => {
                    // Exercise two guests sharing one compiled image. Bob must
                    // have private RAM and his interruption must spare Alice.
                    start().await?;
                    ensure!(call(ReadFile, json!({"path":file,"max_bytes":3}))
                        .await
                        .is_err());
                    let data = "AP8q".repeat(2048);
                    call(WriteFile, json!({"path":file,"mode":384,"data":data})).await?;
                    ensure!(call(ReadFile, json!({"path":file,"max_bytes":8192})).await? == data);
                    let work = call(
                        ExecOutput,
                        json!({"options":{"cmd":["sh","-c","while :; do :; done"]},"max_bytes":32}),
                    );
                    ensure!(cellule::asyncrt::timeout(Duration::from_secs(1), work)
                        .await
                        .is_err());
                    ensure!(call(Monitor, json!({})).await? == 137);
                }
                "cancel" => {
                    start().await?;
                    let work = call(
                        ExecOutput,
                        json!({"options":{"cmd":["sleep","30"]},"max_bytes":32}),
                    );
                    ensure!(cellule::asyncrt::timeout(Duration::from_secs(1), work)
                        .await
                        .is_err());
                    ensure!(call(Monitor, json!({})).await? == 137);
                }
                "exit" => {
                    call(
                        Start,
                        json!({"options":{"entrypoint":["sh","-c","exit 19"]}}),
                    )
                    .await?;
                    ensure!(call(Monitor, json!({})).await? == 19);
                    ensure!(!session.running_snapshot(&context)?);
                }
                _ => anyhow::bail!("unknown fixture route"),
            }
            Ok(Output::Http(
                http::Response::from_json(&json!(true))?.into_http(&context)?,
            ))
        })
    }
}

#[cfg(feature = "unkernel")]
#[test]
fn configuration_requires_explicit_ownership_and_host_paths() {
    assert!(Config::new("Counter", "/node", "/sdk", Ownership::RequireProviderFence).is_err());
    assert!(Config::new("Counter", "node", "/sdk", Ownership::LocalChecksAndExpiry).is_err());
    let config = Config::new("Counter", "/node", "/sdk", Ownership::LocalChecksAndExpiry).unwrap();
    assert!(config.limits(0, 96, Duration::from_secs(60)).is_err());
}

const LIFECYCLE: &[(&str, usize)] = &[
    ("job", 0),
    ("job-errors", 0),
    ("job-cancel", 0),
    ("start", 1),
    ("job-full", 1),
    ("full", 1),
    ("files", 0),
    ("replace", 0),
    ("cancel", 0),
    ("exit", 0),
    ("start", 1),
];
const EXPIRY: &[(&str, usize)] = &[("expiry", 0), ("reuse", 0)];

#[cfg(feature = "unkernel-wasmtime")]
async fn large_volume(provider: &Unkernel, context: &Context, phase: &str) -> Result<()> {
    use sha2::{Digest, Sha256};
    let job = |script: &'static str| Job::new(["sh", "-ec", script]).volume("large");
    let expected = format!("{:x}  /data/large\n", Sha256::digest(vec![b'x'; 2 << 20]));
    let db = context.storage()?;
    match phase {
        "large-mismatch" => {
            let error = provider.run(context, job("true")).await.unwrap_err();
            ensure!(
                format!("{error:#}").contains("volume base image mismatch"),
                "{error:#}"
            );
        }
        "large-rollback" => {
            // Fail the second INSERT after the old disk has been removed.
            db.sql(
                "CREATE UNIQUE INDEX fail_chunk ON unkernel_volumes(name,generation)
                 WHERE name='large' AND snapshot='' AND generation=2",
                &[],
            )?;
            let change = job("echo changed >> /data/large");
            let error = provider
                .run_once(context, "failed-write", change)
                .await
                .unwrap_err();
            ensure!(format!("{error:#}").contains("UNIQUE"), "{error:#}");
            db.sql("DROP INDEX fail_chunk", &[])?;
            ensure!(matches!(
                Unkernel::job_state(context, "failed-write")?,
                Some(JobState::Unresolved)
            ));
        }
        "large-restore" => {
            Unkernel::restore_volume(context, "large", "saved").await?;
            let (_, removed, _) = db.sql(
                "DELETE FROM unkernel_volumes WHERE name='large' AND snapshot='saved'
                 AND part=1 RETURNING part",
                &[],
            )?;
            ensure!(removed.len() == 1);
            ensure!(Unkernel::restore_volume(context, "large", "saved")
                .await
                .is_err());
            let out = provider.run(context, job("sha256sum /data/large")).await?;
            ensure!(
                out.exit_code == 0 && out.stdout == expected.as_bytes(),
                "{out:?}"
            );
            Unkernel::delete_snapshot(context, "large", "saved").await?;
        }
        _ => {
            let write = job(
                r"dd if=/dev/zero bs=4096 count=512 2>/dev/null | tr '\000' x > /data/large
sha256sum /data/large",
            );
            let JobState::Completed(out) = provider.run_once(context, "large-write", write).await?
            else {
                anyhow::bail!("large volume receipt missing")
            };
            ensure!(
                out.exit_code == 0 && out.stdout == expected.as_bytes(),
                "{out:?}"
            );
            let (_, rows, _) = db.sql(
                "SELECT min(generation),max(generation),max(length(c.data)),sum(length(c.data))
                 FROM unkernel_volumes v JOIN unkernel_volume_chunks c ON c.digest=v.image
                 WHERE name='large' AND snapshot='' ",
                &[],
            )?;
            ensure!(
                rows[0][0] == 1
                    && rows[0][1] == 1
                    && rows[0][2] == 1_048_576
                    && rows[0][3].as_u64().is_some_and(|len| len > 2 << 20),
                "wrong disk chunks after {phase}: {rows:?}"
            );
            if phase == "large-seed" {
                let allocation = || -> Result<_> {
                    let (_, rows, _) = db.sql(
                        "SELECT COUNT(*),SUM(length(data)) FROM unkernel_volume_chunks",
                        &[],
                    )?;
                    Ok(rows)
                };
                let before = allocation()?;
                Unkernel::snapshot_volume(context, "large", "saved").await?;
                ensure!(allocation()? == before, "snapshot duplicated region data");
            } else {
                let out = provider
                    .run(
                        context,
                        job("sha256sum /data/large; echo small > /data/large"),
                    )
                    .await?;
                ensure!(
                    out.exit_code == 0 && out.stdout == expected.as_bytes(),
                    "{out:?}"
                );
            }
        }
    }
    Ok(())
}

#[cfg(feature = "unkernel-wasmtime")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires python3 tools/qualification/unkernel/fetch.py"]
async fn multi_chunk_volume_survives_restart_and_restore() -> Result<()> {
    use cellule_container::unkernel::Image;
    let kernel = std::fs::read(
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../tools/qualification/unkernel/unkernel.wasm"),
    )?;
    let image = Arc::new(Image::compile(&kernel)?);
    exercise_large_volume(image.clone(), None).await?;
    if let Some(path) = std::env::var_os("CELLULE_UNKERNEL_TEST_DISK") {
        use sha2::{Digest, Sha256};
        let bytes = std::fs::read(path)?;
        let digest = format!("{:x}", Sha256::digest(&bytes));
        let larger = Image::compile(&kernel)?.with_data_disk(&bytes, &digest)?;
        ensure!(larger.data_disk_bytes() == 32u64 << 30);
        exercise_large_volume(Arc::new(larger), Some(image)).await?;
    }
    Ok(())
}

#[cfg(feature = "unkernel-wasmtime")]
async fn exercise_large_volume(
    image: Arc<cellule_container::unkernel::Image>,
    mismatch: Option<Arc<cellule_container::unkernel::Image>>,
) -> Result<()> {
    let directory = tempfile::tempdir()?;
    for phase in [
        "large-seed",
        "large-rollback",
        "large-reopen",
        "large-restore",
    ] {
        let config = Config::wasmtime("Counter", image.clone(), Ownership::LocalChecksAndExpiry)?;
        exercise(&directory, config, 1, 120, &[(phase, 0)]).await?;
        if phase == "large-seed" {
            if let Some(other) = &mismatch {
                let config =
                    Config::wasmtime("Counter", other.clone(), Ownership::LocalChecksAndExpiry)?;
                exercise(&directory, config, 1, 120, &[("large-mismatch", 0)]).await?;
            }
        }
    }
    Ok(())
}

#[cfg(feature = "unkernel-wasmtime")]
#[test]
fn refuse_a_different_kernel_before_compilation() {
    assert!(cellule_container::unkernel::Image::compile(b"not unkernel").is_err());
}

#[cfg(feature = "unkernel-wasmtime")]
async fn jit_workload(provider: &Unkernel, ctx: &Context, recover: bool) -> Result<()> {
    let script = r#"
        i=0; sum=0
        while [ $i -lt 2000 ]; do i=$((i+1)); sum=$((sum+i)); done
        test "$sum" = 2001000
        head -c 65536 /dev/zero >/tmp/data
        gzip -c /tmp/data | gzip -dc | sha256sum | grep -q ^de2f256064a0af797747c2b97505dc0b9f3df0de4f489eac731c23ae9ca9cc31
        echo "$sum" >>/tmp/history
        cat /tmp/history"#;
    let mut ws = provider.sandbox(ctx, "hot").await?;
    let generation = if recover { 2 } else { 0 };
    ensure!(ws.generation() == generation);
    let output = ws.run(Job::new(["sh", "-ec", script])).await?;
    ensure!(ws.generation() == generation + 1);
    let history = b"2001000\n".repeat(if recover { 2 } else { 1 });
    ensure!(
        output.exit_code == 0 && output.stdout == history,
        "{output:?}"
    );
    // Cross an exec boundary with a non-block-aligned file. A fresh shell
    // must see both the zero-filled prefix and the current generation's
    // history, even when it reuses code compiled by the first job.
    let round_trip = r#"
        cat /tmp/data /tmp/history >/tmp/mixed
        gzip -c /tmp/mixed >/tmp/mixed.gz
        gzip -dc /tmp/mixed.gz >/tmp/unpacked
        cmp /tmp/mixed /tmp/unpacked
        tail -c +65537 /tmp/unpacked"#;
    let output = ws.run(Job::new(["sh", "-ec", round_trip])).await?;
    ensure!(
        output.exit_code == 0 && output.stderr.is_empty() && output.stdout == history,
        "{output:?}"
    );
    ensure!(ws.generation() == generation + 2);
    if recover {
        ws.hibernate().await?;
        let mut fork = ws.fork("trial").await?;
        let result = fork.run(Job::new(["sh", "-ec", script])).await?;
        ensure!(result.exit_code == 0 && result.stdout == b"2001000\n".repeat(3));
        fork.delete().await?;
        ensure!(ws.read_file("/tmp/history", 128).await? == history);
        ws.delete().await?;
    } else {
        ws.hibernate().await?;
    }
    Ok(())
}

#[cfg(feature = "unkernel-wasmtime")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the pinned unkernel kernel"]
async fn guest_jit_survives_budget_exhaustion_restart_and_fork() -> Result<()> {
    exercise_jit_recovery(None, false, false).await
}

#[cfg(feature = "unkernel-wasmtime")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the pinned unkernel kernel"]
async fn guest_jit_rebuilds_private_blocks_on_a_kernel_cache_hit() -> Result<()> {
    let cache = tempfile::tempdir()?;
    exercise_jit_recovery(Some(cache.path()), false, false).await
}

#[cfg(feature = "unkernel-wasmtime")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the pinned unkernel kernel"]
async fn guest_jit_rebuilds_private_dispatch_after_restore() -> Result<()> {
    let cache = tempfile::tempdir()?;
    exercise_jit_recovery(Some(cache.path()), true, false).await
}

#[cfg(feature = "unkernel-wasmtime")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the pinned unkernel kernel"]
async fn fast_guest_jit_rebuilds_after_exhaustion_restart_and_fork() -> Result<()> {
    let cache = tempfile::tempdir()?;
    exercise_jit_recovery(Some(cache.path()), true, true).await
}

#[cfg(feature = "unkernel-wasmtime")]
async fn exercise_jit_recovery(
    cache: Option<&std::path::Path>,
    chaining: bool,
    fast: bool,
) -> Result<()> {
    use cellule_container::unkernel::Image;
    let kernel = std::fs::read(
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../tools/qualification/unkernel/unkernel.wasm"),
    )?;
    let compile = |parallel: bool| -> Result<Image> {
        let image = match cache {
            Some(path) if parallel => Image::compile_cached_parallel_jit(&kernel, path, 8, 3)?,
            Some(path) => Image::compile_cached_jit(&kernel, path, 8)?,
            None => Image::compile_jit(&kernel, 8)?,
        };
        let image = if fast {
            image.with_fast_jit_compilation()?
        } else {
            image
        };
        if chaining {
            image.with_jit_chaining()
        } else {
            Ok(image)
        }
    };
    let image = Arc::new(compile(chaining)?);
    ensure!(!image.cache_hit() && !image.rewrite_cache_hit());
    let directory = tempfile::tempdir()?;
    for phase in ["jit-seed", "jit-recover"] {
        let image = match cache {
            Some(_) if phase == "jit-recover" => {
                // Switch compiler parallelism across recovery in both directions.
                let fresh = compile(!chaining)?;
                ensure!(fresh.cache_hit() && fresh.rewrite_cache_hit());
                ensure!(fresh.guest_jit_stats() == Some(Default::default()));
                Arc::new(fresh)
            }
            _ => image.clone(),
        };
        let config = Config::wasmtime("Counter", image.clone(), Ownership::LocalChecksAndExpiry)?
            .checkpoint_key([42; 32]);
        let before = image.guest_jit_stats().unwrap();
        exercise(&directory, config, 1, 120, &[(phase, 0)]).await?;
        let after = image.guest_jit_stats().unwrap();
        ensure!(
            after.installed > before.installed
                && (after.chained > before.chained) == chaining
                && after.chained <= after.installed
                && (after.dispatch_tables > before.dispatch_tables) == chaining
                && after.exhausted > before.exhausted
                && after.compile_ns > before.compile_ns
                && after.native_bytes > before.native_bytes
                && (1..=16 << 20).contains(&after.peak_vm_bytes)
                && after.rejected == 0,
            "{phase}: {after:?}"
        );
    }
    Ok(())
}

#[cfg(feature = "unkernel-wasmtime")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires python3 tools/qualification/unkernel/fetch.py"]
async fn embedded_wasmtime_without_node() -> Result<()> {
    use cellule_container::unkernel::Image;
    let kernel = std::fs::read(
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../tools/qualification/unkernel/unkernel.wasm"),
    )?;
    let image = Arc::new(Image::compile(&kernel)?);
    drop(kernel);
    ensure!(Config::wasmtime("Counter", image.clone(), Ownership::RequireProviderFence).is_err());
    let config = || Config::wasmtime("Counter", image.clone(), Ownership::LocalChecksAndExpiry);
    let directory = tempfile::tempdir()?;
    exercise(&directory, config()?, 1, 120, &[("mount-input", 0)]).await?;
    exercise(&directory, config()?, 1, 120, &[("volume-seed", 0)]).await?;
    exercise(
        &directory,
        config()?,
        2,
        120,
        &[
            ("volume-reopen", 0),
            ("volume-restore", 0),
            ("volume-other", 0),
            ("volume-race", 0),
        ],
    )
    .await?;
    exercise(&directory, config()?, 1, 120, &[("reserve", 0)]).await?;
    exercise(&directory, config()?, 1, 120, &[("recover", 0)]).await?;
    exercise(&directory, config()?, 1, 120, LIFECYCLE).await?;
    exercise(&directory, config()?, 1, 120, &[("restored", 0)]).await?;
    exercise(
        &directory,
        config()?,
        2,
        120,
        &[
            ("wasi-stdio", 0),
            ("task-switch", 0),
            ("parallel", 0),
            ("start", 1),
            ("job", 1),
            ("busy", 1),
            ("files", 0),
        ],
    )
    .await?;
    exercise(&directory, config()?, 1, 6, EXPIRY).await
}

#[cfg(feature = "unkernel")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires Node >=24.20 and npm ci in tools/qualification/unkernel"]
async fn cell_owns_a_bounded_disposable_linux_guest() -> Result<()> {
    exercise(&tempfile::tempdir()?, node_config()?, 1, 120, LIFECYCLE).await
}

#[cfg(feature = "unkernel")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires Node >=24.20 and npm ci in tools/qualification/unkernel"]
async fn expiry_releases_the_only_guest_slot_for_another_cell() -> Result<()> {
    exercise(&tempfile::tempdir()?, node_config()?, 1, 6, EXPIRY).await
}

#[cfg(feature = "unkernel")]
fn node_config() -> Result<Config> {
    let executable = std::process::Command::new("node")
        .args(["-p", "process.execPath"])
        .output()?;
    ensure!(executable.status.success());
    Config::new(
        "Counter",
        String::from_utf8(executable.stdout)?.trim(),
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../tools/qualification/unkernel/node_modules/unkernel"),
        Ownership::LocalChecksAndExpiry,
    )
}

#[cfg(feature = "unkernel-wasmtime")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the pinned unkernel kernel"]
async fn wasi_reads_only_explicit_inputs_through_linux() -> Result<()> {
    let kernel = std::fs::read(
        std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../tools/qualification/unkernel/unkernel.wasm"),
    )?;
    let image = Arc::new(cellule_container::unkernel::Image::compile(&kernel)?);
    let config = Config::wasmtime("Counter", image, Ownership::LocalChecksAndExpiry)?;
    exercise(
        &tempfile::tempdir()?,
        config,
        1,
        120,
        &[("wasi-input", 0), ("wasi-scratch", 0)],
    )
    .await
}

async fn exercise(
    directory: &tempfile::TempDir,
    config: Config,
    capacity: usize,
    lifetime: u64,
    steps: &[(&str, usize)],
) -> Result<()> {
    exercise_http(directory, config, capacity, lifetime, steps, None).await
}

async fn exercise_http(
    directory: &tempfile::TempDir,
    config: Config,
    capacity: usize,
    lifetime: u64,
    steps: &[(&str, usize)],
    http: Option<HttpClientFactory>,
) -> Result<()> {
    let provider = Arc::new(Unkernel::new(config.limits(
        capacity,
        96,
        Duration::from_secs(lifetime),
    )?));
    let (node, address) = native::start_configured(
        directory.path(),
        Arc::new(App(
            provider.clone(),
            #[cfg(feature = "unkernel-wasmtime")]
            Default::default(),
        )),
        |config, services, _| {
            services.http_client = http;
            config.runtime.handler_budget = Duration::from_secs(15);
            config.actor.core.operation_deadline_ms = Some(20_000);
        },
    )
    .await?;
    let result = async {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(25))
            .build()?;
        for &(path, count) in steps {
            let response = client.get(format!("{address}/{path}")).send().await?;
            let status = response.status();
            let body = response.text().await?;
            ensure!(
                status.is_success() && body == "true",
                "{path}: {status} {body}"
            );
            ensure!(provider.active_guests() == count, "{path} guest count");
        }
        Ok::<_, anyhow::Error>(())
    }
    .await;
    let outcome = node.shutdown(ShutdownMode::Preserve).await?;
    result?;
    ensure!(
        matches!(outcome, NodeOutcome::Stopped(report) if report.cells_drained && report.application_work_drained && !report.drain_timed_out)
    );
    ensure!(provider.active_guests() == 0);
    Ok(())
}

// The release comparison supplies a separately built WasmKernel executable.
// Ordinary guest tests exercise Cellule's own compressed round trip.
#[cfg(feature = "unkernel-wasmtime")]
async fn exchange_prepared_frame(frame: bytes::Bytes) -> Result<(bytes::Bytes, &'static [u8])> {
    let Some(peer) = std::env::var_os("CELLULE_KWSNAP_PEER") else {
        return Ok((frame, b"pristine\n"));
    };
    let temp = tempfile::tempdir()?;
    let before = temp.path().join("cellule.zst");
    let after = temp.path().join("peer.zst");
    let kernel = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../tools/qualification/unkernel/unkernel.wasm");
    tokio::fs::write(&before, frame).await?;
    let status = tokio::process::Command::new(peer)
        .arg(kernel)
        .arg(before)
        .arg(&after)
        .arg("--prepared-zstd")
        .kill_on_drop(true)
        .status()
        .await?;
    ensure!(status.success(), "prepared snapshot peer failed {status}");
    let returned = tokio::fs::read(after).await?;
    ensure!(returned.starts_with(&[0x28, 0xb5, 0x2f, 0xfd]));
    Ok((returned.into(), b"wasmkernel\n"))
}

#[cfg(feature = "unkernel-wasmtime")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the pinned unkernel kernel"]
async fn prepared_guests_are_disposable_and_cell_bound() -> Result<()> {
    use cellule_container::unkernel::Image;
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../tools/qualification/unkernel/unkernel.wasm");
    let image = Arc::new(Image::compile(&std::fs::read(path)?)?);
    for (total, per_cell) in [(0, 0), (10, 0), (10, 11)] {
        let config = Config::wasmtime("Counter", image.clone(), Ownership::LocalChecksAndExpiry)?;
        ensure!(
            matches!(config.template_memory_limits(total, per_cell), Err(e) if e.is::<Validation>())
        );
    }
    let ns = cellule::native::cell_id::Namespace::new(
        "Counter",
        format!(
            "cells:v1:{}:{}:Counter",
            native::SCRIPT.len(),
            native::SCRIPT
        ),
    );
    let scope = ns.id_from_name("alice").scope();
    let config = Config::wasmtime("Counter", image.clone(), Ownership::LocalChecksAndExpiry)?
        .trusted_template_exchange(scope)?
        .template_memory_limits(128 << 20, 96 << 20)?;
    exercise(
        &tempfile::tempdir()?,
        config,
        2,
        120,
        &[
            ("template-setup", 0),
            ("template-other", 0),
            ("template-run", 0),
        ],
    )
    .await?;
    let limited = Config::wasmtime("Counter", image, Ownership::LocalChecksAndExpiry)?
        .checkpoint_key([7; 32])
        .workspace_idle_timeout(Duration::ZERO)?
        .template_memory_limits(1, 1)?;
    exercise(
        &tempfile::tempdir()?,
        limited,
        1,
        120,
        &[
            ("template-budget", 0),
            ("template-budget-save", 0),
            ("template-budget-load", 0),
        ],
    )
    .await
}

#[cfg(feature = "unkernel-wasmtime")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the pinned unkernel kernel"]
async fn live_checkpoint_and_ethernet() -> Result<()> {
    use cellule_container::unkernel::Image;
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../tools/qualification/unkernel/unkernel.wasm");
    let image = Arc::new(Image::compile(&std::fs::read(path)?)?);
    let config = Config::wasmtime("Counter", image, Ownership::LocalChecksAndExpiry)?;
    let config = config.allow_network("private", Default::default())?;
    exercise(
        &tempfile::tempdir()?,
        config,
        2,
        120,
        &[("live", 0), ("ethernet", 0)],
    )
    .await
}

#[cfg(feature = "unkernel-wasmtime")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires python3 tools/qualification/unkernel/fetch.py --distros"]
async fn verified_linux_distributions() -> Result<()> {
    use cellule_container::unkernel::{Distro, Image};
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../tools/qualification/unkernel");
    let kernel = std::fs::read(dir.join("unkernel.wasm"))?;
    let cache = tempfile::tempdir()?;
    ensure!(Image::compile_cached(&kernel, std::path::Path::new("relative")).is_err());
    for (distro, name) in [(Distro::Alpine, "alpine"), (Distro::Debian, "debian")] {
        let disk = std::fs::read(dir.join(format!("{name}.erofs")))?;
        if name == "alpine" {
            let cold = Image::compile_cached(&kernel, cache.path())?;
            ensure!(!cold.cache_hit());
            ensure!(!cold.rewrite_cache_hit());
            ensure!(Image::compile_cached(b"invalid kernel", cache.path()).is_err());
            let custom = cold.with_rootfs(
                disk.clone(),
                "562fe5903b78ff621cb06ba89c16a07a62eb951fbbad3a2873975a09541c28bc",
            )?;
            let config =
                Config::wasmtime("Counter", Arc::new(custom), Ownership::LocalChecksAndExpiry)?;
            exercise(
                &tempfile::tempdir()?,
                config,
                1,
                120,
                &[(name, 0), ("template-missing-root-marker", 0)],
            )
            .await?;
        }
        let image = Image::compile_cached(&kernel, cache.path())?.with_distro(distro, disk)?;
        ensure!(image.cache_hit(), "expected cached kernel for {name}");
        ensure!(
            image.rewrite_cache_hit(),
            "expected cached rewrite for {name}"
        );
        let config = Config::wasmtime("Counter", Arc::new(image), Ownership::LocalChecksAndExpiry)?;
        exercise(
            &tempfile::tempdir()?,
            config,
            1,
            120,
            &[
                (name, 0),
                (name, 0),
                ("volume-seed", 0),
                ("volume-reopen", 0),
            ],
        )
        .await?;
    }
    Ok(())
}

#[cfg(feature = "unkernel-wasmtime")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires python3 tools/qualification/unkernel/fetch.py"]
async fn bounded_job_egress() -> Result<()> {
    use cellule_container::unkernel::Image;
    use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

    async fn serve(
        mut socket: impl AsyncRead + AsyncWrite + Unpin,
        path: &str,
        body: &[u8],
    ) -> Result<()> {
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            ensure!(request.len() < 8192);
            request.push(socket.read_u8().await?);
        }
        if path == "upload" {
            ensure!(request.starts_with(b"POST /upload HTTP/1.1\r\n"));
            let mut input = [0; 3];
            socket.read_exact(&mut input).await?;
            ensure!(input == [0, 255, 1]);
        } else {
            ensure!(request.starts_with(format!("GET /{path} HTTP/1.1\r\n").as_bytes()));
        }
        let status = if path == "redirect" {
            "302 Found\r\nLocation: /forbidden"
        } else {
            "200 OK"
        };
        socket
            .write_all(
                format!(
                    "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                )
                .as_bytes(),
            )
            .await?;
        socket.write_all(body).await?;
        socket.shutdown().await?;
        Ok(())
    }
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let issued = rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()])?;
    let cert = reqwest::Certificate::from_der(issued.cert.der().as_ref())?;
    let tls = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_protocol_versions(&[&rustls::version::TLS13])?
    .with_no_client_auth()
    .with_single_cert(
        vec![issued.cert.der().clone()],
        rustls::pki_types::PrivatePkcs8KeyDer::from(issued.signing_key.serialize_der()).into(),
    )?;
    let accept = tokio_rustls::TlsAcceptor::from(Arc::new(tls));
    let factory = HttpClientFactory::new(move || {
        reqwest::Client::builder()
            .no_proxy()
            .add_root_certificate(cert.clone())
    });
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../tools/qualification/unkernel");
    let image = Arc::new(Image::compile(&std::fs::read(dir.join("unkernel.wasm"))?)?);
    let config = Config::wasmtime("Counter", image, Ownership::LocalChecksAndExpiry)?
        .allow_tcp("echo", addr)?
        .allow_get("first", &format!("http://{addr}/one"))?
        .allow_get("second", &format!("https://{addr}/two"))?
        .allow_post("upload", &format!("http://{addr}/upload"))?
        .allow_get("redirect", &format!("http://{addr}/redirect"))?;
    let directory = tempfile::tempdir()?;
    let server = async {
        serve(listener.accept().await?.0, "one", b"web\0").await?;
        serve(
            accept.accept(listener.accept().await?.0).await?,
            "two",
            b"tls\xff",
        )
        .await?;
        serve(listener.accept().await?.0, "upload", b"ok").await?;
        serve(listener.accept().await?.0, "upload", b"ok").await?;
        serve(listener.accept().await?.0, "redirect", b"").await?;
        for i in 0..3 {
            let (mut stream, _) = listener.accept().await?;
            let mut bytes = Vec::new();
            stream.read_to_end(&mut bytes).await?;
            ensure!(bytes == [0, 255, 1], "unexpected TCP payload");
            if i == 2 {
                stream.write_all(&vec![0; 256 * 1024 + 1]).await?;
            } else {
                stream.write_all(&[1, 255, 0]).await?;
            }
        }
        Ok::<_, anyhow::Error>(())
    };
    let client = exercise_http(
        &directory,
        config,
        1,
        120,
        &[("http-job", 0), ("tcp-job", 0)],
        Some(factory),
    );
    tokio::time::timeout(Duration::from_secs(40), async {
        tokio::try_join!(server, client)
    })
    .await??;
    Ok(())
}

#[cfg(feature = "unkernel-wasmtime")]
#[path = "../../cellule/tests/support/store_outage.rs"]
mod store_outage;

#[cfg(feature = "unkernel-wasmtime")]
#[path = "support/workspaces.rs"]
mod workspaces;

#[cfg(feature = "unkernel-wasmtime")]
async fn gateway_job(provider: &Unkernel, context: &Context, phase: &str) -> Result<()> {
    let mut parts = phase.split('-').skip(1);
    let tcp = parts.next().unwrap().parse::<u16>()?;
    let udp = parts.next().unwrap().parse::<u16>()?;
    let denied = parts.next().unwrap().parse::<u16>()?;
    let gateway = || Job::new(["true"]).gateway();
    for job in [gateway().network("private"), gateway().allow_tcp("remote")] {
        ensure!(provider
            .run(context, job)
            .await
            .unwrap_err()
            .is::<Validation>());
    }
    let capture = provider.checkpoint(context, gateway()).await;
    ensure!(matches!(capture, Err(e) if e.is::<Validation>()));
    let script = format!(
        r#"set -ex
        ip route | grep 'default via 10.77.0.1'
        grep 'nameserver 10.77.0.1' /etc/resolv.conf
        if nslookup absent.test; then exit 21; fi
        if nc -w 1 web.test {denied} </dev/null; then exit 22; fi
        count=$(wget -T 3 -qO- http://web.test:{tcp}/ | wc -c)
        test "$count" = 70000
        reply=$(printf 'question' | nc -u -w 1 echo.test {udp})
        test "$reply" = answer
        echo success
    "#
    );
    let job = || Job::new(["sh", "-c", &script]).gateway();
    let first = provider.run_once(context, "gateway-run", job()).await?;
    let JobState::Completed(out) = first else {
        anyhow::bail!("gateway job failed")
    };
    ensure!(
        out.exit_code == 0 && out.stdout.ends_with(b"success\n"),
        "exit {} stdout={} stderr={} stats={:?}",
        out.exit_code,
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr),
        provider.network_stats(context)?
    );
    let stats = provider.network_stats(context)?;
    ensure!(
        stats.leases >= 1
            && stats.dns_queries >= 3
            && stats.denied >= 2
            && stats.tcp_connections == 1
            && stats.udp_flows == 1
            && stats.active_flows == 0
            && stats.bytes_sent > 8
            && stats.bytes_received > 70006,
        "{stats:?}"
    );
    ensure!(matches!(
        provider.run_once(context, "gateway-run", job()).await?,
        JobState::Completed(_)
    ));
    ensure!(provider.network_stats(context)? == stats);
    ensure!(provider.flush_network_stats(context).await? == stats);
    ensure!(provider.flush_network_stats(context).await? == stats);
    ensure!(provider
        .run_once(context, "gateway-run", Job::new(["sh", "-c", &script]))
        .await
        .is_err());
    Ok(())
}

#[cfg(feature = "unkernel-wasmtime")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the pinned unkernel kernel"]
async fn gateway_dhcp_dns_tcp_udp_and_cell_policy() -> Result<()> {
    use cellule_container::unkernel::{Gateway, Image};
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener, UdpSocket},
    };
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../tools/qualification/unkernel/unkernel.wasm");
    let image = Arc::new(Image::compile(&std::fs::read(path)?)?);
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let blocked = TcpListener::bind("127.0.0.1:0").await?;
    let datagrams = UdpSocket::bind("127.0.0.1:0").await?;
    let tcp = listener.local_addr()?.port();
    let udp = datagrams.local_addr()?.port();
    let denied = blocked.local_addr()?.port();
    let ns = cellule::native::cell_id::Namespace::new(
        "Counter",
        format!(
            "cells:v1:{}:{}:Counter",
            native::SCRIPT.len(),
            native::SCRIPT
        ),
    );
    let scope = ns.id_from_name("alice").scope();
    let policy = Gateway::default()
        .allow_tcp_dns("web.test", "localhost", tcp, &["127.0.0.1".parse()?])?
        .allow_udp_dns("echo.test", "localhost", udp, &["127.0.0.1".parse()?])?;
    let sink = UdpSocket::bind("127.0.0.1:0").await?;
    let port = sink.local_addr()?.port();
    let recovery = Config::wasmtime("Counter", image.clone(), Ownership::LocalChecksAndExpiry)?
        .allow_gateway(&scope, policy.clone())?;
    let limited = Gateway::default()
        .allow_udp("first.test", format!("127.0.0.1:{port}").parse()?)?
        .allow_udp("second.test", format!("127.0.0.1:{port}").parse()?)?
        .limits(1, 8, 16)?;
    let config = Config::wasmtime("Counter", image.clone(), Ownership::LocalChecksAndExpiry)?
        .allow_network("private", Default::default())?
        .allow_gateway(&ns.id_from_name("limited").scope(), limited)?
        .allow_gateway(&scope, policy)?;
    let serve = async {
        let (mut socket, _) = listener.accept().await?;
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            ensure!(request.len() < 4096);
            request.push(socket.read_u8().await?);
        }
        ensure!(request.starts_with(b"GET / HTTP/1."));
        socket
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 70000\r\nConnection: close\r\n\r\n")
            .await?;
        socket.write_all(&vec![b'x'; 70000]).await?;
        socket.shutdown().await?;
        let mut buf = [0; 256];
        let (n, addr) = datagrams.recv_from(&mut buf).await?;
        ensure!(&buf[..n] == b"question");
        datagrams.send_to(b"answer", addr).await?;
        Ok::<_, anyhow::Error>(())
    };
    let directory = tempfile::tempdir()?;
    let step = format!("gateway-{tcp}-{udp}-{denied}");
    let limits = format!("gateway-limits-{port}");
    let steps = [
        ("gateway-other", 0),
        (step.as_str(), 0),
        (limits.as_str(), 0),
    ];
    tokio::time::timeout(Duration::from_secs(40), async {
        tokio::try_join!(serve, exercise(&directory, config, 1, 60, &steps))
    })
    .await??;
    exercise(
        &directory,
        recovery,
        1,
        60,
        &[("gateway-restored-usage", 0)],
    )
    .await?;
    let mut data = [0; 32];
    let n = tokio::time::timeout(Duration::from_secs(1), sink.recv(&mut data)).await??;
    ensure!(&data[..n] == b"ok");
    ensure!(
        tokio::time::timeout(Duration::from_millis(50), sink.recv(&mut data))
            .await
            .is_err()
    );
    ensure!(
        tokio::time::timeout(Duration::from_millis(50), blocked.accept())
            .await
            .is_err()
    );
    wisp_guest::check(image, &scope, &step, tcp, udp).await?;
    Ok(())
}

#[cfg(feature = "unkernel-wasmtime")]
async fn gateway_limits(provider: &Unkernel, context: &Context, port: u16) -> Result<()> {
    ensure!(provider.network_stats(context)? == Default::default());
    let oversize = format!("printf too-large | nc -u -w 2 first.test {port}");
    let result = provider
        .run(context, Job::new(["sh", "-ec", &oversize]).gateway())
        .await;
    ensure!(result
        .unwrap_err()
        .to_string()
        .contains("gateway payload limit"));
    let stats = provider.network_stats(context)?;
    ensure!(
        stats.limited == 1 && stats.active_flows == 0 && stats.bytes_sent == 0,
        "{stats:?}"
    );
    let cancel = web::AbortController::new();
    let script = format!(
        "printf ok | nc -u -w 2 first.test {port} & \
         printf ok | nc -u -w 2 second.test {port} & sleep 30"
    );
    let job = Job::new(["sh", "-ec", &script])
        .gateway()
        .cancel_on(cancel.signal());
    let stop = async {
        loop {
            let stats = provider.network_stats(context)?;
            if stats.limited > 1 {
                ensure!(
                    stats.active_flows == 1 && stats.bytes_sent == 2,
                    "{stats:?}"
                );
                cancel.abort(None).unwrap();
                break;
            }
            cellule::asyncrt::sleep(Duration::from_millis(10)).await;
        }
        Ok::<_, anyhow::Error>(())
    };
    let (out, aborted) = futures_util::join!(provider.run(context, job), stop);
    aborted?;
    ensure!(out.unwrap_err().is::<cellule_container::Cancelled>());
    ensure!(provider.network_stats(context)?.active_flows == 0);
    Ok(())
}
