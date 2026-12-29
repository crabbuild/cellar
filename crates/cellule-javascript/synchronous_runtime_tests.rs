// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use crate::EventKind;
use serde_json::{json, Value};
use std::time::Instant;

#[derive(Clone, Copy)]
enum Backend {
    #[cfg(feature = "embed")]
    Embedded,
    #[cfg(feature = "node")]
    Node,
}

fn modes() -> Vec<Backend> {
    vec![
        #[cfg(feature = "embed")]
        Backend::Embedded,
        #[cfg(feature = "node")]
        Backend::Node,
    ]
}

fn run<T>(
    backend: Backend,
    options: Options,
    body: &str,
    host: impl FnOnce(Arc<JavaScriptApplication>) -> Result<T>,
) -> Result<T> {
    match backend {
        #[cfg(feature = "node")]
        Backend::Node => {
            let directory = tempfile::tempdir()?;
            let entry = directory.path().join("sync.mjs");
            std::fs::write(
                &entry,
                format!("export function fetch(req, ctx) {{ {body} }}; export const cells = {{ Counter: class {{ fetch(req, ctx) {{ {body} }} }} }};"),
            )?;
            node::NodeRuntime::run(
                options,
                node::NodeOptions::new(entry),
                Source::module().events([EventKind::Fetch]).cell("Counter"),
                host,
            )
        }
        #[cfg(feature = "embed")]
        Backend::Embedded => JavaScriptRuntime::run(
            options,
            Source::new(
                format!("var CelluleApp = {{fetch(req, ctx) {{ {body} }}, cells: {{Counter: class {{fetch(req, ctx) {{ {body} }} }} }} }}"),
                "sync.js",
            )
            .events([EventKind::Fetch]).cell("Counter"),
            host,
        ),
    }
}

fn start(runtime: &Runtime, active: Life) -> (u64, channel::Receiver<Event>) {
    start_scope(runtime, active, Arc::new(AtomicBool::new(true)), None)
}

fn start_scope(
    runtime: &Runtime,
    active: Life,
    owner: Life,
    object: Option<u64>,
) -> (u64, channel::Receiver<Event>) {
    let id = runtime.id().unwrap();
    let (sender, receiver) = channel::channel(runtime.options.max_pending_operations + 1);
    let payload = json!({"kind":"fetch","event":{"url":"http://test/","method":"GET","headers":[],"body":""},
        "identity":object.map(|_| json!({"scope":"Counter:test","name":"test","class":"Counter","epoch":"7"})),
        "object":object,"class":object.map(|_| "Counter")}).to_string();
    runtime
        .start(Start {
            _completion: Default::default(),
            body: None,
            budget_source: None,
            id,
            _bytes: runtime.reserve(payload.len()).unwrap(),
            payload: crate::runtime::Frame::fixture(payload),
            active,
            owner,
            sender,
        })
        .unwrap();
    (id, receiver)
}

fn event(receiver: &mut channel::Receiver<Event>) -> Event {
    let until = Instant::now() + Duration::from_secs(5);
    loop {
        match receiver.try_recv() {
            Ok(value) => return value,
            Err(channel::error::TryRecvError::Disconnected) => panic!("runtime closed prematurely"),
            Err(_) => assert!(Instant::now() < until, "synchronous operation stalled"),
        }
        std::thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn synchronous_limits_and_uncertain_reply_preserve_provenance() -> Result<()> {
    let body = r#"
      let unsafe = false, limit = false, unsupported = false;
      try { ctx._sync('cell.fetch', {}); } catch (e) { unsupported = e.code === 'UnsupportedOperation' && e.outcome === 'not_committed'; }
      try { ctx._sync('storage.sql', { sql: 'update example set value = 1', params: [] }); } catch (e) { unsafe = e.code === 'Ambiguous' && e.outcome === 'unknown'; }
      try { ctx._sync('storage.read', {key: 'second'}); } catch(e) { limit = e.code === 'OperationLimit' && e.outcome === 'not_committed'; }
      return {unsafe, limit, unsupported};
    "#;
    for backend in modes() {
        run(
            backend,
            Options {
                max_operations: 1,
                turn_timeout: Duration::from_secs(2),
                ..Default::default()
            },
            body,
            |app| {
                let runtime = &app.runtime;
                let (invocation, mut receive) = start(runtime, Arc::new(AtomicBool::new(true)));
                let Event::Operation {
                    id,
                    name,
                    synchronous,
                    ..
                } = event(&mut receive)
                else {
                    panic!("operation missing")
                };
                assert_eq!(name, "storage.sql");
                runtime.respond(
                    invocation,
                    id,
                    r#"{"ok":true,"value":9007199254740992}"#.into(),
                    synchronous,
                )?;
                let Event::Complete {
                    payload, failed, ..
                } = event(&mut receive)
                else {
                    panic!("second effect admitted")
                };
                assert!(!failed);
                assert_eq!(
                    serde_json::from_str::<Value>(&payload)?,
                    json!({"unsafe":true,"limit":true,"unsupported":true})
                );
                Ok(())
            },
        )?;
    }
    Ok(())
}

#[test]
fn synchronous_cancellation_releases_waiter_and_keeps_runtime_usable() -> Result<()> {
    for backend in modes() {
        run(
            backend,
            Options {
                turn_timeout: Duration::from_secs(2),
                ..Default::default()
            },
            "return {value: ctx._sync('storage.read', {key:'value'})};",
            |app| {
                let runtime = &app.runtime;
                let active = Arc::new(AtomicBool::new(true));
                let (_, mut receive) = start(runtime, active.clone());
                let cancelled = event(&mut receive);
                runtime.revoke(&active);
                let until = Instant::now() + Duration::from_secs(5);
                while !receive.is_closed() {
                    assert!(
                        Instant::now() < until,
                        "cancelled waiter retained authority"
                    );
                    std::thread::sleep(Duration::from_millis(1));
                }
                // Revocation must wake V8 even with the reply sender still live.
                drop(cancelled);
                assert!(receive.try_recv().is_err());
                let (invocation, mut receive) = start(runtime, Arc::new(AtomicBool::new(true)));
                let Event::Operation {
                    id, synchronous, ..
                } = event(&mut receive)
                else {
                    panic!("new invocation refused")
                };
                runtime.respond(
                    invocation,
                    id,
                    json!({"ok":true,"value":42}).to_string(),
                    synchronous,
                )?;
                let Event::Complete {
                    payload, failed, ..
                } = event(&mut receive)
                else {
                    panic!("completion missing")
                };
                assert!(!failed);
                assert_eq!(serde_json::from_str::<Value>(&payload)?["value"], 42);
                Ok(())
            },
        )?;
    }
    Ok(())
}

#[cfg(feature = "embed")]
#[test]
fn synchronous_disconnect_preserves_a_queued_async_reply() -> Result<()> {
    run(
        Backend::Embedded,
        Options {
            turn_timeout: Duration::from_secs(2),
            ..Default::default()
        },
        "if (globalThis.started) return ctx._sync('storage.read', {key:'value'}); globalThis.started = true; return ctx.variable('key');",
        |app| {
            let runtime = &app.runtime;
            let (first, mut pending) = start(runtime, Arc::new(AtomicBool::new(true)));
            let Event::Operation { id, synchronous: None, .. } = event(&mut pending) else {
                anyhow::bail!("expected an asynchronous SDK call")
            };
            let (_, mut blocked) = start(runtime, Arc::new(AtomicBool::new(true)));
            let Event::Operation { synchronous: Some(sender), .. } = event(&mut blocked) else {
                anyhow::bail!("expected a synchronous SDK call")
            };
            // The reply phase has already passed. Disconnecting the private
            // slot must leave the queued reply's wake for the next turn.
            runtime.reply(first, id, json!({"ok":true,"value":42}).to_string())?;
            drop(sender);
            let Event::Complete { payload, failed, .. } = event(&mut pending) else {
                anyhow::bail!("queued reply did not complete")
            };
            ensure!(!failed && payload == "42");
            ensure!(blocked.is_closed() && blocked.try_recv().is_err());
            Ok(())
        },
    )
}

#[test]
fn synchronous_shutdown_joins_without_a_host_reply() -> Result<()> {
    for backend in modes() {
        let before = Instant::now();
        run(
            backend,
            Options {
                turn_timeout: Duration::from_secs(2),
                ..Default::default()
            },
            "ctx._sync('storage.apply', {puts:{x:1}}); return null;",
            |app| {
                let (_, mut receive) = start(&app.runtime, Arc::new(AtomicBool::new(true)));
                let Event::Operation { name, .. } = event(&mut receive) else {
                    panic!("submission missing")
                };
                assert_eq!(name, "storage.apply");
                // The native mutation may have committed. Bootstrap shutdown must
                // revoke/join the blocked language callback without replaying it.
                Ok(())
            },
        )?;
        assert!(before.elapsed() < Duration::from_secs(5));
    }
    Ok(())
}

#[test]
fn activation_facades_cannot_rebind_after_same_epoch_instance_reset() -> Result<()> {
    for backend in modes() {
        run(
            backend,
            Options {
                turn_timeout: Duration::from_secs(2),
                ..Default::default()
            },
            r#"
            if (!globalThis.savedActivation) { globalThis.savedActivation = ctx._activation(); return {first: true}; }
            let refused = false;
            try { globalThis.savedActivation(); } catch(error) { refused = error.code === 'ContextMismatch' && error.outcome === 'not_committed'; }
            const value = ctx._activation()()._sync('storage.read', {key:'value'});
            return {refused, value};
        "#,
            |app| {
                let runtime = &app.runtime;
                let first_owner = Arc::new(AtomicBool::new(true));
                let (_, mut receive) = start_scope(
                    runtime,
                    Arc::new(AtomicBool::new(true)),
                    first_owner.clone(),
                    Some(100),
                );
                let Event::Complete {
                    payload, failed, ..
                } = event(&mut receive)
                else {
                    panic!("initial facade made an effect")
                };
                assert!(!failed);
                assert_eq!(serde_json::from_str::<Value>(&payload)?["first"], true);
                runtime.revoke(&first_owner);
                // A native reset can replace an instance on the same resident DB
                // and ownership epoch. Scope/epoch equality cannot authorize reuse.
                let (invocation, mut receive) = start_scope(
                    runtime,
                    Arc::new(AtomicBool::new(true)),
                    Arc::new(AtomicBool::new(true)),
                    Some(101),
                );
                let Event::Operation {
                    id,
                    name,
                    synchronous,
                    ..
                } = event(&mut receive)
                else {
                    panic!("fresh activation did not run")
                };
                assert_eq!(name, "storage.read");
                runtime.respond(
                    invocation,
                    id,
                    json!({"ok":true,"value":42}).to_string(),
                    synchronous,
                )?;
                let Event::Complete {
                    payload, failed, ..
                } = event(&mut receive)
                else {
                    panic!("retired facade made an effect")
                };
                assert!(!failed);
                assert_eq!(
                    serde_json::from_str::<Value>(&payload)?,
                    json!({"refused":true,"value":42})
                );
                Ok(())
            },
        )?;
    }
    Ok(())
}

#[test]
fn output_barriers_overlap_writes_without_admitting_another_mutation() -> Result<()> {
    let body = r#"
      const write = ctx.storage.apply({puts:{x:1}});
      const proofs = [ctx.storage.sync(), ctx.storage.sync()];
      const refused = ctx.storage.apply({puts:{y:2}}).then(
        () => false,
        error => error.code === 'ConcurrentMutation' && error.outcome === 'not_committed'
      );
      return Promise.all([write, ...proofs, refused]).then(values => ({refused:values[3]}));
    "#;
    for backend in modes() {
        run(backend, Options::default(), body, |app| {
            let (invocation, mut receive) = start(&app.runtime, Arc::new(AtomicBool::new(true)));
            let mut pending = Vec::new();
            for expected in ["storage.apply", "storage.sync", "storage.sync"] {
                let Event::Operation {
                    id,
                    name,
                    synchronous,
                    ..
                } = event(&mut receive)
                else {
                    anyhow::bail!("output barrier refused while a native write was pending");
                };
                assert_eq!(name, expected);
                pending.push((id, synchronous));
            }
            // Do not acknowledge either proof before the owning native write.
            for (id, synchronous) in pending {
                app.runtime.respond(
                    invocation,
                    id,
                    r#"{"ok":true,"value":null}"#.into(),
                    synchronous,
                )?;
            }
            let Event::Complete {
                payload, failed, ..
            } = event(&mut receive)
            else {
                anyhow::bail!("another mutation was admitted");
            };
            assert!(!failed);
            assert_eq!(
                serde_json::from_str::<Value>(&payload)?,
                json!({"refused":true})
            );
            Ok(())
        })?;
    }
    Ok(())
}

#[test]
fn filesystem_reads_overlap_a_held_mutation_without_releasing_its_slot() -> Result<()> {
    let body = r#"
      return (async () => {
      const write = ctx.storage.apply({puts:{x:1}});
      const names = ['read', 'write', 'pwrite', 'lseek', 'open', 'openat', 'creat',
        'dup', 'close', 'ftruncate', 'fchmod', 'fsync', 'fdatasync', 'truncate',
        'mkdir', 'rmdir', 'unlink', 'rename', 'chmod', 'utimens', 'opendir',
        'readdir', 'read_page', 'seekdir', 'rewinddir', 'closedir', 'mkdirat',
        'unlinkat', 'renameat', 'write_file', 'replace_file', 'edit_file',
        'collect_garbage', 'sync', 'future_unknown_operation'];
      const refusals = names.map(name => ctx._call('filesystem.' + name, {}).then(
        () => false,
        error => error.code === 'ConcurrentMutation' && error.outcome === 'not_committed'
      ));
      const reads = ['capabilities', 'statvfs', 'pread', 'fstat', 'stat', 'lstat',
        'fstatat', 'read_file', 'read_dir', 'telldir'].map(name => ctx._call('filesystem.' + name, {}));
      const refused = await Promise.all(refusals);
      const marker = ctx._call('storage.read', {key:'all-refusals-observed'});
      await Promise.all([write, ...reads, marker]);
      return {refused:refused.length, all:refused.every(Boolean)};
      })();
    "#;
    for backend in modes() {
        run(backend, Options::default(), body, |app| {
            let (invocation, mut receive) = start(&app.runtime, Arc::new(AtomicBool::new(true)));
            let mut pending = Vec::new();
            for expected in [
                "storage.apply",
                "filesystem.capabilities",
                "filesystem.statvfs",
                "filesystem.pread",
                "filesystem.fstat",
                "filesystem.stat",
                "filesystem.lstat",
                "filesystem.fstatat",
                "filesystem.read_file",
                "filesystem.read_dir",
                "filesystem.telldir",
                "storage.read",
            ] {
                let Event::Operation {
                    id,
                    name,
                    synchronous,
                    ..
                } = event(&mut receive)
                else {
                    anyhow::bail!("filesystem read refused while a mutation was pending");
                };
                assert_eq!(name, expected, "filesystem mutation bypassed its held slot");
                pending.push((id, synchronous));
            }
            // The marker is submitted only after all 35 refusals settled.
            // Keep the write unacknowledged until every read has been admitted.
            for (id, synchronous) in pending {
                app.runtime.respond(
                    invocation,
                    id,
                    r#"{"ok":true,"value":null}"#.into(),
                    synchronous,
                )?;
            }
            let Event::Complete {
                payload, failed, ..
            } = event(&mut receive)
            else {
                anyhow::bail!("unexpected extra filesystem dispatch");
            };
            ensure!(!failed);
            assert_eq!(
                serde_json::from_str::<Value>(&payload)?,
                json!({"refused":35,"all":true})
            );
            Ok(())
        })?;
    }
    Ok(())
}

#[test]
fn pending_socket_output_allows_storage_but_not_overlapping_mutations() -> Result<()> {
    let body = r#"
      const output = [
        ctx._call('container.websocket.send_text', {id:'text',text:'held'}),
        ctx._call('container.websocket.send_binary', {id:'binary',data:'AA=='}),
        ctx._call('container.websocket.close', {id:'close',code:1000,reason:''})
      ];
      const write = ctx.storage.apply({puts:{received:1}});
      const refused = ctx.storage.apply({puts:{received:2}}).then(
        () => false,
        error => error.code === 'ConcurrentMutation' && error.outcome === 'not_committed'
      );
      return Promise.all([...output, write, refused]).then(values => ({refused:values[4]}));
    "#;
    for backend in modes() {
        run(backend, Options::default(), body, |app| {
            let (invocation, mut receive) = start(&app.runtime, Arc::new(AtomicBool::new(true)));
            let mut pending = Vec::new();
            for expected in [
                "container.websocket.send_text",
                "container.websocket.send_binary",
                "container.websocket.close",
                "storage.apply",
            ] {
                let Event::Operation {
                    id,
                    name,
                    synchronous,
                    ..
                } = event(&mut receive)
                else {
                    anyhow::bail!("storage refused while socket output was pending");
                };
                assert_eq!(name, expected);
                pending.push((id, synchronous));
            }
            for (id, synchronous) in pending {
                app.runtime.respond(
                    invocation,
                    id,
                    r#"{"ok":true,"value":null}"#.into(),
                    synchronous,
                )?;
            }
            let Event::Complete {
                payload, failed, ..
            } = event(&mut receive)
            else {
                anyhow::bail!("overlapping storage mutation was admitted");
            };
            assert!(!failed);
            assert_eq!(
                serde_json::from_str::<Value>(&payload)?,
                json!({"refused":true})
            );
            Ok(())
        })?;
    }
    Ok(())
}

#[test]
fn shutdown_interrupts_guest_continuation_after_native_wait() -> Result<()> {
    for backend in modes() {
        let before = Instant::now();
        let app = run(
            backend,
            Options {
                turn_timeout: Duration::from_secs(2),
                ..Default::default()
            },
            "try { ctx._sync('storage.apply', {puts:{x:1}}); } catch {} while (true) {}",
            |app| {
                let (_, mut receive) = start(&app.runtime, Arc::new(AtomicBool::new(true)));
                let Event::Operation { name, .. } = event(&mut receive) else {
                    anyhow::bail!("native submission missing");
                };
                assert_eq!(name, "storage.apply");
                // The host stops without acknowledging the possible mutation.
                // Even a continuation that catches cancellation must be joined.
                Ok(app)
            },
        )?;
        assert!(before.elapsed() < Duration::from_secs(5));
        let usage = app.bridge_usage();
        assert!(usage.stopped);
        assert_eq!(usage.active_invocations, 0);
        assert_eq!(usage.retained_bytes, 0);
    }
    Ok(())
}

#[cfg(feature = "node")]
#[test]
fn ordinary_node_profile_keeps_floating_rejections_fatal() -> Result<()> {
    let result = run(
        Backend::Node,
        Options::default(),
        "Promise.reject(new Error('floating application failure')); return new Promise(() => {});",
        |application| {
            let active = Arc::new(AtomicBool::new(true));
            let (_, mut receive) = start(&application.runtime, active.clone());
            let until = Instant::now() + Duration::from_secs(5);
            loop {
                match receive.try_recv() {
                    Err(channel::error::TryRecvError::Disconnected) => break,
                    Err(channel::error::TryRecvError::Empty) => {}
                    Ok(_) => anyhow::bail!("floating rejection unexpectedly completed"),
                }
                ensure!(
                    Instant::now() < until,
                    "ordinary Node rejection did not stop the runtime"
                );
                std::thread::sleep(Duration::from_millis(1));
            }
            active.store(false, Ordering::Release);
            Ok(())
        },
    );
    ensure!(
        result.is_err(),
        "Workers rejection handling leaked into the ordinary Node profile"
    );
    Ok(())
}

#[cfg(feature = "embed")]
#[test]
fn runtime_failure_cannot_be_relabelled_by_later_host_shutdown() -> Result<()> {
    let result = run(
        Backend::Embedded,
        Options {
            turn_timeout: Duration::from_secs(2),
            ..Default::default()
        },
        "try { ctx._sync('storage.apply', {puts:{x:1}}); } catch {} while (true) {}",
        |application| {
            let (_, mut receive) = start(&application.runtime, Arc::new(AtomicBool::new(true)));
            ensure!(matches!(event(&mut receive), Event::Operation { .. }));
            // A failed runtime may interrupt a guest just like a requested
            // stop. Returning from the host afterwards must not hide failure.
            application.runtime.close();
            Ok(())
        },
    );
    let failure = result.expect_err("runtime failure became successful shutdown");
    ensure!(
        failure.to_string().contains("runtime failure"),
        "wrong interruption cause: {failure:#}"
    );
    Ok(())
}
