// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use cellule_container::unkernel::{
    CommandTimeout, GuestProcess, GuestTcp, ManagedSession, OutputChunk, Terminal, WindowSize,
};

struct Sdk(Arc<Fixture>);

impl Application for Sdk {
    fn supports_cell(&self, class: &str) -> bool {
        self.0.supports_cell(class)
    }

    fn create_cell(&self, _: Context, _: &CellIdentity) -> Result<Arc<dyn Cell>> {
        Ok(Arc::new(Activation {
            fixture: self.0.clone(),
            connection: Mutex::default(),
        }))
    }

    fn invoke(self: Arc<Self>, ctx: Context, event: Invocation) -> HandlerFuture<Output> {
        Application::invoke(self.0.clone(), ctx, event)
    }
}

// Hold only the process, stream and private VM between two fetches. Neither
// the event Context nor its provider authority may escape the first fetch.
struct Activation {
    fixture: Arc<Fixture>,
    connection: Mutex<Option<(ManagedSession, GuestProcess, GuestTcp)>>,
}

impl Cell for Activation {
    fn invoke(self: Arc<Self>, ctx: Context, event: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let phase = match &event {
                Invocation::Fetch(request) => request.url.rsplit('/').next(),
                _ => None,
            };
            match phase {
                Some("sdk-console-readonly") => {
                    let session = self
                        .fixture
                        .provider
                        .sandbox(&ctx, "observe")
                        .await?
                        .session(Duration::from_secs(8))
                        .await?;
                    let attachment = session.console(&ctx).await?;
                    ensure!(attachment.write_input(&ctx, b"ignored").await.is_err());
                    ensure!(attachment.resize(&ctx, 34, 80).await.is_err());
                    attachment.read(&ctx).await?;
                    drop(attachment);
                    session.abort().await?;
                }
                Some("sdk-terminal") => {
                    let live = self
                        .fixture
                        .provider
                        .sandbox(&ctx, "terminal")
                        .await?
                        .session(Duration::from_secs(8))
                        .await?;
                    let console = live.console(&ctx).await?;
                    ensure!(live.console(&ctx).await.is_err());
                    let size = WindowSize::new(90, 27)?.pixels(900, 540)?;
                    let signalled = live
                        .spawn(
                            &ctx,
                            [
                                "sh",
                                "-ec",
                                "trap 'exit 23' USR1; printf r; while :; do :; done",
                            ],
                        )
                        .await?;
                    ensure!(signalled.stdout(&ctx).await? == b"r");
                    ensure!(signalled.signal(&ctx, 16).await.is_err());
                    signalled.signal(&ctx, 10).await?;
                    ensure!(signalled.wait(&ctx).await? == 23);
                    let pipe = live.spawn(&ctx, ["true"]).await?;
                    ensure!(!pipe.is_terminal() && pipe.resize_window(&ctx, size).await.is_err());
                    ensure!(pipe.wait(&ctx).await? == 0);
                    let script = r#"stty -echo
                        echo "term=$TERM"
                        stty size
                        echo ready
                        read line
                        stty size
                        echo "received=$line" >&2
                        printf 'cellule-console-probe\n' >/dev/console"#;
                    let pty = live
                        .terminal_with(
                            &ctx,
                            ["sh", "-ec", script],
                            Terminal::new(size).term("vt100")?,
                        )
                        .await?;
                    ensure!(pty.is_terminal() && pty.stderr(&ctx).await?.is_empty());
                    let mut bytes = Vec::new();
                    while !bytes.ends_with(b"ready\r\n") {
                        let part = pty.stdout(&ctx).await?;
                        ensure!(!part.is_empty() && bytes.len() + part.len() < 1024);
                        bytes.extend(part);
                    }
                    ensure!(bytes == b"term=vt100\r\n27 90\r\nready\r\n");
                    pty.resize_window(&ctx, WindowSize::new(115, 34)?).await?;
                    pty.write_stdin(&ctx, b"hello\n").await?;
                    bytes.clear();
                    loop {
                        let part = pty.stdout(&ctx).await?;
                        if part.is_empty() {
                            break;
                        }
                        ensure!(bytes.len() + part.len() < 1024);
                        bytes.extend(part);
                    }
                    ensure!(bytes == b"34 115\r\nreceived=hello\r\n");
                    ensure!(pty.wait(&ctx).await? == 0);
                    let (tail, dropped) = console.next_output(&ctx).await?;
                    let marker = b"cellule-console-probe";
                    ensure!(dropped == 0 && tail.windows(marker.len()).any(|w| w == marker));
                    ensure!(console.resize(&ctx, 0, 107).await.is_err());
                    ensure!(console.write_input(&ctx, &[0; 4097]).await.is_err());
                    console.resize(&ctx, 31, 107).await?;
                    // The pinned base image attaches a shell to hvc0. Prove
                    // delivery via a second process so tty echo cannot pass.
                    console
                        .write_input(&ctx, b"printf delivered >/tmp/console-marker\n")
                        .await?;
                    let script = r#"i=0
                        while [ $i -lt 40 ]; do
                            if [ -f /tmp/console-marker ] && [ "$(cat /tmp/console-marker)" = delivered ] &&
                               [ "$(stty size </dev/console)" = '31 107' ]; then exit 0; fi
                            i=$((i+1))
                            sleep 0.05
                        done
                        stty size </dev/console
                        cat /tmp/console-marker
                        exit 1"#;
                    let check = live.spawn(&ctx, ["sh", "-ec", script]).await?;
                    let out = check.stdout(&ctx).await?;
                    let err = check.stderr(&ctx).await?;
                    ensure!(
                        check.wait(&ctx).await? == 0,
                        "console check failed {out:?} {err:?}"
                    );
                    ensure!(!live.quiescent());
                    drop(console);
                    ensure!(live.quiescent());
                    live.abort().await?;
                }
                Some("sdk-connect") => {
                    let live = self
                        .fixture
                        .provider
                        .sandbox(&ctx, "persistent")
                        .await?
                        .session(Duration::from_secs(8))
                        .await?;
                    let process = live
                        .spawn(&ctx, ["timeout", "30", "nc", "-l", "-p", "7071"])
                        .await?;
                    let mut stream = live.connect_tcp(&ctx, 7071).await?;
                    stream.write_all(&ctx, b"first").await?;
                    *self.connection.lock().unwrap() = Some((live, process, stream));
                }
                Some("sdk-continue") => {
                    let (live, process, mut stream) = self
                        .connection
                        .lock()
                        .unwrap()
                        .take()
                        .context("session lost between fetches")?;
                    ensure!(!live.quiescent());
                    stream
                        .write_all(&ctx, b"-second")
                        .await
                        .context("resume guest TCP write")?;
                    let mut data = Vec::new();
                    while data.len() < 12 {
                        let chunk = process
                            .stdout(&ctx)
                            .await
                            .context("read both guest TCP messages from nc")?;
                        ensure!(!chunk.is_empty());
                        data.extend(chunk);
                    }
                    ensure!(data == b"first-second");
                    process
                        .write_stdin(&ctx, b"ack")
                        .await
                        .context("send acknowledgement to nc")?;
                    // Finish both producers explicitly. Do not drop the CONNECT
                    // relay until it delivers the response and the peer's FIN.
                    process.close_stdin(&ctx).await.context("finish nc input")?;
                    let mut ack = Vec::new();
                    while ack.len() < 3 {
                        let chunk = stream
                            .read_chunk(&ctx)
                            .await
                            .context("receive acknowledgement from nc")?;
                        ensure!(!chunk.is_empty());
                        ack.extend(chunk);
                    }
                    ensure!(ack == b"ack");
                    stream
                        .shutdown_write(&ctx)
                        .await
                        .context("half-close guest TCP")?;
                    ensure!(stream.write_all(&ctx, b"late").await.is_err());
                    ensure!(stream
                        .read_chunk(&ctx)
                        .await
                        .context("receive guest TCP EOF")?
                        .is_empty());
                    ensure!(process.wait(&ctx).await.context("reap nc after TCP EOF")? == 0);
                    stream.close();
                    ensure!(live.quiescent());
                    live.abort().await?;
                }
                _ => return Cell::invoke(self.fixture.clone(), ctx, event).await,
            }
            Ok(Output::Http(
                http::Response::from_json(&json!(true))?.into_http(&ctx)?,
            ))
        })
    }
}

// A new transfer must reuse the same Linux process. The helper executable
// has already been unlinked, and its fd is private to the guest.
async fn file_helper_pid(live: &ManagedSession, ctx: &Context) -> Result<Vec<u8>> {
    let script = r#"for exe in /proc/[0-9]*/exe; do
        case "$(readlink "$exe")" in
            /tmp/.cellule.*" (deleted)") echo "$exe";;
        esac
    done"#;
    let p = live.spawn(ctx, ["sh", "-ec", script]).await?;
    let mut out = Vec::new();
    loop {
        let bytes = p.stdout(ctx).await?;
        if bytes.is_empty() {
            break;
        }
        ensure!(out.len() + bytes.len() <= 128);
        out.extend(bytes);
    }
    ensure!(p.wait(ctx).await? == 0);
    Ok(out)
}

async fn session_files(provider: &Unkernel, ctx: &Context, restart: bool) -> Result<()> {
    let path = "/tmp/binary ' $(false)";
    let bytes: Vec<u8> = (0..1 << 20).map(|i| (i ^ (i >> 12)) as u8).collect();
    let mut sandbox = provider.sandbox(ctx, "session-files").await?;
    let timeout = Duration::from_secs(10);
    if !restart {
        let live = sandbox.session(timeout).await?;
        ensure!(live
            .create_shared_file(ctx, "disabled", 4096)
            .await
            .is_err());
        ensure!(live.write_file(ctx, "/", b"").await.is_err());
        ensure!(live.write_file(ctx, "/tmp/../bad", b"").await.is_err());
        ensure!(live
            .write_file(ctx, path, &vec![0; bytes.len() + 1])
            .await
            .is_err());
        ensure!(live.read_file(ctx, path, bytes.len() + 1).await.is_err());
        live.write_file(ctx, path, b"").await?;
        let helper = file_helper_pid(&live, ctx).await?;
        ensure!(
            helper.starts_with(b"/proc/") && helper.iter().filter(|b| **b == b'\n').count() == 1,
            "helper not found"
        );
        ensure!(live.read_file(ctx, path, 0).await?.is_empty());
        live.write_file(ctx, path, &bytes).await?;
        ensure!(live.read_file(ctx, path, bytes.len()).await? == bytes);
        let other = "/tmp/other\nfile";
        let ((), read) = futures_util::future::try_join(
            live.write_file(ctx, other, b"other"),
            live.read_file(ctx, path, bytes.len()),
        )
        .await?;
        ensure!(read == bytes && live.read_file(ctx, other, 5).await? == b"other");
        ensure!(file_helper_pid(&live, ctx).await? == helper);
        ensure!(live.quiescent());
        ensure!(live.commit(ctx).await?.generation() == 1);
        return Ok(());
    }
    ensure!(sandbox.generation() == 1 && sandbox.stat_file(path).await?.mode == 0o600);
    let live = sandbox.session(timeout).await?;
    ensure!(file_helper_pid(&live, ctx).await?.is_empty());
    ensure!(live.read_file(ctx, path, bytes.len()).await? == bytes);
    live.write_file(ctx, path, b"uncommitted").await?;
    ensure!(live.read_file(ctx, path, 2).await.is_err());
    ensure!(live.commit(ctx).await.is_err());
    let mut saved = provider.sandbox(ctx, "session-files").await?;
    ensure!(saved.generation() == 1 && saved.read_file(path, bytes.len()).await? == bytes);
    saved.hibernate().await?;
    for (target, write) in [
        ("/tmp/link", true),
        ("/tmp/link", false),
        ("/tmp", true),
        ("/dev/null", false),
    ] {
        let live = provider
            .sandbox(ctx, "session-files")
            .await?
            .session(timeout)
            .await?;
        let setup = live
            .spawn(
                ctx,
                [
                    "sh",
                    "-ec",
                    "ln -s /tmp/state /tmp/link; echo target >/tmp/state",
                ],
            )
            .await?;
        ensure!(setup.wait(ctx).await? == 0);
        if write {
            ensure!(live.write_file(ctx, target, b"bad").await.is_err());
        } else {
            ensure!(live.read_file(ctx, target, 8).await.is_err());
        }
        ensure!(live.commit(ctx).await.is_err());
    }
    let stale = provider
        .sandbox(ctx, "session-files")
        .await?
        .session(timeout)
        .await?;
    let mut owner = provider.sandbox(ctx, "session-files").await?;
    ensure!(stale.write_file(ctx, path, b"late").await.is_err());
    ensure!(owner.read_file(path, bytes.len()).await? == bytes);
    owner.delete().await
}

pub(super) async fn invoke(provider: &Unkernel, ctx: &Context, phase: &str) -> Result<()> {
    if matches!(phase, "sdk-bytes" | "sdk-bytes-restart") {
        return Box::pin(session_files(provider, ctx, phase == "sdk-bytes-restart")).await;
    }
    let bytes = vec![0, 255, 10, 0];
    let mut sb = provider.sandbox(ctx, "project").await?;
    match phase {
        "sdk-stream" => {
            ensure!(sb.generation() == 0);
            let (tx, mut rx) = tokio::sync::mpsc::channel(1);
            let input = vec![7u8; 96 * 1024];
            let job = shell(r#"printf '%s' "$LABEL" >&2; cat > result; cat result"#)
                .env("LABEL", "test")
                .cwd("/tmp")
                .user("root")
                .stdin(input.clone())
                .max_output_bytes(input.len() + 4)
                .timeout(Duration::from_secs(15))
                .stream_to(tx);
            let collect = async {
                let (mut out, mut err) = (Vec::new(), Vec::new());
                while let Some(chunk) = rx.recv().await {
                    match chunk {
                        OutputChunk::Stdout(data) => out.extend(data),
                        OutputChunk::Stderr(data) => err.extend(data),
                    }
                }
                (out, err)
            };
            let (result, (out, err)) = futures_util::future::join(sb.run(job), collect).await;
            let result = result?;
            ensure!(result.exit_code == 0 && result.stdout.is_empty() && result.stderr.is_empty());
            ensure!(out == input && err == b"test" && sb.generation() == 1);
            ensure!(sb.stat_file("/tmp/result").await?.size == input.len() as u64);
            ensure!(sb
                .list_files("/tmp", 100)
                .await?
                .iter()
                .any(|e| e.name == "result"));
            ensure!(sb.read_file("/tmp/result", input.len()).await? == input);
            ensure!(sb.generation() == 1);
            let upload = sb.write_file("/tmp/a ' b", bytes);
            // File helpers are nested in application handlers on normal
            // Tokio workers. Detect accidental inline storage of a complete
            // backend before polling on the worker stack.
            ensure!(
                std::mem::size_of_val(&upload) <= 4096,
                "oversized sandbox upload future"
            );
            upload.await?;
            ensure!(sb.generation() == 2);
            sb.hibernate().await?;
        }
        "sdk-live-fork" => {
            let parent = provider.sandbox(ctx, "session-parent").await?;
            let mut live = parent.session(Duration::from_secs(20)).await?;
            let setup = r#"echo before >/tmp/state
                VM_MARKER=live-fork sleep 3600 </dev/null >/dev/null 2>&1 &
                echo $! >/tmp/pid"#;
            let task = live.spawn(ctx, ["sh", "-ec", setup]).await?;
            ensure!(live.fork_live(ctx, "session-child").await.is_err());
            task.close_stdin(ctx).await?;
            ensure!(task.wait(ctx).await? == 0);
            ensure!(live.read_file(ctx, "/tmp/state", 7).await? == b"before\n");
            let child = live.fork_live(ctx, "session-child").await?;
            ensure!(file_helper_pid(&live, ctx).await?.is_empty());
            live.write_file(ctx, "/tmp/state", b"private").await?;
            ensure!(live.read_file(ctx, "/tmp/state", 7).await? == b"private");
            ensure!(child.generation() == 1 && !child.resident());
            let change = live
                .spawn(
                    ctx,
                    ["sh", "-ec", "kill $(cat /tmp/pid); echo after >/tmp/state"],
                )
                .await?;
            ensure!(change.wait(ctx).await? == 0);
            ensure!(live.fork_live(ctx, "session-child").await.is_err());
            live.abort().await?;
            let parent = provider.sandbox(ctx, "session-parent").await?;
            ensure!(parent.generation() == 0);
            parent.delete().await?;
        }
        "sdk-live-restart" => {
            let mut child = provider.workspace(ctx, "session-child").await?;
            ensure!(child.generation() == 1);
            let check = r#"pid=$(cat /tmp/pid)
                kill -0 "$pid"
                tr '\000' '\n' <"/proc/$pid/environ" | grep -qx VM_MARKER=live-fork
                cat /tmp/state"#;
            let out = child.run(ctx, shell(check)).await?;
            ensure!(out.exit_code == 0 && out.stdout == b"before\n");
            child.delete(ctx).await?;
        }
        "sdk-batch" => {
            let mut group = provider.sandbox(ctx, "batch").await?;
            ensure!(group.run_parallel(Vec::new()).await.is_err());
            ensure!(group
                .run_parallel(vec![shell("true"), shell("true").gateway()])
                .await
                .is_err());
            // This rendezvous cannot complete if a shared session serializes
            // the two commands or if they run in separate virtual machines.
            let outputs=group.run_parallel(vec![
                shell("touch /tmp/first; while [ ! -e /tmp/second ]; do sleep 0.05; done; echo one").timeout(Duration::from_secs(8)),
                shell("touch /tmp/second; while [ ! -e /tmp/first ]; do sleep 0.05; done; echo two").timeout(Duration::from_secs(8))
            ]).await.context("parallel sandbox rendezvous")?;
            ensure!(
                outputs.len() == 2
                    && outputs[0].stdout == b"one\n"
                    && outputs[1].stdout == b"two\n"
                    && group.generation() == 1
            );
            let failed = group
                .run_parallel(vec![shell("rm /tmp/first"), shell("exit 9")])
                .await?;
            ensure!(
                failed[0].exit_code == 0 && failed[1].exit_code == 9 && group.generation() == 1
            );
            ensure!(group.stat_file("/tmp/first").await?.size == 0);
            let (server, reply) = group
                .run_tcp(
                    shell("printf 'hello' | timeout 8 nc -l -p 7000"),
                    7000,
                    b"payload".to_vec(),
                    5,
                )
                .await
                .context("one-shot TCP exchange")?;
            ensure!(
                server.exit_code == 0 && reply == b"hello" && server.stdout == b"payload",
                "{server:?}"
            );
            ensure!(group.generation() == 2);
            let session = group.session(Duration::from_secs(10)).await?;
            let cat = session
                .spawn(
                    ctx,
                    [
                        "sh",
                        "-ec",
                        "cat > /tmp/session; cat /tmp/session; printf error >&2",
                    ],
                )
                .await?;
            ensure!(!session.quiescent());
            ensure!(!cat.is_terminal() && cat.resize(ctx, 24, 80).await.is_err());
            cat.write_stdin(ctx, b"one").await?;
            cat.write_stdin(ctx, b"two").await?;
            cat.close_stdin(ctx).await?;
            ensure!(cat.stdout(ctx).await? == b"onetwo");
            ensure!(cat.stderr(ctx).await? == b"error");
            ensure!(cat.wait(ctx).await? == 0);
            ensure!(session.terminal(ctx, ["true"], 0, 80).await.is_err());
            let terminal = session
                .terminal(
                    ctx,
                    [
                        "sh",
                        "-ec",
                        "test -t 0; stty -echo; stty size; read line; stty size; echo \"$line\"",
                    ],
                    24,
                    80,
                )
                .await?;
            ensure!(terminal.is_terminal());
            ensure!(terminal.read_terminal(ctx, 0).await.is_err());
            ensure!(terminal.read_terminal(ctx, 65537).await.is_err());
            ensure!(terminal.resize(ctx, 40, 0).await.is_err());
            let mut first = terminal.read_terminal(ctx, 1).await?;
            ensure!(first == b"2");
            ensure!(terminal.read_terminal_into(ctx, &mut []).await.is_err());
            let mut next = [0; 1];
            ensure!(terminal.read_terminal_into(ctx, &mut next).await? == 1 && next == *b"4");
            first.extend(next);
            while first.len() < 7 {
                let chunk = terminal.stdout(ctx).await?;
                ensure!(!chunk.is_empty());
                first.extend(chunk);
            }
            ensure!(first == b"24 80\r\n");
            terminal.resize(ctx, 40, 120).await?;
            terminal.write_stdin(ctx, b"ready\n").await?;
            let mut remaining = Vec::new();
            loop {
                let chunk = terminal.stdout(ctx).await?;
                if chunk.is_empty() {
                    break;
                }
                remaining.extend(chunk);
            }
            ensure!(remaining == b"40 120\r\nready\r\n");
            ensure!(terminal.wait(ctx).await? == 0 && session.quiescent());
            let server = session
                .spawn(
                    ctx,
                    ["sh", "-ec", "printf 'ready' | timeout 8 nc -l -p 7010"],
                )
                .await?;
            let mut stream = session.connect_tcp(ctx, 7010).await?;
            stream
                .write_all(ctx, b"ping")
                .await
                .context("first managed TCP write")?;
            stream
                .write_all(ctx, b"pong")
                .await
                .context("second managed TCP write")?;
            ensure!(stream.read_exact(ctx, 65537).await.is_err());
            let mut response = stream.read_exact(ctx, 2).await?;
            ensure!(response == b"re");
            ensure!(stream.read_into(ctx, &mut []).await.is_err());
            let mut byte = [0; 1];
            ensure!(stream.read_into(ctx, &mut byte).await? == 1 && byte == *b"a");
            response.extend(byte);
            while response.len() < 5 {
                let chunk = stream.read_chunk(ctx).await?;
                ensure!(!chunk.is_empty());
                response.extend(chunk);
            }
            ensure!(response == b"ready");
            stream.close();
            let mut received = Vec::new();
            loop {
                let data = server.stdout(ctx).await?;
                if data.is_empty() {
                    break;
                }
                received.extend(data);
            }
            ensure!(received == b"pingpong" && server.wait(ctx).await? == 0);
            ensure!(session.quiescent());
            let mut ws = session.commit(ctx).await?;
            ensure!(ws.generation() == 3);
            ensure!(ws.run(ctx, shell("cat /tmp/session")).await?.stdout == b"onetwo");
            ws.delete(ctx).await?;
            let session = provider
                .sandbox(ctx, "stale")
                .await?
                .session(Duration::from_secs(5))
                .await?;
            let process = session.terminal(ctx, ["cat"], 24, 80).await?;
            let new_owner = provider.workspace(ctx, "stale").await?;
            ensure!(process.resize(ctx, 40, 120).await.is_err());
            ensure!(process.write_stdin(ctx, b"late").await.is_err());
            drop(process);
            drop(session);
            new_owner.delete(ctx).await?;
        }
        "sdk-duplex" => {
            // Fill the guest's output before it reads any input. Serializing
            // stdin with the drains would deadlock once both windows fill.
            let mut file = provider.sandbox(ctx, "duplex").await?;
            let input: Vec<u8> = (0..393_233).map(|n| (n % 251) as u8).collect();
            let prefix = 256 * 1024;
            let (tx, rx) = tokio::sync::mpsc::channel(1);
            let send = async {
                for chunk in input.chunks(65_537) {
                    tx.send(chunk.to_vec()).await?;
                }
                drop(tx);
                Ok::<_, anyhow::Error>(())
            };
            let job = shell(
                "dd if=/dev/zero bs=4096 count=64 2>/dev/null; cat >&2; echo saved >/tmp/mark",
            )
            .stdin_stream(input.len(), rx)?
            .max_output_bytes(prefix + input.len())
            .timeout(Duration::from_secs(15));
            let (out, ()) = futures_util::future::try_join(file.run(job), send).await?;
            ensure!(out.exit_code == 0 && out.stderr == input);
            ensure!(out.stdout.len() == prefix && out.stdout.iter().all(|b| *b == 0));
            ensure!(file.generation() == 1);

            // Cancel a blocked input producer after the guest has started.
            // The failed attempt must not commit changes or retain a pipe.
            let (tx, rx) = tokio::sync::mpsc::channel(1);
            let job = shell("rm /tmp/mark; cat >/dev/null")
                .stdin_stream(1, rx)?
                .timeout(Duration::from_millis(100));
            let error = file.run(job).await.unwrap_err();
            ensure!(error.is::<CommandTimeout>(), "{error:#}");
            ensure!(tx.is_closed() && file.generation() == 1);
            ensure!(file.read_file("/tmp/mark", 6).await? == b"saved\n");

            let (tx, rx) = tokio::sync::mpsc::channel(1);
            drop(rx);
            ensure!(file.read_file_stream("/tmp/mark", 6, tx).await.is_err());
            ensure!(file.generation() == 1);

            // A new claim retires the VM even if the command already exited
            // and only the caller's open stdin channel keeps the job pending.
            let (input, source) = tokio::sync::mpsc::channel(1);
            let (output, mut sink) = tokio::sync::mpsc::channel(1);
            let job = shell("rm /tmp/mark; printf ready")
                .stdin_stream(1, source)?
                .stream_to(output)
                .timeout(Duration::from_secs(5));
            let reclaim = async {
                ensure!(sink.recv().await == Some(OutputChunk::Stdout(b"ready".to_vec())));
                provider.sandbox(ctx, "duplex").await
            };
            let (result, owner) = futures_util::future::join(file.run(job), reclaim).await;
            let mut owner = owner?;
            let error = result.unwrap_err();
            let cancelled = error
                .downcast_ref::<cellule_container::Cancelled>()
                .context("retired guest left stdin blocked")?;
            ensure!(!cancelled.before_dispatch());
            ensure!(input.is_closed() && owner.generation() == 1);
            ensure!(owner.read_file("/tmp/mark", 6).await? == b"saved\n");
            owner.delete().await?;
        }
        "sdk-file" => {
            let mut file = provider.sandbox(ctx, "transfer").await?;
            let path = "/tmp/binary file";
            let length = 2 * 1024 * 1024;
            let (tx, rx) = tokio::sync::mpsc::channel(1);
            let send = async move {
                for n in 0..32u8 {
                    tx.send(vec![n; 65536]).await?;
                }
                Ok::<_, anyhow::Error>(())
            };
            futures_util::future::try_join(file.write_file_stream(path, length, rx), send).await?;
            ensure!(file.generation() == 1);
            file.hibernate().await?;
            let (tx, rx) = tokio::sync::mpsc::channel(1);
            tx.send(vec![1]).await?;
            drop(tx);
            ensure!(file.write_file_stream(path, 2, rx).await.is_err());
            ensure!(file.generation() == 1);
            let (tx, mut rx) = tokio::sync::mpsc::channel(1);
            let collect = async move {
                let mut at = 0usize;
                while let Some(chunk) = rx.recv().await {
                    for byte in chunk {
                        ensure!(usize::from(byte) == at / 65536);
                        at += 1;
                    }
                }
                ensure!(at == length);
                Ok::<_, anyhow::Error>(())
            };
            futures_util::future::try_join(file.read_file_stream(path, length, tx), collect)
                .await?;
            ensure!(file.generation() == 1);
            // Buffered writes must truncate in place, reset permissions,
            // reject non-regular targets and publish only on success.
            let setup = file
                .run(shell(
                    "echo old >/tmp/item; chmod 644 /tmp/item; ln -s item /tmp/link",
                ))
                .await?;
            ensure!(setup.exit_code == 0 && file.generation() == 2);
            for bad in ["/", "/tmp", "/tmp/link", "/missing/item"] {
                ensure!(file.write_file(bad, b"bad").await.is_err());
                ensure!(file.generation() == 2);
            }
            ensure!(file.read_file("/tmp/link", 4).await.is_err());
            ensure!(file.read_file("/tmp/item", 4).await? == b"old\n");
            file.write_file("/tmp/item", b"").await?;
            ensure!(file.generation() == 3 && file.stat_file("/tmp/item").await?.mode == 0o600);
            ensure!(file.read_file("/tmp/item", 0).await?.is_empty());
            let payload: Vec<_> = (0..65553).map(|n| (n ^ (n >> 8)) as u8).collect();
            file.write_file("/tmp/item", payload.clone()).await?;
            ensure!(file.generation() == 4);
            file.hibernate().await?;
            ensure!(file.read_file("/tmp/item", payload.len()).await? == payload);
            file.delete().await?;
        }
        "sdk-errors" => {
            ensure!(sb.read_file("/tmp/a ' b", 3).await.is_err());
            ensure!(sb.write_file("/tmp/../oops", bytes).await.is_err());
            let (tx, rx) = tokio::sync::mpsc::channel(1);
            drop(rx);
            ensure!(sb
                .run(shell("rm /tmp/result; echo fail").stream_to(tx))
                .await
                .is_err());
            let (tx, _rx) = tokio::sync::mpsc::channel(4);
            let overflow = sb
                .run(
                    shell("printf abc; printf def >&2")
                        .stream_to(tx)
                        .max_output_bytes(5),
                )
                .await
                .unwrap_err();
            ensure!(
                overflow.to_string().contains("guest output exceeds limit"),
                "{overflow:#}"
            );
            let error = sb
                .run(shell("rm /tmp/result; sleep 10").timeout(Duration::from_millis(100)))
                .await
                .unwrap_err();
            ensure!(error.is::<CommandTimeout>(), "{error:#}");
            ensure!(provider.active_guests() == 0 && sb.generation() == 2);
            ensure!(sb.stat_file("/tmp/result").await?.size == 96 * 1024);
            let replacement = provider.sandbox(ctx, "project").await?;
            ensure!(replacement.generation() == 2);
            ensure!(sb
                .read_file("/tmp/result", 1)
                .await
                .unwrap_err()
                .is::<WorkspaceFenced>());
        }
        "sdk-restart" => {
            ensure!(sb.generation() == 2 && sb.read_file("/tmp/a ' b", 4).await? == bytes);
            let mut other = sb.fork("experiment").await?;
            other.write_file("/tmp/a ' b", b"fork").await?;
            ensure!(other.read_file("/tmp/a ' b", 4).await? == b"fork");
            other.delete().await?;
            ensure!(sb.read_file("/tmp/a ' b", 4).await? == bytes);
            sb.delete().await?;
        }
        "sdk-disposable" => {
            let job = Job::new(["cat"]).stdin(bytes.clone());
            let first = provider.run_once(ctx, "pipe", job.clone()).await?;
            ensure!(matches!(first, JobState::Completed(ref o) if o.stdout == bytes));
            ensure!(provider
                .run_once(ctx, "pipe", job.clone().stdin("changed"))
                .await
                .is_err());
            ensure!(provider
                .run_once(ctx, "pipe", job.clone().timeout(Duration::from_secs(2)))
                .await
                .is_err());
            let (tx, mut rx) = tokio::sync::mpsc::channel(2);
            ensure!(provider
                .run_once(ctx, "stream", job.clone().stream_to(tx.clone()))
                .await
                .is_err());
            let template = provider.prepare(ctx, shell("true")).await?;
            let result = provider
                .run_prepared(ctx, &template, job.stream_to(tx))
                .await?;
            ensure!(result.exit_code == 0 && rx.recv().await == Some(OutputChunk::Stdout(bytes)));
            sb.delete().await?;
        }
        _ => anyhow::bail!("unknown SDK phase"),
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the pinned unkernel kernel"]
async fn sandbox_sdk_end_to_end() -> Result<()> {
    let image = image()?;
    let directory = tempfile::tempdir()?;
    for phases in [
        &[
            "sdk-stream",
            "sdk-errors",
            "sdk-duplex",
            "sdk-file",
            "sdk-bytes",
            "sdk-live-fork",
            "sdk-batch",
            "sdk-terminal",
            "sdk-connect",
            "sdk-continue",
        ][..],
        &[
            "sdk-live-restart",
            "sdk-bytes-restart",
            "sdk-restart",
            "sdk-disposable",
            "sdk-console-readonly",
        ],
    ] {
        let mut config = provider_config(image.clone(), Duration::from_secs(15))?;
        if phases.contains(&"sdk-terminal") {
            config = config.allow_interactive_console()?;
        }
        let provider = Unkernel::new(config);
        let fixture = Fixture {
            provider: provider.clone(),
            held: Arc::default(),
        };
        let (node, address) = native::start_configured(
            directory.path(),
            Arc::new(Sdk(Arc::new(fixture))),
            |config, _, _| {
                config.runtime.handler_budget = Duration::from_secs(60);
                config.actor.core.operation_deadline_ms = Some(70_000);
            },
        )
        .await?;
        let result = async {
            for phase in phases {
                step(&address, phase).await?;
            }
            Ok::<_, anyhow::Error>(())
        }
        .await;
        let shutdown = close(node).await;
        result?;
        shutdown?;
        ensure!(provider.active_guests() == 0);
    }
    Ok(())
}
