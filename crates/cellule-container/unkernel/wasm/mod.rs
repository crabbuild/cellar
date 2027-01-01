// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

mod block;
mod cache;
mod compact;
mod compiler;
mod console;
pub(super) use console::Subscription;
mod cow;
mod cpu;
mod dirty;
mod disk;
pub(super) use disk::{Disk, Profile, MAX_VOLUME_MIB};
mod egress;
pub(super) mod files;
mod host;
#[cfg(feature = "unkernel-hvf")]
mod hvf;
mod idle;
mod input;
pub(super) use input::Input;
mod jit;
pub use jit::GuestJitStats;
mod jit_cache;
mod jit_dispatch;
mod jit_region;
mod jit_stubs;
mod kernel;
#[cfg(feature = "unkernel-kvm")]
mod kvm;
#[cfg(target_os = "linux")]
mod memfd;
mod memory;
pub(super) use memory::Memory;
mod port;
mod ram;
mod rewrite;
mod session_files;
pub(super) use session_files::SessionFiles;
mod share;
mod share_index;
mod shm;
pub(super) use shm::Access as SharedFile;
mod tree;
mod tty;
mod vsock;
mod wasi;
pub use wasi::WasiProgram;

use super::{
    governor::{Account, Cpu, Worker},
    workspace::Base,
    Config,
};
use crate::{values::field, Operation, Validation};
use anyhow::{Context as _, Result};
use base64::{engine::general_purpose::STANDARD, Engine as _};
pub use block::Distro;
use cellule::asyncrt;
pub use kernel::Image;
use serde_json::{json, Value};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, OnceLock},
};
use tokio::sync::{oneshot, watch, Semaphore};
use tokio_util::sync::CancellationToken;
use tty::Env;
pub(super) use tty::Process;
pub(super) use vsock::{Stream as TcpStream, MAX_VSOCK_PAYLOAD, VSOCK_HEADER};

#[derive(Clone, Default)]
pub(super) struct Boot {
    pub wasi: bool,
    pub disk: Option<Disk>,
    pub input: Option<Input>,
    pub network: Option<super::Network>,
    pub restore: Option<Arc<Checkpoint>>,
    pub prepared: bool,
}

pub(super) struct Checkpoint {
    pub(super) memory: Memory,
    pub(super) template_charge: Option<super::template_memory::Charge>,
    pub(super) monotonic: u64,
    pub(super) cid: u32,
    pub(super) max: usize,
}

struct Interrupt {
    client: vsock::Client,
    image: Arc<Image>,
    stop: CancellationToken,
}

impl Drop for Interrupt {
    fn drop(&mut self) {
        self.stop.cancel();
        // Epoch interruption only reaches executing Wasm. Wake host I/O too.
        self.client.stop();
        self.image.interrupt();
    }
}

struct Handle {
    session: u64,
    process: Arc<Process>,
    _permit: tokio::sync::OwnedSemaphorePermit,
}

impl Drop for Handle {
    fn drop(&mut self) {
        // Wake pending readers and waiters before giving the slot back.
        self.process.release();
    }
}

pub(super) struct Guest {
    console: console::Console,
    cpu: Option<Arc<Cpu>>,
    idle: Arc<idle::Idle>,
    base: std::sync::Weak<Mutex<Option<Arc<Base>>>>,
    client: vsock::Client,
    verify_root: bool,
    cpus: u32,
    prepared: bool,
    env: OnceLock<Env>,
    main: OnceLock<Arc<Process>>,
    started: Mutex<Option<oneshot::Sender<Arc<Process>>>>,
    handles: Mutex<HashMap<String, Handle>>,
    capacity: Arc<Semaphore>,
    pending: Semaphore,
    shared_files: Option<tokio::sync::Mutex<()>>,
}

// With a broken distro image the initramfs may fall back to a base shell.
// Verify the expected root before accepting a command on either boot path.
const ROOT_CHECK: &str =
    "test ! -L /run/kw-lower && /run/kw-lower/bin/busybox grep -q '^dev=/dev/wda$' /run/kw-base";

impl Guest {
    pub fn boot(
        config: &Config,
        image: Arc<Image>,
        account: Option<Account>,
        boot: Boot,
        stop: CancellationToken,
        exit: watch::Sender<Option<i64>>,
    ) -> Result<Self> {
        let (client, mut bus) = vsock::Bus::new();
        let shared_files = image.shared_files.then(|| {
            bus.shm = Some(Box::default());
            tokio::sync::Mutex::new(())
        });
        let console = bus.console.clone();
        if let Some(input) = boot.input.clone() {
            bus.mount(input);
        }
        let (started, main) = oneshot::channel::<Arc<Process>>();
        let lifetime = config.lifetime;
        let mib = config.memory_mib;
        let cpus = image.virtual_cpus();
        anyhow::ensure!(
            (!image.hardware() || boot.disk.is_none())
                && (image.checkpoints() || (boot.restore.is_none() && !boot.prepared)),
            "unsupported hardware disk or checkpoint mode"
        );
        #[cfg(feature = "unkernel-hvf")]
        let slot = (image.hardware() && !image.is_kvm())
            .then(hvf::reserve)
            .transpose()?;
        #[cfg(feature = "unkernel-hvf")]
        let reserved_mib = if slot.is_some() {
            mib.checked_add(hvf::SHADOW_MIB).context(Validation)?
        } else {
            mib
        };
        #[cfg(not(feature = "unkernel-hvf"))]
        let reserved_mib = mib;
        #[cfg(feature = "unkernel-kvm")]
        let reserved_mib = reserved_mib
            .checked_add(u32::from(image.is_kvm()))
            .context(Validation)?;
        let reserved_mib = reserved_mib
            .checked_add(if boot.wasi { wasi::RESERVED_MIB } else { 0 })
            .context(Validation)?;
        let lease = account.map(|a| a.admit(reserved_mib, cpus)).transpose()?;
        // Own the interrupt before scheduling either task. Dropping an unpolled
        // supervisor during domain shutdown must also stop a busy kernel.
        // Only the supervisor forwards a requested stop to the vCPUs. If
        // they observe the request directly, the worker can finish between
        // polls of the stop and join futures and look like a lost guest.
        let token = CancellationToken::new();
        let interrupt = Interrupt {
            client: client.clone(),
            image: image.clone(),
            stop: token.clone(),
        };
        let prepared = boot.prepared;
        let verify_root = image.root_id() != "base";
        let idle = Arc::new(idle::Idle::new());
        let timer = idle.clone();
        let workers = cpu::Workers::default();
        let secondaries = workers.clone();
        let cpu = lease.as_deref().and_then(Cpu::new);
        let meter = Worker::new(lease.clone(), cpu.clone());
        let ticker = cpu.as_ref().map(|_| image.clone());
        let mut worker = asyncrt::try_blocking(move || {
            // A cancelled supervisor can disappear before the CPU has retired.
            // Release the process slot on the CPU thread after VM teardown.
            #[cfg(feature = "unkernel-hvf")]
            let _slot = slot;
            image.boot(mib, token, bus, boot, secondaries, meter)
        })?;
        let cache = Arc::new(Mutex::new(None));
        let base = Arc::downgrade(&cache);
        asyncrt::try_spawn(async move {
            // Tie cached checkpoint memory to the actual VM lifetime. A
            // handle can outlive pressure eviction or automatic hibernation.
            // Epochs only request a sample. Other guests sharing the engine
            // decide independently whether they have exhausted their budget.
            let tick = async {
                if let Some(image) = ticker {
                    loop {
                        asyncrt::sleep(std::time::Duration::from_millis(5)).await;
                        image.interrupt();
                    }
                }
                std::future::pending::<()>().await
            };
            let wait = async { main.await?.wait().await };
            let code = asyncrt::select_biased! {
                "retirement and expiry take priority over guest traffic";
                _ = stop.cancelled() => 137,
                // An independent CPU failure must still interrupt all peers.
                _ = interrupt.stop.cancelled() => -1,
                _ = asyncrt::sleep(lifetime) => 137,
                _ = timer.expired() => 137,
                _ = tick => 137,
                code = wait => code.unwrap_or(-1),
                _ = &mut worker => {
                    drop(interrupt);
                    workers.join().await;
                    drop((cache, lease));
                    exit.send_replace(Some(-1));
                    return;
                },
            };
            drop(interrupt);
            // Join before freeing the slot, even after an observed normal exit.
            let primary = worker.await.is_ok();
            let joined = workers.join().await;
            drop((cache, lease));
            if joined && primary {
                exit.send_replace(Some(code));
            }
        })?
        .detach();
        Ok(Self {
            console,
            cpu,
            base,
            idle,
            client,
            verify_root,
            cpus,
            prepared,
            env: OnceLock::new(),
            main: OnceLock::new(),
            started: Mutex::new(Some(started)),
            handles: Mutex::default(),
            capacity: Arc::new(Semaphore::new(32)),
            pending: Semaphore::new(64),
            shared_files,
        })
    }

    pub(super) fn observe_console(&self) -> Result<Subscription> {
        self.console.subscribe()
    }

    pub(super) async fn open_process(&self, options: &Value) -> Result<Process> {
        Process::spawn(
            &self.client,
            self.env.get().context("guest not started")?,
            options,
            false,
        )
        .await
    }

    pub(super) async fn command_output(
        &self,
        options: &Value,
        limit: usize,
    ) -> Result<cellule::sdk::containers::ExecOutput> {
        let _pending = self.pending.try_acquire().context("guest busy")?;
        let env = self.env.get().context("guest not started")?;
        let (stdout, stderr, exit_code) =
            tty::output(&self.client, env, options, &[], limit).await?;
        Ok(cellule::sdk::containers::ExecOutput {
            stdout,
            stderr,
            exit_code,
        })
    }

    // A private job can drive stdin, stdout, stderr and wait concurrently.
    // Reserve those four operations and one process for the whole command.
    pub(super) fn reserve_pipes(
        &self,
    ) -> Result<(
        tokio::sync::SemaphorePermit<'_>,
        tokio::sync::SemaphorePermit<'_>,
    )> {
        let pending = self.pending.try_acquire_many(4).context("guest busy")?;
        Ok((pending, self.capacity.try_acquire().context(Validation)?))
    }

    pub(super) fn check_cpu(&self) -> Result<()> {
        if let Some(cpu) = &self.cpu {
            cpu.check()?;
        }
        Ok(())
    }

    pub(super) fn park(&self, timeout: std::time::Duration, base: Option<Arc<Base>>) {
        if let Some(slot) = self.base.upgrade() {
            *slot.lock().unwrap() = base;
        }
        self.idle.park(timeout);
    }

    pub(super) fn resident_base(&self) -> Option<Arc<Base>> {
        self.base.upgrade()?.lock().unwrap().clone()
    }

    pub(super) fn acquire(&self) -> bool {
        self.idle.acquire()
    }

    pub(super) fn reclaim(&self) -> bool {
        self.idle.retire()
    }

    async fn initialize_clone(&self) -> Result<()> {
        use rand::RngCore;
        let mut random = [0u8; 48];
        asyncrt::rng("unkernel.template").try_fill_bytes(&mut random)?;
        let name = format!("cellule-{}", hex::encode(&random[..16]));
        let shell = if self.verify_root {
            "/run/kw-lower/bin/busybox"
        } else {
            "/bin/busybox"
        };

        // Feed ash a single script through stdin. Only host-generated
        // hex and fixed commands enter it. Keep the 32-byte seed off argv
        // and use builtins for both writes, without a second exec or a
        // byte-at-a-time shell read. This cannot reset user-space PRNGs.
        let mut script = String::new();
        if self.verify_root {
            script.push_str(ROOT_CHECK);
            script.push_str(" || exit 90\n");
        }
        let seed = hex::encode(&random[16..]);
        script.push_str(&format!(
            "PATH=/dev/null\necho {name} > /proc/sys/kernel/hostname\necho {seed} > /dev/urandom\necho ready\n"
        ));
        let opts = json!({"cmd":[shell,"sh","-es"]});
        let (out, _, status) =
            tty::output(&self.client, &Env::new(), &opts, script.as_bytes(), 4096).await?;
        anyhow::ensure!(status != 90, "configured root failed to boot");
        // EOF alone can terminate sh -s successfully after a short input.
        anyhow::ensure!(
            status == 0 && out == b"ready\n",
            "failed to initialize cloned guest"
        );
        Ok(())
    }

    pub(super) async fn checkpoint(&self) -> Result<Checkpoint> {
        let result = self.client.checkpoint(self.cpus).await;
        self.check_cpu()?;
        result
    }

    pub fn retire(&self, session: u64) {
        self.handles
            .lock()
            .unwrap()
            .retain(|_, h| h.session != session);
    }

    pub async fn call(
        &self,
        id: String,
        op: Operation,
        session: u64,
        input: Value,
        limit: usize,
    ) -> Result<Value> {
        use Operation::*;
        let _admission = self.pending.try_acquire().context("guest busy")?;
        let opts = &input["options"];
        let number = |key: &str| input[key].as_u64().context("missing integer");
        if op == Start {
            if self.verify_root && !self.prepared {
                let opts = json!({"cmd":["/run/kw-lower/bin/busybox","sh","-ec",ROOT_CHECK]});
                let (_, _, status) =
                    tty::output(&self.client, &Env::new(), &opts, &[], 4096).await?;
                anyhow::ensure!(status == 0, "configured root failed to boot");
            }
            if self.cpus > 1 {
                // Linux can continue booting with fewer CPUs after a secondary
                // fails. Only admit a guest matching its checkpoint profile.
                let busybox = if self.verify_root {
                    "/run/kw-lower/bin/busybox"
                } else {
                    "/bin/busybox"
                };
                let probe = json!({"cmd":[busybox, "cat", "/sys/devices/system/cpu/online"]});
                let (online, _, status) =
                    tty::output(&self.client, &Env::new(), &probe, &[], 4096).await?;
                anyhow::ensure!(
                    status == 0 && online == format!("0-{}\n", self.cpus - 1).as_bytes(),
                    "Linux CPU profile mismatch"
                );
            }
            if self.prepared {
                // Template setup, clones and workspaces own their lifetimes.
                // Leave the entrypoint channel pending and seed each guest
                // before running user code, including on a cold boot.
                self.initialize_clone().await?;
                self.env
                    .set(tty::env(opts)?)
                    .map_err(|_| anyhow::anyhow!("already started"))?;
                return Ok(Value::Null);
            }
            let args = opts["entrypoint"]
                .as_array()
                .cloned()
                .unwrap_or_else(|| vec![json!("sleep"), json!("infinity")]);
            let env = tty::env(opts)?;
            let main =
                Arc::new(Process::spawn(&self.client, &env, &json!({"cmd":args}), true).await?);
            self.env
                .set(env)
                .map_err(|_| anyhow::anyhow!("already started"))?;
            self.main
                .set(main.clone())
                .map_err(|_| anyhow::anyhow!("already started"))?;
            self.started
                .lock()
                .unwrap()
                .take()
                .context("already started")?
                .send(main)
                .map_err(|_| anyhow::anyhow!("kernel stopped"))?;
            return Ok(Value::Null);
        }
        let env = self.env.get().context("guest not started")?;
        match op {
            Signal => {
                self.main
                    .get()
                    .context("guest not started")?
                    .signal(number("signal")?)
                    .await?
            }
            ExecOutput => {
                let (out, err, code) =
                    tty::output(&self.client, env, opts, &[], number("max_bytes")? as usize)
                        .await?;
                return Ok(crate::values::exec_output(code, out, err));
            }
            ReadFile | WriteFile | ListFiles | StatFile => {
                return files::execute(self, op, &input, limit).await
            }
            WaitPort => {
                port::wait(&self.client, number("port")? as u16, number("timeout_ms")?).await?
            }
            Fetch | FetchStream => {
                return port::fetch(&self.client, number("port")? as u16, &input, limit).await
            }
            Exec => {
                let permit = self
                    .capacity
                    .clone()
                    .try_acquire_owned()
                    .context(Validation)?;
                let process = Arc::new(Process::spawn(&self.client, env, opts, false).await?);
                self.handles.lock().unwrap().insert(
                    id.clone(),
                    Handle {
                        session,
                        process,
                        _permit: permit,
                    },
                );
                return Ok(Value::String(id));
            }
            _ => {
                let key = field(&input, "id")?;
                let process = self
                    .handles
                    .lock()
                    .unwrap()
                    .get(key)
                    .filter(|h| h.session == session)
                    .map(|h| h.process.clone())
                    .context(Validation)?;
                match op {
                    ExecInfo => return Ok(json!({"pid":process.pid,"is_pty":process.tty})),
                    ReadStdout | ReadStderr => {
                        return Ok(Value::String(
                            STANDARD.encode(process.read_pipe(op == ReadStderr, limit).await?),
                        ))
                    }
                    WriteStdin => {
                        process
                            .write(&STANDARD.decode(field(&input, "data")?)?)
                            .await?
                    }
                    CloseStdin => process.close().await?,
                    WaitExec => return Ok(json!(process.wait().await?)),
                    KillExec => process.signal(number("signal")?).await?,
                    ResizeExec => process.resize(&input).await?,
                    Release => {
                        self.handles.lock().unwrap().remove(key);
                    }
                    _ => anyhow::bail!("invalid unkernel operation"),
                }
            }
        }
        Ok(Value::Null)
    }
}
