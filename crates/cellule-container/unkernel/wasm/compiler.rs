// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Bound Cranelift parallelism at synchronous host setup. Wasmtime uses
//! Rayon for parallel function compilation. A scoped pool keeps those jobs
//! local and joins its workers before guest scheduling begins.
use anyhow::{ensure, Context as _, Result};

pub(super) struct CompilerPool(usize);

impl CompilerPool {
    pub(super) fn new(threads: usize) -> Result<Self> {
        ensure!(
            (2..=16).contains(&threads),
            "parallel kernel compilation requires 2–16 compiler threads"
        );
        Ok(Self(threads))
    }

    pub(super) fn compile<T: Send>(self, compile: impl FnOnce() -> T + Send) -> Result<T> {
        // An implicit scope join can finish before thread-local destructors.
        // Join each OS thread explicitly so its compiler scratch is gone
        // before returning, including after a partial pool startup failure.
        #[cfg(all(target_os = "linux", target_env = "gnu"))]
        let before = cellule::memory::libc_malloc_stats();
        let result = std::thread::scope(|scope| {
            let mut workers = Vec::with_capacity(self.0);
            let pool = rayon::ThreadPoolBuilder::new()
                .num_threads(self.0)
                .spawn_handler(|worker| {
                    let thread = std::thread::Builder::new()
                        .name(format!("linux-compile-{}", worker.index()))
                        .spawn_scoped(scope, move || worker.run())?;
                    workers.push(thread);
                    Ok(())
                })
                .build()
                .context("start Linux kernel compiler workers");
            // Drop the pool before joining. A panic resumes only after the
            // workers have exited, with no further access to compiler state.
            let output = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
                pool.map(|pool| pool.install(compile))
            }));
            let mut failed = false;
            for worker in workers {
                failed |= worker.join().is_err();
            }
            let result = output.unwrap_or_else(|panic| std::panic::resume_unwind(panic));
            ensure!(!failed, "Linux kernel compiler worker panicked");
            result
        });
        // The compiler can leave large free chunks in the workers' glibc
        // arenas. Return them before allocating guest RAM. Only pay for a
        // process-wide trim after substantial growth during this setup,
        // never when compiling an individual guest translation. The node's
        // timed pressure sampler needs a domain, which may not exist yet.
        #[cfg(all(target_os = "linux", target_env = "gnu"))]
        if let (Some(start), Some(end)) = (before, cellule::memory::libc_malloc_stats()) {
            if end.free_bytes.saturating_sub(start.free_bytes) >= 32 << 20 {
                // SAFETY: glibc only releases free pages from its own arenas.
                unsafe {
                    libc::malloc_trim(0);
                }
            }
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn local_workers_are_joined_even_when_compilation_fails() -> Result<()> {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;

        struct OnExit(Arc<AtomicUsize>);

        impl Drop for OnExit {
            fn drop(&mut self) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }
        thread_local! {
            static EXIT: std::cell::OnceCell<OnExit> = const { std::cell::OnceCell::new() };
        }
        let exits = Arc::new(AtomicUsize::new(0));
        for count in [2, 3] {
            let result = CompilerPool::new(count)?.compile(|| {
                let workers = rayon::broadcast(|ctx| {
                    EXIT.with(|slot| assert!(slot.set(OnExit(exits.clone())).is_ok()));
                    ctx.index()
                });
                assert_eq!(workers, (0..count).collect::<Vec<_>>());
                Err::<(), _>("compile error")
            })?;
            assert_eq!(result, Err("compile error"));
            assert_eq!(exits.swap(0, Ordering::SeqCst), count);
        }
        Ok(())
    }

    #[test]
    fn compiler_limits_are_checked_before_host_setup() {
        for n in [0, 1, 17, usize::MAX] {
            assert!(CompilerPool::new(n).is_err());
        }
        assert!(CompilerPool::new(16).is_ok());
    }
}
