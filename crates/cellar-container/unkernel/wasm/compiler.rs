// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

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
        rayon::ThreadPoolBuilder::new()
            .num_threads(self.0)
            .thread_name(|i| format!("linux-compile-{i}"))
            .build_scoped(|worker| worker.run(), |pool| pool.install(compile))
            .context("start Linux kernel compiler workers")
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
