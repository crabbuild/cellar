// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Keep a listener in use while the system cannot give it a connection.
use super::HttpSurface;
use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::time::Duration;
use tokio::net::TcpStream;

/// Retry a failed accept quickly enough to keep peer and health traffic
/// available, then reduce repeated error work while the listener is unavailable.
pub(super) const RETRY_INITIAL: Duration = Duration::from_millis(10);
pub(super) const RETRY_MAX: Duration = Duration::from_secs(1);

/// Accepts through temporary failures. A node without a free file descriptor
/// still serves its cells, and each connection that ends makes room for one.
pub(super) struct Acceptor {
    surface: HttpSurface,
    delay: Duration,
    /// Kept here because the driver drops its wait whenever other work arrives.
    resume_ms: u64,
}

impl Acceptor {
    pub(super) fn new(surface: HttpSurface) -> Self {
        Self {
            surface,
            delay: RETRY_INITIAL,
            resume_ms: 0,
        }
    }

    /// Wait for the next connection. Only a listener that can never accept
    /// again returns an error.
    pub(super) async fn accept<F>(&mut self, accept: impl Fn() -> F) -> io::Result<TcpStream>
    where
        F: Future<Output = io::Result<(TcpStream, SocketAddr)>>,
    {
        loop {
            let pause_ms = self.resume_ms.saturating_sub(crate::asyncrt::mono_ms());
            if pause_ms > 0 {
                crate::asyncrt::sleep(Duration::from_millis(pause_ms)).await;
            }
            match accept().await {
                Ok((stream, _)) => {
                    self.delay = RETRY_INITIAL;
                    return Ok(stream);
                }
                // This client gave up while it waited. The next one is not at fault.
                Err(error) if error.kind() == io::ErrorKind::ConnectionAborted => {}
                Err(error) if is_final(&error) => return Err(error),
                Err(error) => {
                    tracing::warn!(
                        event = "accept_failed",
                        surface = self.surface.name(),
                        retry_ms = self.delay.as_millis(),
                        %error,
                        "could not accept {} connection; retrying",
                        self.surface.name()
                    );
                    let delay_ms = self.delay.as_millis() as u64;
                    self.resume_ms = crate::asyncrt::mono_ms().saturating_add(delay_ms);
                    self.delay = self.delay.saturating_mul(2).min(RETRY_MAX);
                }
            }
        }
    }
}

/// Whether the listener itself is unusable. An error without a system code
/// comes from an executor that is shutting down.
fn is_final(error: &io::Error) -> bool {
    #[cfg(unix)]
    const UNUSABLE: &[i32] = &[libc::EBADF, libc::EFAULT, libc::EINVAL, libc::ENOTSOCK];
    #[cfg(not(unix))]
    const UNUSABLE: &[i32] = &[];
    let code = error.raw_os_error();
    code.is_none_or(|code| UNUSABLE.contains(&code))
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::cell::Cell;

    #[tokio::test]
    async fn a_lack_of_files_pauses_a_listener_and_a_broken_one_ends() -> anyhow::Result<()> {
        let domain = crate::asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
        let result = domain
            .run(async {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
                let address = listener.local_addr()?;
                let failures = Cell::new(0);
                let accept = || {
                    failures.set(failures.get() + 1);
                    let code = match failures.get() {
                        1 => Some(libc::ECONNABORTED),
                        2 => Some(libc::EMFILE),
                        3 => Some(libc::ENFILE),
                        5 => Some(libc::EBADF),
                        _ => None,
                    };
                    let listener = &listener;
                    async move {
                        match code {
                            Some(code) => Err(io::Error::from_raw_os_error(code)),
                            None => listener.accept().await,
                        }
                    }
                };
                let mut acceptor = Acceptor::new(HttpSurface::Internal);
                // Other work that arrives ends a wait, but not the pause.
                for _ in 0..3 {
                    let wait = acceptor.accept(accept);
                    let wait = crate::asyncrt::timeout(Duration::ZERO, wait).await;
                    assert!(wait.is_err());
                    assert_eq!(failures.get(), 2);
                    assert!(acceptor.resume_ms > 0);
                    acceptor.resume_ms = crate::asyncrt::mono_ms() + 60_000;
                }
                acceptor.resume_ms = 0;
                let started = crate::asyncrt::mono_ms();
                let client = tokio::net::TcpStream::connect(address).await?;
                let stream = acceptor.accept(accept).await?;
                assert_eq!(stream.peer_addr()?, client.local_addr()?);
                assert_eq!(failures.get(), 4);
                // The second failure in a row pauses for longer, and then no more.
                assert!(crate::asyncrt::mono_ms() - started >= 20);
                assert_eq!(acceptor.delay, RETRY_INITIAL);
                let ended = acceptor.accept(accept).await.unwrap_err();
                assert_eq!(ended.raw_os_error(), Some(libc::EBADF));
                Ok::<_, anyhow::Error>(())
            })
            .await;
        domain.shutdown().await;
        result?
    }
}
