// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! One exchange per verified assignment. The application capability binds
//! the service, descriptor and protocol. TLS supplies the caller identity.
use super::{
    super::{envelope, DecodeReservation, Prepared},
    *,
};
use crate::engine_api::RpcData;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

const MAGIC: &[u8; 4] = b"CSR1";
const METHOD_LIMIT: usize = 256;
const CALL_LIMIT: Duration = Duration::from_secs(60);

async fn receive(stream: &mut (impl AsyncRead + Unpin), limit: usize) -> std::io::Result<RpcData> {
    let size = stream.read_u32().await? as usize;
    if size == 0 || size > limit {
        return Err(std::io::ErrorKind::InvalidData.into());
    }
    let mut body = vec![0; size];
    stream.read_exact(&mut body).await?;
    Ok(RpcData::Structured(body.into()))
}

async fn send(stream: &mut (impl AsyncWrite + Unpin), frame: &RpcData) -> std::io::Result<()> {
    let RpcData::Structured(bytes) = frame else {
        return Err(std::io::ErrorKind::InvalidData.into());
    };
    let size = u32::try_from(bytes.len()).map_err(|_| std::io::ErrorKind::InvalidData)?;
    stream.write_u32(size).await?;
    stream.write_all(bytes).await?;
    stream.flush().await
}

fn dial_failure(error: FleetServiceDialError) -> Failure {
    use FleetServiceDialError as Dial;
    Failure::refused(match error {
        Dial::Overloaded => Code::ResourceExhausted,
        Dial::Deadline => Code::DeadlineExceeded,
        Dial::IncompatibleProtocol => Code::ContractMismatch,
        Dial::Invalid => Code::InvalidArgument,
        _ => Code::Unavailable,
    })
}

pub(super) fn call<T, I, O>(
    service: Service<T>,
    name: &str,
    input: I,
    timeout: Duration,
) -> HandlerFuture<O>
where
    T: ServiceApi,
    I: Message + MessageGraph,
    O: Message + Default + 'static,
{
    let domain = service.dependency.domain.clone();
    let prepare = || {
        if service.owner.has_changed().is_err() {
            return Err(Failure::refused(Code::ContextExpired));
        }
        let start = domain
            .mono_ms()
            .map_err(|_| Failure::refused(Code::Unavailable))?;
        if !(Duration::from_millis(1)..=CALL_LIMIT).contains(&timeout) {
            return Err(Failure::refused(Code::InvalidArgument));
        }
        let method = service
            .contract
            .method(name)
            .filter(|_| belongs::<T>(name))
            .cloned()
            .ok_or_else(|| Failure::refused(Code::MethodNotFound))?;
        let permit = service
            .dependency
            .calls
            .clone()
            .try_acquire_owned()
            .map_err(|_| {
                if let Some(router) = service.dependency.router() {
                    router.reject();
                }
                Failure::refused(Code::ResourceExhausted)
            })?;
        Ok((
            start.saturating_add(timeout.as_millis() as u64),
            method,
            permit,
        ))
    };
    let (end, method, permit) = match prepare() {
        Ok(parts) => parts,
        Err(error) => {
            super::super::discard_message(input);
            return Box::pin(async move { Err(error) });
        }
    };
    let contract = service.contract.clone();
    let limits = contract.limits();
    let request = super::super::encode_message(input, limits)
        .and_then(|bytes| {
            contract.validate_message(&method.input, &bytes)?;
            envelope::encode_envelope(contract.digest(), bytes, limits.max_message_bytes)
        })
        .map_err(|e| Failure::refused(e.code()));
    Box::pin(async move {
        let _permit = permit;
        let request = request?;
        domain
            .run(async move {
                let mut submitted = false;
                let exchange = async {
                    let remaining = end.saturating_sub(asyncrt::mono_ms());
                    if remaining == 0 {
                        return Err(Failure::refused(Code::DeadlineExceeded));
                    }
                    let timeout = Duration::from_millis(remaining.min(5000));
                    let mut leased;
                    let mut managed;
                    let stream = match &service.dependency.resolver {
                        Route::Catalog(..) => {
                            managed = Box::pin(service.connect(timeout))
                                .await
                                .map_err(dial_failure)?;
                            &mut managed.stream
                        }
                        Route::Lease(host, target) => {
                            let directory = host
                                .upgrade()
                                .ok_or_else(|| Failure::refused(Code::ContextExpired))?;
                            leased =
                                asyncrt::timeout(timeout, Box::pin(directory.assignment(target)))
                                    .await
                                    .map_err(|_| Failure::refused(Code::DeadlineExceeded))?
                                    .map_err(|e| {
                                        Failure::refused(
                                            if e.downcast_ref()
                                                == Some(&crate::sdk::FleetBindingError::Overloaded)
                                            {
                                                Code::ResourceExhausted
                                            } else {
                                                Code::Unavailable
                                            },
                                        )
                                    })?;
                            if service.owner.has_changed().is_err() {
                                return Err(Failure::refused(Code::ContextExpired));
                            }
                            &mut leased.stream
                        }
                    };
                    if asyncrt::mono_ms() >= end {
                        return Err(Failure::refused(Code::DeadlineExceeded));
                    }
                    submitted = true;
                    let lost = |_| Failure::new(Code::Unavailable);
                    stream.write_all(MAGIC).await.map_err(lost)?;
                    stream
                        .write_u16(method.name.len() as u16)
                        .await
                        .map_err(lost)?;
                    stream
                        .write_all(method.name.as_bytes())
                        .await
                        .map_err(lost)?;
                    send(stream, &request).await.map_err(lost)?;
                    let frame = receive(stream, envelope::response_transport_limit(limits))
                        .await
                        .map_err(lost)?;
                    let bytes = envelope::response(contract.digest(), &frame, limits)
                        .map_err(|e| Failure::new(e.code()))?;
                    contract
                        .validate_message(&method.output, &bytes)
                        .map_err(|_| Failure::new(Code::InvalidResponse))?;
                    let _admission = DecodeReservation::new(&contract, &method.output, &bytes)?;
                    let response = O::decode(bytes.as_slice())
                        .map_err(|_| Failure::new(Code::InvalidResponse))?;
                    if asyncrt::mono_ms() >= end {
                        return Err(Failure::new(Code::DeadlineExceeded));
                    }
                    Ok(response)
                };
                match asyncrt::timeout_at(end, Box::pin(exchange)).await {
                    Ok(result) => result,
                    Err(_) if submitted => Err(Failure::new(Code::DeadlineExceeded)),
                    Err(_) => Err(Failure::refused(Code::DeadlineExceeded)),
                }
            })
            .await
            .map_err(|_| Failure::new(Code::Unavailable))?
    })
}

impl<T: ServiceApi> ServiceRouter<T> {
    pub(super) async fn serve(
        &self,
        mut stream: tokio_rustls::server::TlsStream<tokio::net::TcpStream>,
        dependencies: Arc<ServiceDirectory>,
        admission: Admission<'_>,
    ) -> anyhow::Result<()> {
        let leaf = stream
            .get_ref()
            .1
            .peer_certificates()
            .and_then(|chain| chain.first())
            .ok_or_else(|| anyhow::anyhow!("missing authenticated caller"))?;
        let caller = ServiceCaller {
            certificate: Sha256::digest(leaf.as_ref()).into(),
            dependencies,
        };
        let mut magic = [0; 4];
        stream.read_exact(&mut magic).await?;
        let length = usize::from(stream.read_u16().await?);
        anyhow::ensure!(
            &magic == MAGIC && (1..=METHOD_LIMIT).contains(&length),
            "invalid service RPC header"
        );
        let mut method = vec![0; length];
        stream.read_exact(&mut method).await?;
        let name = std::str::from_utf8(&method)?;
        let handler = self
            .methods
            .get(name)
            .ok_or_else(|| Failure::refused(Code::MethodNotFound))?;
        let limits = self.contract.limits();
        let frame = receive(&mut stream, envelope::response_transport_limit(limits)).await?;
        // Time spent receiving a request must not extend a lease or reopen
        // a drained instance. Recheck immediately before preparing dispatch.
        admission.await?;
        let (digest, body) = envelope::decode_envelope(&frame, limits.max_message_bytes)?;
        let mut prepared = Prepared::new(self.contract.clone(), name, digest, body)?;
        let _admission =
            DecodeReservation::new(&self.contract, &prepared.method().input, prepared.request())?;
        let result = handler(caller, prepared.take_request()).await;
        let response = prepared.finish(result)?;
        send(&mut stream, &response).await?;
        stream.shutdown().await?;
        Ok(())
    }
}
