// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use crate::application::{
    consensus::NativeCellConfiguration,
    containers::{
        BackendIdentity, BindingLifecycleGuard, ContainerAdapter, ContainerRequest,
        PreparedContainerCall,
    },
    Application, Context, Output, Registry,
};
use cellule_logic::{
    cell_group::CellId,
    consensus::{ClusterId, IncarnationId, NamespaceId},
};
use std::sync::Arc;

struct AdmissionOnly;

impl ContainerAdapter for AdmissionOnly {
    fn identity(&self) -> BackendIdentity {
        BackendIdentity {
            binding: "DOCKER".into(),
            provider: "sandbox-test".into(),
            configuration_digest: "11".repeat(32),
        }
    }

    fn max_body_bytes(&self) -> usize {
        4096
    }

    fn supports_bounded_sandbox(&self) -> bool {
        true
    }

    fn prepare<'a>(
        &'a self,
        _: &'a Context,
        _: ContainerRequest,
        _: Option<&'a BindingLifecycleGuard>,
    ) -> anyhow::Result<PreparedContainerCall<'a>> {
        anyhow::bail!("admission must not enter a provider")
    }
}

#[test]
fn sandbox_private_admission_authenticates_configured_application_namespace() -> anyhow::Result<()>
{
    use crate::application::{
        consensus::native_event_rpc as wire,
        sandbox_catalog::{shared, values},
    };
    use crate::runtime::sandbox_execution::{self, Action, Authority, Identity};
    let configured = |script: &str| -> anyhow::Result<Arc<RaftClass>> {
        let definition = RaftClass::new("Sandbox", 1, [41; 32])?
            .container_adapter(Arc::new(AdmissionOnly))?
            .sandbox_execution()?;
        let application =
            Registry::new(|_, _| Box::pin(async { Ok(Output::Done) })).raft_class(definition)?;
        let mut options = NativeCellConfiguration::default().options(script);
        options.do_classes = vec!["Sandbox".into()];
        application.validate_configuration(&options)?;
        Ok(application.resolve_raft_class("Sandbox")?)
    };
    let class = configured("shop")?;
    let source = CellHistory {
        cluster: ClusterId::new([1; 16])?,
        namespace: NamespaceId::new([2; 16])?,
        incarnation: IncarnationId::new([3; 16])?,
        cell: CellId::new("Counter:parent")?,
    };
    let incarnation = "12".repeat(16);
    let name = values::execution_name(source.cell.as_str(), &incarnation, "job", 1)?;
    let namespace = cellule_native::cell_id::Namespace::new(
        "Sandbox",
        crate::engine_api::namespace_key("shop", "Sandbox"),
    );
    let target = CellHistory {
        cell: CellId::new(namespace.id_from_name(&name).scope())?,
        ..source.clone()
    };
    let authority = Authority::new(
        Identity {
            parent_scope: source.cell.as_str().into(),
            parent_incarnation: incarnation,
            name: "job".into(),
            generation: 1,
            execution_scope: target.cell.as_str().into(),
            parameters_digest: "13".repeat(32),
            configuration_digest: "11".repeat(32),
        },
        Action::Start,
        false,
    )?;
    let input = wire::encode(
        target.cell.as_str(),
        Some(&name),
        sandbox_execution::METHOD,
        wire::Authority::Sandbox(shared::Authority::new(&source, authority)?),
        &crate::engine_api::RpcData::Json("[]".into()),
        16 << 10,
    )?;
    let contract = class.event_contract().unwrap();
    let request = CommandRequest {
        id: CommandId::new(ClientId::new([9; 16])?, 1)?,
        operation: contract.operation.clone(),
        contract_digest: contract.digest,
        request_digest: command_request_digest(&input),
        durability: Durability::Quorum,
        retry_until_ms: 1000,
    };
    let admit = |selected: &RaftClass, request: &CommandRequest, admission| {
        validate_admission(
            ExecutionLimits::default(),
            selected.schema_digest(),
            &target,
            request,
            selected,
            &input,
            admission,
        )
    };
    assert!(
        admit(&class, &request, CommandAdmission::Event).is_ok(),
        "configured Sandbox identity must admit"
    );
    let foreign = configured("another-app")?;
    assert!(
        admit(&foreign, &request, CommandAdmission::Event).is_err(),
        "another application must not authenticate this identity"
    );
    assert!(
        admit(&class, &request, CommandAdmission::Public).is_err(),
        "ordinary ingress must not mint private authority"
    );
    let mut binding_request = request;
    let mut client = [9; 16];
    client[..4].copy_from_slice(b"RCB1");
    binding_request.id = CommandId::new(ClientId::new(client)?, 1)?;
    assert!(matches!(
        admit(&class, &binding_request, CommandAdmission::Event),
        Err(ExecutionError::Refused(
            CommandFailure::UnsupportedCapability
        ))
    ));
    assert!(admit(&class, &binding_request, CommandAdmission::BindingEvent).is_ok());
    assert!(admit(&foreign, &binding_request, CommandAdmission::BindingEvent).is_err());
    assert!(admit(&class, &binding_request, CommandAdmission::Binding).is_err());
    Ok(())
}

#[test]
fn binding_client_requires_private_staging_but_preserves_exact_receipt_lookup() -> anyhow::Result<()>
{
    let class = RaftClass::new("Counter", 1, [41; 32])?
        .cell_rpc("Add", [42; 32])?
        .json_cell_rpc("Unexported", [43; 32])?;
    let cell = CellHistory {
        cluster: ClusterId::new([1; 16])?,
        namespace: NamespaceId::new([2; 16])?,
        incarnation: IncarnationId::new([3; 16])?,
        cell: CellId::new("Counter:target")?,
    };
    let contract = class.binding_contract("Add").unwrap();
    let unexported = class.contract("Unexported").unwrap();
    assert!(class
        .validate_command_admission(&unexported, CommandAdmission::Public)
        .is_ok());
    assert!(class
        .validate_command_admission(&unexported, CommandAdmission::Binding)
        .is_err());
    let input = crate::application::consensus::native_rpc::encode_request(
        None,
        &crate::engine_api::RpcData::Json("[1]".into()),
        1024,
    )?;
    let mut client = [9; 16];
    client[..4].copy_from_slice(b"RCB1");
    let mut request = CommandRequest {
        id: CommandId::new(ClientId::new(client)?, 1)?,
        operation: contract.operation.clone(),
        contract_digest: contract.digest,
        request_digest: command_request_digest(&input),
        durability: Durability::Quorum,
        retry_until_ms: 1000,
    };
    let limits = ExecutionLimits::default();
    let schema = class.schema_digest();
    assert!(matches!(
        validate_admission(
            limits,
            schema,
            &cell,
            &request,
            &class,
            &input,
            CommandAdmission::Public
        ),
        Err(ExecutionError::Refused(
            CommandFailure::UnsupportedCapability
        ))
    ));
    assert_eq!(
        validate_admission(
            limits,
            schema,
            &cell,
            &request,
            &class,
            &input,
            CommandAdmission::Binding
        )?,
        contract
    );
    assert_eq!(
        validate(limits, schema, &cell, &request, &class, &input, false)?,
        contract
    );
    request.id = CommandId::new(ClientId::new([9; 16])?, 1)?;
    assert!(matches!(
        validate_admission(
            limits,
            schema,
            &cell,
            &request,
            &class,
            &input,
            CommandAdmission::Binding
        ),
        Err(ExecutionError::Refused(
            CommandFailure::UnsupportedCapability
        ))
    ));
    Ok(())
}
