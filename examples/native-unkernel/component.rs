// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Invoke Linux from a real component with no WASI or ambient network imports.
use anyhow::{ensure, Context as _, Result};
use cellule::sdk::linux_sandbox::{Client, Command, Request};
use cellule_container::unkernel::component::{Commands, LinuxCommands};
use wasmtime::{
    component::{Component, HasSelf, Linker},
    Engine, Store,
};

#[allow(clippy::disallowed_methods)] // CLI arguments and credential injection.
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let url = std::env::args()
        .nth(1)
        .context("expected endpoint")?
        .parse()?;
    let client = Client::new(url, Some(&std::env::var("CELLULE_SANDBOX_TOKEN")?))?;
    let name = "component".to_owned();
    let head = client
        .execute(&Request {
            name: name.clone(),
            expected_epoch: None,
            command: Command::Create,
        })
        .await?;
    let engine = Engine::default();
    let component = Component::new(&engine, include_str!("component.wat"))?;
    let mut linker = Linker::new(&engine);
    LinuxCommands::add_to_linker::<_, HasSelf<_>>(&mut linker, |state| state)?;
    let fork = "component-copy".to_owned();
    let commands = Commands::new(client.clone(), name.clone(), head.epoch, 8)?
        .with_lifecycle()
        .with_fork(fork.clone())?;
    let mut store = Store::new(&engine, commands);
    let instance = linker.instantiate_async(&mut store, &component).await?;
    let run = instance.get_typed_func::<(), (i32,)>(&mut store, "probe")?;
    ensure!(
        run.call_async(&mut store, ()).await? == (1,),
        "unexpected Linux reply"
    );
    ensure!(
        run.call_async(&mut store, ()).await? == (0,),
        "budget was not enforced"
    );
    for name in [fork, name] {
        client
            .execute(&Request {
                name,
                expected_epoch: Some(head.epoch),
                command: Command::Destroy,
            })
            .await?;
    }
    Ok(())
}
