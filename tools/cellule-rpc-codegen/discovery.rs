// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Opt-in service assignments. These handlers receive an authenticated
//! caller, never a fabricated cell Context or a local storage binding.
use prost_build::Service;
use std::fmt::Write;

pub fn generate(service: &Service, contract: &str, out: &mut String) {
    let name = &service.name;
    let qualified = format!("{}.{}", service.package, service.proto_name);
    let sdk = "::cellule::sdk";
    let rpc = "::cellule::sdk::rpc";
    writeln!(out, "
        #[derive(Clone)]
        pub struct {name}Service {{ inner: {sdk}::Service<Self> }}
        impl {sdk}::ServiceApi for {name}Service {{
            const NAME: &'static str = {qualified:?};
            fn contract() -> Result<::std::sync::Arc<{rpc}::Contract>, {rpc}::Failure> {{ {contract}() }}
            fn bind(inner: {sdk}::Service<Self>) -> Self {{ Self {{ inner }} }}
        }}
        impl {name}Service {{").expect("writing to a string");
    for method in &service.methods {
        let (op, input, output) = (&method.name, &method.input_type, &method.output_type);
        let wire = format!("{qualified}/{}", method.proto_name);
        writeln!(out, "
            pub fn {op}(&self, request: {input}) -> {rpc}::HandlerFuture<{output}> {{
                self.{op}_with_timeout(request, ::std::time::Duration::from_secs(3))
            }}
            pub fn {op}_with_timeout(&self, request: {input}, timeout: ::std::time::Duration) -> {rpc}::HandlerFuture<{output}> {{
                self.inner.call({wire:?}, request, timeout)
            }}").expect("writing to a string");
    }
    writeln!(
        out,
        "}}
        pub trait {name}ServiceHandler: Send + Sync + 'static {{"
    )
    .expect("writing to a string");
    for method in &service.methods {
        writeln!(out, "fn {}(self: ::std::sync::Arc<Self>, caller: {sdk}::ServiceCaller, request: {}) -> {rpc}::HandlerFuture<{}>;",
            method.name, method.input_type, method.output_type).expect("writing to a string");
    }
    writeln!(out, "}}
        impl {name}Registration {{
            pub fn service<T: {name}ServiceHandler>(handler: ::std::sync::Arc<T>) -> Result<{sdk}::ServiceRouter<{name}Service>, {rpc}::Failure> {{
                let mut router = {sdk}::ServiceRouter::new()?;").expect("writing to a string");
    for method in &service.methods {
        let wire = format!("{qualified}/{}", method.proto_name);
        writeln!(out, "{{ let handler = handler.clone();
            router = router.method({wire:?}, move |caller, request| handler.clone().{}(caller, request))?;
        }}", method.name).expect("writing to a string");
    }
    writeln!(out, "Ok(router) }} }}").expect("writing to a string");
}
