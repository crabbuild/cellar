# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
using Workerd = import "/workerd/workerd.capnp";
const config :Workerd.Config = (
  services = [(name = "reference", worker = (
    compatibilityDate = "2025-09-01",
    modules = [(name = "cases.mjs", esModule = embed "cases.mjs")],
    bindings = [(name = "COUNTERS", durableObjectNamespace = (className = "Counter"))],
    durableObjectNamespaces = [(className = "Counter", uniqueKey = "cellule-qualification", enableSql = true)],
    durableObjectStorage = (localDisk = "data"),
  )), (name = "data", disk = (writable = true))],
  sockets = [(name = "http", address = "127.0.0.1:0", http = (), service = "reference")],
);
