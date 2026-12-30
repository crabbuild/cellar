// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Cellule identifiers and third-party endpoint recognition.
use cellule::container::{image_key, image_reference};
use cellule_ltx::replica_url::{is_cloudflare_blob_endpoint, is_minio_endpoint};

#[test]
fn provider_endpoints_and_cellule_container_images() {
    let endpoint = "https://account.r2.cloudflarestorage.com";
    assert!(is_cloudflare_blob_endpoint(endpoint));
    assert!(!is_minio_endpoint(&format!("{endpoint}:443")));
    assert!(!is_cloudflare_blob_endpoint(
        "https://account.r2.cloudflarestorage.com.example.net"
    ));
    let digest = "ab".repeat(32);
    let current = image_reference(&digest);
    assert!(current.starts_with("cellule-image:"));
    assert_eq!(image_key(&current), format!("deploy/images/{digest}.tar"));
}

#[test]
fn sql_database_scope_uses_the_cellule_sql_namespace() {
    let scope = cellule::engine_api::sql_cell_scope("ledger");
    assert!(scope.starts_with("__SQLDatabase:"));
    assert_eq!(scope, cellule::engine_api::sql_cell_scope("ledger"));
    assert_ne!(scope, cellule::engine_api::sql_cell_scope("other"));
}
