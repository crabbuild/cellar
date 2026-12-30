-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
CREATE TABLE __sys_container_outbound_routes (
    binding TEXT NOT NULL,
    target TEXT NOT NULL,
    id BLOB NOT NULL CHECK(typeof(id)='blob' AND length(id)=16),
    claim_sequence INTEGER NOT NULL CHECK(typeof(claim_sequence)='integer' AND claim_sequence>0),
    claim BLOB NOT NULL CHECK(typeof(claim)='blob'),
    deployment BLOB NOT NULL CHECK(typeof(deployment)='blob' AND length(deployment)=8),
    script TEXT NOT NULL CHECK(typeof(script)='text' AND length(script)>0),
    entrypoint TEXT CHECK(entrypoint IS NULL OR (typeof(entrypoint)='text' AND length(entrypoint)>0)),
    props BLOB NOT NULL CHECK(typeof(props)='blob' AND (entrypoint IS NOT NULL OR length(props)=0)),
    entries INTEGER NOT NULL CHECK(typeof(entries)='integer' AND entries BETWEEN 1 AND 2),
    PRIMARY KEY(binding,target),
    UNIQUE(binding,id)
) WITHOUT ROWID;
