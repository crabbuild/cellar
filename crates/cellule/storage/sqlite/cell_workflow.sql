-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

CREATE TABLE __sys_cell_workflows (
    id TEXT PRIMARY KEY CHECK(length(CAST(id AS BLOB)) BETWEEN 1 AND 128 AND instr(id, char(0)) = 0),
    generation BLOB NOT NULL CHECK(length(generation) = 16),
    revision INTEGER NOT NULL CHECK(revision > 0),
    status INTEGER NOT NULL CHECK(status BETWEEN 0 AND 3),
    deadline INTEGER CHECK(deadline IS NULL OR (status = 0 AND deadline >= 0)),
    payload BLOB NOT NULL CHECK(length(payload) <= 16384)
) STRICT, WITHOUT ROWID;
CREATE INDEX __sys_cell_workflows_due ON __sys_cell_workflows(deadline, id) WHERE deadline IS NOT NULL;
