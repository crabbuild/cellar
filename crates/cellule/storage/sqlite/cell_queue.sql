-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

-- A leased row uses its expiry as the next deadline. A dead row has no deadline.
CREATE TABLE __sys_cell_queue (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    queue TEXT NOT NULL CHECK(length(queue) BETWEEN 1 AND 128),
    automatic INTEGER NOT NULL CHECK(automatic IN (0,1)),
    id BLOB NOT NULL UNIQUE CHECK(length(id)=16),
    body BLOB NOT NULL CHECK(length(body)<=65536),
    due INTEGER CHECK(due>=0),
    attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts BETWEEN 0 AND 1000),
    lease BLOB CHECK(lease IS NULL OR (length(lease)=16 AND due IS NOT NULL AND automatic=1))
) STRICT;
CREATE INDEX __sys_cell_queue_due ON __sys_cell_queue(due,seq)
    WHERE automatic=1 AND due IS NOT NULL;
CREATE INDEX __sys_cell_queue_named ON __sys_cell_queue(queue,due,seq);
