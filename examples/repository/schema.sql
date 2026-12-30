-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

CREATE TABLE work_items (
    number INTEGER PRIMARY KEY,
    kind TEXT NOT NULL CHECK (kind IN ('issue', 'pull_request')),
    title TEXT NOT NULL,
    head TEXT,
    base TEXT,
    CHECK ((kind = 'issue' AND head IS NULL AND base IS NULL) OR
           (kind = 'pull_request' AND head IS NOT NULL AND base IS NOT NULL))
);

CREATE TABLE projects (
    number INTEGER PRIMARY KEY,
    title TEXT NOT NULL
);

CREATE TABLE project_cards (
    project_number INTEGER NOT NULL REFERENCES projects(number),
    item_number INTEGER NOT NULL REFERENCES work_items(number),
    column_name TEXT NOT NULL CHECK (column_name IN ('todo', 'doing', 'done')),
    PRIMARY KEY (project_number, item_number)
) WITHOUT ROWID;
