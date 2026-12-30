// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Immutable extent identities, physical files, cached images and node storage.
//! Native selection and acknowledgement authority remain with the host.

mod fetch;
pub(crate) mod file;
pub(crate) mod image;
pub(crate) mod store;
pub(crate) mod tree;
pub(crate) mod working;
