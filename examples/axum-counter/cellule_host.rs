// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

fn main() -> anyhow::Result<()> {
    cellule::sdk::Host::local(cellule_axum_counter::graph())
        .register("axum-counter", "v1", || {
            cellule_axum_counter::definition()?.instantiate()
        })?
        .run()
}
