// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
import type { Flow } from "./diagrams.ts";
export const inlineFlows: Record<string, Flow> = {
  credit: [
    ["Credit request", "Stored receipt?"],
    ["Stored receipt?", "Commit credit and receipt", "No"],
    ["Stored receipt?", "Same amount?", "Yes"],
    ["Same amount?", "Replay result", "Yes"],
    ["Same amount?", "409 Conflict", "No"],
  ],
  checkout: [
    ["Cart checkout", "Cart and receipt"],
    ["Cart checkout", "Pending shipment"],
    ["Pending shipment", "Shipment cell", "Delivery"],
    ["Shipment cell", "Dispatch receipt"],
  ],
  rollout: [
    ["Build package", "Publish artifact"],
    ["Publish artifact", "Install and verify"],
    ["Install and verify", "Start and recover"],
    ["Start and recover", "Ready?"],
    ["Ready?", "Admit traffic", "Yes"],
    ["Ready?", "Hold rollout", "No"],
  ],
  order: [
    ["Confirm order", "Order transaction"],
    ["Order transaction", "Order record"],
    ["Order transaction", "Outbox entry"],
    ["Order record", "Reply after proof"],
    ["Outbox entry", "Stream"],
    ["Stream", "Projection and inbox"],
    ["Projection and inbox", "Acknowledge batch"],
  ],
  stop: [
    ["Stop ingress", "Drain accepted work"],
    ["Drain accepted work", "Quiesce the log"],
    ["Quiesce the log", "Close local durability"],
    ["Close local durability", "Check shutdown report"],
  ],
};
