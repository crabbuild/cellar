// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
// Each question pairs the reader's current example with a concrete experiment.
// Keep these separate from the reference text and its source anchors.
export type Checkpoint = {
  pages: string[];
  question: string;
  answer: string;
  experiment: string;
  href: string;
};
export const checkpoints: Checkpoint[] = [
  {
    pages: [
      "start/overview",
      "concepts/cells",
      "primitives/cells",
      "examples/bindings",
      "examples/router",
      "architecture/routing-flow",
    ],
    question: "If I change the binding, do I get a new counter?",
    answer:
      "Two aliases can reach the same class and name. Change the class or name to reach a different database.",
    experiment: "Compare the three bindings",
    href: "/docs/concepts/cells/#cells",
  },
  {
    pages: [
      "start/quickstart",
      "examples/native-counter",
      "examples/counter",
      "primitives/storage",
      "languages/rust",
      "languages/python",
      "languages/typescript",
      "languages/javascript",
    ],
    question: "Is it safe to repeat an increment after a timeout?",
    answer:
      "The first increment may have committed. Give each command a stable ID and save its result alongside the change before allowing retries.",
    experiment: "Replay a credit with the same ID",
    href: "/docs/primitives/transactions/#walkthrough",
  },
  {
    pages: [
      "concepts/modeling",
      "build/transactions",
      "primitives/transactions",
      "examples/repository",
      "examples/multi-tenant",
      "contribute/templates/service-contract",
    ],
    question: "What if a retry uses the same ID but a different amount?",
    answer:
      "Compare the new input with the saved request. Reject a conflicting reuse of the ID so a second amount cannot change the balance.",
    experiment: "Run the account example",
    href: "/docs/#quickstart-retries",
  },
  {
    pages: [
      "concepts/lifetimes",
      "build/background-work",
      "primitives/alarms",
      "primitives/background",
      "examples/alarm",
      "examples/async",
    ],
    question: "What if the host stops before a scheduled job runs?",
    answer:
      "A process-local task ends with the process. Save the pending job and alarm together, then check the job ID on delivery.",
    experiment: "Restart halfway to the deadline",
    href: "/#alarms",
  },
  {
    pages: [
      "build/streaming",
      "primitives/websocket",
      "examples/wsecho",
      "examples/streaming",
      "primitives/streams",
      "examples/wsclient",
      "examples/native-websocket",
    ],
    question: "What survives a disconnected client?",
    answer:
      "The socket closes. In the room example, each message increments a stored count, so the next connection can read it from the same named cell.",
    experiment: "Send a frame and reconnect",
    href: "/#connections",
  },
  {
    pages: [
      "build/event-delivery",
      "primitives/outbox",
      "primitives/event-stream",
      "primitives/subscriptions",
      "design/event-delivery",
      "architecture/async-flow",
    ],
    question: "What if a batch is applied but its acknowledgement is lost?",
    answer:
      "Delivery can repeat. Save an inbox record with the projection and check it before applying the same event again.",
    experiment: "Lose an acknowledgement and redeliver",
    href: "/docs/examples/durable-streams/#walkthrough",
  },
  {
    pages: ["primitives/queue", "examples/queues", "primitives/cell-queue"],
    question: "What separates a delivery attempt from the job itself?",
    answer:
      "A single job can have several attempts. Use a stable job ID to recognize finished work when another attempt arrives.",
    experiment: "Run the queue example",
    href: "/docs/#quickstart-queues",
  },
  {
    pages: [
      "architecture/multi-raft",
      "concepts/cellularization",
      "design/multi-raft",
      "design/multi-raft/cell-groups",
      "primitives/consensus",
      "reference/crates/cellule/durability/raft/cell-groups",
      "reference/crates/cellule/application/consensus/group-protocol",
    ],
    question: "If two cells share a log, do both images change?",
    answer:
      "The group orders a write to one cell. Its new root can reference the updated image for that cell and the existing image for its neighbor.",
    experiment: "Trace two carts through one group",
    href: "/#placement",
  },
  {
    pages: [
      "deploy/topology",
      "operate/capacity",
      "reference/tools/multi-raft",
      "design/multi-raft/fleet-operations",
      "examples/raft-counter",
      "durability/quorum",
    ],
    question: "Can the loss of one server affect several groups?",
    answer:
      "Yes. Each group counts its own remaining voters. In the five-server example, stopping A and B leaves only C in the carts group, while the others still have a majority.",
    experiment: "Stop servers A and B",
    href: "/#fleet",
  },
  {
    pages: [
      "architecture/write-flow",
      "durability/s3",
      "design/multi-raft/primitives",
      "reference/crates/cellule/durability/raft",
      "reference/tools/multi-raft/release",
    ],
    question: "Does a majority mean the archive has caught up?",
    answer:
      "Archive coverage can lag the committed position. A write requiring S3 waits for verified coverage through its own position.",
    experiment: "Compare quorum and S3 at entry 42",
    href: "/#durability",
  },
  {
    pages: [
      "durability/local",
      "durability/bucket",
      "durability/fleet",
      "design/fleet-durability",
      "architecture/overview",
      "design/decisions/002-cell-authority-and-proof",
      "build/calls",
      "primitives/rpc",
    ],
    question: "Can a caller infer a failed write from a missing reply?",
    answer:
      "A committed write can lose its reply in transit. Check the saved result or use the operation’s retry contract before submitting another mutation.",
    experiment: "Compare a failed proof with a lost reply",
    href: "/docs/architecture/#trace-write",
  },
  {
    pages: [
      "architecture/recovery-flow",
      "operate/runbooks",
      "operate/readiness",
      "design/multi-raft/recovery",
      "contribute/templates/incident-record",
      "deploy/first-deployment",
    ],
    question: "When can a recovering owner accept new work?",
    answer:
      "It must establish authority and recover the required state. If recovery cannot establish the necessary evidence, keep admission closed.",
    experiment: "Test the recovery checks",
    href: "/docs/operate/recovery/#walkthrough",
  },
];
