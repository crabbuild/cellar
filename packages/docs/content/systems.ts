// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
// Row order locates components. Only explicit links describe a dependency.
// The step text also serves as the transcript on small screens.
export type Part = [id: string, label: string, detail: string, icon: string];
type Band = {
  title: string;
  alignRight?: boolean;
  center?: boolean;
  tone: "control" | "data" | "state";
  rows: Part[][];
};
type Wire = [
  from: string,
  to: string,
  action: string,
  route?: "left" | "right" | "return",
];
export type SystemMap = { title: string; bands: Band[]; links: Wire[] };

export const systems: Record<string, SystemMap> = {
  components: {
    title: "What runs inside one node",
    bands: [
      {
        title: "Application",
        tone: "data",
        rows: [
          [
            ["sdk", "Rust SDK", "Contracts", "code"],
            ["handler", "Handler", "Your logic", "cell"],
            ["context", "Context", "Storage + RPC", "network"],
          ],
        ],
      },
      {
        title: "Host",
        tone: "control",
        rows: [
          [
            ["core", "Core", "cellule-logic", "code"],
            ["actor", "Actor", "Node state", "server"],
            ["runtime", "Runtime", "Host adapters", "layers"],
          ],
        ],
      },
      {
        title: "Durability",
        tone: "state",
        rows: [
          [
            ["proof", "Proof", "Output gate", "lock"],
            ["log", "LTX", "Log + upload", "log"],
            ["db", "SQLite", "WAL pages", "database"],
          ],
        ],
      },
    ],
    links: [
      [
        "sdk",
        "handler",
        "The application implements the SDK handler contract.",
      ],
      [
        "handler",
        "context",
        "The handler uses its invocation context to reach storage and bindings.",
      ],
      ["context", "runtime", "The host executes the requested operation."],
      ["runtime", "actor", "Completions return to the actor as events."],
      [
        "actor",
        "core",
        "The actor owns state. The pure core decides which effects to run.",
      ],
      [
        "runtime",
        "db",
        "A local write commits against the active cell’s database.",
      ],
      ["db", "log", "Capture changes from the write-ahead log as LTX."],
      [
        "log",
        "proof",
        "The selected durability mode determines what covers the required position.",
      ],
    ],
  },
  runtime: {
    title: "How a request reaches its cell",
    bands: [
      {
        title: "Control plane",
        tone: "control",
        rows: [
          [
            ["record", "Owner record", "Node + epoch", "file"],
            ["lease", "Node lease", "Liveness", "clock"],
          ],
        ],
      },
      {
        title: "Data plane",
        tone: "data",
        rows: [
          [
            ["ingress", "Ingress", "Any node", "network"],
            ["owner", "Owner", "Route + admit", "server"],
            ["cell", "Handler", "Named cell", "cell"],
          ],
          [
            ["client", "Response", "HTTP or RPC", "client"],
            ["gate", "Output gate", "Check proof", "lock"],
            ["db", "SQLite", "Local commit", "database"],
          ],
        ],
      },
      {
        title: "Durability",
        center: true,
        tone: "state",
        rows: [
          [
            ["proof", "Proof", "Cover position", "verified"],
            ["capture", "Capture", "WAL to LTX", "log"],
          ],
        ],
      },
    ],
    links: [
      [
        "ingress",
        "owner",
        "Resolve the cell name. Forward the call if another node owns it.",
      ],
      [
        "record",
        "owner",
        "The ownership record names the node and epoch. A cached route is only a hint.",
        "left",
      ],
      [
        "lease",
        "owner",
        "One lease covers the node’s cells. A node that loses it must stop serving.",
        "right",
      ],
      [
        "owner",
        "cell",
        "Admit the current activation. On a cold start, first restore the required history.",
      ],
      [
        "cell",
        "db",
        "The handler commits its changes in this cell’s SQLite database.",
      ],
      [
        "db",
        "gate",
        "The response waits at the gate for the required commit position.",
      ],
      [
        "db",
        "capture",
        "Capture the committed pages from SQLite’s write-ahead log.",
      ],
      [
        "capture",
        "proof",
        "In Fleet mode, use the required follower syncs or a verified bucket upload.",
      ],
      [
        "proof",
        "gate",
        "Only a proof covering the required position can open the gate.",
      ],
      [
        "gate",
        "client",
        "Release the held response only while authority is still valid.",
      ],
    ],
  },
  "actor-loop": {
    title: "How the host runs a decision",
    bands: [
      {
        title: "Decision core",
        tone: "control",
        rows: [
          [
            ["event", "Event", "Request or timer", "inbox"],
            ["core", "on_event", "State transition", "code"],
            ["effect", "Effects", "Work to run", "layers"],
          ],
        ],
      },
      {
        title: "Host",
        tone: "data",
        rows: [
          [
            ["reply", "Output", "Held or released", "lock"],
            ["actor", "Actor", "Node state", "server"],
            ["adapter", "Adapters", "Disk or network", "network"],
          ],
        ],
      },
    ],
    links: [
      [
        "event",
        "core",
        "The node actor passes the event and its state to the pure decision core.",
      ],
      [
        "core",
        "effect",
        "The core updates state and returns effects without performing I/O.",
      ],
      [
        "effect",
        "adapter",
        "The host dispatches the requested operations to its adapters.",
      ],
      [
        "adapter",
        "actor",
        "An adapter sends its completion and operation ID back to the actor.",
      ],
      [
        "actor",
        "core",
        "The next event re-enters the core. Stale completions cannot advance abandoned work.",
      ],
      [
        "actor",
        "reply",
        "The host releases output only after the core permits it.",
      ],
    ],
  },
  "raft-command": {
    title: "How a Multi-Raft command commits",
    bands: [
      {
        title: "Placement",
        tone: "control",
        rows: [
          [
            ["key", "Cell name", "Class + key", "cell"],
            ["dir", "Directory", "Range to group", "network"],
            ["leader", "Leader", "Ready for writes", "leader"],
          ],
        ],
      },
      {
        title: "Raft group",
        tone: "data",
        rows: [
          [
            ["commit", "Commit", "Durable majority", "verified"],
            ["voters", "Voters", "Persist the log", "server"],
            ["image", "Prepare", "Private SQLite", "database"],
          ],
        ],
      },
      {
        title: "Publication",
        alignRight: true,
        tone: "state",
        rows: [
          [
            ["apply", "Apply", "Changed pages", "database"],
            ["root", "Publish", "New group root", "layers"],
            ["proof", "Receipt", "Verify result", "receipt"],
          ],
        ],
      },
      {
        title: "Output",
        tone: "control",
        rows: [
          [
            ["reply", "Reply", "Release result", "client"],
            ["check", "Authority", "Ready leader", "leader"],
            ["policy", "Proof", "Quorum or S3", "lock"],
          ],
        ],
      },
    ],
    links: [
      [
        "key",
        "dir",
        "Map this name to a physical group. Cells sharing the log keep independent state.",
      ],
      [
        "dir",
        "leader",
        "Route the command and its stable ID to the group’s ready leader.",
      ],
      [
        "leader",
        "image",
        "Run the handler on a private image and prepare the result and receipt.",
      ],
      [
        "image",
        "voters",
        "Propose the changes. Each voter persists its copy of the entry.",
      ],
      [
        "voters",
        "commit",
        "A majority must persist the current-term entry before commit.",
      ],
      [
        "commit",
        "apply",
        "Apply the committed pages. Followers do not rerun the handler.",
      ],
      [
        "apply",
        "root",
        "Publish a group root that points to the new SQLite image. Unchanged cells keep their existing images.",
      ],
      [
        "root",
        "proof",
        "Match the published image and receipt to this command.",
      ],
      [
        "proof",
        "policy",
        "Quorum requires durable publication. S3 also needs verified archive coverage for this command.",
      ],
      [
        "policy",
        "check",
        "Check that the leader still has authority for this command.",
      ],
      [
        "check",
        "reply",
        "Release the recorded result only while the proof and authority are valid.",
      ],
    ],
  },
  "fleet-proof": {
    title: "Two ways to prove one Fleet write",
    bands: [
      {
        title: "Owner log",
        tone: "data",
        rows: [
          [
            ["db", "SQLite", "Local commit", "database"],
            ["ltx", "LTX", "Capture pages", "file"],
            ["pos", "Position", "Required prefix", "log"],
          ],
        ],
      },
      {
        title: "Proof paths",
        center: true,
        tone: "control",
        rows: [
          [
            ["peers", "Followers", "Installed set", "server"],
            ["upload", "Bucket", "Object upload", "cloud"],
          ],
          [
            ["sync", "Peer proof", "All required disks", "verified"],
            ["verify", "Owner check", "Node + epoch", "lock"],
          ],
        ],
      },
      {
        title: "Output",
        tone: "state",
        rows: [[["gate", "Output gate", "First valid proof", "verified"]]],
      },
    ],
    links: [
      ["db", "ltx", "Capture committed SQLite pages in LTX."],
      ["ltx", "pos", "Record the log position the output must cover."],
      [
        "pos",
        "peers",
        "Stream the owner log to the installed followers.",
        "left",
      ],
      [
        "peers",
        "sync",
        "All required followers must sync the covering prefix. This proof needs no bucket read.",
      ],
      [
        "sync",
        "gate",
        "A complete peer proof can satisfy durability while the owner retains authority.",
        "left",
      ],
      [
        "pos",
        "upload",
        "The bucket upload proceeds independently, even after a peer-backed reply.",
        "right",
      ],
      [
        "upload",
        "verify",
        "After upload coverage, verify the same node and epoch. A mismatch holds output.",
      ],
      [
        "verify",
        "gate",
        "The first valid proof wins. The gate still requires current authority.",
        "right",
      ],
    ],
  },
  "bucket-proof": {
    title: "When a bucket-backed reply can leave",
    bands: [
      {
        title: "Write path",
        tone: "data",
        rows: [
          [
            ["db", "SQLite", "Local commit", "database"],
            ["log", "LTX", "Capture pages", "file"],
            ["upload", "Upload", "Cover position", "cloud"],
          ],
        ],
      },
      {
        title: "Authority",
        tone: "control",
        rows: [
          [
            ["reply", "Reply", "Proof accepted", "verified"],
            ["epoch", "Match?", "Node + epoch", "decision"],
            ["read", "Recheck", "Read ownership", "lock"],
          ],
        ],
      },
    ],
    links: [
      ["db", "log", "Capture changes from the committed write-ahead log."],
      [
        "log",
        "upload",
        "Wait until the bucket covers the required position. Delayed uploads hold the reply.",
      ],
      [
        "upload",
        "read",
        "After coverage, request a fresh read of the ownership record.",
      ],
      [
        "read",
        "epoch",
        "Compare the recorded node and epoch with this activation. On mismatch, withhold success.",
      ],
      [
        "epoch",
        "reply",
        "Only a matching proof and valid authority permit output.",
      ],
    ],
  },
  storage: {
    title: "What shares a cell transaction?",
    bands: [
      {
        title: "Invocation",
        tone: "data",
        rows: [
          [
            ["ctx", "Context", "Active handler", "code"],
            ["remote", "Binding", "Other owner", "network"],
          ],
        ],
      },
      {
        title: "Local state",
        tone: "state",
        rows: [
          [["tx", "Transaction", "One cell", "lock"]],
          [
            ["kv", "KV", "tx.kv", "key"],
            ["sql", "SQL", "tx.sql", "database"],
            ["files", "Files", "tx.fs", "file"],
          ],
          [["db", "SQLite", "Single atomic commit", "database"]],
        ],
      },
    ],
    links: [
      ["ctx", "tx", "Open a transaction on the active cell."],
      [
        "tx",
        "kv",
        "Write local keys through the opted-in KV interface.",
        "left",
      ],
      ["tx", "sql", "Execute SQL against this cell’s local database."],
      [
        "tx",
        "files",
        "Update local file data inside the transaction.",
        "right",
      ],
      [
        "kv",
        "db",
        "Key changes participate in the same SQLite commit.",
        "left",
      ],
      ["sql", "db", "SQL changes roll back with the transaction."],
      [
        "files",
        "db",
        "File changes can commit atomically with a receipt.",
        "right",
      ],
      [
        "ctx",
        "remote",
        "A call through a binding has a separate owner and commit boundary.",
      ],
    ],
  },
  delivery: {
    title: "From an outbox to a subscriber",
    bands: [
      {
        title: "Source cell",
        tone: "data",
        rows: [
          [
            ["order", "Order", "Confirm order", "cell"],
            ["tx", "Commit", "Save state", "database"],
            ["out", "Outbox", "Queue intent", "outbox"],
          ],
        ],
      },
      {
        title: "Delivery",
        tone: "control",
        rows: [
          [
            ["lease", "Lease", "Deliver batch", "clock"],
            ["stream", "Stream", "Append record", "stream"],
            ["dispatch", "Dispatch", "Retry until sent", "network"],
          ],
        ],
      },
      {
        title: "Consumer",
        alignRight: true,
        tone: "state",
        rows: [
          [
            ["in", "Inbox", "Deduplicate", "inbox"],
            ["view", "Projection", "Save + sync", "database"],
            ["ack", "Settle", "Advance cursor", "verified"],
          ],
        ],
      },
    ],
    links: [
      [
        "order",
        "tx",
        "The source cell saves the order in its own transaction.",
      ],
      [
        "tx",
        "out",
        "Commit the intent to deliver with the order. Both succeed or roll back together.",
      ],
      [
        "out",
        "dispatch",
        "After commit the dispatcher can retry pending work.",
      ],
      ["dispatch", "stream", "Append the event to the durable stream."],
      [
        "stream",
        "lease",
        "A subscription leases a batch without advancing the checkpoint.",
      ],
      [
        "lease",
        "in",
        "The consumer checks the inbox receipt before applying a record.",
      ],
      [
        "in",
        "view",
        "Commit the receipt and projection together, then prove the consumer write.",
      ],
      [
        "view",
        "ack",
        "Acknowledge the batch. If the acknowledgement is lost, the inbox handles redelivery.",
      ],
    ],
  },
  settlement: {
    title: "Why redelivery is safe for the projection",
    bands: [
      {
        title: "Subscription",
        tone: "control",
        rows: [
          [
            ["record", "Record", "Stream position", "file"],
            ["batch", "Batch", "Lease receipt", "layers"],
            ["deliver", "Deliver", "Handler call", "network"],
          ],
        ],
      },
      {
        title: "Consumer",
        tone: "data",
        rows: [
          [
            ["sync", "Sync", "Prove commit", "verified"],
            ["effect", "Projection", "Apply once", "database"],
            ["inbox", "Inbox", "Check receipt", "inbox"],
          ],
        ],
      },
      {
        title: "Settlement",
        alignRight: true,
        tone: "state",
        rows: [
          [
            ["ack", "ACK", "Batch receipt", "receipt"],
            ["cursor", "Cursor", "Advance", "stream"],
            ["next", "Next batch", "Resume", "layers"],
          ],
        ],
      },
    ],
    links: [
      [
        "record",
        "batch",
        "The subscription leases records starting at its checkpoint.",
      ],
      [
        "batch",
        "deliver",
        "The lease permits delivery. It does not advance the cursor.",
      ],
      [
        "deliver",
        "inbox",
        "Check each record in the consumer’s transactional inbox.",
      ],
      [
        "inbox",
        "effect",
        "Update the projection only for an accepted record. Skip a duplicate.",
      ],
      [
        "effect",
        "sync",
        "The inbox and projection commit together. Wait for the storage proof.",
      ],
      [
        "sync",
        "ack",
        "Acknowledge the leased batch after proving its effects.",
      ],
      [
        "ack",
        "cursor",
        "A valid settlement advances the subscription checkpoint.",
      ],
      [
        "cursor",
        "next",
        "Resume at the checkpoint. An expired, unsettled lease permits redelivery.",
      ],
    ],
  },
  network: {
    title: "What the three nodes share",
    bands: [
      {
        title: "Peer network",
        tone: "data",
        rows: [
          [
            ["a", "Node A", "Forward requests", "server"],
            ["b", "Node B", "Example owner", "server"],
            ["c", "Node C", "Follower log", "server"],
          ],
        ],
      },
      {
        title: "Shared bucket",
        tone: "control",
        rows: [
          [["store", "Object store", "Shared by all nodes", "cloud"]],
          [
            ["lease", "Leases", "Per node", "clock"],
            ["record", "Owners", "Per cell", "lock"],
            ["history", "History", "LTX + snapshots", "archive"],
          ],
        ],
      },
    ],
    links: [
      [
        "a",
        "b",
        "Any live node can receive traffic. Forward the request to the current owner.",
      ],
      [
        "b",
        "c",
        "The owner can stream its log over authenticated peer connections.",
      ],
      ["b", "store", "Every node uses the same configured object store."],
      [
        "store",
        "lease",
        "Each node renews a lease. Failure to renew fences that node.",
        "left",
      ],
      [
        "store",
        "record",
        "Ownership records in the bucket name the node and epoch of each cell.",
      ],
      [
        "store",
        "history",
        "The owner uploads cell history to the bucket even if follower proof was faster.",
        "right",
      ],
    ],
  },
  topology: {
    title: "How traffic moves through a fleet",
    bands: [
      {
        title: "Request path",
        tone: "data",
        rows: [
          [
            ["client", "Client", "HTTP request", "client"],
            ["a", "Node A", "Ingress", "server"],
            ["b", "Node B", "Current owner", "leader"],
          ],
        ],
      },
      {
        title: "Replication",
        tone: "state",
        rows: [
          [
            ["bucket", "Bucket", "Shared history", "cloud"],
            ["c", "Node C", "Follower log", "server"],
            ["log", "Owner log", "LTX records", "log"],
          ],
        ],
      },
    ],
    links: [
      ["client", "a", "A request can arrive at any live node."],
      [
        "a",
        "b",
        "Forward over the authenticated peer connection if B owns the cell.",
      ],
      ["b", "log", "Capture B’s committed SQLite changes in the owner log."],
      [
        "log",
        "c",
        "Stream the log to each installed follower. Only one is shown.",
      ],
      [
        "log",
        "bucket",
        "Upload to the shared bucket independently of follower progress.",
        "return",
      ],
    ],
  },
  management: {
    title: "How an operator reaches the owner",
    bands: [
      {
        title: "Control plane",
        tone: "control",
        rows: [
          [
            ["ui", "Console", "Browser session", "client"],
            ["api", "Admin API", "Management", "code"],
            ["auth", "Access", "Check permission", "lock"],
          ],
        ],
      },
      {
        title: "Owner path",
        tone: "data",
        rows: [
          [
            ["state", "Local state", "Scoped change", "database"],
            ["owner", "Owner", "Cell authority", "server"],
            ["route", "Route", "Peer identity", "network"],
          ],
        ],
      },
    ],
    links: [
      ["ui", "api", "Send the management request with the operator’s session."],
      ["api", "auth", "Check permission for the requested fleet operation."],
      [
        "auth",
        "route",
        "Resolve the owner for an operation that targets a specific resource.",
      ],
      [
        "route",
        "owner",
        "Authenticate peer forwarding. The owner validates its local authority.",
      ],
      [
        "owner",
        "state",
        "Only the authoritative owner may perform the local operation.",
      ],
    ],
  },
  recovery: {
    title: "Recover before admitting work",
    bands: [
      {
        title: "Predecessor",
        tone: "control",
        rows: [
          [
            ["lease", "Lease", "Expiry detected", "clock"],
            ["seal", "Seal logs", "Stop old writes", "lock"],
            ["tail", "Recover", "Proven prefix", "log"],
          ],
        ],
      },
      {
        title: "New owner",
        tone: "data",
        rows: [
          [
            ["serve", "Admit", "Run requests", "verified"],
            ["restore", "Restore", "Snapshot + tail", "database"],
            ["claim", "Claim", "Higher epoch", "leader"],
          ],
        ],
      },
    ],
    links: [
      [
        "lease",
        "seal",
        "In Fleet mode, expiry alone cannot prove that the predecessor’s writes are safe.",
      ],
      [
        "seal",
        "tail",
        "Seal the old log and recover the required history, including acknowledged follower writes.",
      ],
      [
        "tail",
        "claim",
        "After recovery, claim this cell conditionally at a higher epoch.",
      ],
      [
        "claim",
        "restore",
        "Rebuild state from the available snapshot and subsequent changes.",
      ],
      [
        "restore",
        "serve",
        "Admit work only after restore and authority checks. Missing history keeps the cell unavailable.",
      ],
    ],
  },
};
