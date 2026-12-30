// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import type { RpcAbortSignal } from "./rpc/client.js";

/**
 * Values accepted by the Cellule bridge.
 *
 * Numbers must be finite; integers must satisfy Number.isSafeInteger.
 * Use strings for larger integers. The bridge also enforces nesting and size
 * limits at runtime; TypeScript's number type cannot express those constraints.
 */
export type Json =
  null | boolean | number | string | Json[] | { [key: string]: Json };

/** Ordered header pairs, including repeated header names. */
export type Headers = [string, string][];

/** Outgoing request wire format. Use request() to encode a text or byte body. */
export interface RequestData {
  url: string;
  method: string;
  headers: Headers;

  /** Base64-encoded bytes, not plain text. */
  body: string;
}

/** Handler return value. Use response() or jsonResponse() to construct it. */
export interface ResponseData {
  status: number;
  headers: Headers;

  /** Base64-encoded bytes, not plain text. */
  body: string;
}

/** Buffered request delivered to a handler; not the browser Request class. */
export interface Request extends Omit<RequestData, "body"> {
  body: Uint8Array;

  /** Decode UTF-8 synchronously; throws for invalid UTF-8. */
  text(): string;

  /** Decode and parse JSON synchronously; invalid input throws. */
  json(): Json;
}

/** Decoded response returned by a nested cell fetch. */
export interface Response extends Omit<ResponseData, "body"> {
  body: Uint8Array;

  /** Decode UTF-8 synchronously; throws for invalid UTF-8. */
  text(): string;

  /** Decode and parse JSON synchronously; invalid input throws. */
  json(): Json;
}

/** A missing key has present=false; a stored JSON null has present=true. */
export interface Snapshot {
  present: boolean;
  value: Json;
}

/**
 * One atomic cell-storage transaction. Checks run before any changes are made.
 * A failed check rejects with Conflict / not_committed. Await storage.sync()
 * after applying changes when the response must carry a durability proof.
 */
export interface Batch {
  filesystem_checks?: ({ path: string | { bytes_base64: string }; present: false } | { path: string | { bytes_base64: string }; present: true; inode: string; version: string })[];
  filesystem_mutations?: FilesystemMutation[];
  checks?: Record<string, Snapshot>;
  puts?: Record<string, Json>;
  deletes?: string[];

  /** Absolute Unix time in milliseconds. Mutually exclusive with delete_alarm. */
  alarm_at_ms?: number;
  delete_alarm?: boolean;
}

/** Cell-local SQL output; each row follows the order in columns. */
export interface SqlResult {
  columns: string[];
  rows: Json[][];
  written: number;
}

/** Identity of the current cell activation. Treat epoch as an opaque string. */
export interface Identity {
  name: string | null;
  class: string;
  scope: string;
  epoch: string;
}

/** Provider configuration metadata; querying it does not start a sandbox. */
export interface ContainerCapabilities {
  readonly format: 1;
  readonly provider: string;
  readonly environment: "unspecified" | "linux" | "worker_isolate";
  readonly fencing:
    | "unspecified"
    | "native_cell"
    | "local_checks_and_expiry"
    | "provider_enforced";
  readonly operations: readonly string[];
  readonly max_body_bytes: number;
  readonly max_resources: number | null;
  /** Provider offers an authoritative snapshot without backend I/O. */
  readonly synchronous_running: boolean;
  /** Synchronous admission and event-owned startup/signal/destroy controls. */
  readonly queued_lifecycle: boolean;
  /** Native terminal allocation for exec and execOutput. */
  readonly exec_pty: boolean;
}

export interface ContainerStartOptions {
  entrypoint?: string[];
  env?: [string, string][];
  enable_internet?: boolean;
  labels?: [string, string][];
  /** Restore the filesystem from `snapshot()` instead of the image. Only
   * providers that advertise `container.snapshot` accept it. */
  snapshot?: string;
}

/** Provider-owned filesystem snapshot. The ID is opaque; retention follows the
 * provider (Cloudflare keeps a snapshot 30 days after creation or last use). */
export interface ContainerSnapshot {
  readonly id: string;
  readonly size: number | null;
  readonly name: string | null;
}

export interface ContainerExecOptions {
  cmd: string[];
  env?: [string, string][];
  cwd?: string;
  user?: string;
  combined?: boolean;
  pty?: { cols: number; rows: number };
}

export interface ContainerExecInfo {
  /** Verified container-namespace PID; null when unavailable. */
  readonly pid: number | null;
  readonly is_pty: boolean;
}

export interface ContainerExecOutput {
  exit_code: number;
  stdout: Uint8Array;
  stderr: Uint8Array;
}

/** Invocation-owned process streams. Drain stdout and stderr concurrently. */
export interface ContainerExec {
  info(): Promise<ContainerExecInfo>;
  resize(cols: number, rows: number): Promise<null>;
  readStdout(): Promise<Uint8Array>;
  readStderr(): Promise<Uint8Array>;
  write(bytes: Uint8Array): Promise<null>;
  closeStdin(): Promise<null>;
  wait(): Promise<number>;
  kill(signal?: number): Promise<null>;
  /** Release streams without killing the process. */
  release(): Promise<null>;
}

export type ContainerWebSocketEvent =
  | { type: "open"; protocol: string }
  | { type: "text"; text: string }
  | { type: "binary"; data: Uint8Array }
  | { type: "close"; code: number; reason: string; clean: boolean };

/** Event-owned outbound WebSocket, closed when the invocation ends. */
export interface ContainerWebSocket {
  receive(): Promise<ContainerWebSocketEvent>;
  sendText(text: string): Promise<null>;
  sendBinary(bytes: Uint8Array): Promise<null>;
  close(code?: number, reason?: string): Promise<null>;
  release(): Promise<null>;
}

export interface ContainerSocket {
  /** An empty chunk marks EOF. */
  read(): Promise<Uint8Array>;
  write(bytes: Uint8Array): Promise<null>;
  closeWrite(): Promise<null>;
  close(): Promise<null>;
  release(): Promise<null>;
}

/** Portable filesystem metadata; nullable fields are explicitly unknown. */
export interface ContainerFileMetadata {
  readonly name: string;
  readonly kind: "file" | "directory" | "symlink" | "other";
  readonly size: number;
  readonly mode: number;
  readonly modified_ms: number | null;
  readonly link_target: string | null;
}

/** Root-cell provider control. Native execution requires a declared image. */
/** An event-owned HTTP head/prefix and pull reader. Empty chunks are not EOF. */
export interface ContainerResponse {
  readonly status: number;
  readonly headers: Headers;
  readonly body: Uint8Array;
  read(): Promise<Uint8Array | null>;
  chunks(): AsyncIterable<Uint8Array>;
  cancel(): Promise<void>;
}

/** Observation of the configured binding; no remote resource IDs or credentials.
 * A native engine has no remote journal and returns a null generation. */
export interface ContainerReconciliation {
  readonly state: "unbound" | "running" | "stopped" | "deleting" | "deleted";
  readonly generation: string | null;
}

export interface ContainerBindingCapabilities {
  readonly name: string;
  readonly capabilities: Readonly<ContainerCapabilities>;
}

/** Select only providers declared in trusted host configuration. */
export interface ContainerBindings {
  get(name: string): Container;
  list(): Promise<readonly Readonly<ContainerBindingCapabilities>[]>;
}

/** A full checkpoint, not a callable capability. Integer identities use decimal strings. */
export interface SandboxAllocation {
  readonly parent_incarnation: string;
  readonly name: string;
  readonly binding: string;
  readonly parameters_digest: string;
  readonly generation: string;
  readonly revision: string;
  readonly execution_name: string;
  readonly execution_scope: string;
  readonly state: "reserved" | "ready" | "deleting" | "deleted";
}

export interface SandboxParent {
  readonly scope: string;
  readonly incarnation: string;
  readonly revision: string;
  readonly state: "active" | "deleting" | "deleted";
}

export type SandboxOperation =
  | "container.capabilities" | "container.running" | "container.exec_output"
  | "container.file.read" | "container.file.write" | "container.file.stat"
  | "container.file.list" | "container.port.wait_ready" | "container.port.fetch";

export interface Sandboxes {
  start(name: string, binding: string, parameters?: Json): Promise<SandboxAllocation>;
  get(name: string): Promise<SandboxAllocation | null>;
  list(options?: { after?: string | null; limit?: number }): Promise<{
    readonly allocations: readonly SandboxAllocation[];
    readonly next: string | null;
  }>;
  inspect(allocation: SandboxAllocation): Promise<Json>;
  execute(allocation: SandboxAllocation, operation: SandboxOperation, input?: Json): Promise<Json>;
  destroy(allocation: SandboxAllocation): Promise<SandboxAllocation>;
  parent(): Promise<SandboxParent | null>;
  /** Closes allocation admission and schedules durable automatic child cleanup. */
  retire(): Promise<SandboxParent>;
  /** Irreversible parent-data erasure; requires completed cleanup. */
  requestErasure(): Promise<void>;
}

export interface Container {
  capabilities(): Promise<Readonly<ContainerCapabilities>>;
  /** Observe and checkpoint recovery/expiry without creating, resuming or
   * deleting resources. An unresolved create rejects and retains its intent. */
  reconcile(): Promise<Readonly<ContainerReconciliation>>;
  running(): Promise<boolean>;
  /** Opaque run identity, represented as a string to avoid integer rounding. */
  start(options?: ContainerStartOptions): Promise<string>;
  monitor(): Promise<number>;
  destroy(): Promise<null>;
  signal(signal: number): Promise<null>;
  /** Integral milliseconds, at most one day. */
  setInactivityTimeout(timeout_ms: number): Promise<null>;
  /** Capture the running sandbox's filesystem, not its processes or memory.
   * Pass the ID to `start({ snapshot })` for a later generation. */
  snapshot(options?: { name?: string }): Promise<Readonly<ContainerSnapshot>>;
  /** Requires the explicit native HTTP-helper provider profile. Null selects
   * all plain HTTP on port 80; binding is a declared Worker service name. */
  interceptOutboundHttp(target: string | null, binding: string): Promise<null>;
  interceptOutboundHttps(target: string, binding: string): Promise<null>;
  exec(options: ContainerExecOptions): Promise<ContainerExec>;
  /** Combined stdout/stderr limit cannot exceed the host body limit. */
  execOutput(options: ContainerExecOptions, max_bytes?: number): Promise<ContainerExecOutput>;
  /** Canonical absolute UTF-8 container path; bounded regular-file content. */
  readFile(path: string, max_bytes?: number): Promise<Uint8Array>;
  /** Existing parent directory; permissions only (0o000–0o777). A lost reply
   * does not establish whether this non-transactional write was applied. */
  writeFile(
    path: string,
    data: Uint8Array,
    options?: { mode?: number },
  ): Promise<null>;
  statFile(path: string): Promise<Readonly<ContainerFileMetadata>>;
  /** Direct children; refuses a listing that exceeds either budget. Native
   * scans a bounded archive of the directory tree, including descendant data. */
  listFiles(
    path: string,
    options?: { max_bytes?: number; max_entries?: number },
  ): Promise<readonly Readonly<ContainerFileMetadata>[]>;
  port(port: number): {
    waitReady(timeout_ms?: number): Promise<null>;
    /** Abort stops waiting; submitted HTTP effects may already have occurred. */
    fetch(request: RequestData, options?: { signal?: RpcAbortSignal }): Promise<Response>;
    /** Bounded prefix and chunks; cancel or finish reading within this event. */
    fetchStream(request: RequestData, options?: { signal?: RpcAbortSignal }): Promise<ContainerResponse>;
    connect(): Promise<ContainerSocket>;
    connectWebSocket(url: string, headers?: Headers): Promise<
      | {
          upgraded: true;
          protocol: string;
          readonly headers: Headers;
          socket: ContainerWebSocket;
        }
      | { upgraded: false; response: Response }
    >;
  };
}

/** How a facet child starts: its declared class, identity and properties. */
export interface FacetStartup {
  class: string;
  /** A literal child id; omission inherits the parent's identity. */
  id?: string;
  props?: { [key: string]: Json };
}

/**
 * Invocation-scoped authority supplied by the Rust host.
 *
 * Never retain a context for a later invocation. Await every operation before
 * returning, and issue mutations sequentially rather than with Promise.all().
 * Binding names refer to resources configured in the native deployment.
 */
export interface Context {
  /** This root cell's explicitly registered transactional filesystem. */
  readonly fs: Filesystem;

  /** Null for application-level handlers outside a cell. */
  readonly identity: Readonly<Identity> | null;

  /** Invocation-scoped control of this cell’s declared container. */
  readonly container: Container;
  readonly containers: ContainerBindings;
  readonly sandboxes: Sandboxes;
  /** Fetch an outbound response without buffering its complete body. */
  fetchStream(request: RequestData): Promise<LiveResponse>;

  /** Consume an upgrade response capability and obtain its client socket. */
  acceptWebSocket(response: LiveResponse): Promise<WebSocket>;

  /** Create a server endpoint; return its paired upgrade with webSocketResponse(). */
  websocketPair(): Promise<WebSocket>;

  /** Resolve an opaque socket ID within the current invocation. */
  websocket(id: string): WebSocket;

  /** Connect an outbound client endpoint; consume events with next(). */
  connectWebSocket(url: string, protocols?: string[]): Promise<WebSocket>;

  /** List accepted cell sockets, optionally filtered by tag. */
  websockets(tag?: string | null): Promise<WebSocket[]>;

  /** Open an ingress-owned SSE session. Return its response from the opening Fetch. */
  openSse(tags?: string[]): Promise<{ session: SseSession; response: SseResponse }>;

  /** Reacquire a session by ID in the current invocation. */
  sseSession(id: string): SseSession;

  /** List this cell's live SSE sessions, optionally filtered by tag. */
  sseSessions(tag?: string | null): Promise<SseSession[]>;

  /** Read the cell's automatic text request/response pair, or null. */
  getWebSocketAutoResponse(): Promise<[string, string] | null>;

  /** Configure an automatic text reply without waking the cell; null disables it. */
  setWebSocketAutoResponse(pair: [string, string] | null): Promise<null>;

  /** Read the host clock as Unix milliseconds. */
  now(): Promise<number>;

  /** Read a configured application variable, or null when absent. */
  variable(name: string): Promise<string | null>;

  /** Cell-owned SQLite storage; available in cell invocations. */
  readonly storage: {
    read(key: string): Promise<Snapshot>;
    apply(batch: Batch): Promise<null>;

    /** Await the host's configured durability proof for cell writes. */
    sync(): Promise<null>;

    /** Execute cell-local SQL with positional parameters. */
    sql(sql: string, params?: Json[]): Promise<SqlResult>;

    /** Read the cell's alarm time in Unix milliseconds, or null. */
    getAlarm(): Promise<number | null>;
  };

  /** Address a named cell through a configured namespace binding. */
  cell(
    binding: string,
    name: string,
  ): {
    fetch(request: RequestData): Promise<Response>;

    /** Fetch a live cell response that can be forwarded or consumed in chunks. */
    fetchStream(request: RequestData): Promise<LiveResponse>;
  };

  /**
   * Child cells of a shared parent, declared with `Source::shared_facet`.
   * A child's database lives inside the parent's replicated image, and its
   * writes commit with the parent's invocation. Shared cells only.
   */
  readonly facets: {
    /**
     * Address a named child. It opens on the first fetch or RPC, so `startup` runs
     * at most once per handle. `class` names a declared facet class; `id`
     * defaults to the parent's identity. A handle belongs to this invocation
     * and refuses with FacetAborted after upgrade(), abort() or delete().
     */
    get(
      name: string,
      startup: FacetStartup | (() => FacetStartup | Promise<FacetStartup>),
    ): {
      fetch(request: RequestData): Promise<Response>;
      rpc(method: string, ...args: Json[]): Promise<Json>;
    };

    /** Replace a matching implementation, keeping its identity and database. */
    upgrade(
      name: string,
      expected: Omit<FacetStartup, "id">,
      replacement: Omit<FacetStartup, "id">,
    ): Promise<null>;

    /** Retire the running child and keep its database. */
    abort(name: string, reason?: Json): Promise<null>;

    /** Retire the running child and delete its database subtree. */
    delete(name: string): Promise<null>;
  };

  /** JSON operations on a configured shared KV binding. */
  kv(binding: string): {
    get(key: string): Promise<Json>;
    put(
      key: string,
      value: Json,
      options?: { ttl_seconds?: number; metadata?: Json },
    ): Promise<null>;
    delete(key: string): Promise<null>;
    list(options?: {
      prefix?: string;
      limit?: number;
      cursor?: string;
    }): Promise<Json>;
  };

  /** Query a shared SQL binding, distinct from cell-local storage.sql(). */
  sql(binding: string): {
    query(sql: string, params?: Json[]): Promise<Json>;
  };

  /** Enqueue JSON through a configured queue binding. */
  queue(binding: string): {
    send(body: Json, options?: { delay_seconds?: number }): Promise<null>;
  };

  /**
   * Acknowledge or retry a queue message. Omitting id settles the whole batch.
   * Only valid during a queue invocation; delay_seconds applies to retries.
   */
  settle(options: {
    retry: boolean;
    id?: string;
    delay_seconds?: number;
  }): Promise<null>;

  /** Disable retries for the current scheduled invocation. */
  noRetry(): Promise<null>;
}

export interface Alarm {
  scheduled_ms: number;
}

export interface Scheduled extends Alarm {
  cron: string;
}

export interface QueueBatch {
  queue: string;
  messages: {
    id: string;
    attempts: number;
    timestamp_ms: number;
    body: Json;
  }[];
}

/**
 * A cell object lives for one activation. Fields are caches, not durable state.
 * The host must explicitly register each implemented handler.
 */
export interface Cell {
  /** Local JSON calls from the parent. Register EventKind::FacetRpc. */
  facet_rpc?(
    event: { readonly method: string; readonly args: Json[] },
    context: Context,
  ): Json | Promise<Json>;
  /** Native value-only RPC; requires EventKind::CellRpc on the Rust host. */
  cell_rpc?(event: { readonly method: string; readonly args: unknown[] }, context: Context): unknown | Promise<unknown>;
  fetch?(
    request: Request,
    context: Context,
  ): FetchOutput | Promise<FetchOutput>;
  alarm?(alarm: Alarm, context: Context): void | Promise<void>;

  /** Native open notification for a hibernating cell socket. */
  websocket_open?(event: WebSocketOpen, context: Context): void | Promise<void>;

  /** Handle a message using this callback's invocation-scoped socket authority. */
  websocket_message?(
    event: WebSocketMessage,
    context: Context,
  ): void | Promise<void>;

  /** Native close notification, including the close code and reason. */
  websocket_close?(
    event: WebSocketClose,
    context: Context,
  ): void | Promise<void>;
}

/** Application exports loaded by the selected JavaScript backend. */
export interface Application {
  /** Constructors receive no Context; each handler receives its own. */
  cells?: Record<string, new () => Cell>;
  fetch?(
    request: Request,
    context: Context,
  ): FetchOutput | Promise<FetchOutput>;
  queue?(batch: QueueBatch, context: Context): void | Promise<void>;
  scheduled?(event: Scheduled, context: Context): void | Promise<void>;
}

/**
 * A structured SDK-operation failure. This is a type, not a runtime class.
 * An unknown outcome may follow a committed mutation; do not blindly retry it.
 */
export interface CelluleError extends Error {
  code: string;
  outcome: "not_committed" | "locally_committed" | "unknown";
  errno?: string;
  operation?: string;
  /** Confirmed local helper progress; unknown outcomes can include further work. */
  completed_bytes?: number;
}

/** Encode raw bytes using standard padded base64. */
export function bytesToBase64(bytes: Uint8Array): string;

/** Encode UTF-8, replacing unpaired UTF-16 surrogates with U+FFFD. */
export function utf8(text: string): Uint8Array;

/** Build an outgoing buffered response; defaults to status 200 and no headers. */
export function response(
  body?: string | Uint8Array,
  options?: { status?: number; headers?: Headers },
): ResponseData;

/** Build a response with JSON serialization and an application/json header. */
export function jsonResponse(
  value: Json,
  options?: { status?: number; headers?: Headers },
): ResponseData;

/** Build an outgoing cell request; defaults to GET with an empty body. */
export function request(
  url: string,
  options?: { method?: string; headers?: Headers; body?: string | Uint8Array },
): RequestData;

/** Text or binary chunks produced synchronously or asynchronously. */
export type Chunks =
  AsyncIterable<string | Uint8Array> | Iterable<string | Uint8Array>;

/** A producer whose chunks are written with native backpressure. */
export interface StreamingResponseData extends ResponseData {
  chunks: Chunks;
}

/** An upgrade returned by webSocketResponse() for an accepted server socket. */
export interface WebSocketResponseData {
  /** Opaque socket capability; keep it as a string to preserve all ID bits. */
  websocket: string;
  headers: Headers;

  /** Worker socket consumer; returning ends its invocation authority. */
  run?: (socket: WebSocket, context: Context) => void | Promise<void>;
}

/**
 * Native response capability scoped to the current invocation.
 * Return it directly to forward the response, or consume it with chunks().
 * A forwarded response or accepted WebSocket upgrade consumes the capability.
 */
export interface LiveResponse {
  /** Opaque native capability; do not convert it to a number. */
  readonly forward: string;
  readonly status: number;
  readonly headers: Headers;

  /** Buffered prefix, also emitted first by chunks() when nonempty. */
  readonly body: Uint8Array;
  readonly stream: boolean;
  readonly websocket: boolean;

  /** Consume once; stopping iteration releases the native response consumer. */
  chunks(): AsyncIterable<Uint8Array>;

  /** Release the response consumer, including a pending read. */
  cancel(): Promise<null>;
}

export interface SseSession {
  readonly id: string;
  send(data: string): Promise<null>;
  close(): Promise<null>;
}

export interface SseResponse {
  readonly forward: string;
}

/** Supported buffered, streaming, upgrade, and forwarded fetch results. */
export type FetchOutput =
  ResponseData | StreamingResponseData | WebSocketResponseData | LiveResponse | SseResponse;

/** Native cell callback identifying a newly opened socket. */
export interface WebSocketOpen {
  id: string;
  protocol: string;
}

/** Native cell message callback; data decodes the text or base64 wire field. */
export interface WebSocketMessage {
  id: string;
  text?: string;

  /** Base64-encoded binary frame, when present. Prefer the decoded data field. */
  body?: string;
  data: string | Uint8Array;
}

/** Native cell callback identifying a closed socket. */
export interface WebSocketClose {
  id: string;
  code: number;
  reason: string;
  was_clean: boolean;
}

/** Events pulled from a worker server or outbound client socket. */
export type SocketEvent =
  | { type: "open"; protocol: string }
  | { type: "message"; text?: string; body?: string; data: string | Uint8Array }
  | { type: "close"; code: number; reason: string; was_clean: boolean };

/** Invocation-scoped facade over the native WebSocket endpoint. */
export interface WebSocket {
  /** Opaque native ID; never convert it to a JavaScript number. */
  readonly id: string;

  /** Accept a server socket; hibernating cell sockets use registered callbacks. */
  accept(options?: { hibernating?: boolean; tags?: string[] }): Promise<null>;

  /** Send one text or binary frame within the native frame-size limit. */
  send(data: string | Uint8Array): Promise<null>;

  /** Start the close handshake; defaults to code 1000 and an empty reason. */
  close(code?: number, reason?: string): Promise<null>;

  /** Pull an event from a worker server or accepted outbound client endpoint. */
  next(): Promise<SocketEvent>;

  /** Store JSON on the native socket for later cell callbacks. */
  setAttachment(value: Json): Promise<null>;

  /** Read the attachment, or null when absent. */
  getAttachment(): Promise<Json>;

  /** Read the tags supplied when accepting a hibernating socket. */
  tags(): Promise<string[]>;

  /** Last automatic response time in Unix milliseconds, or null. */
  autoResponseTimestamp(): Promise<number | null>;

  /** Read the negotiated protocol, outbound URL, and native connection state. */
  info(): Promise<{
    protocol: string;
    url: string | null;
    state: "Connecting" | "Open" | "Closing" | "Closed";
  }>;
}

/** Stream bounded text or byte chunks under the original invocation. */
export function streamResponse(
  chunks: Chunks,
  options?: { status?: number; headers?: Headers },
): StreamingResponseData;

/** Format one SSE event, preserving multiline data and validating field values. */
export function sseEvent(
  data: string,
  options?: { event?: string; id?: string; retry?: number },
): string;

/** Pass already formatted SSE events, for example from sseEvent(). */
export function sseResponse(
  events: Chunks,
  options?: { status?: number; headers?: Headers },
): StreamingResponseData;

/** Build an upgrade; workers supply run, while hibernating cells use callbacks. */
export function webSocketResponse(
  socket: WebSocket,
  options?: { headers?: Headers; run?: WebSocketResponseData["run"] },
): WebSocketResponseData;

/** Byte paths preserve names that cannot be represented as UTF-8. */
export type FilesystemPath = string | Uint8Array;
/** Numeric inputs must be safe integers; bigint/decimal strings preserve i64 values. */
export type FilesystemInteger = number | bigint | string;
export interface FileOpenOptions {
  access?: "read" | "write" | "read_write";
  create?: boolean;
  create_new?: boolean;
  truncate?: boolean;
  append?: boolean;
  mode?: number;
}
export interface FileStat {
  readonly inode: bigint;
  readonly kind: "File" | "Directory";
  readonly mode: number;
  readonly uid: number;
  readonly gid: number;
  readonly size: bigint;
  readonly nlink: bigint;
  readonly atime_ns: bigint;
  readonly mtime_ns: bigint;
  readonly ctime_ns: bigint;
  readonly version: bigint;
  readonly allocated_bytes: bigint;
}
export interface File {
  readonly handle: string;
  read(count: number): Promise<Uint8Array>;
  pread(count: number, offset: FilesystemInteger): Promise<Uint8Array>;
  write(data: Uint8Array): Promise<number>;
  pwrite(data: Uint8Array, offset: FilesystemInteger): Promise<number>;
  readExact(count: number): Promise<Uint8Array>;
  /** May commit a prefix before failing; several writes are not one transaction. */
  writeAll(data: Uint8Array): Promise<void>;
  lseek(offset: FilesystemInteger, whence?: "start" | "current" | "end"): Promise<bigint>;
  fstat(): Promise<FileStat>;
  ftruncate(size: FilesystemInteger): Promise<null>;
  fchmod(mode: number): Promise<null>;
  dup(): Promise<File>;
  close(): Promise<null>;
  fsync(): Promise<null>;
  fdatasync(): Promise<null>;
}
export interface DirectoryEntry {
  readonly name: Uint8Array;
  readonly inode: bigint;
  readonly kind: "File" | "Directory";
}
export interface Directory {
  readonly handle: string;
  readdir(): Promise<DirectoryEntry | null>;
  /** Positive limit within the captured page bound; invalid limits preserve the cursor. */
  readPage(limit: number): Promise<DirectoryEntry[]>;
  telldir(): Promise<string>;
  seekdir(cookie: string): Promise<null>;
  rewinddir(): Promise<null>;
  closedir(): Promise<null>;
  fstat(): Promise<FileStat>;
  fsync(): Promise<null>;
}
export interface FilesystemLimits {
  readonly max_file_bytes: bigint;
  readonly max_logical_bytes: bigint;
  readonly max_allocated_bytes: bigint;
  readonly max_inodes: bigint;
  readonly max_transfer_bytes: number;
  readonly max_file_helper_bytes: number;
  readonly max_handles: number;
  /** Shared by all cells in this host execution domain. */
  readonly max_host_handles: number;
  readonly max_path_bytes: number;
  readonly max_path_depth: number;
  readonly max_discarded_ranges: number;
  readonly gc_batch_chunks: number;
  readonly max_transaction_operations: number;
  readonly max_transaction_bytes: number;
  readonly max_directory_entries: number;
  readonly max_namespace_directories: number;
}
export interface FilesystemCapabilities {
  /** Guest transport ceilings; transfer/helper/page limits below are effective limits. */
  readonly transport: {
    readonly max_value_bytes: number;
    readonly max_body_bytes: number;
    readonly max_batch_operations: number;
  };
  readonly logical_uid: number;
  readonly logical_gid: number;
  readonly creation_mask: number;
  /** Class policy restricts mutations of this filesystem, independent of KV. */
  readonly read_only: boolean;
  readonly regular_files: boolean;
  readonly directories: boolean;
  readonly positional_io: boolean;
  readonly directory_relative: boolean;
  readonly transactions: boolean;
  readonly symlinks: boolean;
  readonly hard_links: boolean;
  readonly advisory_locks: boolean;
  readonly atime: boolean;
  readonly limits: FilesystemLimits;
}
export interface FilesystemStatVfs {
  readonly logical_bytes: bigint;
  readonly allocated_bytes: bigint;
  readonly inodes: bigint;
  readonly available_logical_bytes: bigint;
  readonly available_allocated_bytes: bigint;
  readonly available_inodes: bigint;
  readonly chunk_bytes: number;
}
export interface Filesystem {
  capabilities(): Promise<FilesystemCapabilities>;
  statvfs(): Promise<FilesystemStatVfs>;
  open(path: FilesystemPath, options?: FileOpenOptions): Promise<File>;
  creat(path: FilesystemPath, mode?: number): Promise<File>;
  openat(directory: Directory, path: FilesystemPath, options?: FileOpenOptions): Promise<File>;
  stat(path: FilesystemPath): Promise<FileStat>;
  lstat(path: FilesystemPath): Promise<FileStat>;
  fstatat(directory: Directory, path: FilesystemPath, no_follow?: boolean): Promise<FileStat>;
  truncate(path: FilesystemPath, size: FilesystemInteger): Promise<null>;
  mkdir(path: FilesystemPath, mode?: number): Promise<null>;
  mkdirat(directory: Directory, path: FilesystemPath, mode?: number): Promise<null>;
  rmdir(path: FilesystemPath): Promise<null>;
  unlink(path: FilesystemPath): Promise<null>;
  unlinkat(directory: Directory, path: FilesystemPath, remove_directory?: boolean): Promise<null>;
  rename(old: FilesystemPath, path: FilesystemPath): Promise<null>;
  renameat(old_directory: Directory, old: FilesystemPath, new_directory: Directory, path: FilesystemPath): Promise<null>;
  chmod(path: FilesystemPath, mode: number): Promise<null>;
  utimens(path: FilesystemPath, mtime_ns?: FilesystemInteger | null): Promise<null>;
  opendir(path: FilesystemPath): Promise<Directory>;
  readFile(path: FilesystemPath, max_bytes?: number | null): Promise<Uint8Array>;
  writeFile(path: FilesystemPath, data: Uint8Array): Promise<null>;
  sync(): Promise<null>;
  collectGarbage(): Promise<number>;
  replaceFile(path: FilesystemPath, data: Uint8Array): Promise<null>;
  editFile(path: FilesystemPath, expected: FileVersion, edit: FileEdit): Promise<FileVersion>;
  /** Positive limit within the captured page bound. */
  readDir(path: FilesystemPath, limit?: number, cursor?: DirectoryCursor | null): Promise<DirectoryPage>;
}

/** Already encoded, bounded effects committed with the storage batch receipt. */
export type FilesystemMutation =
  | { op: "write_file" | "replace_file"; path: string | { bytes_base64: string }; data_base64: string }
  | { op: "edit_file"; path: string | { bytes_base64: string }; inode: string; version: string; offset: string; delete_bytes: string; data_base64: string }
  | { op: "mkdir" | "chmod"; path: string | { bytes_base64: string }; mode: number }
  | { op: "unlink" | "rmdir"; path: string | { bytes_base64: string } }
  | { op: "rename"; old: string | { bytes_base64: string }; new: string | { bytes_base64: string } }
  | { op: "truncate"; path: string | { bytes_base64: string }; size: string };

export interface FileVersion { readonly inode: bigint; readonly version: bigint }
export interface FileEdit { offset: FilesystemInteger; delete_bytes: FilesystemInteger; insert: Uint8Array }
/** Treat as opaque; the owner validates cell and directory identity. */
export interface DirectoryCursor { readonly scope: string; readonly inode: string; readonly position: string }
export interface DirectoryPage { readonly entries: readonly DirectoryEntry[]; readonly next: DirectoryCursor | null }
