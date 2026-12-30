// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

const STAGED = "/documents/staged";
const PUBLISHED = "/documents/published";
const MTIME_NS = 1_700_000_000_123_456_789n;
const PAYLOAD = Uint8Array.from({ length: 8195 }, (_, index) =>
  index < 8192 ? index % 256 : [0, 255, 128][index - 8192],
);
let retiredFile;

function metadataJson(value) {
  return JSON.stringify(value, (_, field) =>
    typeof field === "bigint" ? String(field) : field,
  );
}

function check(condition, message) {
  if (!condition) throw new Error(message);
}

function snapshotResponse(value) {
  return response(metadataJson(value), {
    headers: [["content-type", "application/json"]],
  });
}

async function snapshot(ctx) {
  const fs = ctx.fs;
  const metadata = await fs.stat(PUBLISHED);
  check(
    metadataJson(await fs.lstat(PUBLISHED)) === metadataJson(metadata),
    "lstat changed the file",
  );
  try {
    await fs.stat(STAGED);
    throw new Error("renamed file remains reachable under its old name");
  } catch (error) {
    if (
      error.code !== "Filesystem" ||
      error.errno !== "ENOENT" ||
      error.outcome !== "not_committed"
    ) {
      throw error;
    }
  }
  const file = await fs.open(PUBLISHED);
  let payload;
  try {
    check(
      metadataJson(await file.fstat()) === metadataJson(metadata),
      "descriptor selected a different inode",
    );
    payload = bytesToBase64(await file.readExact(PAYLOAD.length));
  } finally {
    await file.close();
  }
  check(
    payload === bytesToBase64(await fs.readFile(PUBLISHED)),
    "file APIs disagree",
  );
  return {
    scope: ctx.identity.scope,
    file: metadata,
    directory: await fs.stat("/documents"),
    payload,
    business: (await ctx.storage.read("business")).value,
  };
}

class Files {
  async fetch(incoming, ctx) {
    const fs = ctx.fs;
    if (incoming.method === "POST" && incoming.url.endsWith("/publish")) {
      await fs.mkdir("/documents", 0o700);
      await ctx.storage.apply({
        filesystem_checks: [{ path: STAGED, present: false }],
        filesystem_mutations: [
          {
            op: "write_file",
            path: STAGED,
            data_base64: bytesToBase64(PAYLOAD),
          },
        ],
        puts: { business: { published: true, bytes: PAYLOAD.length } },
      });
      // Keep the invocation-local descriptor across rename and try it again
      // from the successor's callback after the original owner stops.
      retiredFile = await fs.open(STAGED, { access: "read_write" });
      const inode = (await retiredFile.fstat()).inode;
      await retiredFile.fchmod(0o640);
      await fs.rename(STAGED, PUBLISHED);
      await fs.utimens(PUBLISHED, MTIME_NS);
      check(
        metadataJson(await retiredFile.fstat()) ===
          metadataJson(await fs.stat(PUBLISHED)),
        "rename changed the file behind its open descriptor",
      );
      await fs.sync();
      return snapshotResponse({
        original_inode: inode,
        snapshot: await snapshot(ctx),
      });
    }
    if (incoming.method === "GET" && incoming.url.endsWith("/recover")) {
      check(
        retiredFile !== undefined,
        "original descriptor was never captured",
      );
      const old = retiredFile;
      retiredFile = undefined;
      let retired;
      try {
        await old.pwrite(utf8("stale descriptor must not mutate"), 0n);
      } catch (error) {
        retired = {
          code: error.code,
          outcome: error.outcome,
          operation: error.operation,
          completed_bytes: error.completed_bytes,
        };
      }
      check(retired !== undefined, "successor accepted a retired descriptor");
      return snapshotResponse({ retired, snapshot: await snapshot(ctx) });
    }
    if (incoming.method === "GET" && incoming.url.endsWith("/state")) {
      return snapshotResponse(await snapshot(ctx));
    }
    return response("", { status: 404 });
  }
}

const app = {
  async fetch(incoming, ctx) {
    const nested = await ctx
      .cell("FILES", "document")
      .fetch(request(incoming.url, { method: incoming.method }));
    return response(nested.body, {
      status: nested.status,
      headers: nested.headers,
    });
  },
  cells: { Files },
};
