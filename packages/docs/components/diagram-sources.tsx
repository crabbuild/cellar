// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
import { CodeXml } from "lucide-react";
import { sha } from "@/lib/source";
import { readExcerpt } from "@/scripts/code";
import type { Excerpt } from "@/content/excerpts";

const sources = {
  counter: { Routing: "route", Handler: "count" },
  fleet: {
    "Node log": "replicationLog",
    "Output gate": "gate",
    "Owner check": "ownerCheck",
  },
  raft: {
    Directory: "rangeLookup",
    Version: "cellVersion",
    Publication: "stronger",
    Receipt: "commandPermit",
  },
  rpc: { Endpoint: "rpc", Handler: "counter", Cancellation: "abortCall" },
} satisfies Record<string, Record<string, Excerpt>>;

// Resolve the same checked ranges used by the code examples, at export time.
export function DiagramSources({ topic }: { topic: keyof typeof sources }) {
  return (
    <div className="diagram-sources">
      <CodeXml aria-hidden size={17} />
      Source
      {Object.entries(sources[topic]).map(([label, id]) => {
        const { link, caption } = readExcerpt(id, label, sha);
        return (
          <a key={label} href={link} title={caption}>
            {label}
          </a>
        );
      })}
    </div>
  );
}
