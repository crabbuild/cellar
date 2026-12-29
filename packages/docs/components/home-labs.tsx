// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"use client";
import { Choice, Segments, RangeControl, SwitchControl } from "./controls";
import Link from "next/link";
import { RouteLine } from "./route-line";
import {
  Network,
  Database,
  Box,
  ReceiptText,
  ScrollText,
  Cloud,
} from "lucide-react";
import { useState } from "react";
import { ArrowRight, RotateCcw, Plus, Check, Clock3 } from "lucide-react";
import { Button } from "./ui/button";
import { useInteractive } from "./interactive";
import { BindingMap, ProofMap } from "./request-maps";
import { raftProof } from "@/lib/proof";

const bindings = ["COUNTERS", "COUNTER_ALIAS", "OTHER_COUNTERS"];
const routes = [
  "Counter / alpha",
  "Counter / beta",
  "OtherCounter / alpha",
  "OtherCounter / beta",
];

export function IdentityDemo({ inGuide = false }: { inGuide?: boolean }) {
  const ready = useInteractive();
  const [binding, select] = useState(0);
  const [name, pick] = useState(0);
  const [counts, update] = useState([0, 0, 0, 0]);
  const active = (binding === 2 ? 2 : 0) + name;
  const key = name ? "beta" : "alpha";
  const path = "/bindings/" + bindings[binding] + "/" + key;
  return (
    <section
      className="wrap start-panel home-model"
      id="cells"
      aria-label="Cell identity simulator"
    >
      <div>
        <span className="eyebrow">
          {inGuide ? "Core concepts" : "Cell identity"}
        </span>
        <h2>
          {inGuide ? "Which cell gets the write?" : "What identifies a cell?"}
        </h2>
        {!inGuide && (
          <p>
            A cell is a named instance of a class. A binding selects the class,
            then the name selects the database. Here, alpha and beta are
            separate counters.
          </p>
        )}
        <p>
          Increment alpha. Switch to COUNTER_ALIAS to read the same count, then
          try beta.
        </p>
        <div className="model-options">
          <label>
            Binding
            <Choice
              label="Binding"
              value={bindings[binding]}
              options={bindings.map((b) => [b, b])}
              onChange={(b) => select(bindings.indexOf(b))}
            />
          </label>
          <div>
            Name
            <Segments
              items={["alpha", "beta"]}
              label="Cell name"
              value={key}
              onChange={(v) => pick(v === "alpha" ? 0 : 1)}
            />
          </div>
        </div>
        <div className="row model-actions">
          <Button
            disabled={!ready}
            onClick={() =>
              update((c) => c.map((v, i) => (i === active ? v + 1 : v)))
            }
          >
            <Plus data-icon="inline-start" /> Increment {key}
          </Button>
          <Button
            variant="ghost"
            disabled={!ready}
            onClick={() => {
              update([0, 0, 0, 0]);
              pick(0);
              select(0);
            }}
          >
            <RotateCcw data-icon="inline-start" />
            Reset
          </Button>
        </div>
        <Link
          prefetch={false}
          className="text-link"
          href={inGuide ? "/docs/examples/bindings/" : "/docs/concepts/cells/"}
        >
          {inGuide ? "Open the bindings example" : "Explore cell identity"}{" "}
          <ArrowRight size={16} />
        </Link>
      </div>
      <figure className="routing-demo" data-visual="identity">
        <div className="diagram-bar">
          <span>Simulation</span>
          <code>POST {path}</code>
        </div>
        <BindingMap
          bindings={bindings}
          binding={binding}
          routes={routes}
          active={active}
          counts={counts}
          select={select}
          choose={(id) => {
            if (id >= 2) select(2);
            else if (binding === 2) select(0);
            pick(id % 2);
          }}
        />
        <RouteLine
          name="Selected cell"
          stops={[
            {
              icon: Network,
              label: "Binding",
              detail: binding === 1 ? "Alias" : "Direct",
              state: "active",
            },
            { icon: Box, label: "Name", detail: key, state: "active" },
            {
              icon: Database,
              label: "SQLite",
              detail: "count = " + counts[active],
              state: "done",
            },
          ]}
        />
        <figcaption aria-live="polite">
          <code>{'{"count":' + counts[active] + "}"}</code>{" "}
          <span>
            {binding === 2
              ? "OtherCounter owns separate state."
              : "Both aliases share Counter / " + key + "."}
          </span>
        </figcaption>
      </figure>
    </section>
  );
}

export function ReplicationDemo() {
  const [votes, setVotes] = useState(2);
  const [s3, requireS3] = useState(false);
  const [archive, setArchive] = useState(false);
  const commit = votes >= 2;
  const ready = commit && archive;
  const result = raftProof(3, votes, commit, ready, s3);
  return (
    <section
      id="durability"
      className="proof-band"
      aria-label="Raft durability simulator"
    >
      <div className="wrap start-panel proof-demo">
        <div>
          <span className="eyebrow">Durability · Experimental Multi-Raft</span>
          <h2>When can the leader reply?</h2>
          <p>
            Follow entry 42 in one group. Quorum needs a majority, a published
            image and a verified receipt. S3 also needs verified archive
            coverage.
          </p>
          <p>
            Drag the slider to change the vote count. Switch to S3 and bring the
            archive online.
          </p>
          <Segments
            items={["Quorum", "S3"]}
            label="Write durability"
            value={s3 ? "S3" : "Quorum"}
            onChange={(v) => requireS3(v === "S3")}
          />
          <div className="vote-range">
            <span>Voters acknowledging</span>
            <output>{votes} / 3</output>
            <RangeControl
              label="Voters acknowledging"
              value={votes}
              min={1}
              max={3}
              onChange={setVotes}
            />
          </div>
          <SwitchControl
            label="Archive available"
            checked={archive}
            onChange={setArchive}
          />
          <Link prefetch={false} className="text-link" href="/docs/durability/">
            Compare durability modes <ArrowRight size={16} />
          </Link>
        </div>
        <figure data-visual="replication">
          <ProofMap
            votes={votes}
            published={commit}
            archived={ready}
            required={s3}
            title={result.title}
            setVotes={setVotes}
          />
          <RouteLine
            name="Quorum and S3 evidence"
            stops={[
              {
                icon: ScrollText,
                label: "Log",
                detail: commit ? "Committed" : "No majority",
                state: commit ? "done" : "blocked",
              },
              {
                icon: ReceiptText,
                label: "Receipt",
                detail: commit ? "Verified" : "Pending",
                state: commit ? "done" : undefined,
              },
              {
                icon: Cloud,
                label: "Archive",
                detail: ready ? "Through 42" : s3 ? "Required" : "Optional",
                state: ready ? "done" : s3 ? "blocked" : undefined,
              },
            ]}
          />
          <figcaption role="status" data-ok={result.allowed}>
            {result.allowed ? <Check size={21} /> : <Clock3 size={21} />}
            <div>
              <strong>{result.title}</strong>
              <p>{result.text}</p>
            </div>
          </figcaption>
          <small>
            Assumes a ready leader, immediate publication after commit and
            verification when storage is available.
          </small>
        </figure>
      </div>
    </section>
  );
}
