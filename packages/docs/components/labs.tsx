// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
"use client";
import { SwitchControl } from "./controls";
import { InteractiveButton } from "./interactive";
import { useState } from "react";
import {
  Database,
  HardDrive,
  FileStack,
  LockKeyhole,
  Send,
  FolderOpen,
  Map,
  Crown,
  ScrollText,
  ReceiptText,
  Box,
  Cloud,
  Check,
  Clock3,
  RotateCcw,
  Power,
  ArrowRight,
} from "lucide-react";
import { RouteLine } from "./route-line";
import { GroupPublication, sampleCells } from "./group-publication";
import { Replica, TileGradients, ReplicationLinks } from "./replica";
import { ArchiveChart } from "./concept-labs";
import { majority, raftProof } from "@/lib/proof";
import { href } from "@/lib/model";

function Result({
  ok,
  title,
  text,
}: {
  ok: boolean;
  title: string;
  text: string;
}) {
  return (
    <div className={"verdict " + (ok ? "positive" : "holding")} role="status">
      {ok ? <Check size={18} /> : <Clock3 size={18} />}
      <div>
        <strong>{title}</strong>
        <p>{text}</p>
      </div>
    </div>
  );
}
function Toggle({
  on,
  toggle,
  label,
}: {
  on: boolean;
  toggle: () => void;
  label: string;
}) {
  return <SwitchControl label={label} checked={on} onChange={toggle} />;
}
export function RaftLab({ mode }: { mode: "multi-raft" | "quorum" | "s3" }) {
  const topology = mode === "multi-raft",
    archive = mode === "s3";
  const [total, size] = useState(3);
  const [offline, setOffline] = useState<number[]>([]);
  const [selection, choose] = useState({ group: 0, target: 0 });
  const { group: selectedGroup, target } = selection;
  const [image, publish] = useState(true);
  const [stored, store] = useState(false);
  const [min, minimum] = useState(false);
  const [lost, lose] = useState(false);
  const members = Array.from({ length: total }, (_, i) => i);
  const voters = members.filter((i) => !offline.includes(i));
  const votes = voters.length;
  const lead = (group: number) =>
    votes >= majority(total)
      ? (voters.find((i) => i >= group) ?? voters[0])
      : -1;
  const result = raftProof(total, votes, image, stored, min || archive);
  const reset = () => {
    setOffline([]);
    publish(true);
    store(false);
    minimum(false);
    lose(false);
    size(3);
    choose({ group: 0, target: 0 });
  };
  const viewGroups = topology ? [0, 1] : [0];
  const leader = lead(selectedGroup);
  const committed = votes >= majority(total);
  const published = committed && image;
  const covered = published && stored;
  return (
    <section
      className="lab"
      data-visual={mode}
      aria-label="Interactive Raft simulation"
    >
      <div className="lab-head">
        <span>
          {topology
            ? "Group placement"
            : archive
              ? "Archive coverage"
              : "Majority calculator"}
        </span>
        <InteractiveButton onClick={reset}>
          <RotateCcw size={14} />
          Reset
        </InteractiveButton>
      </div>
      <div className="lab-body">
        {topology ? (
          <div className="segmented">
            {viewGroups.map((group) =>
              sampleCells[group].map(({ name }, i) => (
                <InteractiveButton
                  key={name}
                  aria-pressed={group === selectedGroup && i === target}
                  onClick={() => choose({ group, target: i })}
                >
                  {name}
                </InteractiveButton>
              )),
            )}
          </div>
        ) : (
          <div className="segmented">
            {[3, 5].map((n) => (
              <InteractiveButton
                key={n}
                aria-pressed={total === n}
                onClick={() => {
                  size(n);
                  setOffline([]);
                }}
              >
                {n} voters
              </InteractiveButton>
            ))}
          </div>
        )}
        <p className="lab-help">
          {topology
            ? "Choose a cell for entry 42. Turn off a node to see which group needs a new leader."
            : "Toggle voters to test a new command at log position 42. A majority needs " +
              majority(total) +
              " votes."}
        </p>
        {topology && (
          <RouteLine
            name="Look up a cell"
            stops={[
              {
                icon: Box,
                label: "Cell",
                detail: sampleCells[selectedGroup][target].name,
                state: "active",
              },
              {
                icon: Map,
                label: "Directory",
                detail: "Group " + (selectedGroup + 1),
                state: "active",
              },
              {
                icon: Crown,
                label: "Leader",
                detail: leader === -1 ? "Unavailable" : "Node N" + (leader + 1),
                state: committed ? "done" : "blocked",
              },
            ]}
          />
        )}
        <div className="topology">
          <svg
            width="0"
            height="0"
            aria-hidden
            style={{ position: "absolute" }}
          >
            <TileGradients />
          </svg>
          {viewGroups.map((g) => {
            const active = g === selectedGroup;
            const primary = lead(g);
            return (
              <div className="group-line" key={g} data-selected={active}>
                <div className="row between">
                  <strong>
                    {topology ? (g ? "G2 · Room 7" : "G1 · Carts") : "Group 1"}
                  </strong>
                  <small>
                    {votes}/{total} online · {majority(total)} needed
                  </small>
                </div>
                <div className="replicas">
                  <ReplicationLinks
                    columns={total}
                    group={g}
                    leader={primary === -1 ? null : primary}
                    voters={voters}
                  />
                  {members.map((id) => (
                    <div
                      className="replica"
                      key={id}
                      data-state={
                        offline.includes(id)
                          ? "down"
                          : primary === id
                            ? "leader"
                            : "voter"
                      }
                    >
                      <svg viewBox="-42 -25 84 65" aria-hidden>
                        <Replica
                          group={g}
                          x={0}
                          y={0}
                          leader={primary === id}
                          online={!offline.includes(id)}
                        />
                      </svg>
                      <span>
                        {offline.includes(id)
                          ? "Offline"
                          : primary === id
                            ? "Leader"
                            : "Voter"}
                      </span>
                    </div>
                  ))}
                </div>
              </div>
            );
          })}
          <div className="replicas switches">
            {members.map((id) => (
              <InteractiveButton
                key={id}
                title={"Toggle node " + (id + 1)}
                aria-pressed={!offline.includes(id)}
                onClick={() =>
                  setOffline(
                    offline.includes(id)
                      ? offline.filter((i) => i !== id)
                      : [...offline, id],
                  )
                }
              >
                <Power size={14} />
                {"N" + (id + 1)}
              </InteractiveButton>
            ))}
          </div>
        </div>
        {topology ? (
          <>
            <div className="publication-panel">
              <div className="map-outcome">
                <strong>Write at position 42</strong>
                <Toggle
                  label="Publish durable image"
                  on={image}
                  toggle={() => publish(!image)}
                />
              </div>
              <GroupPublication
                group={selectedGroup}
                target={target}
                committed={committed}
                published={image}
              />
            </div>
            <Result
              ok={published}
              title={
                committed
                  ? "Group " +
                    (selectedGroup + 1) +
                    " routes to N" +
                    (leader + 1)
                  : "No group can elect a leader"
              }
              text={
                !committed
                  ? "Both groups use the same three nodes here. Each needs two voters. Restore a node before admitting another write."
                  : !published
                    ? "The log has committed entry 42. The previous root remains visible until publication. The reply must wait."
                    : selectedGroup === 1
                      ? "Room 7 advances in its own group. The same nodes also host the carts, whose log stays at 41."
                      : "Entry 42 changes only " +
                        sampleCells[0][target].name +
                        ". The new group root still points to the other cart’s previous SQLite image."
              }
            />
          </>
        ) : (
          <>
            {archive ? (
              <ArchiveChart
                commit={votes >= majority(total)}
                image={image}
                archive={stored}
              />
            ) : (
              <RouteLine
                name="Proof for log position 42"
                stops={[
                  {
                    icon: ScrollText,
                    label: "Group log",
                    detail: committed
                      ? "Committed"
                      : majority(total) + " needed",
                    state: committed ? "done" : "blocked",
                  },
                  {
                    icon: ReceiptText,
                    label: "Receipt",
                    detail: published ? "Verified" : "Await image",
                    state: published
                      ? "done"
                      : committed
                        ? "blocked"
                        : undefined,
                  },
                  {
                    icon: Cloud,
                    label: min ? "S3 required" : "Optional S3",
                    detail: "Through " + (covered ? 42 : 41),
                    state: covered
                      ? "done"
                      : min && published
                        ? "blocked"
                        : undefined,
                  },
                ]}
              />
            )}
            <div className="toggles">
              <Toggle
                label="Publish durable image"
                on={image}
                toggle={() => publish(!image)}
              />
              <Toggle
                label="Archive through 42"
                on={stored}
                toggle={() => store(!stored)}
              />
              {!archive && (
                <Toggle
                  label="S3 namespace minimum"
                  on={min}
                  toggle={() => minimum(!min)}
                />
              )}
              <Toggle
                label="Lose the reply"
                on={lost}
                toggle={() => lose(!lost)}
              />
            </div>
            {lost && result.allowed ? (
              <Result
                ok={false}
                title="Committed · caller uncertain"
                text="The proof passed, but the caller received no answer. Reconcile using the same command ID, input and retry deadline."
              />
            ) : (
              <Result ok={result.allowed} {...result} />
            )}
          </>
        )}
        <p className="small">
          Experimental · Each simulation assumes fixed voters, valid authority
          and a successful election whenever a majority is available.
        </p>
      </div>
    </section>
  );
}
export function StorageLab({ mode }: { mode: "local" | "bucket" | "fleet" }) {
  const local = mode === "local",
    fleet = mode === "fleet";
  const [peer, setPeer] = useState(true),
    [upload, setUpload] = useState(false),
    [valid, setValid] = useState(true);
  const [count, change] = useState(0),
    [beta, select] = useState(false),
    [other, changeOther] = useState(0);
  const [note, setNote] = useState(
    "Select a counter and write to it. Then simulate restarting the process.",
  );
  const ok = valid && (upload || (fleet && peer));
  return (
    <section className="lab" data-visual={mode}>
      <div className="lab-head">
        {local ? "Restart a local counter" : "Output gate simulator"}
        <InteractiveButton
          onClick={() => {
            setPeer(true);
            setUpload(false);
            setValid(true);
            change(0);
            changeOther(0);
            select(false);
            setNote("Both counters start at zero.");
          }}
        >
          <RotateCcw size={14} />
          Reset
        </InteractiveButton>
      </div>
      <div className="lab-body">
        {local ? (
          <>
            <RouteLine
              name="Local state"
              stops={[
                {
                  icon: Box,
                  label: "Counter",
                  detail: beta ? "beta" : "alpha",
                  state: "active",
                },
                {
                  icon: FolderOpen,
                  label: "State root",
                  detail: "Local disk",
                  state: "active",
                },
                {
                  icon: Database,
                  label: "SQLite",
                  detail: "count = " + (beta ? other : count),
                  state: "done",
                },
              ]}
            />
            <div className="replicas">
              {[count, other].map((n, i) => (
                <InteractiveButton
                  key={i}
                  className="cell-value"
                  aria-pressed={beta === !!i}
                  onClick={() => select(!!i)}
                >
                  <Database />
                  {i ? "beta" : "alpha"} · {n}
                </InteractiveButton>
              ))}
            </div>
            <div className="row toggles">
              <InteractiveButton
                className="button primary-btn"
                onClick={() => {
                  if (beta) changeOther(other + 1);
                  else change(count + 1);
                  setNote(
                    "The selected SQLite store changed. The other count is independent.",
                  );
                }}
              >
                POST +1
              </InteractiveButton>
              <InteractiveButton
                className="button"
                onClick={() =>
                  setNote(
                    "The same state directory reopened. Both counters retained their values.",
                  )
                }
              >
                Restart
              </InteractiveButton>
              <InteractiveButton
                className="button"
                onClick={() => {
                  change(0);
                  changeOther(0);
                  setNote(
                    "The simulated local state was deleted. Both names start fresh.",
                  );
                }}
              >
                Simulate clean
              </InteractiveButton>
            </div>
            <Result ok title="Local simulation" text={note} />
          </>
        ) : (
          <>
            <RouteLine
              name="Write proof"
              stops={[
                {
                  icon: Database,
                  label: "SQLite",
                  detail: "Committed",
                  state: "done",
                },
                {
                  icon: FileStack,
                  label: "LTX",
                  detail: "WAL capture",
                  state: "done",
                },
                {
                  icon: valid ? Send : LockKeyhole,
                  label: "Owner",
                  detail: valid ? "Current" : "Fenced",
                  state: valid ? "active" : "blocked",
                },
              ]}
            />
            <div className="proof-lanes">
              {fleet && (
                <>
                  <div data-ok={peer}>
                    <HardDrive />
                    Follower log
                    <strong>
                      {peer ? "All disks synced" : "Sync pending"}
                    </strong>
                  </div>
                  <span>or</span>
                </>
              )}
              <div data-ok={upload && valid}>
                <Cloud />
                Bucket
                <strong>
                  {!upload
                    ? "Upload pending"
                    : valid
                      ? "Owner verified"
                      : "Stale epoch"}
                </strong>
              </div>
            </div>
            <div className="lab-caption" data-open={ok}>
              {ok ? <Send size={17} /> : <LockKeyhole size={17} />}Output gate ·{" "}
              {ok ? "Release" : "Hold"}
            </div>
            <div className="toggles">
              {fleet && (
                <Toggle
                  label="Peer proof"
                  on={peer}
                  toggle={() => setPeer(!peer)}
                />
              )}
              <Toggle
                label="Upload proven"
                on={upload}
                toggle={() => setUpload(!upload)}
              />
              <Toggle
                label="Valid owner"
                on={valid}
                toggle={() => setValid(!valid)}
              />
            </div>
            <Result
              ok={ok}
              title={
                ok
                  ? "Success can be released"
                  : valid
                    ? "Waiting for proof"
                    : "Owner fenced"
              }
              text={
                !valid
                  ? "A stale activation cannot release success, even with durable data."
                  : !ok
                    ? "A local commit may exist. Withhold success until the required evidence is available."
                    : fleet && peer && !upload
                      ? "Follower proof covers the write. A restore must include any acknowledged history missing from the bucket."
                      : "The bucket proof covers this write and the owner still has authority."
              }
            />
          </>
        )}
      </div>
    </section>
  );
}
const models = [
  ["local", "Local", "Development store"],
  ["bucket", "Bucket", "Upload proof"],
  ["fleet", "Fleet", "Peer or bucket"],
  ["quorum", "Quorum", "Raft and publication"],
  ["s3", "S3", "Raft and archive"],
];
export function ModePicker() {
  const [selected, set] = useState(3);
  return (
    <section className="lab" data-visual="modes">
      <div className="lab-head">Compare write paths</div>
      <div className="lab-body">
        <div className="segmented">
          {models.map(([mode, title], i) => (
            <InteractiveButton
              key={mode}
              aria-pressed={i === selected}
              onClick={() => set(i)}
            >
              {title}
            </InteractiveButton>
          ))}
        </div>
        <div className="gate-row">
          <span data-ok>
            <Database />
            State
          </span>
          <ArrowRight />
          <span data-ok>{models[selected][2]}</span>
          <ArrowRight />
          <span data-ok>
            <Check />
            Reply
          </span>
        </div>
        <a
          className="text-link"
          href={href("durability/" + models[selected][0])}
        >
          Explore {models[selected][1]} <ArrowRight size={16} />
        </a>
      </div>
    </section>
  );
}
