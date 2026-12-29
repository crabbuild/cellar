// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"use client";

import Link from "next/link";
import { useState } from "react";
import {
  ArrowUpRight,
  Bot,
  Check,
  Clock3,
  FileText,
  ListChecks,
  Package,
  Play,
  ReceiptText,
  RotateCcw,
  Send,
  Wallet,
  Workflow,
} from "lucide-react";
import { InteractiveButton } from "./interactive";

const cases = [
  {
    label: "Account updates",
    slug: "multi-tenant",
    icons: [Send, Wallet, ReceiptText],
    steps: ["+10", "Account", "Receipt"],
    handler: "Save the balance and receipt in one transaction.",
    runtime:
      "Cellule routes the retry to the same account. Your handler checks the ID and amount.",
    before: "Reply lost · balance 10",
    action: "Retry credit",
    after: "Receipt found · balance 10",
    link: "Run the account example",
  },
  {
    label: "Order processing",
    slug: "durable-streams",
    icons: [Package, Workflow, ListChecks],
    steps: ["Order", "Outbox", "Stream"],
    handler: "Confirm the order and save its event together.",
    runtime:
      "Cellule resumes delivery of pending events after restart. The consumer checks for duplicates.",
    before: "Restart · event pending",
    action: "Deliver event",
    after: "Stream offset 1 · outbox empty",
    link: "Trace the order event",
  },
  {
    label: "Long-running agents",
    slug: "durable-agent",
    icons: [FileText, Bot, Clock3],
    steps: ["Input", "Agent", "Alarm"],
    handler: "Save the checkpoint and alarm after counting words.",
    runtime:
      "After a restart, Cellule fires the alarm and the agent writes its report.",
    before: "Paused · 3 words counted",
    action: "Resume agent",
    after: "Report saved · 2 steps complete",
    link: "Run the checkpointed agent",
  },
];

function Scenario({ story }: { story: (typeof cases)[number] }) {
  const [done, setDone] = useState(false);
  return (
    <article className="scenario" aria-label={story.label} data-done={done}>
      <div className="case-trace" aria-hidden="true">
        <svg viewBox="0 0 300 108" fill="none">
          <g stroke="currentColor" strokeLinecap="round" strokeLinejoin="round">
            <path
              d="M-10 37H29L58 54H242L271 37H310M-10 78H26L65 54H235L274 78H310"
              opacity=".25"
            />
            <path
              d="M-4 54H304M42 54 91 26H209L258 54"
              opacity=".35"
              strokeDasharray="2 5"
            />
            <path d="M42 54H258" opacity=".55" strokeWidth="1.6" />
            <path
              d="M42 54H258"
              pathLength="100"
              className="case-pulse"
              strokeWidth="3.5"
            />
          </g>
          {story.icons.map((Icon, i) => (
            <g
              key={i}
              transform={`translate(${42 + i * 108} 52) scale(${i === 1 ? 0.37 : 0.254})`}
            >
              {i === 1 && <use href="#storage-layer" y="35" />}
              <use href="#cell-plate" />
              <g
                transform="scale(1.4 1) translate(-45 -45)"
                color="var(--case-ink)"
              >
                {done && i === 2 ? <Check size={90} /> : <Icon size={90} />}
              </g>
            </g>
          ))}
        </svg>
        <div>
          {story.steps.map((step) => (
            <span key={step}>{step}</span>
          ))}
        </div>
      </div>
      <h3>{story.label}</h3>
      <p>
        {story.handler} {story.runtime}
      </p>
      <div className="case-result">
        <output>{done ? story.after : story.before}</output>
        <InteractiveButton onClick={() => setDone(!done)}>
          {done ? <RotateCcw size={14} /> : <Play size={14} />}
          {done ? "Reset" : story.action}
        </InteractiveButton>
      </div>
      <Link
        prefetch={false}
        href={"/docs/examples/" + story.slug + "/"}
        className="text-link"
      >
        {story.link}
        <ArrowUpRight size={16} />
      </Link>
    </article>
  );
}

export function UseCases() {
  return (
    <section
      className="wrap use-cases"
      id="use-cases"
      aria-labelledby="cases-title"
    >
      <div className="chapter-heading">
        <span className="eyebrow">Use cases</span>
        <h2 id="cases-title">What can you safely retry?</h2>
        <p>
          A missing reply can hide a committed write. Try recovering with a
          receipt, an outbox or a checkpoint.
        </p>
      </div>
      <div className="scenarios">
        {cases.map((story) => (
          <Scenario key={story.slug} story={story} />
        ))}
      </div>
    </section>
  );
}
