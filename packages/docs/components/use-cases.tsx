// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
"use client";

import Link from "next/link";
import { useState } from "react";
import {
  ArrowRight,
  ChevronRight,
  ReceiptText,
  PackageCheck,
  Workflow,
} from "lucide-react";
import { InteractiveButton } from "./interactive";

const cases = [
  {
    label: "Account updates",
    icon: ReceiptText,
    question: "Did the first credit go through?",
    problem:
      "The client never gets a reply. If it tries again, the account could be credited twice.",
    handler:
      "Save the balance and a receipt in one transaction. On retry, check the operation ID and amount before returning the saved result.",
    runtime:
      "Routes the retry to the current owner. A replacement server must recover the account and its receipts before serving requests.",
    slug: "multi-tenant",
    link: "Run the account example",
  },
  {
    label: "Order processing",
    icon: PackageCheck,
    question: "What if the order is saved but the event never leaves?",
    problem:
      "A process can stop between confirming an order and notifying the next service.",
    handler:
      "Save the order and emit its event in the same transaction. The consumer records which events it has already applied.",
    runtime:
      "Keeps a durable record of pending events and resumes delivery after a restart. Consumers can receive duplicates.",
    slug: "durable-streams",
    link: "Trace an order through the outbox",
  },
  {
    label: "Long-running agents",
    icon: Workflow,
    question: "Where should a restarted agent pick up?",
    problem:
      "A worker finishes one tool call and stops before starting the next.",
    handler:
      "Save the result, the next step and an alarm together. When the alarm fires, read the checkpoint before running more work.",
    runtime:
      "Persists the job and its alarm across restarts. If a tool’s response was lost, your handler still needs to check what happened.",
    slug: "durable-agent",
    link: "Run the checkpointed agent",
  },
];

export function UseCases() {
  const [active, select] = useState(0);
  const story = cases[active];
  return (
    <section className="wrap use-cases" id="use-cases" aria-label="Use cases">
      <div>
        <span className="eyebrow">Use cases</span>
        <h2>Where does Cellar help?</h2>
        <div
          className="scenario-picker"
          role="group"
          aria-label="Choose a use case"
        >
          {cases.map(({ label, icon: Icon }, i) => (
            <InteractiveButton
              key={label}
              aria-pressed={i === active}
              onClick={() => select(i)}
            >
              <Icon size={20} />
              {label}
              <ChevronRight size={17} />
            </InteractiveButton>
          ))}
        </div>
      </div>
      <div className="scenario" aria-live="polite">
        <h3>{story.question}</h3>
        <p>{story.problem}</p>
        <dl>
          <div>
            <dt>Your code</dt>
            <dd>{story.handler}</dd>
          </div>
          <div>
            <dt>Cellar</dt>
            <dd>{story.runtime}</dd>
          </div>
        </dl>
        <Link
          className="text-link"
          prefetch={false}
          href={"/docs/examples/" + story.slug + "/"}
        >
          {story.link}
          <ArrowRight size={16} />
        </Link>
      </div>
    </section>
  );
}
