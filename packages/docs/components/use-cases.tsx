// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
"use client";

import Link from "next/link";
import { useState } from "react";
import { ArrowRight, ReceiptText, PackageCheck, Bot } from "lucide-react";
import { InteractiveButton } from "./interactive";

const cases = [
  {
    label: "Account updates",
    icon: ReceiptText,
    question: "Did the credit go through?",
    problem: "The reply was lost. A retry must not credit the account twice.",
    handler:
      "Save the balance and receipt together. On retry, check the ID and amount.",
    runtime:
      "Routes retries to the owner. A new owner must recover the account first.",
    slug: "multi-tenant",
    link: "Run the account example",
  },
  {
    label: "Order processing",
    icon: PackageCheck,
    question: "Who sends the order event?",
    problem:
      "The process stopped after confirming an order but before notifying shipping.",
    handler:
      "Save the order and event together. Check for duplicates on delivery.",
    runtime: "Resumes delivery of pending events after a restart.",
    slug: "durable-streams",
    link: "Trace an order through the outbox",
  },
  {
    label: "Long-running agents",
    icon: Bot,
    question: "Where does the agent resume?",
    problem: "The worker stopped between two tool calls.",
    handler:
      "Save the result, checkpoint and alarm together. Reconcile any lost replies.",
    runtime: "Keeps the job and its alarm across restarts.",
    slug: "durable-agent",
    link: "Run the checkpointed agent",
  },
];

export function UseCases() {
  const [active, select] = useState(0);
  const story = cases[active];
  return (
    <section className="wrap use-cases" id="use-cases" aria-label="Use cases">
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
            <Icon size={26} aria-hidden />
            {label}
          </InteractiveButton>
        ))}
      </div>
      <div className="scenario" aria-live="polite">
        <div>
          <h2>{story.question}</h2>
          <p>{story.problem}</p>
        </div>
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
