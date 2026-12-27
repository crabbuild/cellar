// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
"use client";

import { useEffect, useState } from "react";
import { ArrowRight, Hash, Layers, Repeat2, Radio } from "lucide-react";
import { href, repo, type Quickstart } from "@/lib/model";
import { InteractiveButton } from "./interactive";
import { CopyButton } from "./copy";

const icons = {
  counter: Hash,
  retries: Repeat2,
  queues: Layers,
  streaming: Radio,
};

export function Quickstarts({ choices }: { choices: Quickstart[] }) {
  const [choice, select] = useState(choices[0]);
  useEffect(() => {
    function follow() {
      const current = choices.find(
        (x) => location.hash === "#quickstart-" + x.id,
      );
      if (current) select(current);
    }
    follow();
    window.addEventListener("hashchange", follow);
    return () => window.removeEventListener("hashchange", follow);
  }, [choices]);

  return (
    <section
      data-visual="quickstart"
      id="quickstart"
      className="quickstart"
      aria-labelledby="quickstart-title"
    >
      <h2 id="quickstart-title">Quickstart</h2>
      <p>
        You’ll need a <a href={repo}>Cellar checkout</a>,{" "}
        <a href="https://rustup.rs/">rustup</a>, C/C++ build tools and curl. Run
        one example at a time on port 9876.
      </p>
      <div
        className="quick-choices"
        role="group"
        aria-label="Quickstart examples"
      >
        {choices.map((item) => {
          const Icon = icons[item.id];
          return (
            <InteractiveButton
              key={item.id}
              id={"quickstart-" + item.id}
              aria-pressed={item.id === choice.id}
              onClick={() => {
                select(item);
                history.replaceState(null, "", "#quickstart-" + item.id);
              }}
            >
              <Icon size={16} />
              {item.title}
            </InteractiveButton>
          );
        })}
      </div>
      <div key={choice.id}>
        <ol className="quick-steps" aria-label={choice.title + " steps"}>
          {choice.steps.map(([title, code, note]) => (
            <li key={title}>
              <h3>{title}</h3>
              <p>{note}</p>
              <div className="quick-command">
                <pre>
                  <code>{code}</code>
                </pre>
                <CopyButton value={code} />
              </div>
            </li>
          ))}
        </ol>
        <a className="text-link" href={href(choice.guide)}>
          Open the {choice.title.toLowerCase()} guide <ArrowRight size={16} />
        </a>
      </div>
    </section>
  );
}
