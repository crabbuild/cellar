// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
import { ArrowRight, Hash, Layers, Repeat2, Radio, Link2 } from "lucide-react";
import { href, repo, type Quickstart } from "@/lib/model";
import { CopyButton } from "./copy";

const icons = {
  counter: Hash,
  retries: Repeat2,
  queues: Layers,
  streaming: Radio,
};

export function Quickstarts({ choices }: { choices: Quickstart[] }) {
  return (
    <div data-visual="quickstart" className="quickstart">
      <p>
        You’ll need a <a href={repo}>Cellar checkout</a>,{" "}
        <a href="https://rustup.rs/">rustup</a>, C/C++ build tools and curl. Run
        one example at a time on port 9876.
      </p>
      {choices.map((choice) => {
        const Icon = icons[choice.id];
        const id = "quickstart-" + choice.id;
        return (
          <section
            key={id}
            id={id}
            className="quick-project"
            aria-label={choice.title}
          >
            <h2>
              <a href={"#" + id}>
                <Icon size={22} />
                {choice.title}
                <Link2 size={16} />
              </a>
            </h2>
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
              Open the {choice.title.toLowerCase()} guide{" "}
              <ArrowRight size={16} />
            </a>
          </section>
        );
      })}
    </div>
  );
}
