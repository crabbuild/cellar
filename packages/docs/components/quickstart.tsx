// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"use client";
import { useLanguage } from "./language";
import { languages, counterSteps } from "@/content/languages";
import { ArrowRight, Hash, Layers, Repeat2, Radio, Link2 } from "lucide-react";
import { href, repo, type Quickstart } from "@/lib/model";
import { CopyButton } from "./copy";

const icons = {
  counter: Hash,
  retries: Repeat2,
  queues: Layers,
  streaming: Radio,
};

export function Quickstarts({
  choices,
  bindingCommands,
  streamingCommands,
}: {
  choices: Quickstart[];
  bindingCommands: string[];
  streamingCommands: string[];
}) {
  const { language } = useLanguage();
  const index = languages.indexOf(language);
  function project(choice: Quickstart): Quickstart {
    if (language.syntax === "rust") return choice;
    const steps: Quickstart["steps"] = [...choice.steps];
    if (choice.id === "streaming") {
      steps[0] = [
        "Start the " + language.name + " streaming app",
        streamingCommands[index],
        language.needs + " Use Node.js 24 or later for the WebSocket check.",
      ];
    } else if (choice.id === "counter") {
      return {
        ...choice,
        guide: "examples/bindings",
        steps: counterSteps(language, bindingCommands[index]),
      };
    }
    return { ...choice, steps };
  }
  return (
    <div data-visual="quickstart" className="quickstart">
      <p>
        You’ll need a <a href={repo}>Cellule checkout</a>,{" "}
        <a href="https://rustup.rs/">rustup</a>, C/C++ build tools and curl. Run
        one example at a time on port 9876.
      </p>
      {choices.map(project).map((choice) => {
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
