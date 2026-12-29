// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"use client";
import { Terminal } from "lucide-react";
import { CopyButton } from "./copy";
import { languages, counterSteps } from "@/content/languages";
import type { Quickstart } from "@/lib/model";
import { useLanguage } from "./language";

export function IntroCode({ commands }: { commands: string[] }) {
  const { language } = useLanguage();
  const steps = counterSteps(language, commands[languages.indexOf(language)]);
  return (
    <CommandSteps
      name={"Run the " + language.name + " counter"}
      steps={steps}
    />
  );
}

export function CommandSteps({
  name,
  steps,
}: {
  name: string;
  steps: Quickstart["steps"];
}) {
  return (
    <ol className="terminal" aria-label={name}>
      {steps.map(([label, command, detail]) => (
        <li key={label}>
          <div className="row">
            <Terminal size={16} aria-hidden /> {label}
            <CopyButton value={command} />
          </div>
          <pre>
            <code>{command}</code>
          </pre>
          <p>{detail}</p>
        </li>
      ))}
    </ol>
  );
}
