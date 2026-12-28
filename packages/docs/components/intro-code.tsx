// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
"use client";
import { Terminal } from "lucide-react";
import { CopyButton } from "./copy";
import { languages } from "@/content/languages";
import { useLanguage } from "./home-language";

export function IntroCode({ commands }: { commands: string[] }) {
  const { language } = useLanguage();
  const steps = [
    [
      "Start the " + language.name + " counter from the repository root",
      commands[languages.indexOf(language)],
      language.needs + " Wait for the server to print ready.",
    ],
    [
      "Write to alpha in a second terminal",
      "curl -sS -X POST http://127.0.0.1:9876/bindings/COUNTERS/alpha\ncurl -sS http://127.0.0.1:9876/bindings/COUNTERS/beta",
      "With fresh state, alpha returns a count of 1 and beta returns 0.",
    ],
    [
      "Restart the server and read alpha through its alias",
      "curl -sS http://127.0.0.1:9876/bindings/COUNTER_ALIAS/alpha",
      "Both bindings reach the same Counter cell. Its count is still 1.",
    ],
  ];
  return (
    <ol
      className="terminal"
      aria-label={"Run the " + language.name + " counter"}
    >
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
