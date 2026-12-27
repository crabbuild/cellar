// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
"use client";
import { InteractiveButton } from "./interactive";
import { useState } from "react";
import { Terminal } from "lucide-react";
import { CopyButton } from "./copy";
const commands = [
  [
    "Start",
    "cargo run -p cellar-main --bin cellar --locked -- " +
      String.fromCharCode(92) +
      "\n  dev examples/native-counter/project.json",
    "Keep this process running on port 9876.",
  ],
  [
    "Write",
    "curl -sS -X POST http://127.0.0.1:9876/counters/alpha\ncurl -sS http://127.0.0.1:9876/counters/beta",
    "Fresh state → alpha returns 1, beta returns 0.",
  ],
  [
    "Read",
    "curl -sS http://127.0.0.1:9876/counters/alpha",
    "After restart → alpha still returns 1.",
  ],
];
export function IntroCode() {
  const [index, set] = useState(0);
  return (
    <div className="terminal">
      <div className="row">
        <Terminal size={17} />
        {commands.map(([label], i) => (
          <InteractiveButton
            key={i}
            aria-pressed={i === index}
            onClick={() => set(i)}
          >
            {label}
          </InteractiveButton>
        ))}
        <CopyButton value={commands[index][1]} />
      </div>
      <pre>
        <code>{commands[index][1]}</code>
      </pre>
      <p>{commands[index][2]}</p>
    </div>
  );
}
