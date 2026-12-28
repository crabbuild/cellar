// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
import { Terminal } from "lucide-react";
import { CopyButton } from "./copy";

const commands = [
  [
    "Start from the repository root",
    "cargo run -p cellar-main --bin cellar --locked -- " +
      String.fromCharCode(92) +
      "\n  dev examples/native-counter/project.json",
    "Wait for the server to print ready.",
  ],
  [
    "Write to alpha in a second terminal",
    "curl -sS -X POST http://127.0.0.1:9876/counters/alpha\ncurl -sS http://127.0.0.1:9876/counters/beta",
    "With fresh state, alpha returns 1 and beta returns 0.",
  ],
  [
    "Restart the server and read alpha",
    "curl -sS http://127.0.0.1:9876/counters/alpha",
    'After the restart, alpha still returns {"count":1}.',
  ],
];

export function IntroCode() {
  return (
    <ol className="terminal" aria-label="Run the native counter">
      {commands.map(([label, command, detail]) => (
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
