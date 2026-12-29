// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
export const sections = {
  "": "Documentation",
  start: "Get started",
  concepts: "Core concepts",
  architecture: "Architecture",
  durability: "Durability",
  build: "Build",
  primitives: "Primitives",
  languages: "Languages",
  examples: "Examples",
  deploy: "Deploy",
  operate: "Operate",
  reference: "Reference",
  design: "Designs & decisions",
  contribute: "Contribute",
};
export type Section = keyof typeof sections;
export const navLabels = {
  ...sections,
  "": "Introduction",
  start: "First steps",
};
export const navGroups: [string, Section[]][] = [
  ["Build a cell", ["", "start", "concepts", "languages"]],
  ["Add behavior", ["build", "primitives", "examples"]],
  ["Run a fleet", ["architecture", "durability", "deploy", "operate"]],
  ["Resources", ["reference", "design", "contribute"]],
];
export type Item = {
  slug: string;
  title: string;
  summary: string;
  section: Section;
  source?: string;
  tags?: string[];
  kind?: string;
  group?: string;
};
export type Step = {
  label: string;
  description: string;
  actor?: string;
  url?: string;
};
export type Scene = {
  name: string;
  steps: Step[];
  failure?: Step;
  failAt?: number;
};
export type Heading = {
  id: string;
  title: string;
  depth: number;
  preview?: string;
};
export type CodePanel = {
  alternatives?: Record<string, CodePanel>;
  label: string;
  path: string;
  caption: string;
  language: string;
  link: string;
  html: string;
};
export type Quickstart = {
  id: "counter" | "retries" | "queues" | "streaming";
  title: string;
  guide: string;
  steps: [title: string, command: string, note: string][];
};
export type Article = {
  opening?: {
    id: string;
    title: string;
    lead?: string;
    html: string;
    topics: Heading[];
  };
  quickstarts?: Quickstart[];
  diagramReference?: { link: string; label: string };
  overview?: { html: string; anchor: string; label: string };
  figure?: { caption: string; html: string };
  panels: CodePanel[];
  html: string;
  headings: Heading[];
  scene: Scene;
};
export type SearchEntry = {
  url: string;
  title: string;
  section: string;
  description: string;
  terms: string;
};
export function href(slug: string) {
  return slug ? "/docs/" + slug + "/" : "/docs/";
}
export const repo = "https://github.com/crabbuild/cellule";
