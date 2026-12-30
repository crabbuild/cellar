// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
export type Proof = { allowed: boolean; title: string; text: string };
export function majority(total: number) {
  return Math.floor(total / 2) + 1;
}
// Fixed membership, current-term command, ready leader, valid authority.
// Toggle publication and archive independently to expose both output gates.
export function raftProof(
  total: number,
  votes: number,
  published: boolean,
  archived: boolean,
  s3: boolean,
): Proof {
  if (votes < majority(total))
    return {
      allowed: false,
      title: "No majority",
      text: "A new entry cannot commit. Restore a majority of this group. An archive cannot supply votes.",
    };
  if (!published)
    return {
      allowed: false,
      title: "Waiting for publication",
      text: "The log can commit. A successful command still needs its durable image and receipt to be published.",
    };
  if (s3 && !archived)
    return {
      allowed: false,
      title: "Waiting for S3 coverage",
      text: "The image is durable. The verified archive still ends at 41. Keep the same command identity while waiting for 42.",
    };
  return {
    allowed: true,
    title: s3 ? "S3 proof satisfied" : "Quorum proof satisfied",
    text: s3
      ? "The verified archive covers the committed command at 42. The response can leave the gate."
      : archived
        ? "The committed image is published and the archive also covers 42."
        : "The committed image is published. The reply can leave before archive coverage reaches 42.",
  };
}
