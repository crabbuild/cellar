// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
import { majority } from "./proof.ts";

export const nodes = ["A", "B", "C", "D", "E"];
// Illustrative, stable voter sets. The preferred leader is listed first.
// Each change represents a new command after elections and catch-up.
export const groups = [
  { name: "Carts", members: [0, 1, 2] },
  { name: "Rooms", members: [2, 3, 1] },
  { name: "Jobs", members: [4, 2, 3] },
];

export function placements(offline: number[]) {
  return groups.map(({ name, members }) => {
    const voters = members.filter((node) => !offline.includes(node));
    const quorum = voters.length >= majority(members.length);
    return { name, members, voters, quorum, leader: quorum ? voters[0] : null };
  });
}
