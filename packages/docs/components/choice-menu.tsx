// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"use client";
import { useState, useCallback } from "react";
import {
  Select,
  SelectContent,
  SelectGroup,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "./ui/select";
export default function ChoiceMenu({
  label,
  value,
  options,
  onChange,
  text,
}: {
  text: string;
  label: string;
  value: string;
  options: [string, string][];
  onChange: (value: string) => void;
}) {
  // A popover opened from the search dialog must stay in its top layer.
  const [dialog, setDialog] = useState<HTMLDialogElement | null>(null);
  const trigger = useCallback(
    (node: HTMLButtonElement | null) =>
      setDialog(node?.closest("dialog") ?? null),
    [],
  );
  // Radix reserves the empty string for its placeholder. The directory
  // uses an empty query parameter for its "All" option.
  const all = "__all__";
  return (
    <Select
      value={value || all}
      onValueChange={(next) => onChange(next === all ? "" : next)}
    >
      <SelectTrigger ref={trigger} aria-label={label + " " + text}>
        <SelectValue>{text}</SelectValue>
      </SelectTrigger>
      <SelectContent
        container={dialog}
        position="popper"
        align="start"
        collisionPadding={12}
        sideOffset={3}
      >
        <SelectGroup>
          {options.map(([key, name]) => (
            <SelectItem key={key} value={key || all}>
              {name}
            </SelectItem>
          ))}
        </SelectGroup>
      </SelectContent>
    </Select>
  );
}
