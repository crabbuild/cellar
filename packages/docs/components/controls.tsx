// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"use client";
import { lazy, Suspense, type ComponentProps } from "react";
import { ChevronDown } from "lucide-react";
import { Slider } from "./ui/slider";
import { Switch } from "./ui/switch";
import { ToggleGroup, ToggleGroupItem } from "./ui/toggle-group";
import { useInteractive } from "./interactive";

// Most articles never open search or render a selector. Load the popover
// code only for mounted pickers, keeping the same label during hydration.
const ChoiceMenu = lazy(() => import("./choice-menu"));
export function Choice(props: Omit<ComponentProps<typeof ChoiceMenu>, "text">) {
  const text =
    props.options.find(([key]) => key === props.value)?.[1] ??
    props.options[0][1];
  const fallback = (
    <button
      data-slot="select-trigger"
      disabled
      type="button"
      aria-label={props.label + " " + text}
    >
      <span data-slot="select-value">{text}</span>
      <ChevronDown size={16} />
    </button>
  );
  if (!useInteractive()) return fallback;
  return (
    <Suspense fallback={fallback}>
      <ChoiceMenu text={text} {...props} />
    </Suspense>
  );
}

export function Segments({
  label,
  items,
  value,
  onChange,
}: {
  label: string;
  items: string[];
  value: string;
  onChange: (v: string) => void;
}) {
  return (
    <ToggleGroup
      className="mini-choice"
      type="single"
      aria-label={label}
      value={value}
      disabled={!useInteractive()}
      spacing={1}
      onValueChange={(next) => {
        if (next) onChange(next);
      }}
    >
      {items.map((item) => (
        <ToggleGroupItem key={item} value={item}>
          {item}
        </ToggleGroupItem>
      ))}
    </ToggleGroup>
  );
}

export function SwitchControl({
  label,
  checked,
  onChange,
}: {
  label: string;
  checked: boolean;
  onChange: (value: boolean) => void;
}) {
  return (
    <label className="toggle">
      <Switch
        disabled={!useInteractive()}
        checked={checked}
        onCheckedChange={onChange}
        aria-label={label}
      />
      {label}
    </label>
  );
}

export function RangeControl({
  label,
  value,
  min,
  max,
  step = 1,
  onChange,
}: {
  label: string;
  value: number;
  min: number;
  max: number;
  step?: number;
  onChange: (v: number) => void;
}) {
  return (
    <Slider
      disabled={!useInteractive()}
      aria-label={label}
      min={min}
      max={max}
      step={step}
      value={[value]}
      onValueChange={([v]) => onChange(v)}
    />
  );
}
