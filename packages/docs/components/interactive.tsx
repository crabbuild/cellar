// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"use client";
import { useSyncExternalStore, type ComponentProps } from "react";

// A static export can be painted before the event handlers are attached.
// React switches from the server snapshot when this component is hydrated.
const subscribe = () => () => {};
export function useInteractive() {
  return useSyncExternalStore(
    subscribe,
    () => true,
    () => false,
  );
}

export function InteractiveButton({
  disabled,
  ...props
}: ComponentProps<"button">) {
  const ready = useInteractive();
  return <button {...props} disabled={!ready || disabled} />;
}
