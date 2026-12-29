// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"use client";

import { useState } from "react";
import {
  BookOpen,
  Coffee,
  Database,
  Laptop,
  Power,
  RotateCcw,
  ShoppingCart,
  Smartphone,
} from "lucide-react";
import { Button } from "./ui/button";
import { ToggleGroup, ToggleGroupItem } from "./ui/toggle-group";
import { useInteractive } from "./interactive";

const devices = [
  {
    owner: "Maya",
    kind: "phone",
    icon: Smartphone,
    cart: 42,
    wire: "M100 0 C100 40 126 32 126 72",
  },
  {
    owner: "Maya",
    kind: "laptop",
    icon: Laptop,
    cart: 42,
    wire: "M300 0 C300 40 174 32 174 72",
  },
  {
    owner: "Leo",
    kind: "phone",
    icon: Smartphone,
    cart: 43,
    wire: "M500 0 C500 40 450 32 450 72",
  },
] as const;

const empty = { book: 0, mug: 0 };
const initial = { 42: empty, 43: empty };
const items = [
  { name: "book", icon: BookOpen },
  { name: "mug", icon: Coffee },
] as const;

function contents(cart: typeof empty) {
  return (
    items
      .filter(({ name }) => cart[name])
      .map(
        ({ name }) => cart[name] + " " + name + (cart[name] === 1 ? "" : "s"),
      )
      .join(" and ") || "no items"
  );
}

export function CartDemo() {
  const ready = useInteractive();
  const [device, select] = useState(0);
  const [carts, save] = useState(initial);
  const [action, setAction] = useState<"open" | "add" | "stop" | "start">(
    "open",
  );
  const online = action !== "stop";
  const { cart, owner, kind } = devices[device];
  const current = carts[cart];
  const address = "Cart/" + cart;
  const summary = contents(current);
  const message = {
    open:
      owner + "’s " + kind + " opened " + address + " with " + summary + ".",
    add:
      address +
      " saved " +
      summary +
      ". " +
      (device === 0 ? "Check Maya’s laptop." : "The other cart is unchanged."),
    stop: "The host is offline. SQLite keeps both carts while requests are paused.",
    start: "Host restarted. " + address + " reopened with " + summary + ".",
  }[action];

  return (
    <figure
      className="routing-demo cart-demo"
      data-visual="identity"
      data-online={online}
    >
      <div className="diagram-bar">
        <span>Shopping cart simulation</span>
        <Button
          variant="ghost"
          disabled={!ready}
          onClick={() => {
            save(initial);
            select(0);
            setAction("open");
          }}
        >
          <RotateCcw aria-hidden /> Reset
        </Button>
      </div>
      <div className="cart-map">
        <ToggleGroup
          className="cart-devices"
          type="single"
          aria-label="Choose a device"
          disabled={!ready || !online}
          value={String(device)}
          onValueChange={(id) => {
            if (!id) return;
            select(Number(id));
            setAction("open");
          }}
        >
          {devices.map(({ owner, kind, icon: Icon }, i) => (
            <ToggleGroupItem key={i} value={String(i)}>
              <Icon aria-hidden />
              <span>
                {owner}’s {kind}
              </span>
            </ToggleGroupItem>
          ))}
        </ToggleGroup>
        <svg
          className="cart-wires"
          viewBox="0 0 600 72"
          preserveAspectRatio="none"
          aria-hidden="true"
          fill="none"
        >
          {devices.map(({ wire }, i) => (
            <path
              key={wire}
              d={wire}
              data-active={online && i === device}
              vectorEffect="non-scaling-stroke"
            />
          ))}
          {online && (
            <path
              className="request-pulse"
              key={device + "-" + summary}
              d={devices[device].wire}
              pathLength="100"
              vectorEffect="non-scaling-stroke"
            />
          )}
        </svg>
        <div className="cart-stores">
          {([42, 43] as const).map((id) => {
            const count = carts[id].book + carts[id].mug;
            return (
              <div
                key={id}
                role="group"
                aria-label={"Cart/" + id}
                className="cart-cell"
                data-active={online && id === cart}
              >
                <strong>
                  <ShoppingCart aria-hidden size={18} />
                  Cart/{id}
                </strong>
                <div className="cart-items">
                  {count === 0 ? (
                    <span>Empty cart</span>
                  ) : (
                    items.map(
                      ({ name, icon: Icon }) =>
                        carts[id][name] > 0 && (
                          <span key={name}>
                            <Icon aria-hidden size={16} />
                            {name === "book" ? "Book" : "Mug"}{" "}
                            <b>× {carts[id][name]}</b>
                          </span>
                        ),
                    )
                  )}
                </div>
                <small>
                  <Database aria-hidden size={15} />
                  SQLite · {count} {count === 1 ? "item" : "items"}
                </small>
              </div>
            );
          })}
        </div>
      </div>
      <div className="cart-actions">
        {items.map(({ name, icon: Icon }) => (
          <Button
            key={name}
            disabled={!ready || !online}
            onClick={() => {
              save({
                ...carts,
                [cart]: { ...current, [name]: current[name] + 1 },
              });
              setAction("add");
            }}
          >
            <Icon aria-hidden />
            Add {name}
          </Button>
        ))}
        <Button
          variant="outline"
          disabled={!ready}
          onClick={() => setAction(online ? "stop" : "start")}
        >
          <Power aria-hidden />
          {online ? "Stop host" : "Start host"}
        </Button>
      </div>
      <figcaption role="status">{message}</figcaption>
    </figure>
  );
}
