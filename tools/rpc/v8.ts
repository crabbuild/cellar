// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import { Counter, dependentCaller, handler } from "./app.js";
import { CounterClient, CounterRegistration } from "./fixtures/generated/typescript/counter_cellule.js";
import { AbortController } from "abort-controller";

export const cells = {V8Counter:Counter, RpcCaller:dependentCaller(CounterClient, "V8")};
export const rpc = {V8Counter:CounterRegistration};
export const fetch = handler(CounterClient, () => new AbortController());
