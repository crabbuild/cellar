// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import { application } from "./application.js";
import { configuredModel } from "./provider.js";
import { configuredObserver, configuredServices } from "./preview.js";

export default application(
  configuredModel(),
  undefined,
  configuredObserver(),
  configuredServices(),
);
