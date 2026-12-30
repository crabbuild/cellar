// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import {application} from './application.js';
import {configuredProvider} from './provider.js';
import {configuredObserver} from './preview.js';
export default application(configuredProvider(), undefined, configuredObserver());
