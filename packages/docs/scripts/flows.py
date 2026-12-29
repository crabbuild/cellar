# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"""Reuse the explorer's actual decision paths without modifying offline output."""
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[3] / 'tools/docs'))
from build import FLOWS

print(json.dumps({flow['id']: {
    'name': flow['title'],
    'steps': [dict(label=label, actor=actor, description=text)
              for label, actor, text in flow['steps']],
    'failure': dict(zip(['label', 'actor', 'description'], flow['failure'])),
    'failAt': flow['fail_at']
} for flow in FLOWS}))
