#!/usr/bin/env python3
# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Test the documentation rules and the crates.io README conversion."""
from pathlib import Path
import tempfile
import unittest
from unittest import mock

import build
import style

DESIGN = '''# Feature

Purpose: One sentence.

Status: **{status}**

```mermaid
flowchart LR
  A --> B
```
{example}'''


class StyleTest(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name).resolve()
        patch = mock.patch.object(style, 'ROOT', self.root)
        patch.start()
        self.addCleanup(patch.stop)

    def check(self, text, name='docs/note.md'):
        path = self.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)
        return [message for _, message in style.check(path)]

    def assertBreaks(self, message, text, **kwargs):
        errors = self.check(text, **kwargs)
        self.assertEqual(len(errors), 1, errors)
        self.assertIn(message, errors[0])

    def test_prose_limits(self):
        self.assertEqual(self.check('word ' * style.PARAGRAPH), [])
        self.assertBreaks('word paragraph', 'word ' * (style.PARAGRAPH + 1))
        self.assertBreaks('word list item', '- ' + 'word ' * (style.ITEM + 1))
        self.assertBreaks('word table cell', f'| a | b |\n| --- | --- |\n| {"word " * (style.CELL + 1)} | b |')
        wall = '\n\n'.join(['word ' * 55] * 3)
        self.assertBreaks('unbroken prose', wall)
        self.assertEqual(self.check(wall.replace('\n\n', '\n\n## Heading\n\n')), [])

    def test_link_targets_and_code_are_not_prose(self):
        self.assertEqual(self.check('[a](' + 'b/' * 200 + 'c.md)'), [])
        self.assertEqual(self.check('```sh\n' + 'word ' * 500 + '\ngit show 8338bb61f # 2026-01-02\n```'), [])

    def test_work_records(self):
        self.assertBreaks('commit hash', 'Fixed in 8338bb61f.')
        self.assertBreaks('pull request number', 'See #432 for details.')
        self.assertBreaks('date', 'Measured on 2026-01-02.')
        self.assertBreaks('task ID', 'Blocked by CG-17.')
        self.assertEqual(self.check('Decided on 2026-01-02.', name='docs/adr/009-choice.md'), [])
        self.assertBreaks('work record', 'Done.', name='docs/rollout-progress.md')

    def test_ordinary_words_are_not_hashes(self):
        self.assertEqual(self.check('A deadbeef facade, 1234567 rows, `epoch` 12, v0.2.4 and #anchor.'), [])

    def test_mermaid(self):
        self.assertBreaks('semicolon', '```mermaid\nsequenceDiagram\n  A->>B: commit; reply\n```')
        self.assertBreaks('start a Mermaid diagram', '```mermaid\ngraph LR\n  A --> B\n```')
        people = '\n'.join(f'  participant P{n}' for n in range(style.PARTICIPANTS + 1))
        self.assertBreaks('participants', f'```mermaid\nsequenceDiagram\n{people}\n```')

    def test_designs_state_their_status_and_show_usage(self):
        name = 'docs/design/feature.md'
        example = '\n```rust\nfeature();\n```\n'
        self.assertEqual(self.check(DESIGN.format(status='Implemented', example=example), name=name), [])
        self.assertEqual(self.check(DESIGN.format(status='Proposed', example=''), name=name), [])
        self.assertBreaks('usage example', DESIGN.format(status='Implemented', example=''), name=name)
        self.assertBreaks('Status', DESIGN.format(status='Done', example=example), name=name)


class CratesIoReadmeTest(unittest.TestCase):
    def test_relative_links_point_at_the_release(self):
        readme = build.ROOT / 'crates/cellule-axum/README.md'
        code = '```rust\nlet x = y[0](z);\n```\n'
        source = ('[guide](../../docs/README.md#crates) [crate](../cellule) [here](#hosting) [site](https://example.com/a)\n'
                  '![map](../../docs/diagrams/architecture.svg) <img src="../../a.png" alt="A" />\n' + code)
        with mock.patch.object(Path, 'read_text', autospec=True,
                               side_effect=lambda path, *_, **__: source if path == readme else 'version = "1.2.3"\n'):
            converted = build.crates_io_readme(readme)
        pages, files = 'https://github.com/crabbuild/cellule', 'https://raw.githubusercontent.com/crabbuild/cellule/v1.2.3'
        self.assertEqual(converted, (
            f'[guide]({pages}/blob/v1.2.3/docs/README.md#crates) [crate]({pages}/tree/v1.2.3/crates/cellule) '
            '[here](#hosting) [site](https://example.com/a)\n'
            f'![map]({files}/docs/diagrams/architecture.svg) <img src="{files}/a.png" alt="A" />\n' + code))


if __name__ == '__main__':
    unittest.main()
