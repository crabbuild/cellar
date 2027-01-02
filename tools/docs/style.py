#!/usr/bin/env python3
# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Reject text walls and work records in Cellule's documentation.

Pass files to check a draft, or nothing to check every document. The limits and
the reasons for them are in docs/25-documentation-maintenance.md.
"""
import os
from pathlib import Path
import re
import sys

ROOT = Path(__file__).resolve().parents[2]

# Maximum words in one paragraph, list item and table cell, and in consecutive
# paragraphs without a heading, list, table, diagram or code block between them.
PARAGRAPH, ITEM, CELL, RUN = 60, 50, 35, 150
DESIGN_LINES, OTHER_LINES = 250, 450

STATUSES = {'Implemented', 'Experimental', 'Proposed'}
MERMAID = ('sequenceDiagram', 'stateDiagram-v2', 'flowchart')
PARTICIPANTS = 6
SKIPPED_FOLDERS = {'node_modules', 'target', 'vendor', '.cellule', '.venv', '.git', 'dist', '__pycache__'}
# Generated from README.md, or fixed by a third party.
SKIPPED_NAMES = {'README.crates.io.md', 'THIRD_PARTY_LICENSES.md'}
RECORD_NAME = re.compile(
    r'(?:^|[-_.])(?:progress|handoff|ledger|status|evidence|history|audit|20\d\d-\d\d-\d\d)(?:[-_.]|$)')
# Anchors to one moment in the project's history, which Git already records.
RECORD_TEXT = {
    'commit hash': re.compile(r'(?<![\w/@:.-])(?=[0-9a-f]*\d)(?=[0-9a-f]*[a-f])(?:[0-9a-f]{7,12}|[0-9a-f]{40})(?![\w-]|\.\w)'),
    'pull request number': re.compile(r'(?<![\w/&(])#\d{2,5}\b|/pull/\d+'),
    'date': re.compile(r'\b20\d\d-\d\d-\d\d\b'),
    'task ID': re.compile(r'\b(?:MR|CG|FO|FD)-\d\d\b'),
}
DIAGRAM = re.compile(r'!\[[^\]]*\]\([^)]+\.svg\)|[─│┌└▼►→]|-->|[+|]--')


def documents():
    """Every maintained Markdown file, including ones not yet added to Git."""
    found = list(ROOT.glob('*.md'))
    for directory in ('docs', 'crates', 'examples', 'packages', 'tools', '.agents/skills', '.claude/agents'):
        for folder, folders, files in os.walk(ROOT / directory):
            folders[:] = [name for name in folders if name not in SKIPPED_FOLDERS]
            found += [Path(folder) / name for name in files
                      if name.endswith('.md') and name not in SKIPPED_NAMES]
    return sorted(path for path in found if not path.is_symlink())


def words(text):
    """Count words as a reader sees them: link targets do not count."""
    text = re.sub(r'!?\[((?:[^\[\]]|\[[^\]]*\])*)\]\([^)]*\)', r'\1', text)
    return len(re.findall(r'\w[^\s]*', text))


def parse(source):
    """Split Markdown into (line, kind, text) blocks, with fenced code intact."""
    source = re.sub(r'<!--.*?-->', lambda m: '\n' * m[0].count('\n'), source, flags=re.S)
    blocks, current, fence = [], None, None

    def close():
        nonlocal current
        if current:
            blocks.append((current[0], current[1], '\n'.join(current[2])))
        current = None

    for number, line in enumerate(source.splitlines(), 1):
        mark = re.match(r'\s*(`{3,}|~{3,})\s*([^`]*)$', line)
        if fence:
            if mark and mark[1].startswith(fence) and not mark[2].strip():
                close()
                fence = None
            else:
                current[2].append(line)
        elif mark:
            close()
            fence, language = mark[1], mark[2].strip().split(',')[0].split()
            current = (number, f'code:{language[0] if language else ""}', [])
        elif not line.strip():
            close()
        elif re.match(r'\s*#{1,6}\s', line):
            close()
            blocks.append((number, 'heading', line.strip()))
        elif line.lstrip().startswith('|'):
            if not current or current[1] != 'table':
                close()
                current = (number, 'table', [])
            current[2].append(line)
        elif re.match(r'\s*(?:[-*+]|\d+[.)])\s', line):
            close()
            current = (number, 'item', [line])
        elif not current and re.match(r'\s*(?:!\[[^\]]*\]\([^)]*\)\s*$|<|>|\[[^\]]+\]:)', line):
            blocks.append((number, 'other', line))
        elif current:
            current[2].append(line)
        else:
            # An indented paragraph continues the list item above it.
            current = (number, 'item' if line.startswith(('  ', '\t')) else 'paragraph', [line])
    close()
    return blocks


def is_diagram(kind, text):
    return kind == 'code:mermaid' or (kind in ('code:text', 'code:', 'other') and bool(DIAGRAM.search(text)))


def mermaid(text):
    """Yield the portability rules that one Mermaid diagram breaks."""
    if not text.split() or text.split()[0] not in MERMAID:
        yield f'start a Mermaid diagram with {", ".join(MERMAID)}'
    if ';' in text:
        yield 'a semicolon ends a Mermaid statement; use a comma or a full stop'
    if len(re.findall(r'^\s*(?:participant|actor)\s', text, re.M)) > PARTICIPANTS:
        yield f'a sequence diagram has more than {PARTICIPANTS} participants; split it'


def check(path):
    """Return (line, message) for each rule the document breaks."""
    name = path.relative_to(ROOT).as_posix()
    source = path.read_text()
    blocks = parse(source)
    errors = []

    run = 0
    for line, kind, text in blocks:
        if kind == 'paragraph':
            count = words(text)
            if count > PARAGRAPH:
                errors.append((line, f'{count}-word paragraph; the limit is {PARAGRAPH}'))
            if run <= RUN < run + count:
                errors.append((line, f'{run + count} words of unbroken prose; the limit is {RUN}'))
            run += count
        else:
            run = 0
        if kind == 'code:mermaid':
            errors += [(line, message) for message in mermaid(text)]
        if kind == 'item' and words(text) > ITEM:
            errors.append((line, f'{words(text)}-word list item; the limit is {ITEM}'))
        if kind == 'table':
            for offset, row in enumerate(text.splitlines()):
                longest = max((words(cell) for cell in re.split(r'(?<!\\)\|', row)), default=0)
                if longest > CELL:
                    errors.append((line + offset, f'{longest}-word table cell; the limit is {CELL}'))
        if not kind.startswith('code:'):
            # Link targets may hold anchors and version tags.
            prose = re.sub(r'\]\([^)]*\)', ']', text)
            for label, pattern in RECORD_TEXT.items():
                if label == 'date' and name.startswith('docs/adr/'):
                    continue
                match = pattern.search(prose)
                if match:
                    errors.append((line, f'{label} "{match[0]}"; Git records history, documents describe the code'))

    if RECORD_NAME.search(path.stem):
        errors.append((1, 'the name describes a work record; keep those out of the repository'))
    design = name.startswith('docs/design/')
    limit = DESIGN_LINES if design else OTHER_LINES
    if source.count('\n') > limit:
        errors.append((1, f'{source.count(chr(10))} lines; the limit is {limit}'))

    diagram = any(is_diagram(kind, text) for _, kind, text in blocks)
    code = any(kind.startswith('code:') and not is_diagram(kind, text) for _, kind, text in blocks)
    if design and path.name != 'README.md':
        status = re.search(r'^Status: \**(\w+)', source, re.M)
        if not status or status[1] not in STATUSES:
            errors.append((1, f'needs a "Status:" line that starts with {", ".join(sorted(STATUSES))}'))
        elif status[1] != 'Proposed' and not code:
            errors.append((1, 'an implemented design needs a usage example'))
        if not diagram:
            errors.append((1, 'a design needs a diagram'))
    elif re.match(r'docs/\d\d-', name) and not (diagram or code):
        errors.append((1, 'a guide needs a diagram or an example'))
    elif path.name == 'README.md' and not name.startswith('docs/') and not code:
        errors.append((1, 'a README needs a command or an example'))
    return sorted(errors)


def record_files():
    """Files under docs/ that are neither documents nor their diagrams."""
    allowed = {'.md', '.svg', '.png', '.html'}
    for path in sorted((ROOT / 'docs').rglob('*')):
        if path.is_file() and path.suffix not in allowed and path.name not in ('catalog.json', '.DS_Store'):
            yield path


def violations(paths):
    """Return a message for each rule that a document or the docs/ folder breaks."""
    errors = [f'{path.relative_to(ROOT)}:{line}: {message}' for path in paths for line, message in check(path)]
    return errors + [f'{path.relative_to(ROOT)}: tooling and data belong in tools/, not docs/' for path in record_files()]


def main():
    paths = [Path(name).resolve() for name in sys.argv[1:]]
    errors = violations(paths or documents())
    print('\n'.join(errors) if errors else 'No text walls or work records found.', file=sys.stderr if errors else sys.stdout)
    return bool(errors)


if __name__ == '__main__':
    sys.exit(main())
