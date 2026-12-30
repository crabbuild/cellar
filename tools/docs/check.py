#!/usr/bin/env python3
# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Validate documents, local links, generated files and SVG references."""
from html.parser import HTMLParser
from pathlib import Path
import re
import sys
from urllib.parse import unquote, urlsplit
import xml.etree.ElementTree as ET

import build
import style

ROOT = Path(__file__).resolve().parents[2]
DOCS = ROOT / "docs"
SVG = '{http://www.w3.org/2000/svg}'
ERRORS = []
CHECKED = 0

class References(HTMLParser):
    def __init__(self):
        super().__init__()
        self.links = []
        self.ids = set()

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if 'id' in attrs:
            self.ids.add(attrs['id'])
        for key in ('href', 'src', 'data'):
            if key in attrs:
                self.links.append(attrs[key])

def markdown_ids(path):
    ids = set()
    counts = {}
    for _, kind, text in style.parse(path.read_text()):
        if kind != 'heading':
            continue
        title = re.sub(r'!?\[([^\]]*)\]\([^)]*\)', r'\1', text.lstrip('# ')).lower().replace('`', '')
        slug = re.sub(r'[^\w\- ]', '', title).replace(' ', '-')
        n = counts.get(slug, 0)
        counts[slug] = n + 1
        ids.add(slug if not n else f'{slug}-{n}')
    return ids

def check_link(source, raw):
    global CHECKED
    raw = raw.strip().strip('<>')
    url = urlsplit(raw)
    if url.scheme or url.netloc:
        return
    target = (source.parent / unquote(url.path)).resolve() if url.path else source
    CHECKED += 1
    if not target.exists():
        ERRORS.append(f'{source.relative_to(ROOT)}: missing {raw}')
        return
    if url.fragment and target.is_file():
        if target.suffix == '.md':
            ids = markdown_ids(target)
        elif target.suffix == '.svg':
            ids = {el.get('id') for el in ET.parse(target).iter() if el.get('id')}
        elif target.suffix == '.html':
            parser = References(); parser.feed(target.read_text()); ids = parser.ids
        else:
            return
        if unquote(url.fragment) not in ids:
            ERRORS.append(f'{source.relative_to(ROOT)}: missing anchor {raw}')

def check_documents():
    documents = style.documents()
    ERRORS.extend(style.violations(documents))
    for path in documents:
        for _, kind, text in style.parse(path.read_text()):
            if kind.startswith('code:'):
                continue
            # An image can be the text of a link, so match targets on their own.
            for raw in re.findall(r'\]\(([^)\s]+)\)', re.sub(r'`[^`\n]*`', '', text)):
                check_link(path, raw)
            for raw in re.findall(r'<(?:a|img)\b[^>]*\b(?:href|src)="([^"]+)"', text):
                check_link(path, raw)
    for manifest in (ROOT / 'crates').glob('*/Cargo.toml'):
        if not manifest.with_name('README.md').is_file():
            ERRORS.append(f'{manifest.parent.relative_to(ROOT)}: missing crate README')
    return len(documents)

def check_generated():
    files = build.outputs()
    for path, content in files.items():
        if not path.is_file() or path.read_text() != content:
            ERRORS.append(f'{path.relative_to(ROOT)}: out of date; run python3 tools/docs/build.py')
    for path in (DOCS / 'diagrams').glob('*.svg'):
        if path not in files:
            ERRORS.append(f'{path.relative_to(ROOT)}: build.py does not generate this diagram')

def check_catalog(catalog):
    listed = [doc['path'] for doc in catalog['documents']]
    actual = {path.relative_to(DOCS).as_posix() for path in DOCS.rglob('*.md')}
    if len(listed) != len(set(listed)):
        ERRORS.append('Duplicate document paths in catalog')
    if set(listed) != actual:
        ERRORS.append(f'Catalog coverage mismatch: {sorted(set(listed) ^ actual)}')
    allowed_roles = {'builder', 'platform', 'operations', 'team'}
    for doc in catalog['documents']:
        if not doc['title'] or not doc['summary'] or not doc['roles'] or set(doc['roles']) - allowed_roles:
            ERRORS.append(f'Invalid catalog metadata: {doc["path"]}')
    visuals = [visual['id'] for visual in catalog['visuals']]
    if len(visuals) != len(set(visuals)):
        ERRORS.append('Duplicate visual IDs in catalog')
    for visual in catalog['visuals']:
        if not visual['title'] or not visual['summary']:
            ERRORS.append(f'Invalid visual metadata: {visual["id"]}')
        check_link(DOCS / 'index.html', f'diagrams/{visual["id"]}.svg')
        check_link(DOCS / 'index.html', visual['guide'])
    for flow in catalog['flows']:
        check_link(DOCS / 'index.html', f'diagrams/{flow["id"]}-flow.svg')
        check_link(DOCS / 'index.html', flow['guide'])

def check_design_index(catalog):
    """The index lists every design with the status that the design states."""
    index = (DOCS / 'design/README.md').read_text()
    for doc in catalog['documents']:
        if doc['category'] != 'Design' or doc['path'] == 'design/README.md':
            continue
        path = doc['path'].removeprefix('design/')
        status = re.search(r'^Status: \**(\w+)', (DOCS / doc['path']).read_text(), re.M)
        rows = [line for line in index.splitlines() if line.startswith('|') and f']({path})' in line]
        if len(rows) != 1:
            ERRORS.append(f'docs/design/README.md: list {path} in one table row')
        elif status and status[1] not in rows[0]:
            ERRORS.append(f'docs/design/README.md: {path} says {status[1]}')

def check_html():
    for path in DOCS.glob('*.html'):
        parser = References(); parser.feed(path.read_text())
        for raw in parser.links:
            check_link(path, raw)

def check_svg(path):
    name = path.relative_to(DOCS)
    try:
        root = ET.parse(path).getroot()
    except ET.ParseError as error:
        ERRORS.append(f'{name}: invalid XML: {error}')
        return
    if root.tag != SVG + 'svg' or not root.get('viewBox'):
        ERRORS.append(f'{name}: missing SVG namespace/viewBox')
    if not root.findtext(SVG + 'title') or not root.findtext(SVG + 'desc'):
        ERRORS.append(f'{name}: missing accessible title/description')
    ids = [el.get('id') for el in root.iter() if el.get('id')]
    if len(ids) != len(set(ids)):
        ERRORS.append(f'{name}: duplicate IDs')
    for el in root.iter():
        for key, value in el.attrib.items():
            if key.endswith('href'):
                check_link(path, value)
            for reference in re.findall(r'url\(#([^)]*)\)', value):
                if reference not in ids:
                    ERRORS.append(f'{name}: missing definition {reference}')
    if path.stem.endswith('-flow'):
        for required in ['step-0', 'step-5', 'failure-node', 'detail', 'prev', 'next', 'reset', 'failure']:
            if required not in ids:
                ERRORS.append(f'{name}: missing interaction target {required}')
        if root.get('role') != 'group':
            ERRORS.append(f'{name}: interaction hidden by image-only semantics')
    elif root.get('role') != 'img':
        ERRORS.append(f'{name}: a static diagram needs role="img"')

def main():
    documents = check_documents()
    try:
        check_generated()
        catalog = build.catalog()
    except (OSError, ValueError) as error:
        # A document that the catalog names is missing, or has no title or purpose.
        ERRORS.append(f'Cannot generate the catalog: {error}')
        catalog = dict(documents=[], visuals=[], flows=[])
    else:
        check_catalog(catalog)
        check_design_index(catalog)
        check_html()
    diagrams = sorted(DOCS.rglob('*.svg'))
    for path in diagrams:
        check_svg(path)
    if ERRORS:
        print('\n'.join(ERRORS), file=sys.stderr)
        return 1
    print(f'Validated {documents} documents, {len(diagrams)} diagrams and {CHECKED} local references.')
    return 0

if __name__ == '__main__':
    sys.exit(main())
