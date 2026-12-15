#!/usr/bin/env python3
"""Hash staged catalog inputs, ignoring only harmless report observation changes."""
import hashlib
import json
import subprocess
import time
from pathlib import Path

from update_screenscraper_index import decode_index
from browse_source import MODERN_PATH, modern_asset_references

INPUTS = (
    'resources/database/content/official/games.tsv',
    'resources/database/content/official/pending/games.tsv',
    'resources/database/content/official/demos.tsv',
    'resources/database/content/official/pending/demos.tsv',
    'resources/database/content/external/nostalgia_vault.tsv',
    'resources/database/launchbox',
    'resources/database/screenscraper',
    MODERN_PATH,
    '.github/scripts/browse_source.py',
    '.github/scripts/update_game_metadata.py',
    '.github/scripts/update_screenscraper_index.py',
    '.github/scripts/generate_franchises.py',
    '.github/scripts/collector_utils.py',
    '.github/scripts/catalog_public_data.py',
    '.github/scripts/metadata_fingerprint.py',
)
REPORT_PREFIX = 'resources/database/screenscraper/'
OUTPUTS = ('resources/database/helpers/game-metadata.json', 'resources/database/helpers/igdb-details.json', 'resources/database/helpers/game-trailers.json')


def report_digest(raw, system, now):
    data = decode_index(json.loads(raw), system)
    observed = data.pop('observedAt', 0)
    # Metadata uses the Manques fields only while this observation is fresh.
    # A transition from fresh to stale (or the reverse) is a meaningful change.
    data['fresh'] = data['version'] == 2 and 0 <= now - observed < 86400000
    return hashlib.sha256(json.dumps(data, ensure_ascii=False, sort_keys=True, separators=(',', ':')).encode()).hexdigest()


def git(*args):
    return subprocess.check_output(['git', *args])


def fingerprint():
    tree = git('write-tree').decode().strip()
    now = int(time.time() * 1000)
    digest = hashlib.sha256()
    # Resolve the HTML's exact JS dependencies from the staged tree, not
    # untracked files or outdated hashes left in the working directory.
    html = git('show', f'{tree}:{MODERN_PATH}').decode('utf-8-sig')
    assets = tuple(str(Path(MODERN_PATH).parent / path) for path in modern_asset_references(html))
    missing = set(assets)
    for entry in git('ls-tree', '-r', '-z', tree, '--', *INPUTS, *assets).split(b'\0'):
        if not entry:
            continue
        header, path = entry.split(b'\t', 1)
        mode, kind, oid = header.split()
        name = path.decode('utf-8')
        if kind == b'blob':
            missing.discard(name)
        if name.startswith(REPORT_PREFIX) and name.endswith('.json') and kind == b'blob':
            try:
                system = int(Path(name).stem)
                # Bound parsing of malformed inputs; hash the original blob on error.
                if int(git('cat-file', '-s', oid.decode())) > 24 * 1024 * 1024:
                    raise ValueError('Report too large')
                oid = report_digest(git('cat-file', 'blob', oid.decode()), system, now).encode()
            except (ValueError, TypeError, KeyError, UnicodeError, AttributeError, IndexError):
                pass
        digest.update(b'\0'.join((mode, kind, oid, path)) + b'\0')
    if missing:
        raise RuntimeError('Missing referenced Modern scripts in staged tree: ' + ', '.join(sorted(missing)))
    return digest.hexdigest()


def output_digest():
    digest = hashlib.sha256()
    for name in OUTPUTS:
        try:
            with Path(name).open('rb') as stream:
                digest.update(name.encode() + b'\0')
                file_digest = hashlib.sha256()
                for chunk in iter(lambda: stream.read(1024 * 1024), b''):
                    file_digest.update(chunk)
                digest.update(file_digest.digest())
        except FileNotFoundError:
            return 'missing'
    return digest.hexdigest()


if __name__ == '__main__':
    import sys
    print(output_digest() if sys.argv[1:] == ['--outputs'] else fingerprint())
