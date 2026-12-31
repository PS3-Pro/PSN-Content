"""Mirror indexed public PDFs on main, outside the Pages build."""
import hashlib
import json
import os
import re
import runpy
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from http.client import HTTPException
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import quote
from urllib.request import Request, build_opener

indexer = runpy.run_path(str(Path(__file__).with_name('build-manual-index.py')))
ROOT = indexer['INDEX']
BRANCH = 'refs/heads/main'
# Checkpoint pushes, never a quota on the number of files processed.
CHECKPOINT = 256 * 1024 * 1024


def git(*args, data=None, env=None):
    return subprocess.run(['git', *args], input=data, stdout=subprocess.PIPE,
                          env=env, check=True).stdout.decode().strip()


def identity(row):
    return row[0] + '/' + row[1]


def destination(platform, row):
    region = row[2] if re.fullmatch('[a-z]{1,12}', row[2]) else 'unknown'
    label = re.sub('[^A-Za-z0-9_-]+', '-', row[1][:-4]).strip('-')[:80] or 'manual'
    digest = hashlib.sha256(identity(row).encode()).hexdigest()
    return f'resources/database/manuals/_pdf/{platform}/{region}/{label}-{digest}.pdf'


def download(row):
    url = 'https://archive.org/download/' + '/'.join(quote(v, safe='') for v in row[:2])
    request = Request(url, headers={'User-Agent': 'PS3-Pro game manual mirror',
                                    'Accept': 'application/pdf, application/octet-stream'})
    for attempt in range(3):
        try:
            with build_opener(indexer['ArchiveRedirect']()).open(request, timeout=45) as response:
                if response.status != 200:
                    raise ValueError('unexpected HTTP status')
                data = response.read(row[3] + 1)
            if len(data) != row[3] or not data.startswith(b'%PDF-') or b'%%EOF' not in data[-4096:]:
                raise ValueError('invalid or incomplete PDF')
            result = subprocess.run(['pdfinfo', '-'], input=data, capture_output=True,
                                    timeout=30, env=dict(os.environ, LC_ALL='C'))
            if result.returncode or not re.search(rb'^Pages:\s+[1-9]\d*\s*$', result.stdout, re.M):
                raise ValueError('unreadable PDF')
            return data
        except (OSError, HTTPException, ValueError, subprocess.TimeoutExpired) as exc:
            retry = isinstance(exc, (OSError, HTTPException))
            delay = 2 ** (attempt + 1)
            if isinstance(exc, HTTPError):
                retry = exc.code in (408, 429, 500, 502, 503, 504)
                after = exc.headers.get('Retry-After', '') if exc.headers else ''
                if after.isdigit():
                    delay = max(delay, int(after))
            if not retry or attempt == 2:
                print(f"::warning::Manual unavailable ({type(exc).__name__}): {quote(identity(row))}", flush=True)
                return None
            time.sleep(delay)


class Mirror:
    def __init__(self):
        if git('symbolic-ref', 'HEAD') != BRANCH or git('diff', '--cached', '--name-only'):
            raise RuntimeError('Expected main with no staged changes')
        self.paths = {}
        self.pending = {}
        self.size = 0
        # Inspect the Git tree, even though the PDFs are outside the sparse checkout.
        for path in git('ls-tree', '-rz', '--name-only', 'HEAD', '--', str(ROOT / '_pdf')).split('\0'):
            match = re.fullmatch(r'resources/database/manuals/_pdf/(?:ps1|ps2|ps3|ps4|psp|psvita)/[a-z]+/[A-Za-z0-9_-]+-([a-f0-9]{64})\.pdf', path)
            if match:
                self.paths[match[1]] = path

    def stage(self, path, data):
        digest = path[-68:-4]
        if digest in self.paths or digest in self.pending:
            return
        blob = git('hash-object', '-w', '--stdin', data=data)
        self.pending[digest] = (path, blob)
        self.size += len(data)
        if self.size >= CHECKPOINT:
            self.publish()

    def publish(self):
        if not self.pending:
            return
        # Update the sparse Git index once per push, without materializing the PDFs.
        files = dict(self.pending.values())
        records = ''.join(f'100644 {blob}\t{path}\0' for path, blob in files.items())
        git('update-index', '-z', '--index-info', data=records.encode())
        git('update-index', '--skip-worktree', '-z', '--stdin', data=('\0'.join(files)+'\0').encode())
        added = git('diff', '--cached', '--name-only', '--diff-filter=A', '-z').strip('\0')
        if set(added.split('\0')) != set(files) or git('diff', '--cached', '--name-only', '--diff-filter=a'):
            raise RuntimeError('Only new manuals can be published')
        git('commit', '-m', f'Add {len(self.pending)} missing game manuals')
        git('push', 'origin', 'HEAD:' + BRANCH)
        self.paths.update({key: pair[0] for key, pair in self.pending.items()})
        self.pending.clear()
        self.size = 0


def sync(mirror):
    indexes = {}
    queue = {}
    for platform in ('ps1', 'ps2', 'ps3', 'ps4', 'psp', 'psvita'):
        file = ROOT / (platform + '.json')
        if not file.is_file():
            continue
        current = indexer['read_index'](file, platform)
        titles = current['titles']
        # Retain saved editions if a collection drops them on a later scan.
        if git('ls-files', '--', str(file)):
            old = json.loads(git('show', 'HEAD:' + str(file)))
            for title, rows in old['titles'].items():
                for row in rows:
                    if not indexer['valid_row'](row):
                        continue
                    digest = hashlib.sha256(identity(row).encode()).hexdigest()
                    if digest not in mirror.paths:
                        continue
                    group = titles.setdefault(title, [])
                    if not any(r[2] == row[2] for r in group):
                        group.append(row)
        indexes[file] = current
        for rows in titles.values():
            for row in rows:
                path = destination(platform, row)
                if path[-68:-4] not in mirror.paths:
                    queue.setdefault(identity(row), (path, row))

    print(f'Manual mirror: {len(mirror.paths)} stored, {len(queue)} missing', flush=True)
    failed = 0
    # Bound memory and simultaneous connections, while draining the entire queue.
    entries = list(queue.values())
    with ThreadPoolExecutor(max_workers=4) as pool:
        for offset in range(0, len(entries), 4):
            group = entries[offset:offset+4]
            for (path, row), data in zip(group, pool.map(download, [r for _, r in group])):
                if data is None:
                    failed += 1
                else:
                    mirror.stage(path, data)
            if offset % 100 == 0:
                print(f'Processed {min(offset+4, len(entries))}/{len(entries)}', flush=True)
    mirror.publish()
    for file, current in indexes.items():
        links = {}
        for rows in current['titles'].values():
            for row in rows:
                key = identity(row)
                path = mirror.paths.get(hashlib.sha256(key.encode()).hexdigest())
                if path:
                    links[key] = path
        current.pop('mirrors', None)
        if links:
            current['mirrors'] = links
        indexer['write_index'](file, current, indexer['read_index'](file, current['platform']))
    summary = f'Manual PDFs: {len(queue)-failed} added, {failed} unavailable, {len(mirror.paths)} stored.'
    print(summary)
    if os.getenv('GITHUB_STEP_SUMMARY'):
        with open(os.environ['GITHUB_STEP_SUMMARY'], 'a') as out:
            print(summary, file=out)


if __name__ == '__main__':
    sync(Mirror())
