"""Small shared I/O primitives for offline collectors, not the live website."""
import datetime
import subprocess
from functools import lru_cache
import gzip
import hashlib
import json
import re
import os
import tempfile
import time
import zlib
from email.utils import parsedate_to_datetime
from http.client import IncompleteRead, RemoteDisconnected
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import urlopen

RETRYABLE = {408, 429, 500, 502, 503, 504}
GZIP_READ_ERRORS = (OSError, EOFError, ValueError, zlib.error)


def retry_delay(headers, attempt, max_wait=30):
    """None means defer rather than retry before the provider permits it."""
    value = (headers.get('Retry-After', '') if headers else '').strip()
    delay = 2 ** attempt
    if value:
        try:
            seconds = int(value)
        except ValueError:
            try:
                date = parsedate_to_datetime(value)
                if date.tzinfo is None:
                    date = date.replace(tzinfo=datetime.timezone.utc)
                seconds = date.timestamp() - time.time()
            except (ValueError, TypeError, OverflowError):
                seconds = 0
        delay = max(delay, seconds)
    return delay if delay <= max_wait else None


def retry(operation, *, attempts=3, max_wait=30):
    for attempt in range(attempts):
        try:
            return operation()
        except HTTPError as exc:
            if exc.code not in RETRYABLE or attempt + 1 == attempts:
                raise
            delay = retry_delay(exc.headers, attempt, max_wait)
            if delay is None:
                raise
            exc.close()
        except (URLError, TimeoutError, IncompleteRead, RemoteDisconnected, ConnectionError):
            if attempt + 1 == attempts:
                raise
            delay = 2 ** attempt
        time.sleep(delay)


def content_length(response):
    value = response.headers.get('Content-Length')
    if value is None or response.headers.get('Transfer-Encoding'):
        return None
    if not value.isdecimal():
        raise ValueError('Invalid Content-Length')
    return int(value)


def read_complete(response, limit):
    expected = content_length(response)
    if expected is not None and expected > limit:
        raise ValueError('Response exceeds size limit')
    body = response.read(limit + 1)
    if len(body) > limit:
        raise ValueError('Response exceeds size limit')
    if expected is not None and len(body) != expected:
        raise IncompleteRead(body[:0], max(0, expected - len(body)))
    return body


def download_bytes(request, *, timeout, limit, allowed_hosts=None, attempts=3):
    def once():
        with urlopen(request, timeout=timeout) as response:
            if allowed_hosts is not None:
                target = urlsplit(response.geturl())
                if target.scheme != 'https' or target.hostname not in allowed_hosts:
                    raise ValueError('Unexpected download host')
            return read_complete(response, limit)
    return retry(once, attempts=attempts)


def atomic_bytes(path, data):
    """Publish only a complete changed file, preserving the old one on error."""
    path = Path(path)
    try:
        if path.stat().st_size == len(data) and path.read_bytes() == data:
            return False
    except FileNotFoundError:
        pass
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, name = tempfile.mkstemp(dir=path.parent, prefix='.' + path.name + '.', suffix='.tmp')
    try:
        with os.fdopen(fd, 'wb') as out:
            out.write(data)
        os.replace(name, path)
    finally:
        Path(name).unlink(missing_ok=True)
    return True


def download_package(request, dest, *, timeout, chunk_size):
    """Stream a complete package into a temporary file; don't cap valid PKGs."""
    target = urlsplit(request.full_url)
    if target.scheme not in ('http', 'https') or not target.hostname or target.username or target.password:
        raise ValueError('Invalid package URL')
    dest = Path(dest)
    dest.parent.mkdir(parents=True, exist_ok=True)
    def once():
        fd, name = tempfile.mkstemp(dir=dest.parent, prefix='.' + dest.name + '.', suffix='.part')
        try:
            with os.fdopen(fd, 'wb') as out:
                with urlopen(request, timeout=timeout) as response:
                    expected = content_length(response)
                    received = 0
                    magic = b''
                    while True:
                        chunk = response.read(chunk_size)
                        if not chunk:
                            break
                        if len(magic) < 4:
                            magic = (magic + chunk)[:4]
                            if len(magic) == 4 and magic != b'\x7fPKG':
                                raise ValueError('Download is not a PKG')
                        received += len(chunk)
                        if expected is not None and received > expected:
                            raise ValueError('Download exceeds declared length')
                        out.write(chunk)
                    if expected is not None and received != expected:
                        raise IncompleteRead(b'', max(0, expected - received))
                    if received < 4 or magic != b'\x7fPKG':
                        raise ValueError('Empty or invalid PKG')
            os.replace(name, dest)
            return received, expected
        finally:
            Path(name).unlink(missing_ok=True)
    return retry(once)


def checkpoint_path(path):
    return path.with_name(path.name.removesuffix('.json.gz')+'.checkpoint.json.gz')


def validated_snapshot_checkpoint(path, header, now):
    watermark=header['watermark']
    try:
        with gzip.open(checkpoint_path(path),'rt',encoding='utf-8') as handle:
            entry=json.load(handle)
        if (isinstance(entry,dict) and type(entry.get('watermark')) is int
            and watermark < entry['watermark'] <= now
            and entry.get('digest')==sha256_file(path, uppercase=False)):
            return entry
    except GZIP_READ_ERRORS:
        pass
    return {}


def save_snapshot_checkpoint(path, watermark, count=None, digest=None):
    target=checkpoint_path(path); temp=target.with_suffix('.tmp')
    try:
        entry={'watermark':watermark,'digest':digest or sha256_file(path, uppercase=False)}
        if count is not None:
            entry['validated_count']=count
        with gzip.open(temp,'wt',encoding='utf-8',compresslevel=1) as handle:
            json.dump(entry,handle,separators=(',',':'))
        temp.replace(target)
    except OSError:
        print('IGDB checkpoint unavailable; using snapshot watermark next run')
    finally:
        temp.unlink(missing_ok=True)


def safe_filename(value: str | None, fallback: str = "unknown") -> str:
    value = (value or fallback).strip()
    value = re.sub(r"[^A-Za-z0-9._-]+", "_", value)
    value = value.strip("._-")
    return value or fallback


def sha256_file(path: Path, *, uppercase: bool = True) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    digest = h.hexdigest()
    return digest.upper() if uppercase else digest


@lru_cache(maxsize=1)
def _tracked_files(folder):
    # A sparse checkout omits existing images. Read names once, without fetching blobs.
    names = subprocess.check_output(['git', 'ls-tree', '-rz', '--name-only', 'HEAD', '--', folder])
    return frozenset(os.fsdecode(name) for name in names.split(b'\0') if name)


def tracked_output(path: Path) -> bool:
    folder = os.environ.get('PSN_TRACKED_MEDIA')
    return bool(folder and os.path.relpath(path) in _tracked_files(folder))


def unique_output_path(path: Path, overwrite: bool) -> Path:
    if overwrite or not (path.exists() or tracked_output(path)):
        return path
    stem = path.stem
    suffix = path.suffix
    for i in range(2, 10_000):
        candidate = path.with_name(f"{stem}__{i}{suffix}")
        if not (candidate.exists() or tracked_output(candidate)):
            return candidate
    raise RuntimeError(f"Could not create unique output path for {path}")
