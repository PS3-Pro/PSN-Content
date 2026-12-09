"""Read the actual Modern scripts used by Browse, in document order.

Modern can be distributed as a single HTML or as HTML + hashed modern-assets.
Never read modern-single.html as a fallback: it could be an older editable copy.
Never glob the asset folder: old hashed versions may still exist on GitHub.
The callers validate the specific catalog rules before replacing any index.
"""
from html.parser import HTMLParser
from pathlib import Path
import re

MODERN_PATH = 'files/website/modern.html'
ASSET_PREFIX = 'modern-assets/'
ASSET_NAME = re.compile(r'[A-Za-z0-9][A-Za-z0-9_.-]*\.js\Z')
MAX_SCRIPT_BYTES = 16 * 1024 * 1024


class _Scripts(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=False)
        self.scripts = []
        self.inline = None

    def handle_starttag(self, tag, attrs):
        if tag != 'script':
            return
        attrs = dict(attrs)
        self.inline = None
        src = attrs.get('src')
        if src is not None:
            # The build emits ./modern-assets/name.hash.js. Only local
            # sibling assets are read; external libraries cannot define Browse.
            relative = src.removeprefix('./')
            if relative.startswith(ASSET_PREFIX):
                filename = relative[len(ASSET_PREFIX):]
                if not ASSET_NAME.fullmatch(filename):
                    raise RuntimeError(f'Invalid Modern asset reference: {src}; previous index preserved')
                self.scripts.append((relative, None))
            return
        if (attrs.get('type') or '').lower() in ('', 'text/javascript', 'application/javascript', 'module'):
            self.inline = []
            self.scripts.append((None, self.inline))

    def handle_data(self, data):
        if self.inline is not None:
            self.inline.append(data)

    def handle_endtag(self, tag):
        if tag == 'script':
            self.inline = None


def _parse(html):
    parser = _Scripts()
    parser.feed(html)
    parser.close()
    return parser.scripts


def modern_asset_references(html):
    """Ordered unique local script references, also used by the staged hash."""
    return tuple(dict.fromkeys(path for path, _ in _parse(html) if path))


def read_modern_browse_source(modern):
    modern = Path(modern)
    html = modern.read_text(encoding='utf-8-sig')
    scripts = _parse(html)
    chunks = []
    for relative, inline in scripts:
        if relative is not None:
            path = modern.parent / relative
            try:
                # Disallow symlinks escaping the published asset directory.
                if path.resolve().parent != (modern.parent / ASSET_PREFIX).resolve():
                    raise ValueError('asset outside Modern directory')
                if path.stat().st_size > MAX_SCRIPT_BYTES:
                    raise ValueError('asset exceeds size limit')
                chunks.append(path.read_text(encoding='utf-8-sig'))
            except (OSError, ValueError, UnicodeError) as exc:
                raise RuntimeError(f'Cannot read referenced Modern script {relative}: {exc}; previous index preserved') from exc
        else:
            chunks.append(''.join(inline))
    return '\n'.join(chunks)
