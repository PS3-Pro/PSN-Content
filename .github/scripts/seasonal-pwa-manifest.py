"""Generate the canonical Pages PWA manifest without changing its URL or ID."""
import argparse
import json
from datetime import datetime
from pathlib import Path
import struct
from urllib.parse import urlparse
from zoneinfo import ZoneInfo

ICON_DIR = Path('resources/interface/modern/images/favicon')
BASE_URL = 'https://ps3-pro.github.io/PSN-Content/' + ICON_DIR.as_posix() + '/'


def seasonal_icons(month):
    if month != 12:
        return [
            {'src': BASE_URL + f'android-chrome-{size}x{size}.png',
             'sizes': f'{size}x{size}', 'type': 'image/png', 'purpose': purpose}
            for size, purpose in [(192, 'any'), (192, 'maskable'), (512, 'any')]
        ]
    return [
        {'src': BASE_URL + f'christmas-{prefix}{size}x{size}.png?v=2',
         'sizes': f'{size}x{size}', 'type': 'image/png', 'purpose': purpose}
        for prefix, purpose in [('', 'any'), ('maskable-', 'maskable')]
        for size in (192, 512)
    ]


def validate_icon(directory, icon):
    path = directory / Path(urlparse(icon['src']).path).name
    with path.open('rb') as handle:
        header = handle.read(24)
    expected = tuple(map(int, icon['sizes'].split('x')))
    if len(header) != 24 or header[:8] != b'\x89PNG\r\n\x1a\n' or struct.unpack('>II', header[16:24]) != expected:
        raise ValueError(f'Invalid PWA icon: {path} (expected {expected})')


def apply_season(directory, month):
    path = directory / 'site.webmanifest'
    manifest = json.loads(path.read_text(encoding='utf-8'))
    icons = seasonal_icons(month)
    for icon in icons:
        validate_icon(directory, icon)
    if manifest['icons'] != icons:
        manifest['icons'] = icons
        path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
    return 'Christmas' if month == 12 else 'normal'


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--directory', type=Path, default=ICON_DIR)
    parser.add_argument('--month', type=int, choices=range(1, 13), default=None, help='Override month for tests')
    args = parser.parse_args()
    month = args.month or datetime.now(ZoneInfo('America/Sao_Paulo')).month
    print(f'PWA icons: {apply_season(args.directory, month)} (month {month}); canonical manifest URL and identity unchanged')


if __name__ == '__main__':
    main()
