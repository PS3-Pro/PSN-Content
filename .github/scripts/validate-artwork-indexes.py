#!/usr/bin/env python3
import filecmp
import json
import sys
from pathlib import Path

CORE = {'ps1', 'ps2', 'ps3', 'ps4', 'psp', 'psvita'}
SYSTEMS = {'launchbox': CORE | {'pce', 'neogeo'}, 'libretro': CORE}

def read(path, provider, platform):
    data = json.loads(path.read_text(encoding='utf-8'))
    if data.get('version') != 1 or data.get('platform') != platform or not isinstance(data.get('titles'), dict):
        raise ValueError(f'Invalid index: {path}')
    titles = data['titles']
    if provider == 'launchbox':
        art, meta = data.get('art'), data.get('meta')
        if not isinstance(art, dict) or not isinstance(meta, dict):
            raise ValueError(f'Invalid LaunchBox data: {path}')
        if any(not isinstance(v, str) or v not in art and v not in meta for v in titles.values()):
            raise ValueError(f'Broken title reference: {path}')
        return len(titles), sum(bool(v.get('front')) for v in art.values()), sum(bool(v.get('background')) for v in art.values())
    if any(not isinstance(v, dict) for v in titles.values()):
        raise ValueError(f'Invalid Libretro data: {path}')
    return len(titles), sum(bool(v.get('front')) for v in titles.values()), sum(bool(v.get('screenshot')) for v in titles.values())

def validate_title_screens(staging,published,platform):
    filename=platform+'-titles.json'
    new=staging/'libretro'/filename
    old=published/'libretro'/filename
    repos={
        'ps1':{'Sony_-_PlayStation'},'ps2':{'Sony_-_PlayStation_2'},
        'ps3':{'Sony_-_PlayStation_3','Sony_-_PlayStation_3_Downloadable'},
        'ps4':{'Sony_-_PlayStation_4'},'psp':{'Sony_-_PlayStation_Portable'},
        'psvita':{'Sony_-_PlayStation_Vita'},
    }[platform]
    def inspect(path):
        if not path.is_file() or path.stat().st_size>45*1024*1024:
            raise ValueError(f'Missing or oversized title index: {path}')
        data=json.loads(path.read_text(encoding='utf-8'))
        rows=data.get('titles')
        if data.get('version')!=1 or data.get('platform')!=platform or not isinstance(rows,dict):
            raise ValueError(f'Invalid title index: {path}')
        total=0
        for key,record in rows.items():
            if not key or not isinstance(record,dict) or set(record)!={'title'}:
                raise ValueError(f'Invalid title record: {path}')
            images=record['title']
            if not isinstance(images,list) or not 1<=len(images)<=20:
                raise ValueError(f'Invalid title images: {path}')
            for row in images:
                if not (isinstance(row,list) and len(row)==3 and isinstance(row[0],str) and row[0] in repos
                        and isinstance(row[1],str) and row[1].startswith('Named_Titles/')
                        and row[1].count('/')==1 and row[1].lower().endswith('.png')
                        and not any(ord(c)<32 or ord(c)==92 for c in row[1]) and isinstance(row[2],str)):
                    raise ValueError(f'Invalid title image: {path}')
            total+=len(images)
        return len(rows),total
    counts=inspect(new)
    if old.is_file():
        previous=counts if filecmp.cmp(new,old,shallow=False) else inspect(old)
        if any(before and current<before*.75 for current,before in zip(counts,previous)):
            raise ValueError(f'Unexpected reduction in {new}: {previous} -> {counts}')
    print(f'libretro/{filename}: {counts[0]} title screens, {counts[1]} images')


def main(staging, published):
    for provider, platforms in SYSTEMS.items():
        for platform in sorted(platforms):
            filename = platform + '.json'
            new = staging / provider / filename
            old = published / provider / filename
            if not new.is_file() or new.stat().st_size > 45 * 1024 * 1024:
                raise ValueError(f'Missing or oversized index: {new}')
            counts = read(new, provider, platform)
            if platform in CORE and (not counts[0] or not counts[1]):
                raise ValueError(f'Empty title or cover index: {new}')
            if old.is_file():
                previous = counts if filecmp.cmp(new, old, shallow=False) else read(old, provider, platform)
                for current, before in zip(counts, previous):
                    if before and current < before * 0.75:
                        raise ValueError(f'Unexpected reduction in {new}: {previous} -> {counts}')
            if provider == 'launchbox' and platform == 'ps3' and not counts[2]:
                raise ValueError('LaunchBox PS3 fanart index is empty')
            print(f'{provider}/{filename}: {counts[0]} titles, {counts[1]} covers, {counts[2]} backgrounds/screenshots')
            if provider=='libretro': validate_title_screens(staging,published,platform)

if __name__ == '__main__':
    main(Path(sys.argv[1]), Path(sys.argv[2]))
