#!/usr/bin/env python3
"""Build platform-separated ScreenScraper indices from the public media reports.

No API credentials or serial/ROM requests. A names-only list can seed an empty
platform but can never replace a valid, richer report.
"""
import argparse
import csv
import html
import io
import json
import re
import time
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import urljoin, urlsplit
from urllib.request import Request, urlopen

SYSTEMS = (31, 57, 58, 59, 60, 61, 62, 70, 114, 142, 172)
# Known system labels, used only to try public filenames. The report header
# and platform-specific path must validate before publication.
SLUGS = {31:("pc-engine",),57:("playstation", "playstation-1"),58:("playstation-2",),59:("playstation-3",),60:("playstation-4",),61:("psp",),62:("ps-vita", "playstation-vita"),70:("neo-geo-cd",),114:("pc-engine-cd-rom", "pc-engine-cdrom"),142:("neo-geo",),172:("playstation-minis",)}
# Discover the exact published filename on the system page, rather than guess
# localized platform names. The confirmed PS3 path is an additional fallback.
BASE = 'https://www.screenscraper.fr'
OUTPUT = Path('resources/database/screenscraper')
MAX_BYTES = 24 * 1024 * 1024
MAX_ROWS = 100000
MEDIA = {
    'Vidéo': 'video', 'Vidéo Normalisée': 'video-normalized',
    'Wheel': 'wheel', 'Screenshot': 'ss', 'Screenshot Titre': 'sstitle',
    'Boitier : Texture': 'box-texture', 'Support : Texture': 'support-texture',
    'Fan Art': 'fanart', 'Boitier : Avant': 'box-2D', 'Boitier : Arrière': 'box-2D-back',
    'Boitier : Tranche': 'box-2D-side', 'Boitier : 3D': 'box-3D',
    'Support : 2D': 'support-2D', 'Steam Grid': 'steamgrid',
    'Manuel': 'manuel', 'ScreenMarquee': 'screenmarquee',
}
REGION = re.compile(r'([a-z]{2,8})(?:\([^()]*\))?\[([0-9]+)\]')
# A numeric cell is an unregionalized media size/marker, not a file count.
# null = uncertain/truncated; [] = empty in the report; [''] = nonregional.
def media_cell(value):
    value = value.strip()
    if not value:
        return []
    if re.fullmatch(r'[0-9]+', value):
        return [''] if int(value)>0 else None
    regions = []
    for piece in value.split(','):
        match = REGION.fullmatch(piece.strip())
        if not match or int(match[2])<=0:
            return None
        if match[1] not in regions:
            regions.append(match[1])
    return regions if len(regions)<=32 else None

def clean(value):
    return ' '.join(html.unescape(value or '').split())

def parse_report(raw):
    if len(raw)>MAX_BYTES:
        raise ValueError('CSV too large')
    reader=csv.DictReader(io.StringIO(raw.decode('utf-8-sig'),newline=''),delimiter=';',strict=True)
    fields=reader.fieldnames or []
    if len(fields)!=len(set(fields)) or fields[:2]!=['Game ID','Game Name']:
        raise ValueError('Unexpected CSV header')
    rich=len(fields)>2
    if rich and not {'Vidéo','Vidéo Normalisée','Manuel','Synopsis (en)'}.issubset(fields):
        raise ValueError('Incomplete media report header')
    rows={}
    for row in reader:
        if None in row or any(not isinstance(v,str) for v in row.values()):
            raise ValueError('Malformed row')
        gid=row['Game ID'].strip(); title=clean(row['Game Name'])
        if not re.fullmatch(r'[1-9][0-9]{0,9}',gid) or not title or len(title)>512 or any(ord(c)<32 for c in title):
            raise ValueError('Invalid game ID or name')
        gid=int(gid)
        item=[gid,title]
        if rich:
            media={kind:media_cell(row[column]) for column,kind in MEDIA.items() if column in row}
            syn={lang:bool(row[f'Synopsis ({lang})'].strip()) for lang in ('en','fr','de','es','it','pt') if f'Synopsis ({lang})' in row}
            item.append({'m':media,'d':clean(row.get('Developpeur'))[:250], 'p':clean(row.get('Editeur'))[:250],
                         'g':clean(row.get('Genre'))[:500], 's':syn, 'date':bool(row.get('Date de sortie','').strip())})
        if gid in rows and rows[gid]!=item:
            raise ValueError('Conflicting rows for the same game ID')
        rows[gid]=item
        if len(rows)>MAX_ROWS:
            raise ValueError('Too many games')
    if not rows:
        raise ValueError('Empty list')
    return rich,[rows[i] for i in sorted(rows)]

def parse_csv(raw):
    return parse_report(raw)[1]

def read_saved(system):
    """Validate the actual saved payload before trusting freshness or row counts."""
    path=OUTPUT/f'{system}.json'
    try:
        if path.stat().st_size>MAX_BYTES:return {}
        data=json.loads(path.read_text(encoding='utf-8'))
        if not isinstance(data,dict) or data.get('system')!=system or type(data.get('version')) is not int or data['version'] not in (1,2):return {}
        rich=data['version']==2;rows=data.get('games');seen=set()
        if not isinstance(rows,list) or not 0<len(rows)<=MAX_ROWS:return {}
        if rich and (type(data.get('observedAt')) is not int or data['observedAt']<=0):return {}
        for row in rows:
            if not isinstance(row,list) or len(row)!=(3 if rich else 2) or type(row[0]) is not int or row[0]<=0 or row[0] in seen or not isinstance(row[1],str) or not row[1].strip() or len(row[1])>512:return {}
            seen.add(row[0])
            if rich:
                meta=row[2]
                if not isinstance(meta,dict) or not isinstance(meta.get('m'),dict) or not isinstance(meta.get('s'),dict):return {}
                if any(not isinstance(meta.get(k),str) or len(meta[k])>limit for k,limit in (('d',250),('p',250),('g',500))):return {}
                if any(type(v) is not bool for v in meta['s'].values()):return {}
                for kind,regions in meta['m'].items():
                    if kind not in MEDIA.values() or (regions is not None and (not isinstance(regions,list) or len(regions)>32 or any(not isinstance(r,str) or not re.fullmatch(r'(?:[a-z]{2,8})?',r) for r in regions))):return {}
        return data
    except (OSError,ValueError,TypeError):return {}

def refresh(system,raw,observed_at=None):
    rich,rows=parse_report(raw)
    path=OUTPUT/f'{system}.json'
    previous=read_saved(system)
    if previous:
        if len(rows)<len(previous['games'])*.75:
            raise ValueError('Unexpectedly truncated list; retaining previous data')
        if previous['version']==2 and not rich:
            print(f'System {system}: names-only fallback; retaining media report')
            return False
    data={'version':2 if rich else 1,'system':system,'games':rows}
    if rich:
        # Timestamp of this observation, not a claim about the source's update time.
        observation=int(observed_at if observed_at is not None else time.time()*1000)
        last=previous.get('observedAt',0)
        if type(last) is int and last>0 and last//86400000==observation//86400000 and previous.get('games')==rows:
            observation=last
        data['observedAt']=observation
    content=json.dumps(data,ensure_ascii=False,separators=(',',':'))+'\n'
    OUTPUT.mkdir(parents=True,exist_ok=True)
    if not path.exists() or path.read_bytes()!=content.encode('utf-8'):
        tmp=path.with_suffix('.tmp');tmp.write_text(content,encoding='utf-8');tmp.replace(path)
    print(f'System {system}: {len(rows)} games ({"media report" if rich else "names only"})')
    return True

class Links(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True);self.values=[]
    def handle_starttag(self,tag,attrs):
        # Some ScreenScraper download controls use onclick rather than href.
        for k,v in attrs:
            if v and k in ('href','onclick','data-href','data-url','value','src'):
                self.values.append(v)

def report_urls(page,system):
    parser=Links();parser.feed(page)
    # Also allow an inline script containing the literal path. Restrict the
    # accepted path to this exact system, on the official host.
    values=parser.values+[page]
    pattern=rf'(?:https?://(?:www\.)?screenscraper\.fr/)?/?medias/{system}/[a-zA-Z0-9_%.-]+-manques\.csv'
    urls=[]
    for value in values:
        for match in re.finditer(pattern,html.unescape(value),re.I):
            url=urljoin(BASE+'/',match.group(0));parts=urlsplit(url)
            if parts.hostname not in ('www.screenscraper.fr','screenscraper.fr') or parts.scheme!='https' or parts.query or parts.fragment:
                continue
            if url not in urls:urls.append(url)
    return urls

def download(url,limit=MAX_BYTES):
    with urlopen(Request(url,headers={'User-Agent':'PSN-Content/1.0 Public Media Index','Accept':'text/csv,text/html,application/octet-stream'}),timeout=20) as response:
        if urlsplit(response.geturl()).hostname not in ('www.screenscraper.fr','screenscraper.fr'):
            raise ValueError('Unexpected download host')
        raw=response.read(limit+1)
    if len(raw)>limit:raise ValueError('Download too large')
    return raw

def fetch_system(system):
    # Try the conventional filenames first (the PS3 URL is user-confirmed).
    attempted=set()
    def try_report(url):
        if url in attempted:return None
        attempted.add(url)
        try:
            raw=download(url);rich,_=parse_report(raw)
            if rich:return raw
        except Exception:pass
        return None
    for slug in SLUGS.get(system,()):
        raw=try_report(f'{BASE}/medias/{system}/{slug}-manques.csv')
        if raw is not None:return raw
    # Localized or renamed reports are discovered from the official system page.
    try:
        page=download(f'{BASE}/systemeinfos.php?plateforme={system}&alpha=0&numpage=0',3*1024*1024).decode('utf-8',errors='replace')
        for url in report_urls(page,system):
            raw=try_report(url)
            if raw is not None:return raw
    except Exception:pass
    # Names-only fallback keeps the old lookup working, but never invents media.
    return download(f'{BASE}/medias/{system}/gameslist.csv')

def main():
    p=argparse.ArgumentParser()
    p.add_argument('--systems',nargs='+',type=int,choices=SYSTEMS,default=SYSTEMS)
    p.add_argument('--local-dir',type=Path,help='Use <system>.csv files instead of network downloads')
    p.add_argument('--skip-fresh',action='store_true',help='Reuse a rich report already observed today')
    args=p.parse_args();failed=[];refreshed=[]
    for system in args.systems:
        try:
            if args.skip_fresh and not args.local_dir:
                try:
                    saved=read_saved(system)
                    observed=saved.get('observedAt',0);now=int(time.time()*1000)
                    if saved.get('version')==2 and saved.get('system')==system and saved.get('games') and type(observed) is int and 0<=now-observed<86400000 and observed//86400000==now//86400000:
                        print(f'System {system}: fresh report reused');refreshed.append(system);continue
                except (OSError,ValueError,AttributeError,TypeError):pass
            raw=(args.local_dir/f'{system}.csv').read_bytes() if args.local_dir else fetch_system(system)
            if refresh(system,raw):refreshed.append(system)
            else:failed.append(system)
        except Exception as exc:
            failed.append(system);print(f'::warning::System {system}: {type(exc).__name__}; previous index preserved')
        if not args.local_dir:time.sleep(1)
    if not refreshed:raise SystemExit('No lists could be refreshed')
    if failed:print(f'::warning::Reports not refreshed: {failed}')

if __name__=='__main__':main()
