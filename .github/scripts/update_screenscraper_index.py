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
from urllib.request import Request
from urllib.error import HTTPError
from collector_utils import atomic_bytes, download_bytes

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

def encode_index(data):
    """Lossless compact format. Unknown, absent and unregionalized stay distinct."""
    if data['version']!=2:return data
    keys=sorted({k for row in data['games'] for k in row[2]['m']})
    tables=[[],[],[]]; positions=[{}, {}, {}]
    def intern(table,value):
        key=json.dumps(value,ensure_ascii=False,separators=(',',':'),sort_keys=True)
        if key not in positions[table]:
            positions[table][key]=len(tables[table]);tables[table].append(value)
        return positions[table][key]
    rows=[]
    for gid,title,meta in data['games']:
        pattern=[intern(0,meta['m'][k]) if k in meta['m'] else -1 for k in keys]
        rows.append([gid,title,intern(1,pattern),meta['d'],meta['p'],meta['g'],intern(2,meta['s']),meta['date']])
    return {'version':3,'system':data['system'],'observedAt':data['observedAt'],
            'mediaKeys':keys,'regionSets':tables[0],'patterns':tables[1],'synopses':tables[2],'games':rows}

def decode_index(data,system):
    """Read all deployed schemas; validate before using any identity or media."""
    if not isinstance(data,dict) or type(data.get('version')) is not int or data['version'] not in (1,2,3) or data.get('system')!=system:
        raise ValueError('Invalid index header')
    version=data['version'];rich=version!=1;rows=data.get('games');seen=set()
    if not isinstance(rows,list) or not 0<len(rows)<=MAX_ROWS:raise ValueError('Invalid game rows')
    if rich and (type(data.get('observedAt')) is not int or data['observedAt']<=0):raise ValueError('Invalid observation')
    def regions_ok(regions):
        return regions is None or (isinstance(regions,list) and len(regions)<=32 and all(isinstance(r,str) and re.fullmatch(r'(?:[a-z]{2,8})?',r) for r in regions))
    def syn_ok(syn):return isinstance(syn,dict) and all(type(v) is bool for v in syn.values())
    def ref(i,table):
        if type(i) is not int or not 0<=i<len(table):raise ValueError('Invalid table reference')
        return table[i]
    if version==3:
        keys=data.get('mediaKeys');regions=data.get('regionSets');patterns=data.get('patterns');syn=data.get('synopses')
        if not isinstance(keys,list) or len(keys)>len(MEDIA) or any(not isinstance(k,str) or k not in MEDIA.values() for k in keys) or len(set(keys))!=len(keys):raise ValueError('Invalid media keys')
        if not isinstance(regions,list) or len(regions)>MAX_ROWS or not all(regions_ok(v) for v in regions):raise ValueError('Invalid region table')
        if not isinstance(patterns,list) or not 0<len(patterns)<=len(rows):raise ValueError('Invalid media patterns')
        if not isinstance(syn,list) or not 0<len(syn)<=len(rows) or not all(syn_ok(v) for v in syn):raise ValueError('Invalid synopsis table')
        expanded=[]
        for pattern in patterns:
            if not isinstance(pattern,list) or len(pattern)!=len(keys):raise ValueError('Invalid media pattern')
            expanded.append({k:ref(i,regions) for k,i in zip(keys,pattern) if not (type(i) is int and i==-1)})
    decoded=[]
    for row in rows:
        if not isinstance(row,list) or len(row)!=(8 if version==3 else 3 if rich else 2) or type(row[0]) is not int or row[0]<=0 or row[0] in seen or not isinstance(row[1],str) or not row[1].strip() or len(row[1])>512:raise ValueError('Invalid game row')
        seen.add(row[0])
        if not rich:decoded.append(row);continue
        meta=({'m':ref(row[2],expanded),'d':row[3],'p':row[4],'g':row[5],'s':ref(row[6],syn),'date':row[7]} if version==3 else row[2])
        if not isinstance(meta,dict) or not isinstance(meta.get('m'),dict) or not syn_ok(meta.get('s')) or type(meta.get('date')) is not bool:raise ValueError('Invalid media metadata')
        if any(not isinstance(meta.get(k),str) or len(meta[k])>limit for k,limit in (('d',250),('p',250),('g',500))):raise ValueError('Invalid company or genre')
        if version==2 and any(kind not in MEDIA.values() or not regions_ok(v) for kind,v in meta['m'].items()):raise ValueError('Invalid media field')
        decoded.append([row[0],row[1],meta])
    return {'version':2 if rich else 1,'system':system,'games':decoded,**({'observedAt':data['observedAt']} if rich else {})}

def read_saved(system):
    path=OUTPUT/f'{system}.json'
    try:
        if path.stat().st_size>MAX_BYTES:return {}
        return decode_index(json.loads(path.read_text(encoding='utf-8')),system)
    except (OSError,ValueError,TypeError):return {}

def refresh_parsed(system,parsed,observed_at=None):
    rich,rows=parsed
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
    content=json.dumps(encode_index(data),ensure_ascii=False,separators=(',',':'))+'\n'
    atomic_bytes(path, content.encode('utf-8'))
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
    return download_bytes(Request(url,headers={'User-Agent':'PSN-Content/1.0 Public Media Index','Accept':'text/csv,text/html,application/octet-stream'}),timeout=20,limit=limit,allowed_hosts={'www.screenscraper.fr','screenscraper.fr'})

class ReportDeferred(Exception):
    pass


def fetch_system(system):
    # Try the conventional filenames first (the PS3 URL is user-confirmed).
    attempted=set()
    def try_report(url):
        if url in attempted:return None
        attempted.add(url)
        try:
            parsed=parse_report(download(url))
            if parsed[0]:return parsed
        except HTTPError as exc:
            if exc.code==429 or (exc.code==503 and exc.headers and exc.headers.get('Retry-After')):
                raise ReportDeferred('Provider requested a pause') from None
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
    except ReportDeferred:raise
    except HTTPError as exc:
        if exc.code==429 or (exc.code==503 and exc.headers and exc.headers.get('Retry-After')):
            raise ReportDeferred('Provider requested a pause') from None
    except Exception:pass
    # Names-only fallback keeps the old lookup working, but never invents media.
    try:
        return parse_report(download(f'{BASE}/medias/{system}/gameslist.csv'))
    except HTTPError as exc:
        if exc.code==429 or (exc.code==503 and exc.headers and exc.headers.get('Retry-After')):
            raise ReportDeferred('Provider requested a pause') from None
        raise

def main():
    p=argparse.ArgumentParser()
    p.add_argument('--systems',nargs='+',type=int,choices=SYSTEMS,default=SYSTEMS)
    p.add_argument('--local-dir',type=Path,help='Use <system>.csv files instead of network downloads')
    p.add_argument('--skip-fresh',action='store_true',help='Reuse a rich report already observed today')
    args=p.parse_args();failed=[];refreshed=[]
    for position,system in enumerate(args.systems):
        try:
            if args.skip_fresh and not args.local_dir:
                try:
                    saved=read_saved(system)
                    observed=saved.get('observedAt',0);now=int(time.time()*1000)
                    if saved.get('version')==2 and saved.get('system')==system and saved.get('games') and type(observed) is int and 0<=now-observed<86400000 and observed//86400000==now//86400000:
                        print(f'System {system}: fresh report reused');refreshed.append(system);continue
                except (OSError,ValueError,AttributeError,TypeError):pass
            parsed=parse_report((args.local_dir/f'{system}.csv').read_bytes()) if args.local_dir else fetch_system(system)
            if refresh_parsed(system,parsed):refreshed.append(system)
            else:failed.append(system)
        except ReportDeferred:
            failed.extend(args.systems[position:]);print('::warning::ScreenScraper requested a pause; remaining reports preserved');break
        except Exception as exc:
            failed.append(system);print(f'::warning::System {system}: {type(exc).__name__}; previous index preserved')
        if not args.local_dir:time.sleep(1)
    if not refreshed:raise SystemExit('No lists could be refreshed')
    if failed:print(f'::warning::Reports not refreshed: {failed}')

if __name__=='__main__':main()
