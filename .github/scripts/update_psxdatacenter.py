#!/usr/bin/env python3
"""Build a catalog-scoped PSX DataCenter index. Source: https://psxdatacenter.com/.
No binaries are mirrored; only links and factual metadata. Fail closed on ambiguous releases.
"""
import argparse, collections, datetime as dt, importlib.util, json, os, re, time, unicodedata
from functools import lru_cache
from pathlib import Path
from urllib.parse import urljoin, urlsplit, unquote
from urllib.request import Request, urlopen
from urllib.error import HTTPError, URLError
from http.client import IncompleteRead, RemoteDisconnected
from bs4 import BeautifulSoup, NavigableString, Tag

BASE = 'https://psxdatacenter.com/'
PATH = Path('resources/database/psxdatacenter/index.json')
PLATFORMS = {'psx':'ps1','ps2':'ps2','psp':'psp','minis':'psp'}
LISTS = [(p,r,base+letter+'list'+suffix+'.html') for p,base,suffix in [('ps1','',''),('ps2','psx2/','2'),('psp','psp/','')] for r,letter in [('us','u'),('jp','j'),('eu','p')]]
SERIAL = re.compile(r'(?<![A-Z0-9])([A-Z]{4})[-_. ]?(\d{5})(?![A-Z0-9])',re.I)
LANG = dict(e='English',j='Japanese',f='French',g='German',i='Italian',s='Spanish',du='Dutch',d='Danish',fi='Finnish',n='Norwegian',nw='Norwegian',p='Portuguese',sw='Swedish',r='Russian',k='Korean',cz='Czech',pl='Polish',a='Arabic')
VERIFIED = {'NPJJ00401':('ps1','SLPS01311'), 'NPJJ00450':('ps1','SLPS02956')}
# Leave headroom for serializing the index and publishing to GitHub (30 min job).
RUN_BUDGET_SECONDS = 22 * 60
DETAIL_FIELDS = ('developer','publisher','genre','players','memoryCard','vibration','videoModes','controllers','description','released','front','frontLarge','back','spine','disc','texture','screenshots')
# Canonicalize explicit volume numbers only. Do not remove leading zeros from
# arbitrary title numbers, serials, years, or other installment markers.
VOLUME_NUMBER = re.compile(r'\bvol(?:ume)?\.?\s*(\d{1,6})(?!\w)', re.I)
REPRINT_LABEL = r'(?:re[\s-]*release|re[\s-]*print)'
REPRINT_MARKER = re.compile(r'\[\s*'+REPRINT_LABEL+r'\s*\]|\(\s*'+REPRINT_LABEL+r'\s*\)|\s+[-:–—]\s*'+REPRINT_LABEL+r'\s*$', re.I)

def canonical_volume_title(value):
    return VOLUME_NUMBER.sub(lambda m: 'vol '+str(int(m[1])), value)

def text(node): return ' '.join(node.stripped_strings).replace('\xa0',' ').strip()
def serials(value): return {a.upper()+b for a,b in SERIAL.findall(value)}
def key(value):
    value=unicodedata.normalize('NFKC',value.replace('™','').replace('®','')).casefold().replace('’',"'").replace("'",'')
    value=re.sub(r'\s*\((?:ps[12x]|psp|minis?|psone|digital version)\)\s*$', '', value)
    value=re.sub(r'\s*(?:-|:)\s*\[\s*\d+ discs?\s*\]\s*$', '',value)
    return ' '.join(re.findall(r'[^\W_]+',value,flags=re.UNICODE))
def region(serial):
    if serial.startswith('NP'): return {'U':'us','J':'jp','E':'eu','H':'asia','K':'kr'}.get(serial[2],'')
    if serial.startswith(('SLUS','SCUS','ULUS','UCUS')): return 'us'
    if serial.startswith(('SLES','SCES','ULES','UCES')): return 'eu'
    if serial.startswith(('SLPS','SLPM','SCPS','ULJS','ULJM','UCJS')): return 'jp'
    if serial.startswith(('SLKA','SCKA','ULKS','UCKS')): return 'kr'
    if serial.startswith(('SLAJ','SCAJ','ULAS','UCAS')): return 'asia'
    return ''
def safe_url(base,raw,extensions):
    if not raw: return ''
    try:
        u=urlsplit(urljoin(base,raw.strip()))
        if u.scheme not in ('http','https') or u.hostname not in ('psxdatacenter.com','www.psxdatacenter.com') or u.username or u.password or u.port not in (None,80,443) or not unquote(u.path).lower().endswith(extensions): return ''
        return 'https://psxdatacenter.com'+u.path+('?' + u.query if u.query else '')
    except ValueError: return ''
def languages(value): return sorted({LANG[t.lower()] for t in re.findall(r'[\[(]\s*([A-Za-z]{1,3})\s*[\])]',value) if t.lower() in LANG})
def fetch(url):
    """Retry transient transport errors; on 404 try the other official hostname."""
    parsed=urlsplit(url)
    if parsed.scheme!='https' or parsed.hostname not in ('psxdatacenter.com','www.psxdatacenter.com'):
        raise ValueError(f'Unexpected source URL: {url}')
    alternate=parsed._replace(netloc='www.psxdatacenter.com' if parsed.hostname=='psxdatacenter.com' else 'psxdatacenter.com').geturl()
    for candidate in (url,alternate):
        for attempt in range(3):
            time.sleep(.45)
            try:
                with urlopen(Request(candidate,headers={'User-Agent':'NoPayStationDatabase-index/1.0 (metadata indexing; PS3-Pro)','Accept':'text/html,application/xhtml+xml'}),timeout=20) as r:
                    if urlsplit(r.geturl()).hostname not in ('psxdatacenter.com','www.psxdatacenter.com'): raise RuntimeError('unexpected redirect')
                    data=r.read(12*1024*1024+1)
                    if len(data)>12*1024*1024: raise RuntimeError('oversized HTML')
                    return BeautifulSoup(data,'html.parser')
            except HTTPError as exc:
                print(f'HTTP {exc.code}: {candidate} (attempt {attempt+1}/3)',flush=True)
                code=exc.code
                delay=exc.headers.get('Retry-After','') if exc.headers else ''
                exc.close()
                if code==404 and candidate==url:
                    break
                if code not in (408,429,500,502,503,504) or attempt==2:
                    raise
                wait=max(2**attempt,int(delay) if delay.isdigit() else 0)
                if wait>30: raise
                time.sleep(wait)
            except (URLError,TimeoutError,IncompleteRead,RemoteDisconnected,ConnectionError) as exc:
                print(f'Network error: {candidate} (attempt {attempt+1}/3): {exc}',flush=True)
                if attempt==2: raise
                time.sleep(2**attempt)
    raise RuntimeError(f'Unable to fetch {url}')
def parse_list(soup,p,r,url):
    output=[]
    for tr in soup.find_all('tr'):
        cells=tr.find_all('td',recursive=False)
        if len(cells)<4: continue
        ids=serials(text(cells[1])); title=text(cells[2]); langs=languages(text(cells[3]))
        if not ids or not title or len(title)>300: continue
        links=[safe_url(url,a.get('href'),('.html','.htm')) for a in cells[0].find_all('a',href=True)]
        for sid in sorted(ids):
            page=next((v for v in links if sid in serials(unquote(v))), '')
            # Multi-disc list rows often point to the first disc's page. Never guess an edition.
            if not page and len(links)==1 and ids & serials(unquote(links[0])): page=links[0]
            output.append(dict(platform=p,serial=sid,title=title,region=region(sid) or r,languages=langs,page=page or url))
    if len(output)<50: raise RuntimeError(f'Unexpected list layout: {url} ({len(output)} rows)')
    return output

# Use the exact same title primitives as the franchise generator. Its series,
# bundle and edition-stripping recovery rules are NOT physical-release evidence.
class Identity:
    def __init__(self, shared):
        self.shared=shared
        required=('catalog_match_name','extended_title_words','extended_name_key',
                  'equivalent_title_keys','bilingual_title_keys','romanized_japanese_key','strict_store_key',
                  'EXTRA_NON_GAME','SUBTITLE_BLOCK')
        for name in required:
            if not hasattr(shared,name): raise RuntimeError('Franchise matcher missing '+name+'; update generate_franchises.py first')
        # Compatibility with the older generator, only for the known crosswalks.
        self.legacy_aliases={}
        if not hasattr(shared,'media_title_alias_keys'):
            for index,group in enumerate((
                ('0 Kara no Mahjong - Mahjong Youchien - Tamago Gumi','Mahjong Youchien - Tamago Gumi','Mahjong Youchien - Tamago Gumi - Jong for Beginners','0からの麻雀 麻雀幼稚園 たまご組','麻雀幼稚園 たまご組'),
                ('0 Kara no Mahjong - Mahjong Youchien - Tamago Gumi 2','Mahjong Youchien - Tamago Gumi 2','Mahjong Youchien Tamago Gumi 2 - Taikai e Ikou!','Zero Kara no Mahjong - Mahjong Tamago Gumi 2','0からの麻雀 麻雀幼稚園 たまご組2','麻雀幼稚園 たまご組2 ～大会へ行こう！～'),
            )):
                for title in group: self.legacy_aliases[shared.strict_store_key(title)]=(f'media-alias:{index}',)
        self.keys=lru_cache(maxsize=32768)(self._keys)

    def _keys(self,name,p,r,tid=''):
        f=self.shared
        raw=f.catalog_match_name(name,tid) if tid else name
        # Remove only distribution/region markers, never a bare edition or subtitle.
        raw=unicodedata.normalize('NFKC',raw.translate(f.MARKS))
        raw=f.VAULT.sub('',raw).strip()
        raw=re.sub(r'(?i)\s+(?:[-:–—]\s*)?digital version\s*$', '',raw).strip()
        if f.EXTRA_NON_GAME.search(raw) or f.SUBTITLE_BLOCK.search(raw): return (frozenset(),)*3
        # PDC often pads volume numbers (e.g. 015); PSN usually does not.
        # Keep the full subtitle and release guards in every matching tier.
        raw=canonical_volume_title(raw)
        # The shared TECH/extended helpers remove disc/part and reissue markers.
        # Preserve these as release discriminators before applying shared equivalence.
        raw=re.sub(r'(?i)\b(?:part|disc|disk)\s*(\d+)\b',r'releasepart\1',raw)
        edition=re.findall(r'(?i)\b(?:greatest hits|platinum|the best|superlite\s*\d+|goty|game of the year|deluxe|complete|collector[’\']?s|special|ultimate|limited|remaster(?:ed)?|remake|hd|collection|bundle)\b',raw)
        # Never allow shared title cleanup to collapse an explicitly labelled
        # physical reprint into the original release.
        if REPRINT_MARKER.search(raw):
            edition.append('physical reprint')
            raw=REPRINT_MARKER.sub(' [physical reprint] ',raw)
        edition=tuple(sorted(key(v) for v in edition))
        words=f.extended_title_words(raw,True)
        if not words: return (frozenset(),)*3
        # Token boundaries prevent collisions such as "Game 1 2" vs "Game 12".
        numbers=tuple(re.findall(r'\d+',' '.join(words)))
        guard=(numbers,edition)
        exact={('full',f.extended_name_key(words),guard)}
        tag={'ps1':'psx','ps2':'ps2','psp':'psp'}[p]
        if hasattr(f,'media_title_alias_keys'):
            aliases=f.media_title_alias_keys(raw,tag,tid or None)
        else:
            k=f.strict_store_key(f.recovery_base(raw,True)) if p=='ps1' else ''
            aliases=self.legacy_aliases.get(k,())
        # The curated aliases already distinguish installments (including 0-Kara).
        exact.update(('alias',v,edition) for v in aliases)
        # Ordinals are canonicalized before comparing the numeric guard.
        ordinal=f.ORDINAL_WORD.sub(lambda m:f.ORDINAL_WORDS[m[0].lower()],raw)
        ow=f.extended_title_words(ordinal,True)
        og=(tuple(re.findall(r'\d+',' '.join(ow))),edition)
        if ow!=words or f.ORDINAL_NUMBER.search(raw): exact.add(('ordinal',f.extended_name_key(ow),og))
        equivalents={('full',v,guard) for v in f.equivalent_title_keys(raw,True)}
        # Bilingual helper explicitly rejects conflicting installment numbers.
        bilingual=f.bilingual_title_keys(raw,True)
        if bilingual:
            parts=f.BILINGUAL_SUFFIX.fullmatch(f.recovery_base(raw,True)).groups()
            latin=next(v for v in parts if not f.JAPANESE_SCRIPT.search(v))
            japanese=next(v for v in parts if f.JAPANESE_SCRIPT.search(v))
            latin_nums=re.findall(r'\d+',latin); jp_nums=re.findall(r'\d+',japanese)
            if jp_nums and jp_nums!=latin_nums: bilingual=()
            latin_words=f.extended_title_words(latin,True)
            bg=(tuple(re.findall(r'\d+',' '.join(latin_words))),edition)
            equivalents.update(('full',v,bg) for v in bilingual)
        roman=f.romanized_japanese_key(words) if r=='jp' else ''
        return frozenset(exact),frozenset(equivalents-exact),frozenset({('roman',roman,guard)} if roman else ())

    def index(self,records):
        index=collections.defaultdict(list)
        for row in records:
            for tier,keys in enumerate(self.keys(row['title'],row['platform'],row['region'])):
                for k in keys: index[row['platform'],row['region'],k].append((tier,row))
        return index

    def candidates(self,name,p,r,tid,index):
        levels=collections.defaultdict(list)
        for tier,keys in enumerate(self.keys(name,p,r,tid)):
            for k in keys:
                for other,row in index.get((p,r,k),()): levels[max(tier,other)].append(row)
        # A weaker recovery must not override exact title evidence. Conflicting
        # exact identities are never resolved by a fuzzy/romanized match.
        return levels[min(levels)] if levels else []

    def compatible(self,name,row,tid=''):
        p,r=row['platform'],row['region']
        return bool(set().union(*self.keys(name,p,r,tid)) & set().union(*self.keys(row['title'],p,r)))


def select(tid,variants,byserial,byname,identity):
    if tid in VERIFIED:
        p,s=VERIFIED[tid]; rows=byserial.get((p,s),[])
        hit=unique(rows,'verified')
        # A known crosswalk does not justify accepting a conflicting upstream title.
        if not hit or not all(identity.compatible(name,hit,tid) for name,_ in variants): return None
        return hit
    # A title match cannot resolve a conflicting original-platform classification.
    retro_platforms={PLATFORMS[tag] for _,tag in variants if tag in PLATFORMS}
    if len(retro_platforms)>1 or any(tag not in PLATFORMS and tag!='ps3' for _,tag in variants): return None
    picks=[]
    for name,tag in sorted(variants):
        p=PLATFORMS.get(tag)
        if p:
            serial_rows=byserial.get((p,tid),[])
            if serial_rows:
                hit=unique(serial_rows,'serial')
                if not hit or not identity.compatible(name,hit,tid): return None
                picks.append((hit,'serial')); continue
            r=region(tid)
            if r:
                candidates=identity.candidates(name,p,r,tid,byname)
                if candidates:
                    hit=unique(candidates,'title-region')
                    if not hit: return None
                    # Name lookup must also respect conflicts in the full serial index.
                    hit=unique(byserial.get((p,hit['serial']),[]),'title-region')
                    if not hit or not identity.compatible(name,hit,tid): return None
                    picks.append((hit,'title-region'))
        elif tag=='ps3':
            # Native PS3 cannot inherit an unrelated retro title by name alone.
            for platform in ('ps1','ps2','psp'):
                hit=unique(byserial.get((platform,tid),[]),'serial')
                if hit and identity.compatible(name,hit,tid): picks.append((hit,'serial'))
    if not picks: return None
    if len({(v['platform'],v['serial']) for v,_ in picks})!=1: return None
    best=[v for v,kind in picks if kind=='serial'] or [v for v,kind in picks]
    hit=unique(best,'serial' if any(kind=='serial' for _,kind in picks) else 'title-region')
    # An unmatched conflicting catalog title is not evidence of the same release.
    if not hit or not all(identity.compatible(name,hit,tid) for name,_ in variants): return None
    return hit
def unique(rows,confidence):
    if not rows or len({(r['platform'],r['serial'],key(r['title'])) for r in rows})!=1: return None
    if len({tuple(r['languages']) for r in rows})!=1: return None
    pages={r['page'] for r in rows if serials(r['page'])}
    if len(pages)>1: return None
    result=dict(rows[0]); result['page']=next(iter(pages),result['page']); result['confidence']=confidence; return result

def parse_detail(soup,row):
    page=row['page']; sid=row['serial']; fields={}
    for tr in soup.find_all('tr'):
        cells=tr.find_all('td',recursive=False)
        if len(cells)!=2: continue
        label=key(text(cells[0])); value=text(cells[1])
        if label and value and len(value)<400: fields.setdefault(label,value)
    if sid not in serials(fields.get('serial number s','')+' '+fields.get('serial number in disc','')): raise ValueError('detail serial not confirmed')
    out={}
    for label,dest in [('developer','developer'),('publisher','publisher'),('genre style','genre'),('number of players','players'),('number of memory card blocks','memoryCard'),('vibration function compatible','vibration'),('video modes','videoModes'),('compatible controllers tested official gamepads only','controllers')]:
        value=fields.get(label,'').strip().rstrip('.')
        if value and not re.fullmatch(r'(?:n\s*/\s*a|unknown|not available|\?)',value,re.I): out[dest]=value[:200]
    try: out['released']=dt.datetime.strptime(fields.get('date released',''),'%d %B %Y').date().isoformat()
    except ValueError: pass
    # Extract only the description section, not cheats, manuals or emulator instructions.
    header=next((img for img in soup.find_all('img',src=True) if urlsplit(img['src']).path.lower().endswith('/gamedes.jpg')),None)
    if header:
        parts=[]; length=0
        for element in header.next_elements:
            if isinstance(element,Tag) and element.name=='img' and '/headers/' in element.get('src','').lower(): break
            if not isinstance(element,NavigableString) or element.parent.name in ('script','style'): continue
            part=str(element).strip()
            if re.match(r"^(?:manufacturer.s description|features)\s*:?$",part,re.I): break
            if part: parts.append(part); length+=len(part)
            if length>1800: break
        description=' '.join(parts).strip()
        if 50<=len(description)<=1900: out['description']=description[:1500]
    # Images must explicitly refer to this serial; reject the Mahjong R screenshots on the original page.
    def image(raw):
        u=safe_url(page,raw,('.jpg','.jpeg','.png','.webp'))
        return u if u and sid in serials(unquote(u)) and serials(unquote(u))=={sid} else ''
    shots=[]
    for img in soup.find_all('img',src=True):
        u=image(img['src']); path=unquote(urlsplit(u).path).lower()
        if not u: continue
        if '/screens/' in path or '/screenshots/' in path:
            if u not in shots: shots.append(u)
        elif '/covers/' in path and not out.get('front'):
            # The header's low-resolution cover is a distinct frontal image.
            if re.search(r'/[a-z]{4}[-_]?\d{5}\.(?:jpg|jpeg|png|webp)$',path): out['front']=u
    # Resolve labelled cover cells and their actual hrefs, not guessed file names.
    for tr in soup.find_all('tr'):
        headers=tr.find_all(['td','th'],recursive=False)
        labels=[key(text(c)) for c in headers]
        if not labels or not all(v in ('front','back','inside','disc','spine','side') for v in labels): continue
        following=tr.find_next_sibling('tr')
        if not following: continue
        cells=following.find_all(['td','th'],recursive=False)
        if len(cells)!=len(labels): continue
        for label,cell in zip(labels,cells):
            if re.fullmatch(r'(?:missing|not available|no (?:cover|disc|image)(?: available)?)\.?',text(cell),re.I):
                # Explicit absence is different from an unrecognized or truncated cell.
                if label=='front':
                    for field in ('frontLarge','texture'): out[field]=None
                elif label!='inside': out['spine' if label=='side' else label]=None
                continue
            urls=[image(a.get('href')) for a in cell.find_all('a',href=True)]
            urls += [image(i.get('src')) for i in cell.find_all('img',src=True)]
            u=next((v for v in urls if v),'')
            if not u or label=='inside': continue
            dims=re.search(r'(\d{2,5})\s*[x×]\s*(\d{2,5})',text(cell),re.I)
            if label=='front' and dims and int(dims[1])/int(dims[2])>1.35:
                out['texture']=u
            elif label=='front': out['frontLarge']=u
            else: out['spine' if label=='side' else label]=u
    if shots: out['screenshots']=shots[:6]
    # A serial alone is not proof that the detail parser recognized a valid page.
    # Treat an empty extraction as incomplete, not as deletion of cached media.
    if not any(v is not None for v in out.values()): raise ValueError('detail has no recognized metadata or media')
    return out

def parse_manuals(soup,url):
    found=collections.defaultdict(set)
    for tr in soup.find_all('tr'):
        cells=tr.find_all('td',recursive=False)
        if len(cells)<5: continue
        ids=serials(text(cells[1])); title=text(cells[2])
        if len(ids)!=1 or re.search(r'\b(?:guide|walkthrough|portfolio|additional manual|poster|advert)\b',title,re.I): continue
        for a in cells[-1].find_all('a',href=True):
            v=safe_url(url,a['href'],('.pdf',))
            if v: found[next(iter(ids))].add((title,v))
    return found

def load_catalog(root):
    expected=root/'.github/scripts/generate_franchises.py'
    paths=[expected] if expected.is_file() else [p for p in root.rglob('generate_franchises.py') if '.git' not in p.parts]
    if len(paths)!=1: raise RuntimeError('Expected exactly one existing generate_franchises.py in checkout')
    spec=importlib.util.spec_from_file_location('catalog_reader',paths[0]); mod=importlib.util.module_from_spec(spec);spec.loader.exec_module(mod)
    return mod.read_catalog(root), Identity(mod)

def atomic(path,payload):
    path.parent.mkdir(parents=True,exist_ok=True); temp=path.with_suffix('.tmp'); temp.write_text(json.dumps(payload,ensure_ascii=False,separators=(',',':'),sort_keys=True)+'\n',encoding='utf-8'); os.replace(temp,path)
def run(root,budget):
    deadline=time.monotonic()+RUN_BUDGET_SECONDS
    catalog,identity=load_catalog(root); target=root/PATH
    old=json.loads(target.read_text()) if target.exists() else {'games':{}}
    records=[]; failed_lists=[]
    for p,r,relative in LISTS:
        url=urljoin(BASE,relative)
        try:
            if time.monotonic()>=deadline: raise TimeoutError('catalog time budget reached')
            parsed=parse_list(fetch(url),p,r,url)
            records.extend(parsed)
            print(f'Catalog {p}/{r}: {len(parsed)} rows ({url})',flush=True)
        except Exception as exc:
            failed_lists.append(url)
            print(f'::warning::Catalog {p}/{r} failed: {url}: {exc}',flush=True)
    if failed_lists:
        raise RuntimeError('Incomplete regional catalogs; previous index preserved. Failed URLs: '+', '.join(failed_lists))
    byserial=collections.defaultdict(list)
    for row in records:
        byserial[row['platform'],row['serial']].append(row)
    byname=identity.index(records)
    # Reuse checked details across digital IDs only for the same physical release.
    def detail_key(row):
        return tuple(row.get(k) for k in ('platform','serial','page','title'))
    def detail_rank(row):
        return (row.get('checked',''),row.get('retryAfter',''))
    snapshots={}
    for prev in old.get('games',{}).values():
        if not (prev.get('checked') or prev.get('retryAfter')): continue
        k=detail_key(prev)
        if k not in snapshots or detail_rank(prev)>detail_rank(snapshots[k]): snapshots[k]=prev
    games={}; today=dt.date.today().isoformat(); cutoff=(dt.date.today()-dt.timedelta(days=30)).isoformat()
    for tid,variants in sorted(catalog.items()):
        row=select(tid,variants,byserial,byname,identity)
        if not row: continue
        prev=old.get('games',{}).get(tid,{})
        if all(prev.get(k)==row[k] for k in ('platform','serial','page','confidence','title')):
            row.update({k:v for k,v in prev.items() if k not in row})
        snapshot=snapshots.get(detail_key(row))
        if snapshot and detail_rank(snapshot)>detail_rank(row):
            # Confidence, list languages and manual validation remain per digital ID.
            for field in (*DETAIL_FIELDS,'checked','retryAfter'):
                row.pop(field,None)
                if field in snapshot: row[field]=snapshot[field]
        games[tid]=row
    if not games or len(games)<len(old.get('games',{}))*.75: raise RuntimeError('Coverage guard: previous index preserved')
    for platform,relative in [('ps1','manuals.html'),('ps2','psx2/manuals2.html')]:
        url=urljoin(BASE,relative)
        try:
            manual_index=parse_manuals(fetch(url),url)
            if not manual_index: raise ValueError('no supported manual entries; preserve existing links')
            for row in games.values():
                if row['platform']==platform and row['confidence'] in ('serial','verified'):
                    entries=manual_index.get(row['serial'],set())
                    # A nonempty but truncated list is not proof of removal.
                    if not entries: continue
                    row.pop('manuals',None)
                    urls={url for title,url in entries if identity.compatible(title,row)}
                    if len(urls)==1: row['manuals']=sorted(urls)
        except Exception as exc: print(f'Manual list unavailable for {platform}: {type(exc).__name__}')
    grouped=collections.defaultdict(list)
    for tid,row in games.items():
        if serials(row['page']): grouped[detail_key(row)].append(row)
    pending=sorted(grouped.values(),key=lambda group:(not any(r['serial'] in ('SLPS01311','SLPS02956') and not r.get('checked') for r in group),any(r.get('retryAfter') for r in group),max(r.get('checked','') for r in group),max(r.get('retryAfter','') for r in group)))
    used=errors=consecutive=partial=0
    retry_after=(dt.date.today()+dt.timedelta(days=2)).isoformat()
    for group in pending:
        if all(r.get('checked','')>=cutoff for r in group): continue
        if any(r.get('retryAfter','')>today for r in group): continue
        if used>=budget: break
        if time.monotonic()>=deadline:
            print("Detail time budget reached; publishing completed work")
            break
        used+=1
        try:
            detail=parse_detail(fetch(group[0]['page']),group[0])
            incomplete=False
            for row in group:
                # A missing key is not proof that the source removed that field.
                # Keep the original checked date and retry incomplete refreshes.
                missing=any(field in row and field not in detail for field in DETAIL_FIELDS)
                for field,value in detail.items():
                    if field not in DETAIL_FIELDS: continue
                    if value is None: row.pop(field,None)
                    else: row[field]=value
                if missing:
                    row['retryAfter']=retry_after
                    incomplete=True
                else:
                    row['checked']=today
                    row.pop('retryAfter',None)
            if incomplete:
                partial+=1
                print(f"Partial detail: {group[0]['serial']}; retained previous fields; retry after {retry_after}")
            consecutive=0
        except Exception as exc:
            errors+=1; consecutive+=1
            for row in group: row['retryAfter']=retry_after
            print(f"Detail skipped: {group[0]['serial']} ({type(exc).__name__}); retry after {retry_after}")
            if consecutive>=8: break
    if used and errors==used: print('Warning: all attempted details failed; retaining validated list data and existing details; retry deferred')
    payload={'version':1,'source':'PSX DataCenter','games':games}
    if len(json.dumps(payload,ensure_ascii=False).encode())>4*1024*1024: raise RuntimeError('Index size guard')
    atomic(target,payload); print(f'{len(games)} catalog matches, {used-errors-partial}/{used} details fully updated, {partial} partial')
if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('--root',type=Path,default=Path.cwd());parser.add_argument('--budget',type=int,default=180);args=parser.parse_args();run(args.root.resolve(),max(0,min(300,args.budget)))
