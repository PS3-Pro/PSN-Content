#!/usr/bin/env python3
"""Catalog-scoped, durable metadata archive. Never mirrors media binaries.

Run in the site repository, after existing source-index jobs. Positive data is
kept in Git, not the evictable Actions cache. Exact catalog identity is required
before reusing an old record. Network lookups are incremental and provider
failures are not negative facts. Enable only sources whose storage/publication
terms you have verified.
"""
import argparse
import collections
import hashlib
import html
import json
import os
import re
import time
from pathlib import Path
from urllib.parse import quote
import update_game_metadata as md
from update_screenscraper_index import decode_index, SYSTEMS
from collector_utils import atomic_bytes
import catalog_public_data as public

BASE=Path('resources/database')
OUT=BASE/'catalog-archive'
MAX_SHARD=8*1024*1024
REFRESH=30*86400
RETRY=86400
# Durable retry state is bookkeeping, never a public product record.
RETRY_FIELDS=('checked','retry','publicVersion','retryCount','retryReason')
def retry_due(entry,now,source):
    retry=entry.get('retry',0)
    if retry:return retry<=now
    return not ((source=='rawg' or entry.get('publicVersion')==1) and now-entry.get('checked',0)<REFRESH)

def set_archive_retry(entry,now,reason,not_before=0):
    count=min(20,max(0,int(entry.get('retryCount',0)))+1)
    # A permanently delisted item must not consume a request every day.
    base,cap=(RETRY,14*RETRY) if reason in ('no_verified_data','not_found') else (900,RETRY)
    entry.update(retryCount=count,retryReason=reason,retry=max(int(not_before),now+min(cap,base*2**min(count-1,10))))

def clear_archive_retry(entry):
    for key in ('retry','retryCount','retryReason'):entry.pop(key,None)

def prioritize_archive_groups(groups,now,source):
    # Ignore future retries and fresh successes BEFORE interleaving products.
    # Give overdue retries first turn, then a bounded blend with new products
    # and stale confirmed records so a large failure backlog cannot starve new work.
    def order(items):
        retries=[];new=[];refresh=[]
        for g in items:
            due=[e for _,_,e in g if retry_due(e,now,source)]
            if not due:continue
            if any(e.get('retry',0) for e in due):retries.append(g)
            elif any(not e.get('checked') or source!='rawg' and e.get('publicVersion')!=1 for e in due):new.append(g)
            else:refresh.append(g)
        stable=lambda g:(g[0][0],g[0][1])
        retries.sort(key=lambda g:(min(e['retry'] for _,_,e in g if e.get('retry',0) and e['retry']<=now),*stable(g)))
        new.sort(key=stable)
        refresh.sort(key=lambda g:(min(e.get('checked',0) for _,_,e in g),*stable(g)))
        queues=[collections.deque(v) for v in (retries,new,refresh)]
        ordered=[]
        while any(queues):
            for i in (0,1,0,1,1,2):
                if queues[i]:ordered.append(queues[i].popleft())
        return ordered
    if source!='psn':return order(groups)
    main=collections.deque(order(g for g in groups if not g[0][2].get('_extraProduct')))
    extra=collections.deque(order(g for g in groups if g[0][2].get('_extraProduct')))
    out=[]
    while main or extra:
        for _ in range(4):
            if main:out.append(main.popleft())
        if extra:out.append(extra.popleft())
    return out

class PsnArchiveNotFound(Exception):pass
PLATFORMS={'psx':(57,), 'ps2':(58,), 'ps3':(59,), 'psp':(61,), 'minis':(172,61,59), 'pce':(31,114), 'neogeo':(142,70), 'ps4':(60,), 'psvita':(62,), 'psv':(62,), 'vita':(62,)}
PDC={'psx':'ps1','ps2':'ps2','psp':'psp','minis':'psp'}
ID=re.compile(r'^[A-Z0-9]{9}$')

def read(path,optional=True):
    try:
        if path.stat().st_size>64*1024*1024:raise ValueError(f'Large source: {path}')
        data=json.loads(path.read_text(encoding='utf-8-sig'))
        if not isinstance(data,dict):raise ValueError(f'Invalid source: {path}')
        return data
    except FileNotFoundError:
        if optional:return {}
        raise

def games(path):
    data=read(path)
    rows=data.get('games',{})
    if not isinstance(rows,dict):raise ValueError(f'Invalid game map: {path}')
    return rows

def clean(value,limit=32768):
    if not isinstance(value,str):return ''
    value=html.unescape(re.sub(r'<[^>]+>',' ',value))
    value=' '.join(value.split()).strip()[:limit]
    return '' if re.match(r'^(?:item not found|not available|unknown|n/a)$',value,re.I) else value

def write(path,data):
    content=(json.dumps(data,ensure_ascii=False,separators=(',',':'),sort_keys=True)+'\n').encode('utf-8')
    if len(content)>MAX_SHARD:raise ValueError(f'Archive shard too large: {path}')
    atomic_bytes(path,content)

def identity(tid,variants,cids):
    return hashlib.sha256(json.dumps([tid,sorted(variants),sorted(cids)],ensure_ascii=False,separators=(',',':')).encode()).hexdigest()

def ss_maps():
    result={}
    for system in SYSTEMS:
        raw=read(BASE/'screenscraper'/f'{system}.json')
        if not raw:continue
        data=decode_index(raw,system)
        bykey=collections.defaultdict(dict); byid={}
        for row in data['games']:
            byid[row[0]]=row
            for k in md.identity_keys(row[1]):bykey[k][row[0]]=row
            alias=md.ss_brand_key(row[1])
            if alias and alias!='wrapper:'+md.title_key(row[1]):bykey[alias][row[0]]=row
            zero=md.ss_zero_report_key(row[1])
            if zero:bykey[zero][row[0]]=row
        result[system]=(bykey,byid)
    return result

def matching_rows(names,bykey,aliases=()):
    hits=[]
    for name in names:
        keys=md.identity_keys(name)
        direct=bykey.get(md.title_key(name),{})
        found=direct or {gid:row for k in keys for gid,row in bykey.get(k,{}).items()}
        if not found:
            found=md.ss_index_hits(bykey,name,aliases)
        if found:hits.append(set(found))
    return hits

def crosswalk(tid,variants,pdc,maps,aliases=()):
    tags={v[0] for v in variants}
    if len(tags)!=1:return {},''
    tag=next(iter(tags)); names={v[2] for v in variants}
    # PDC is already catalog-scoped and validated by its own release matcher.
    pdc_ok=(isinstance(pdc,dict) and pdc.get('platform')==PDC.get(tag) and pdc.get('confidence') in ('serial','verified','title-region') and isinstance(pdc.get('title'),str) and bool(pdc.get('title')))
    links={}
    for system in PLATFORMS.get(tag,()):
        if system not in maps:continue
        bykey,byid=maps[system]
        # Each regional variant must resolve or be equivalent to another variant.
        # A PDC alias may rescue a missing name, not override a conflicting hit.
        per_name=[matching_rows([name],bykey,aliases) for name in names]
        candidates=[v[0] for v in per_name if v]
        alias=matching_rows([pdc['title']],bykey) if pdc_ok and system==PLATFORMS[tag][0] else []
        if alias:candidates+=alias
        if not candidates or (not alias and any(not x for x in per_name)):continue
        common=set.intersection(*candidates)
        if len(common)!=1:continue
        gid=next(iter(common)); row=byid[gid]
        links[str(system)]={'id':gid,'name':row[1]}
    return links,tag

def locale(region,cid):
    # Identical to the current Render/Modern Chihiro locale resolver.
    r=region.upper(); c=cid.upper()
    if c.startswith('JP') or r=='JP':return 'JP','ja'
    if c.startswith('KP') or r=='KR':return 'KR','ko'
    if c.startswith(('HP','AP')) or r=='ASIA':return 'HK','en'
    if c.startswith('EP') or r=='EU':return 'GB','en'
    return 'US','en'

def psn_keys(tid,variants,cids):
    regions={v[1] for v in variants}
    result=set()
    if cids:
        for cid in cids:
            # Known product prefix is sufficient; do not mix two regional IDs.
            if cid[:2] not in ('JP','KP','HP','AP','EP','UP'):continue
            country,lang=locale('',cid);result.add(f'{country}/{lang}/{cid}')
    elif len(regions)==1:
        country,lang=locale(next(iter(regions)),'');result.add(f'{country}/{lang}/{tid}')
    return sorted(result)

def psn_fetch(tid,key,archive_public=False):
    country,lang,identifier=key.split('/')
    endpoint='container' if identifier!=tid else 'titlecontainer'
    data=md.get_json(f'https://store.playstation.com/store/api/chihiro/00_09_000/{endpoint}/{country}/{lang}/19/{quote(identifier,safe="")}',missing_ok=True)
    if data is None:raise PsnArchiveNotFound()
    if not isinstance(data,dict):return {}
    evidence=False
    for field in ('id','content_id','contentId','title_id','titleId'):
        value=data.get(field)
        if not isinstance(value,str):continue
        value=value.strip().upper();product=md.franchise.PSN_CONTENT_ID.fullmatch(value)
        if product:
            if product[1]!=tid or (identifier!=tid and value!=identifier):return {}
            evidence|=identifier==tid or value==identifier
        elif re.fullmatch(r'[A-Z]{4}\d{5}',value):
            if value!=tid:return {}
            evidence|=identifier==tid
    if not evidence:return {}
    result={}
    for target,keys,limit in [('description',('long_desc','longDesc','long_description','longDescription','description','short_desc','shortDesc','short_description','shortDescription'),32768),('provider_name',('provider_name','providerName','publisher_name','publisherName'),512),('release_date',('release_date','releaseDate'),128)]:
        values=[clean(data.get(k),limit) for k in keys]
        value=max(values,key=len) if target=='description' else next((x for x in values if x),'')
        if value:result[target]=value
    if archive_public:
        record=public.public_record(data,public.PSN_FIELDS)
        if record:result['_public']=record
    return result

def collect_names(game):
    def walk(value):
        if isinstance(value,list):
            for v in value:yield from walk(v)
        elif isinstance(value,dict):
            for k,v in value.items():
                if isinstance(v,str) and re.match(r'^(?:nom(?:_|$)|name(?:_|$)|text$|texte$|title$|value$)',k,re.I):yield v
                elif isinstance(v,(list,dict)):yield from walk(v)
        elif isinstance(value,str):yield value
    return list(walk(game.get('noms',{})))+[game.get(k,'') for k in ('nom','name','title') if isinstance(game.get(k),str)]

def localized(value,keys):
    if isinstance(value,str):return clean(value)
    if isinstance(value,dict):
        for k in keys:
            v=clean(value.get(k));
            if v:return v
    if isinstance(value,list):
        for item in value:
            if isinstance(item,dict) and str(item.get('langue') or item.get('lang')).lower() in ('en','us'):
                v=clean(item.get('texte') or item.get('text') or item.get('value'))
                if v:return v
    return ''

def ss_fetch(system,link,credentials,archive_public=False):
    raw=md.get_json('https://api.screenscraper.fr/api2/jeuInfos.php',{**credentials,'softname':'PSN-Content','output':'json','systemeid':system,'gameid':link['id']},missing_ok=True)
    game=(raw.get('response') or {}).get('jeu') if isinstance(raw,dict) else None
    if not isinstance(game,dict):return {}
    platform=game.get('systeme');actual=game.get('systemeid') or (platform.get('id') or platform.get('systemeid') if isinstance(platform,dict) else platform)
    if str(actual)!=str(system) or str(game.get('id'))!=str(link['id']) or str(game.get('notgame','')).lower() in ('1','true'):return {}
    if md.title_key(link['name']) not in {md.title_key(v) for v in collect_names(game)}:return {}
    result={}
    for k,v in {'summary':localized(game.get('synopsis'),('synopsis_en','synopsis_us','en','us')) if isinstance(game.get('synopsis'),(dict,list)) else '','developer':clean(game.get('developpeur'),1200),'publisher':clean(game.get('editeur'),1200),'players':clean(game.get('joueurs'),1200),'releaseDate':localized(game.get('dates'),('date_en','date_us','date_wor','en','us','wor')),'genres':localized(game.get('genres'),('genre_en','genre_us','en','us'))}.items():
        if v:result[k]=v
    try:
        rating=float(game.get('note'))
        if 0<=rating<=20:result['rating']=rating
    except (ValueError,TypeError):pass
    if archive_public:
        record=public.public_record(game,public.SS_FIELDS)
        refs=public.media_refs(game)
        # Public media descriptors contain no API credentials; the existing
        # server signs its own media tokens on demand.
        record.pop('medias',None)
        if refs:
            result['mediaRefs']=[{k:x[k] for k in ('type','region')} for x in refs]
            record['mediaRefs']=refs
        if record:result['_public']=record
    return result

def rawg_fetch(row,api_key):
    tag=row['tag']; name=row['names'][0]
    platform=md.RAWG_PLATFORMS.get(tag)
    if not platform or len({md.title_key(v) for v in row['names']})!=1:return {}
    def valid(g):
        return isinstance(g,dict) and md.title_key(g.get('name'))==md.title_key(name) and platform in {str((p.get('platform') or {}).get('name','')).casefold() for p in (g.get('platforms') or []) if isinstance(p,dict) and isinstance(p.get('platform'),dict)}
    known=row.get('rawg',{}).get('id')
    if type(known) is int and known>0:gid=known
    else:
        response=md.get_json('https://api.rawg.io/api/games',{'key':api_key,'search':name,'page_size':20})
        if not isinstance(response,dict) or not isinstance(response.get('results'),list):raise md.ProviderError('invalid search response')
        matches=[g for g in response['results'] if valid(g)]
        if len(matches)!=1 or response.get('next'):return {}
        gid=matches[0].get('id')
        if type(gid) is not int or gid<=0:return {}
    data=md.get_json(f'https://api.rawg.io/api/games/{gid}',{'key':api_key})
    if not valid(data) or data.get('id')!=gid:return {}
    details={'description_raw':clean(data.get('description_raw') or data.get('description'))}
    for field in ('developers','publishers','genres','tags'):
        details[field]=[{'name':v} for v in md.names(data.get(field))[:20]]
    rating=data.get('metacritic')
    if type(rating) in (int,float) and 0<rating<=100:details['metacritic']=rating
    # RAWG dates are often global rather than platform/territory-specific.
    # Do not use them to replace a regional release date.
    return {'id':gid,'details':{k:v for k,v in details.items() if v}}

def refs_for(tid,variants,tag,pdc,metadata,igdb,source_indexes):
    refs={}; names={v[2] for v in variants}
    if isinstance(metadata,list) and len(metadata)==7 and metadata[1]==tag:
        refs['metadata']=tid
        if type(metadata[0]) is int and metadata[0]>0:refs['igdb']=metadata[0]
    if isinstance(pdc,dict) and pdc.get('platform')==PDC.get(tag) and pdc.get('confidence') in ('serial','verified','title-region'):refs['psxdatacenter']=tid
    platform=md.LB_PLATFORMS.get(tag)
    if platform:
        for source in ('launchbox','libretro','manuals'):
            data=source_indexes.get((source,platform)) or {}; titles=data.get('titles',{})
            if not isinstance(titles,dict):continue
            keys={md.lb_key(name) for name in names}
            if not keys or not all(k in titles for k in keys):continue
            if source=='launchbox':
                values={str(titles[k]) for k in keys}
                if len(values)==1:refs[source]=[platform,next(iter(values))]
            else:refs[source]=[platform,sorted(keys)]
    return refs

def build(cat,cids):
    maps=ss_maps(); pdc=games(BASE/'psxdatacenter/index.json'); meta=games(BASE/'helpers/game-metadata.json'); igdb=games(BASE/'helpers/igdb-details.json'); franchise=games(BASE/'helpers/franchises.json')
    source_indexes={(s,p):read(BASE/s/f'{p}.json') for s in ('launchbox','libretro','manuals') for p in ('ps1','ps2','ps3','psp','ps4','psvita','pce','neogeo')}
    shards=collections.defaultdict(dict); old={};old_prefixes=set()
    for path in OUT.glob('*.json'):
        if not re.fullmatch(r'[A-Z0-9]{4}\.json',path.name):continue
        data=read(path,False)
        if data.get('version')!=1 or not isinstance(data.get('games'),dict):raise ValueError(f'Invalid previous archive: {path}')
        old.update(data['games']);old_prefixes.add(path.stem)
    for tid,variants in sorted(cat.items()):
        if not ID.fullmatch(tid):continue
        ids=cids.get(tid,set());fingerprint=identity(tid,variants,ids)
        prev=old.get(tid,{})
        prior_identity_changed=bool(prev) and (set(prev.get('names',[]))!={v[2] for v in variants} or {v[0] for v in variants}!={prev.get('tag')}) if isinstance(prev,dict) else True
        if not isinstance(prev,dict) or (prev.get('identity')!=fingerprint and (set(prev.get('names',[]))!={v[2] for v in variants} or {v[0] for v in variants}!={prev.get('tag')})):prev={}
        pdc_record=pdc.get(tid)
        if prior_identity_changed and isinstance(pdc_record,dict) and md.title_key(pdc_record.get('title')) not in {md.title_key(v[2]) for v in variants}:pdc_record=None
        igdb_entry=igdb.get(tid); metadata_entry=meta.get(tid)
        aliases=()
        if (isinstance(igdb_entry,list) and len(igdb_entry)==4 and isinstance(metadata_entry,list)
            and len(metadata_entry)>=2 and igdb_entry[:2]==metadata_entry[:2] and igdb_entry[0]
            and igdb_entry[3]==md.archive_identity(variants) and isinstance(igdb_entry[2],dict)):
            raw_aliases=igdb_entry[2].get('title_aliases')
            if isinstance(raw_aliases,list):aliases=tuple(a for a in raw_aliases[:24] if isinstance(a,str) and 3<=len(a)<=250)
        links,tag=crosswalk(tid,variants,pdc_record,maps,aliases)
        if not tag:continue
        # Keep proven identities if a source file is temporarily missing, but
        # never retain a conflicting identity when a new source was loaded.
        for system,link in (prev.get('ss') or {}).items():
            if int(system) not in maps and isinstance(link,dict):links[system]=link
        for system,link in links.items():
            prior=(prev.get('ss') or {}).get(system,{})
            previous_name=md.title_key(prior.get('name'))
            if prior.get('id')==link['id'] and previous_name and previous_name==md.title_key(link['name']):
                for field in ('details',*RETRY_FIELDS,'mediaChecked'):
                    if field in prior:link[field]=prior[field]
        keys=psn_keys(tid,variants,ids)
        psn={k:(prev.get('psn') or {}).get(k,{}) for k in keys}
        refs=refs_for(tid,variants,tag,pdc_record,meta.get(tid),igdb.get(tid),source_indexes)
        if not meta:
            for k in ('metadata','igdb'):
                if k in prev.get('refs',{}):refs[k]=prev['refs'][k]
        if not pdc and 'psxdatacenter' in prev.get('refs',{}):refs['psxdatacenter']=prev['refs']['psxdatacenter']
        if tid in franchise:refs['franchises']=tid
        row={'identity':fingerprint,'tag':tag,'names':sorted({v[2] for v in variants}),'contentIds':sorted(ids),'ss':links,'psn':psn,'refs':refs}
        # Persist only descriptions tied to the same verified IGDB identity.
        entry=igdb.get(tid)
        if isinstance(entry,list) and len(entry)==4 and entry[0]==refs.get('igdb') and entry[1]==tag and entry[3]==md.archive_identity(variants):
            details=entry[2] if isinstance(entry[2],dict) else {'description_raw':clean(entry[2])}
            prior=prev.get('igdb',{})
            if prior.get('id')==entry[0]:details={**prior.get('details',{}),**{k:v for k,v in details.items() if v}}
            # The aliases are offline identity evidence, not runtime metadata.
            row['igdb']={'id':entry[0],'details':{k:v for k,v in details.items() if k!='title_aliases'}}
        elif prev.get('igdb') and (not meta or prev['igdb'].get('id')==refs.get('igdb')):row['igdb']=prev['igdb']
        if refs.get('psxdatacenter') and tid in pdc:
            d=pdc[tid];summary=clean(d.get('description'))
            if summary:row['pdc']={'description':summary,'serial':d.get('serial'),'title':d.get('title')}
            elif prev.get('pdc',{}).get('serial')==d.get('serial') and prev.get('pdc',{}).get('title')==d.get('title'):row['pdc']=prev['pdc']
        elif not pdc and prev.get('pdc'):row['pdc']=prev['pdc']
        if isinstance(prev.get('rawg'),dict):row['rawg']=prev['rawg']
        shards[tid[:4]][tid]=row
    if not shards:raise ValueError('Empty catalog; archive preserved')
    # Compare against the previous archive, not just its intersection with
    # the current catalog: a truncated TSV can otherwise erase entire shards.
    if old and sum(len(s) for s in shards.values()) < .8*len(old):raise ValueError('Archive coverage regression')
    for prefix in old_prefixes:shards.setdefault(prefix,{})
    return shards

def product_path(key):
    country,lang,identifier=key.split('/')
    if not re.fullmatch(r'[A-Z]{2}',country) or not re.fullmatch(r'[a-z]{2}',lang) or not (ID.fullmatch(identifier) or md.franchise.PSN_CONTENT_ID.fullmatch(identifier)):
        raise ValueError('Invalid product archive key')
    return OUT/'products'/country/lang/(identifier+'.json')

def save_public(path,identity,record):
    try:prior=read(path)
    except (ValueError,OSError):prior={}
    if prior and prior.get('identity')!=identity:prior={}
    combined=public.merge_positive(prior.get('data',{}),record)
    write(path,{'version':1,'identity':identity,'data':combined})

def harvest(shards,seconds,sources, retry_only=False, eligible_products=None, eligible_games=None):
    if seconds<=0:return
    now=int(time.time()); deadline=time.monotonic()+seconds
    credentials={};rawg_key=''
    try:
        raw=read(Path('resources/server/server-secrets.json'))
        rawg_keys=raw.get('RAWG_KEYS') or raw.get('RAWG_KEY') or raw.get('RAWG_API_KEYS') or raw.get('RAWG_API_KEY') or ''
        if isinstance(rawg_keys,list):rawg_keys=' '.join(v for v in rawg_keys if isinstance(v,str))
        if isinstance(rawg_keys,str):rawg_key=re.split(r'[\s,;]+',rawg_keys.strip())[0]
        for field,key in [('devid','SCREENSCRAPER_DEV_ID'),('devpassword','SCREENSCRAPER_DEV_PASSWORD'),('ssid','SCREENSCRAPER_USER'),('sspassword','SCREENSCRAPER_PASSWORD')]:
            if isinstance(raw.get(key),str) and raw[key].strip():credentials[field]=raw[key].strip()
    except (OSError,ValueError):pass
    enabled=[s for s in sources if s=='psn' or (s=='screenscraper' and credentials.get('devid') and credentials.get('devpassword')) or (s=='rawg' and rawg_key)]
    jobs=collections.defaultdict(list)
    for rows in shards.values():
        for tid,row in rows.items():
            for key,entry in row['psn'].items():
                if not retry_only or (tid in eligible_games and entry.get('retry',0) and entry['retry']<=now):jobs['psn'].append((tid,key,entry))
            if not retry_only:
                for key,entry in row['ss'].items():jobs['screenscraper'].append((tid,key,entry))
    # Product archive covers DLCs, avatars, themes and other official content,
    # independently of the main-game-only metadata matching rules.
    if 'psn' in enabled:
        existing={key for rows in shards.values() for row in rows.values() for key in row['psn']}
        for cid,(tid,region,name) in public.psn_products(BASE,md.franchise.PSN_CONTENT_ID).items():
            country,lang=locale(region,cid);key=f'{country}/{lang}/{cid}'
            if key in existing or retry_only and key not in eligible_products:continue
            try:prior=read(product_path(key))
            except (ValueError,OSError):prior={}
            entry={}
            if prior.get('data'):entry['publicVersion']=1
            # Keep retry/refresh state in its own durable compact file, not mtime.
            try:state=read(OUT/'product-state'/country/lang/(cid+'.json'))
            except (ValueError,OSError):state={}
            entry.update({k:state[k] for k in RETRY_FIELDS if k in state})
            if not prior.get('data'):entry.pop('publicVersion',None)
            if retry_only and not (0<entry.get('retry',0)<=now):continue
            entry['_extraProduct']=True;jobs['psn'].append((tid,key,entry));existing.add(key)
    # Share ScreenScraper details across catalog entries with the same system+ID.
    grouped=collections.defaultdict(list)
    for tid,key,entry in jobs['screenscraper']:grouped[(key,entry['id'],entry['name'])].append((tid,key,entry))
    jobs['screenscraper']=[]
    for members in grouped.values():
        # Reuse verified positives even if the digital catalog contains multiple releases.
        best=max((m[2] for m in members),key=lambda e:(bool(e.get('details')),e.get('checked',0)))
        for _,_,e in members:
            if best.get('details'):
                e['details']={**best['details'],**e.get('details',{})}
                e['checked']=max(e.get('checked',0),best.get('checked',0))
                if best.get('publicVersion'):e['publicVersion']=best['publicVersion']
                if best.get('mediaChecked'):e['mediaChecked']=best['mediaChecked']
        jobs['screenscraper'].append(members)
    secrets=[v for k,v in credentials.items() if k in ('devpassword','sspassword') and len(v)>=8]+([rawg_key] if len(rawg_key)>=8 else [])
    for n,source in enumerate(enabled):
        if source=='rawg':
            for rows in shards.values():
                for tid,row in rows.items():
                    if row['tag'] not in md.RAWG_PLATFORMS or row.get('igdb',{}).get('details',{}).get('description_raw') or row.get('pdc',{}).get('description') or any(v.get('details',{}).get('description') for v in row['psn'].values()) or any(v.get('details',{}).get('summary') for v in row['ss'].values()):continue
                    entry=row.setdefault('rawg',{});jobs['rawg'].append((tid,'rawg',entry))
        end=time.monotonic()+max(0,deadline-time.monotonic())/max(1,len(enabled)-n)
        if source=='psn':md.PSN_BACKOFF.deadline=end
        groups=[[x] for x in jobs[source]] if source!='screenscraper' else jobs[source]
        groups=prioritize_archive_groups(groups,now,source)
        count=errors=0;retry_attempts=0;successes=0;not_found=0;transient=0
        for group in groups:
            if time.monotonic()+(18 if source=='rawg' else 9)>end or retry_only and count>=30:break
            due=[e for _,_,e in group if retry_due(e,now,source)]
            if not due:continue
            tid,key,entry=group[0]
            attempted=True
            try:
                count+=1
                retry_attempts+=any(e.get('retry',0) for e in due)
                if source=='psn':value=psn_fetch(tid,key,True)
                elif source=='screenscraper':value=ss_fetch(int(key),entry,credentials,True)
                else:
                    data=rawg_fetch(shards[tid[:4]][tid],rawg_key)
                    if data.get('id'):
                        if entry.get('id') and entry['id']!=data['id']:entry.pop('details',None)
                        entry['id']=data['id']
                    value=data.get('details',{})
                if any(secret in json.dumps(value,ensure_ascii=False) for secret in secrets):raise md.ProviderError('unsafe provider response')
                record=value.pop('_public',None)
                if record:
                    if source=='psn':save_public(product_path(key),key,record)
                    elif source=='screenscraper':save_public(OUT/'screen-records'/key/(str(entry['id'])+'.json'),f"{key}/{entry['id']}",record)
                    for _,_,e in group:e['publicVersion']=1
                errors=0
                for _,_,e in group:
                    if value or record:
                        e['details']={**e.get('details',{}),**value};e['checked']=int(time.time());clear_archive_retry(e)
                        if source=='screenscraper' and value.get('mediaRefs'):e['mediaChecked']=now
                        if not e.get('_extraProduct') and not e['details'].get('summary' if source=='screenscraper' else 'description' if source=='psn' else 'description_raw'):
                            e['checked']=now-REFRESH+7*86400
                    elif e in due:set_archive_retry(e,int(time.time()),'no_verified_data')
                if value or record:successes+=1
                else:not_found+=1
            except (ValueError,OSError) as exc:
                # A single oversized/unwritable public record must not erase all other progress.
                print(f'{source}: public record skipped ({type(exc).__name__})')
                for e in due:set_archive_retry(e,int(time.time()),'record_error')
                transient+=1
            except PsnArchiveNotFound:
                for e in due:set_archive_retry(e,int(time.time()),'not_found')
                not_found+=1;errors=0
            except md.PsnRetry as exc:
                for e in due:set_archive_retry(e,int(time.time()),'provider_retry',exc.retry_at)
                transient+=1
            except md.PsnDeferred:
                attempted=False;count-=1
                retry_attempts-=any(e.get('retry',0) for e in due)
                print('psn: insufficient time for cooldown; saving progress and continuing with other sources');break
            except md.ProviderError as exc:
                errors+=1
                # A transient error is never a negative record. Defer just this
                # product; the shared gate paces the next eligible request.
                retry_at=int(time.time())+900
                if source=='psn':retry_at=max(retry_at,int(time.time()+max(0,md.PSN_BACKOFF.until-time.monotonic())))
                for e in due:set_archive_retry(e,int(time.time()),'provider_error',retry_at)
                transient+=1
                if (source!='psn' and (errors>=3 or str(exc)=='HTTP 429')) or str(exc) in ('HTTP 400','HTTP 401','HTTP 403','HTTP 430','HTTP 431'):break
            finally:
                if attempted and source=='psn' and entry.get('_extraProduct'):
                    country,lang,cid=key.split('/')
                    state={k:entry[k] for k in RETRY_FIELDS if k in entry}
                    if state:write(OUT/'product-state'/country/lang/(cid+'.json'),state)
                time.sleep(.25)
        print(f'{source}: {count} incremental requests | retries {retry_attempts} | successful {successes} | no verified data {not_found} | temporary failures {transient}')

def supplemental(cat,shards,seconds,sources):
    deadline=time.monotonic()+max(0,seconds)
    if 'trophies' in sources and time.monotonic()+10<deadline:
        path=OUT/'references'/'trophies.json';prior=read(path)
        if time.time()-prior.get('checked',0)>7*86400:
            try:
                hits=public.trophy_refs(cat,md.title_key,min(deadline,time.monotonic()+120),lambda npwr,record:save_public(OUT/'trophy-records'/(npwr+'.json'),npwr,record))
                if not hits or len(hits)<.8*len(prior.get('games',{})):raise ValueError('trophy coverage regression')
                write(path,{'version':1,'checked':int(time.time()),'games':hits})
                print(f'Trophy references: {len(hits)}')
            except Exception as exc:print('Trophy source unavailable; previous index retained:',type(exc).__name__)
    if 'ost' not in sources:return
    path=OUT/'references'/'soundtracks.json';prior=read(path);rows=prior.get('games',{})
    if not isinstance(rows,dict):raise ValueError('Invalid soundtrack index')
    now=int(time.time()); errors=0
    candidates=[]
    for gameset in shards.values():
        for tid,row in gameset.items():
            old=rows.get(tid,{})
            if old.get('identity')!=row['identity']:
                rows.pop(tid,None);old={}
            if len({md.title_key(n) for n in row['names']})!=1:continue
            if old.get('retry',0)>now or now-old.get('checked',0)<REFRESH:continue
            candidates.append((old.get('checked',0),tid,row,old))
    for _,tid,row,old in sorted(candidates,key=lambda x:(x[0],x[1])):
        if time.monotonic()+18>deadline:break
        try:
            found=public.ost_ref(row['names'][0],md.title_key,md.get_json)
            if found:
                save_public(OUT/'soundtrack-records'/(tid+'.json'),row['identity'],found)
                rows[tid]={'identity':row['identity'],'checked':now,**{k:v for k,v in found.items() if k!='tracks'},'trackCount':len(found.get('tracks',[]))}
            else:rows[tid]={**old,'identity':row['identity'],'retry':now+7*86400}
            errors=0
        except (md.ProviderError,ValueError,OSError):
            errors+=1
            if errors>=3:break
        time.sleep(.5)
    write(path,{'version':1,'games':rows})

def run_psn_retry_pass(seconds):
    # Independent lightweight pass: read durable due state first; never
    # rebuild crosswalks or request new/fresh products on the 30-minute timer.
    now=int(time.time());shards={};due_games=set();due_products=set()
    for path in OUT.glob('*.json'):
        if not re.fullmatch(r'[A-Z0-9]{4}\.json',path.name):continue
        data=read(path,False)
        if data.get('version')!=1 or not isinstance(data.get('games'),dict):raise ValueError(f'Invalid previous archive: {path}')
        rows=data['games'];shards[path.stem]=rows
        for tid,row in rows.items():
            if any(0<e.get('retry',0)<=now for e in row.get('psn',{}).values()):due_games.add(tid)
    for path in (OUT/'product-state').glob('*/*/*.json'):
        state=read(path)
        if 0<state.get('retry',0)<=now:
            due_products.add('/'.join((*path.relative_to(OUT/'product-state').parts[:2],path.stem)))
    if not due_games and not due_products:
        print('PSN retry pass: no eligible retries');return
    if md.PSN_BACKOFF.until>time.monotonic():
        print('PSN retry pass: shared provider cooldown is active; no requests');return
    if os.environ.get('PSN_SPARSE_RETRY') == '1':
        # The scheduled checkout starts with retry state only. Include existing
        # public records before merging any updates, including main-game keys.
        import subprocess
        from browse_source import MODERN_PATH, modern_asset_references
        keys = due_products.union(key for tid in due_games for key in shards[tid[:4]][tid]['psn'])
        html = Path(MODERN_PATH)
        paths = [html, Path('resources/server/server-secrets.json'), BASE/'content/official/**/*.tsv', BASE/'content/external/nostalgia_vault.tsv']
        paths.extend(product_path(key) for key in sorted(keys))
        def include(files):
            patterns = ''.join('/' + path.as_posix() + '\n' for path in files)
            if patterns:
                subprocess.run(['git','sparse-checkout','add','--stdin'], input=patterns, text=True, check=True)
        include(paths)
        include(html.parent / asset for asset in modern_asset_references(html.read_text(encoding='utf-8-sig')))
    # Check the current catalog identity before reusing a persisted main-game
    # record. Changed identities wait for the full daily cross-reference.
    cids=collections.defaultdict(set);cat=md.catalog(cids)
    eligible={tid for tid in due_games if tid in cat and shards[tid[:4]][tid].get('identity')==identity(tid,cat[tid],cids.get(tid,set()))}
    before={prefix:json.dumps(rows,sort_keys=True,ensure_ascii=False) for prefix,rows in shards.items() if any(tid in eligible for tid in rows)}
    harvest(shards,seconds,['psn'],True,due_products,eligible)
    for prefix,old in before.items():
        rows=shards[prefix]
        if json.dumps(rows,sort_keys=True,ensure_ascii=False)!=old:write(OUT/f'{prefix}.json',{'version':1,'games':rows})
    print(f'PSN retry pass: {len(eligible)} eligible game identities, {len(due_products)} eligible product states; max 30 attempts.')
    
def main():
    p=argparse.ArgumentParser();p.add_argument('--seconds',type=int,default=600);p.add_argument('--sources',default=os.environ.get('CATALOG_ARCHIVE_SOURCES',''));p.add_argument('--retry-only',action='store_true');args=p.parse_args()
    sources=[s.strip() for s in args.sources.split(',') if s.strip() in ('psn','screenscraper','rawg','trophies','ost')]
    if args.retry_only:
        if args.sources and 'psn' not in sources:
            print('PSN source disabled; skipping retry pass');return
        run_psn_retry_pass(max(0,args.seconds));return
    cids=collections.defaultdict(set);cat=md.catalog(cids);shards=build(cat,cids)
    harvest(shards,max(0,args.seconds),sources)
    supplemental(cat,shards,180,sources)
    coverage=collections.Counter()
    for prefix,rows in sorted(shards.items()):
        for row in rows.values():
            coverage['catalog']+=1;coverage['ScreenScraper identity']+=bool(row['ss']);coverage['PSN description']+=any(v.get('details',{}).get('description') for v in row['psn'].values());coverage['ScreenScraper description']+=any(v.get('details',{}).get('summary') for v in row['ss'].values());coverage['IGDB description']+=bool(row.get('igdb',{}).get('details',{}).get('description_raw'));coverage['PSX DataCenter description']+=bool(row.get('pdc'));coverage['RAWG description']+=bool(row.get('rawg',{}).get('details',{}).get('description_raw'))
        write(OUT/f'{prefix}.json',{'version':1,'games':rows})
    coverage['Archived PSN products']=sum(1 for _ in (OUT/'products').rglob('*.json'))
    coverage['Archived ScreenScraper games']=sum(1 for _ in (OUT/'screen-records').rglob('*.json'))
    coverage['Archived trophy sets']=sum(1 for _ in (OUT/'trophy-records').glob('*.json'))
    coverage['Archived soundtracks']=sum(1 for _ in (OUT/'soundtrack-records').glob('*.json'))
    report='\n'.join(f'{k}: {v}' for k,v in sorted(coverage.items()));print(report)
    if os.environ.get('GITHUB_STEP_SUMMARY'):
        with open(os.environ['GITHUB_STEP_SUMMARY'],'a',encoding='utf-8') as f:f.write('## Durable catalog archive\n\n```\n'+report+'\n```\n')
if __name__=='__main__':main()
