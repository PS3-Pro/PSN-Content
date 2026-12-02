"""Public provider records kept off the hot metadata path; no media binaries or credentials."""
import collections
import csv
import gzip
import json
import math
import re
import time
from pathlib import Path
from urllib.parse import urlsplit, parse_qsl, quote, urlencode
from urllib.request import Request, urlopen

# Chihiro product containers can include related products, upsells, images,
# videos, ratings, compatibility, entitlements and localized storefront data.
# Only product/catalog fields are retained, never account/cart/session data.
PSN_FIELDS=set('id content_id contentId title_id titleId name title subtitle short_name long_name short_desc long_desc shortDesc longDesc description short_description long_description shortDescription longDescription provider_name providerName publisher_name publisherName publisher developer release_date releaseDate availability_date genres genre categories category sub_category game_contentType content_type contentType type platform platforms playable_platforms supported_platforms media mediaList media_list images image icon thumbnail promo_images screenshots videos video links related related_items relatedItems related_products relatedProducts related_links relatedLinks parent_links child_links relationships recommendations similar_items children items products add_ons addons dlc bundles bundle parents parent entitlements entitlement sku skus default_sku defaultSku prices price price_display priceDisplay currency currency_code display_price original_price discounts discount rating ratings content_rating contentRating star_rating age_rating age_limit ageLimit attributes metadata specifications features capabilities compatibility supported_devices game_modes remote_play vr_required ps_plus languages language audio_languages subtitle_languages game_size size file_size fileSize accessibility copyright legal_text legalText content_descriptors tags sort_name sortName game_type gameContentType top_category container_type service_type game_id gameId product_id productId region country locale availability availability_status is_demo is_free is_downloadable is_preorder is_bundle edition editions series franchise franchises url thumbnail_url image_url'.split())
SS_FIELDS=set('id systemeid systeme noms nom name title synopsis dates genres developpeur editeur joueurs note classification classifications familles franchise franchises modes mode regions medias langues notgame romtype'.split())
SENSITIVE=re.compile(r'(?:password|passwd|secret|token|credential|authorization|cookie|session|account|user[_-]?id|email|device[_-]?id|api[_-]?key|devid|devpassword|sspassword|ssid|signature|purchase|payment|wallet|cart|billing|download[_-]?key|^key$|^drm$|^rif$|^rap$)',re.I)
URL_SECRET=re.compile(r'(?:password|passwd|secret|token|credential|auth|session|account|api[_-]?key|devid|ssid|signature|^key$|^sig$|^expires$|^x-amz-|^x-goog-)',re.I)
MEDIA_TYPES={'video','video-normalized','ss','sstitle','fanart','box-2D','box-2D-front','box-2D-back','box-2D-side','box-3D','box-texture','support-2D','support-texture','wheel','wheel-hd','wheel-carbon','wheel-steel','steamgrid','screenmarquee','manual','manuel'}

def safe_url(value):
    if not isinstance(value,str) or len(value)>4096:return ''
    value=value.strip()
    try:
        u=urlsplit(value)
        if u.scheme!='https' or not u.hostname or u.username or u.password or u.port not in (None,443):return ''
        if u.fragment or any(URL_SECRET.search(k) for k,_ in parse_qsl(u.query,keep_blank_values=True)):return ''
        if any(c in value for c in '\r\n\x00'):return ''
        return value
    except ValueError:return ''

def sanitize(value,depth=0):
    if depth>16:return None
    if isinstance(value,dict):
        return {k:v for k,x in value.items() if isinstance(k,str) and len(k)<=128 and not SENSITIVE.search(k) and (v:=sanitize(x,depth+1)) is not None}
    if isinstance(value,list):return [v for x in value[:2000] if (v:=sanitize(x,depth+1)) is not None]
    if isinstance(value,str):
        if value.startswith(('http://','https://','//')):return safe_url(value) or None
        if '#screenscraperserveur#' in value or re.search(r'[?&](?:devpassword|sspassword|access_token|api_key)=',value,re.I):return None
        return value[:65536]
    if isinstance(value,float) and not math.isfinite(value):return None
    if value is None or isinstance(value,(int,float,bool)):return value
    return None

def public_record(data,fields):
    normalized={re.sub(r'[^a-z0-9]','',k.casefold()) for k in fields}
    return sanitize({k:v for k,v in data.items() if isinstance(k,str) and re.sub(r'[^a-z0-9]','',k.casefold()) in normalized}) or {}

RELATION_FIELDS={re.sub(r'[^a-z0-9]','',k.casefold()) for k in 'links related related_items relatedItems related_products relatedProducts related_links relatedLinks parent_links child_links relationships recommendations similar_items children items products add_ons addons dlc bundles parents'.split()}

def relationship_key(item):
    if isinstance(item,dict):
        # Do not use a display name as identity; two localized products can
        # have the same name. Preserve distinct relationship types too.
        for k in ('content_id','contentId','product_id','productId','id','url','href'):
            v=item.get(k)
            if isinstance(v,str) and v.strip():
                kind=item.get('rel') or item.get('relationship_type') or item.get('type') or ''
                return ('identity',v,str(kind))
    return ('value',json.dumps(item,ensure_ascii=False,sort_keys=True,separators=(',',':')))

def merge_positive(old,new,field=''):
    """Keep positive archive data; accumulate related products by identity.

    Only relationship lists are additive. Prices, ratings, and other current
    snapshot fields retain their original replacement semantics.
    """
    if isinstance(old,dict) and isinstance(new,dict):
        out=dict(old)
        for k,v in new.items():
            if v is None or v=='' or v==[] or v=={}:continue
            out[k]=merge_positive(out.get(k),v,k)
        return out
    if isinstance(old,list) and isinstance(new,list) and re.sub(r'[^a-z0-9]','',field.casefold()) in RELATION_FIELDS:
        combined={}
        for item in [*old,*new]:
            key=relationship_key(item)
            combined[key]=merge_positive(combined.get(key),item)
        if len(combined)>2000:raise ValueError('Oversized relationship archive')
        return list(combined.values())
    return new if new is not None and new!='' and new!=[] and new!={} else old

def media_refs(game):
    media=game.get('medias')
    if isinstance(media,dict):
        if isinstance(media.get('media'),list):media=media['media']
        elif isinstance(media.get('media'),dict):media=[media['media']]
        else:
            media=[{'type':k.removeprefix('media_').replace('_','-'),**(x if isinstance(x,dict) else {'url':x})} for k,v in media.items() for x in (v if isinstance(v,list) else [v]) if isinstance(x,(str,dict))]
    if not isinstance(media,list):return []
    refs={}
    for x in media:
        if not isinstance(x,dict):continue
        kind=str(x.get('type','')).replace('_','-');region=str(x.get('region') or x.get('regionid') or '').lower()
        if kind not in MEDIA_TYPES or not re.fullmatch('[a-z]{0,12}',region):continue
        item={'type':kind,'region':region}
        raw=safe_url(x.get('url') or x.get('href') or x.get('text'))
        if raw:
            u=urlsplit(raw);host=u.hostname or ''
            # Stable public paths only. Authenticated API URLs must be rebuilt
            # by the server/Worker, using system/gameid/type/region.
            if (host=='screenscraper.fr' or host.endswith('.screenscraper.fr')) and u.path.startswith('/medias/') and not u.query:item['url']=raw
        refs[(kind,region)]=item
    return [refs[k] for k in sorted(refs)]

def psn_products(base,pattern):
    """All catalog content types, including DLCs, themes, avatars and demos."""
    rows={}
    for path in sorted((base/'content'/'official').rglob('*.tsv')):
        with path.open(encoding='utf-8-sig',newline='') as f:
            for row in csv.reader(f,delimiter='\t',quoting=csv.QUOTE_NONE):
                if len(row)<6:continue
                tid,cid=row[0].strip().upper(),row[5].strip().upper()
                m=pattern.fullmatch(cid)
                if not m or m[1]!=tid:continue
                rows[cid]=(tid,row[1].strip(),row[2].strip())
    return rows

def trophy_refs(catalog,normalize,deadline,save_record=None):
    """Stream the same public trophy source used by the site; exact PS3 matches only."""
    import ijson
    names=collections.defaultdict(set)
    for tid,variants in catalog.items():
        if {v[0] for v in variants}=={'ps3'}:
            keys={normalize(name) for _,_,name in variants}
            if len(keys)==1 and next(iter(keys)):names[next(iter(keys))].add(tid)
    hits=collections.defaultdict(dict)
    records={}
    url='https://raw.githubusercontent.com/FlexBy420/psn-trophy-scraper/main/all.json.gz'
    with urlopen(Request(url,headers={'User-Agent':'PSN-Content-Metadata/1.0','Accept-Encoding':'identity'}),timeout=15) as r:
        with gzip.GzipFile(fileobj=r) as stream:
            for i,(npwr,item) in enumerate(ijson.kvitems(stream,'')):
                if i%128==0 and time.monotonic()>deadline:raise TimeoutError('trophy index deadline')
                if i>150000:raise ValueError('oversized trophy catalog')
                if not re.fullmatch(r'NPWR\d{4,8}(?:_00)?',npwr) or not isinstance(item,dict):continue
                title=item.get('tt') or item.get('title') or '';platform=str(item.get('pt') or item.get('platform') or '')
                trophies=item.get('tr') or item.get('trophies')
                if not re.search(r'ps3|playstation 3',platform,re.I) or not isinstance(trophies,list) or not 0<len(trophies)<=500:continue
                ids=names.get(normalize(title),())
                if not ids:continue
                record={'npCommunicationId':npwr,'title':title,'platform':platform,'trophySetVersion':item.get('v') or item.get('trophySetVersion'),'iconKey':item.get('ik') or item.get('iconKey'),'trophies':[]}
                for t in trophies:
                    if not isinstance(t,dict):break
                    n=t.get('n') or t.get('trophyName')
                    if not isinstance(n,str) or not n.strip():break
                    record['trophies'].append({'t':str(t.get('t') or t.get('trophyType') or '')[:16],'n':n[:220],'d':str(t.get('d') or t.get('trophyDetail') or t.get('description') or '')[:700],'i':safe_url(t.get('i') or t.get('trophyIconUrl') or t.get('trophyIconPath') or t.get('icon')),'h':int(str(t.get('h') or t.get('hidden') or '').lower() in ('1','true'))})
                if len(record['trophies'])!=len(trophies):continue
                for tid in ids:hits[tid][npwr]={'id':npwr,'name':title,'count':len(trophies),'platform':platform}
                if save_record:records[npwr]=sanitize(record)
    result={tid:next(iter(v.values())) for tid,v in hits.items() if len(v)==1}
    if save_record:
        for npwr in sorted({v['id'] for v in result.values()}):save_record(npwr,records[npwr])
    return result

def ost_ref(name,normalize,get_json):
    """Only exact, explicitly licensed Internet Archive album references."""
    query=name.replace('"',' ').replace('\\',' ')
    params=urlencode({'q':f'mediatype:audio AND title:"{query}"','rows':40,'output':'json','fl[]':['identifier','title','licenseurl']},doseq=True)
    data=get_json('https://archive.org/advancedsearch.php?'+params)
    docs=(data.get('response') or {}).get('docs') if isinstance(data,dict) else None
    if not isinstance(docs,list):return {}
    matches=[]
    for item in docs:
        if not isinstance(item,dict):continue
        title=str(item.get('title') or '');ident=str(item.get('identifier') or '')
        if not re.fullmatch('[a-zA-Z0-9_.-]{4,110}',ident):continue
        if not re.search(r'\b(?:original soundtrack|official soundtrack|soundtrack|original score|ost|game music)\b',title,re.I):continue
        stripped=re.sub(r'\b(?:original soundtrack|official soundtrack|soundtrack|original score|ost|game music)\b','',title,flags=re.I)
        if normalize(stripped)!=normalize(name):continue
        license=str(item.get('licenseurl') or '')
        if not re.search(r'creativecommons\.org/(?:licenses/by(?:-sa|-nc|-nd|-nc-sa|-nc-nd)?/|publicdomain/)|public domain|cc0',license,re.I):continue
        matches.append((ident,title,license))
    if len(matches)!=1:return {}
    ident,title,license=matches[0]
    detail=get_json('https://archive.org/metadata/'+quote(ident,safe=''))
    metadata=detail.get('metadata',{}) if isinstance(detail,dict) else {}
    actual_license=str(metadata.get('licenseurl') or metadata.get('rights') or '')
    actual_title=str(metadata.get('title') or '')
    if not re.search(r'creativecommons\.org/(?:licenses/by(?:-sa|-nc|-nd|-nc-sa|-nc-nd)?/|publicdomain/)|public domain|cc0',actual_license,re.I) or normalize(actual_title)!=normalize(title):return {}
    files=detail.get('files',[]);tracks=[]
    for f in files if isinstance(files,list) else []:
        if not isinstance(f,dict) or f.get('source')!='original':continue
        path=f.get('name');name=f.get('title') or path
        if not isinstance(path,str) or len(path)>512 or path.startswith('/') or any(v in ('','.','..') for v in path.split('/')) or not re.search(r'\.(?:mp3|m4a|ogg|opus)$',path,re.I):continue
        try:size=int(f.get('size',0))
        except (TypeError,ValueError):continue
        if not 250000<size<50*1024*1024:continue
        tracks.append({'title':str(name)[:220],'url':'https://archive.org/download/'+quote(ident,safe='')+'/'+quote(path,safe='/'),'size':size})
    return {'provider':'Internet Archive','album':title,'sourceUrl':'https://archive.org/details/'+quote(ident,safe=''),'license':actual_license,'tracks':tracks[:100]}
