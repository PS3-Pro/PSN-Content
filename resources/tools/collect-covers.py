"""Audit local game covers and stage exact-ID front art. Never overwrite an image."""
import os, subprocess
import argparse, csv, hashlib, io, json, re, time, urllib.request, urllib.error
from pathlib import Path
from collections import Counter
from urllib.parse import urlsplit
from PIL import Image, ImageOps, ImageStat

DB=Path('resources/database')
COV=DB/'covers'
OUT=Path('cover-report')
CACHE=Path('.cover-cache')
ID=re.compile('[A-Z]{4}[0-9]{5}')
REG={'EU':'eu','US':'us','JP':'jp','ASIA':'asia','KR':'kr'}
LOCALE={'EU':'GB/en','US':'US/en','JP':'JP/ja','ASIA':'HK/en','KR':'KR/ko'}
PREFIX={'EU':'E','US':'U','JP':'J','ASIA':'HA','KR':'K'}
Image.MAX_IMAGE_PIXELS=16000000

def records():
    official=DB/'content/official'
    rows={}
    for name in ('games','demos','pending/games','pending/demos'):
        with (official/(name+'.tsv')).open(encoding='utf-8-sig',newline='') as f:
            for r in csv.DictReader(f,delimiter='\t',quoting=csv.QUOTE_NONE):
                key=(r.get('Title ID') or '').strip().upper()
                if ID.fullmatch(key):
                    rows.setdefault(key,(name,(r.get('Region') or '').strip().upper(),
                                        r.get('Name') or '',(r.get('Content ID') or '').strip()))
    if not rows:raise ValueError('Empty catalog')
    return rows

def candidates(key,reg,cid,meta):
    serial=meta.get('serial','')
    valid=bool(reg in REG and REG[reg]==meta.get('region') and ID.fullmatch(serial))
    if valid and meta.get('platform')=='ps2' and serial not in ('SCED51352','SCED52455'):
        yield 'ps2','https://raw.githubusercontent.com/nassau-tk/ps2-covers/main/covers/default/'+serial[:4]+'-'+serial[4:]+'.jpg'
    if valid:
        for field in ('frontLarge','front'):
            url=meta.get(field) or ''
            if (re.fullmatch(r'https://psxdatacenter\.com/[a-zA-Z0-9_./%-]+\.(?:jpg|png|jpeg|webp)',url,re.I)
                    and '..' not in url and serial in re.sub('[^A-Z0-9]','',url.upper())):
                yield 'pdc',url
    if reg in LOCALE and cid[:1] in PREFIX[reg] and re.fullmatch('[A-Z]{2}[0-9]{4}-'+key+'_[0-9]{2}-[A-Z0-9_]{16}',cid):
        yield 'store','https://store.playstation.com/store/api/chihiro/00_09_000/container/'+LOCALE[reg]+'/19/'+cid+'/image'

def validate(data,square=False):
    if len(data)>8000000:raise ValueError('oversize')
    with Image.open(io.BytesIO(data),formats=['JPEG','PNG','WEBP']) as image:
        if image.width*image.height>16000000 or getattr(image,'is_animated',False):raise ValueError('dimensions')
        image.load()
        image=ImageOps.exif_transpose(image)
        w,h=image.size
        if min(w,h)<180 or not .60<=w/h<=(1.05 if square else .94):raise ValueError('size-or-format')
        if image.has_transparency_data and image.convert('RGBA').getchannel('A').getextrema()[0]<240:raise ValueError('transparent')
        image=image.convert('RGB')
        if ImageStat.Stat(image.convert('L')).stddev[0]<9:raise ValueError('blank')
        return image

def download(url):
    key=hashlib.sha256(url.encode()).hexdigest()
    file=CACHE/key
    miss=CACHE/(key+'.miss')
    if file.exists():return file.read_bytes()
    if miss.exists() and time.time()-miss.stat().st_mtime<14*86400:raise ValueError('cached-miss')
    time.sleep(.35)
    try:
        with urllib.request.urlopen(url,timeout=12) as r:
            if urlsplit(r.url).scheme!='https' or r.headers.get_content_type().split('/')[0]!='image':raise ValueError('not-image')
            data=r.read(8000001)
    except urllib.error.HTTPError as e:
        if e.code in (404,410):miss.touch()
        if e.code==429:raise RuntimeError('Source rate limit. Resume later.') from e
        raise
    if len(data)<=8000000:file.write_bytes(data)
    return data

def jpg(image,size,quality):
    img=image.copy()
    img.thumbnail(size,Image.Resampling.LANCZOS)
    out=io.BytesIO()
    img.save(out,'JPEG',quality=quality,progressive=False,optimize=True)
    data=out.getvalue()
    with Image.open(io.BytesIO(data)) as check:check.verify()
    return data

def stage(key,image,missing):
    for folder in missing:
        data=jpg(image,(120,138),76) if folder=='compressed' else jpg(image,(1024,1440),92)
        path=OUT/COV/folder/(key+'.JPG')
        path.parent.mkdir(parents=True,exist_ok=True)
        with path.open('xb') as f:f.write(data)

def safe(v):
    v=str(v).replace('\t',' ').replace('\r',' ').replace('\n',' ')
    return "'"+v if v.lstrip().startswith(('=','+','-','@')) else v

def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--limit',type=int,default=0,choices=range(101),metavar='0..100')
    parser.add_argument('--offset',type=int,default=0)
    parser.add_argument('--index-only',action='store_true',help='Audit a saved index without assuming files exist')
    args=parser.parse_args()
    if args.offset<0 or (args.index_only and args.limit):parser.error('invalid audit options')
    if (OUT/'resources').exists():parser.error('move the previous report first')
    OUT.mkdir(exist_ok=True)
    CACHE.mkdir(exist_ok=True)
    rows=records()
    meta=json.loads((DB/'psxdatacenter/index.json').read_text())['games']
    indexed=set((COV/'index.tsv').read_text().splitlines())
    blacklist=set((COV/'blacklist.tsv').read_text().splitlines())
    folders=('compressed','uncompressed')
    tree=os.environ.get('PSN_COVER_TREE')=='1'
    if tree and not args.index_only:
        tracked=set(subprocess.check_output(['git','ls-tree','-rz','--name-only','HEAD','--',str(COV)]).decode().split('\0'))
        for d in folders:
            if not any(p.startswith(f'{COV}/{d}/') and p.endswith('.JPG') for p in tracked):raise ValueError('Incomplete tree: '+d)
    elif not args.index_only:
        for d in folders:
            if not (COV/d).is_dir() or not next((COV/d).glob('*.JPG'),None):raise ValueError('Incomplete checkout: '+d)
    def present(path):
        return str(path) in tracked if tree else path.is_file()
    report=[]
    queue=[]
    for key,(src,reg,name,cid) in rows.items():
        m=meta.get(key,{})
        urls=list(dict.fromkeys(candidates(key,reg,cid,m)))
        missing=[] if args.index_only else [d for d in folders if not present(COV/d/(key+'.JPG'))]
        status=('indexed' if key in indexed else 'not-indexed') if args.index_only else ('missing-'+','.join(missing) if missing else 'present')
        row=[key,reg,name,src,status,int(key in blacklist),m.get('serial',''),','.join(dict.fromkeys(k for k,u in urls)),'','']
        report.append(row)
        if missing:
            priority=0 if missing==['compressed'] else 1 if urls and urls[0][0]=='ps2' else 2 if urls else 3
            queue.append((priority,key,missing,urls,row))
    # Use an explicit offset for repeatable review batches. Only the selected batch makes requests.
    seen={}
    for _,key,missing,urls,row in sorted(queue,key=lambda item:item[0])[args.offset:args.offset+args.limit]:
        if missing==['compressed']:
            urls=[('local',str(COV/'uncompressed'/(key+'.JPG')))]
        failures=[]
        for source,url in urls:
            try:
                if source=='local':
                    data=subprocess.check_output(['git','show','HEAD:'+url]) if tree else Path(url).read_bytes()
                else:
                    data=download(url)
                image=validate(data,source=='local' or (source=='pdc' and meta[key]['platform']=='ps1'))
            except (OSError,ValueError,Image.DecompressionBombError) as err:
                failures.append(source+':'+str(err)[:90])
                continue
            digest=hashlib.sha256(data).hexdigest()
            if digest in seen:
                failures.append('duplicate of '+seen[digest])
                continue
            seen[digest]=key
            stage(key,image,missing)
            row[-2:]=['review',url]
            break
        else:row[-2:]=['rejected' if failures else 'no-source',' | '.join(failures)]
    with (OUT/'audit.tsv').open('w',encoding='utf-8-sig',newline='') as f:
        w=csv.writer(f,delimiter='\t')
        w.writerow(['Title ID','Região','Nome','Lista','Situação local','Na blacklist','Serial','Fontes possíveis','Resultado','Origem ou motivo'])
        w.writerows([safe(v) for v in row] for row in report)
    stats=dict(ids=len(rows),local=Counter(r[4] for r in report),results=Counter(r[-2] or 'not-tested' for r in report),missing=len(queue) if not args.index_only else None)
    (OUT/'summary.json').write_text(json.dumps(stats,indent=2))
    print(stats)
if __name__=='__main__':main()
