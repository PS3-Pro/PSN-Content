"""Run with Python 3 from the checkout to refresh both embedded cover lists."""
import hashlib,json,re,datetime,urllib.request
from pathlib import Path

web=Path(__file__).resolve().parents[2]/'files/website'
alphabet="0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz-_"
def tree(repo,path):
    url='https://api.github.com/repos/'+repo+'/git/trees/main:'+path
    with urllib.request.urlopen(url,timeout=60) as response:
        data=json.load(response)
    if data['truncated']:raise ValueError('Incomplete tree: '+repo)
    return [e['path'] for e in data['tree'] if e['type']==('tree' if path=='np' else 'blob')]

def pack(ids):
    groups={}
    for key in sorted(set(ids)):
        if not re.fullmatch('[A-Z]{4}[0-9]{5}',key):continue
        n=int(key[4:])
        groups.setdefault(key[:4],[]).append(''.join(alphabet[(n>>shift)&63] for shift in (12,6,0)))
    return {k:''.join(v) for k,v in groups.items()}

def refresh(jpg,icons):
    ps2=pack(n[:4]+n[5:-4] for n in jpg if re.fullmatch(r'[A-Z]{4}-[0-9]{5}\.jpg',n))
    sony=pack(icons)
    if min(sum(map(len,m.values()))//3 for m in [ps2,sony])<9500:raise ValueError('Incomplete source')
    data=json.dumps(dict(day=(datetime.date.today()-datetime.date(1970,1,1)).days,ps2=ps2,sony=sony),separators=(',',':'))
    catalog,=list((web/'modern-assets').glob('catalog-and-home.*.js'))
    html=web/'modern.html'
    files={}
    for p in [web/'classic.html',catalog]:
        body,count=re.subn(r'^var psnExternalCovers=.*?;$','var psnExternalCovers='+data+';',p.read_text(),flags=re.M)
        if count!=1:raise ValueError(p)
        files[p]=body
    digest=hashlib.sha256(files[catalog].encode()).hexdigest()[:8]
    target=catalog.with_name('catalog-and-home.'+digest+'.js')
    page=html.read_text()
    if catalog.name not in page:raise ValueError('Invalid catalog reference')
    target.write_text(files[catalog])
    (web/'classic.html').write_text(files[web/'classic.html'])
    html.write_text(page.replace(catalog.name,target.name))
    if target!=catalog:catalog.unlink()
    print(target.name,len(data))
if __name__=='__main__':
    refresh(tree('nassau-tk/ps2-covers','covers/default'),[n[:9] for n in tree('PS3-Pro/Recently-Played-Games','np') if n[9:].startswith('_00_')])
