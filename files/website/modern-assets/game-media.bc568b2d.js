
(() => {
let source=null,count=0,names=[],titleRevision=-1,prepareQueued=false,prepareJob=null,foregroundPrepare=null;
const hintCache=new Map(),romanNumbers={ii:'2',iii:'3',iv:'4',v:'5',vi:'6',vii:'7',viii:'8',ix:'9'};
const normalize=value=>String(value||'').replace(/[™®©]/g,' ').normalize('NFKD').replace(/[\u0300-\u036f]/g,'').replace(/[’']/g,'').replace(/&/g,' and ').toLowerCase().replace(/[^a-z0-9]+/g,' ').trim().replace(/\b0+(?=\d)/g,'').replace(/\b(?:ii|iii|iv|v|vi|vii|viii|ix)\b/g,t=>romanNumbers[t]);
function currentIndex(items,revision){return source===items&&count===items.length&&titleRevision===revision;}
function getPrepareJob(items,revision){
if(!prepareJob||prepareJob.items!==items||prepareJob.count!==items.length||prepareJob.revision!==revision){
prepareJob={items,count:items.length,revision,cursor:0,unique:new Set(),rawNames:new Set()};
}
return prepareJob;
}
function advancePrepare(job,budgeted){
const started=performance.now();
let processed=0;
while(job.cursor<job.count){
const item=job.items[job.cursor++];
const raw=String(item?.cleanName||item?.name||item?.title||item?.rawName||'');
if(!job.rawNames.has(raw)){
job.rawNames.add(raw);
const name=normalize(raw);
if(name)job.unique.add(name);
}
if(budgeted && (++processed>=240||performance.now()-started>=5))break;
}
if(job.cursor<job.count)return false;
// Publish only a complete, sorted index matching the current catalog revision.
if(window.psnStoreCache?.games!==job.items||job.items.length!==job.count||Number(window.__contentMetadataTitleRevision||0)!==job.revision){
if(prepareJob===job)prepareJob=null;
return false;
}
names=[...job.unique].sort();
source=job.items;count=job.count;titleRevision=job.revision;
hintCache.clear();
if(prepareJob===job)prepareJob=null;
return true;
}
function prepareAsync(){
if(foregroundPrepare)return foregroundPrepare;
// A cold media lookup shares the partially built idle index. Yield between
// slices instead of normalizing the entire catalog in the pointer handler.
const yieldTask=()=>typeof globalThis.scheduler?.yield==='function'
? globalThis.scheduler.yield():new Promise(resolve=>setTimeout(resolve,0));
const job=Promise.resolve().then(async()=>{
while(true){
const items=window.psnStoreCache?.games;
if(!Array.isArray(items)||!items.length)return false;
const revision=Number(window.__contentMetadataTitleRevision||0);
if(currentIndex(items,revision)||advancePrepare(getPrepareJob(items,revision),true))return true;
await yieldTask();
}
}).finally(()=>{if(foregroundPrepare===job)foregroundPrepare=null;});
foregroundPrepare=job;
return job;
}
function lower(value){let l=0,r=names.length;while(l<r){const m=(l+r)>>>1;if(names[m]<value)l=m+1;else r=m;}return l;}
function readyHint(raw,key){
if(hintCache.has(raw))return hintCache.get(raw);
const index=lower(key);
// Unique sorted normalized names: any space-delimited continuation follows the exact name.
const hint=names[index]===key&&!names[index+1]?.startsWith(key+' ')?'&catalogBase=1':'';
if(raw.length<=512){hintCache.set(raw,hint);if(hintCache.size>256)hintCache.delete(hintCache.keys().next().value);}
return hint;
}
window.__psnScreenScraperBaseHint=function(name){
const raw=String(name||''),items=window.psnStoreCache?.games;
const ready=Array.isArray(items)&&currentIndex(items,Number(window.__contentMetadataTitleRevision||0));
if(ready&&hintCache.has(raw))return hintCache.get(raw);
const key=normalize(raw);
if(key.length<9||key.split(' ').length<3||!Array.isArray(items)||!items.length)return '';
if(ready)return readyHint(raw,key);
// The caller can immediately use a warm string or await a shared cold build.
return prepareAsync().then(ok=>{
const latest=window.psnStoreCache?.games;
return ok&&Array.isArray(latest)&&currentIndex(latest,Number(window.__contentMetadataTitleRevision||0))
? readyHint(raw,key):'';
});
};
function runScreenScraperIndexBatch(){
prepareQueued=false;
if(foregroundPrepare)return;
const items=window.psnStoreCache?.games;
const revision=Number(window.__contentMetadataTitleRevision||0);
if(!Array.isArray(items)||!items.length||currentIndex(items,revision)){prepareJob=null;return;}
if(advancePrepare(getPrepareJob(items,revision),true))return;
prepareQueued=true;
if(typeof runWhenBootVisualSettled==='function')runWhenBootVisualSettled(runScreenScraperIndexBatch,32);
else if(typeof requestIdleCallback==='function')requestIdleCallback(runScreenScraperIndexBatch,{timeout:900});
else setTimeout(runScreenScraperIndexBatch,32);
}
window.__psnPrepareScreenScraperBaseIndex=function(){
const items=window.psnStoreCache?.games;
if(prepareQueued||foregroundPrepare||!Array.isArray(items)||!items.length||currentIndex(items,Number(window.__contentMetadataTitleRevision||0)))return;
prepareQueued=true;
if(typeof window.runPsnAfterHomeInteractive==='function')window.runPsnAfterHomeInteractive(runScreenScraperIndexBatch);
else if(typeof requestIdleCallback==='function')requestIdleCallback(runScreenScraperIndexBatch);
else setTimeout(runScreenScraperIndexBatch,0);
};
})();
(() => {
const platformIds = {ps3:59,ps2:58,ps1:57,psx:57,psp:61,minis:59,psv:62,psvita:62,vita:62,ps4:60,pce:31,pcengine:31,neogeo:142};
const memory = new Map();
const pending = new Map();
const extrasRetryUntil=new Map();
function deferExtrasRetry(key,ms){extrasRetryUntil.delete(key);extrasRetryUntil.set(key,Date.now()+ms);while(extrasRetryUntil.size>250)extrasRetryUntil.delete(extrasRetryUntil.keys().next().value);}
const baseServer = () => getMetadataServerBaseCompat();
const cleanName = value => String(value || '').replace(/[™®©]/g,' ').replace(/\b(?:tm|registered)\b/gi,' ').replace(/\s*[[(](?:usa|eur|europe|japan|ps3|ps2|psp|ps1|ps4)[)\]]/gi,'').replace(/\b(?:digital version)\b/gi,'').trim();
const normalize = value => cleanName(value).normalize('NFKD').replace(/[\u0300-\u036f]/g,'').toLowerCase().replace(/[^a-z0-9]+/g,' ').trim();
const escapeText = value => String(value || '').replace(/[&<>"']/g,ch=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[ch]));
const serialFor = (value,isPort=false) => {
const serial=String(value||'').trim().toUpperCase().replace(/[-_ .]/g,'');
return !isPort && /^[A-Z]{4}\d{5}$/.test(serial)?serial:'';
};
const gameSerial = (game,isPort=false) => serialFor(game?.titleId||game?.titleID||game?.id,isPort);
function getAssets(name,system,isPort=false,renew=false,isMinis=false,titleId='',caseArtwork=false,priority='auto') {
titleId=serialFor(titleId,isPort);
const server=baseServer();
if(!server)return typeof loadPsnServerEndpoints==='function'
? loadPsnServerEndpoints().then(ready=>ready&&baseServer()?getAssets(name,system,isPort,renew,isMinis,titleId,caseArtwork,priority):null)
:Promise.resolve(null);
// Relative signed URLs belong to the server that issued them.
const key=server+'|'+imageKey(name,system,isPort,isMinis,titleId)+(caseArtwork?':case':''),now=Date.now();
if(renew) memory.delete(key);
const cached=memory.get(key);
if(cached){
const expiredMedia=(cached.data.extras?.images||[]).some(item=>!window.psnMediaUrlIsCurrent(item.url,now));
if(expiredMedia){memory.delete(key);renew=true;}
else if(now<cached.until){
memory.delete(key);memory.set(key,cached);
return Promise.resolve(cached.data);
}else memory.delete(key);
}
if(pending.has(key)) return pending.get(key);
if(now<(extrasRetryUntil.get(key)||0))return Promise.resolve(null);
const url=server+'/api/screenscraper-extras?name='+encodeURIComponent(cleanName(name))+'&system='+system+(isPort?'&port=1':'')+(isMinis?'&minis=1':'')+(titleId?'&titleId='+encodeURIComponent(titleId):'')+(caseArtwork?'&case=1':'');
// Respect the server's short private HTTP cache; explicit renewal still bypasses it.
const hint=window.__psnScreenScraperBaseHint?.(name)||'';
const request=resolved=>baseServer()===server
? fetch(url+resolved,{cache:renew?'no-store':'default',signal:artworkSignal(65000),priority})
:Promise.reject(new Error('server_changed'));
const promise=(typeof hint==='string'?request(hint):hint.then(request)).then(r=>{
if(r.status===429){deferExtrasRetry(key,Math.min(3600000,Math.max(1000,(Number(r.headers.get('Retry-After'))||60)*1000)));return null;}
if(r.status>=500){deferExtrasRetry(key,Math.min(604800000,Math.max(3000,(Number(r.headers.get('Retry-After'))||5)*1000)));return null;}
return r.ok?r.json():null;
}).then(data=>{
if(baseServer()!==server)return null;
if(data?.ok){
const at=Date.now(),extras=data.extras;
const complete=!!(data.ok===true&&data.found===true&&!data.partial&&!data.retry&&
extras?.artworkChecked===true&&(caseArtwork||extras.summaryEnglishChecked===true)&&
extras.images?.length&&(!caseArtwork||(extras.caseArtworkChecked===true&&extras.caseArtworkVersion===2)));
const ttl=data.partial||data.retry?15000:complete?86400000:900000;
const observed=Number(extras?.indexSnapshotAt);
const until=observed>0?Math.max(at,Math.min(at+ttl,observed+86400000)):at+ttl;
extrasRetryUntil.delete(key);memory.delete(key);memory.set(key,{until,data});
while(memory.size>90)memory.delete(memory.keys().next().value);
}
return data;
}).catch(()=>{deferExtrasRetry(key,3000);return null;}).finally(()=>pending.delete(key));
pending.set(key,promise);return promise;
}
function validImg(raw) {
try {const currentBase=baseServer();const u=new URL(raw,currentBase);return u.origin===new URL(currentBase).origin && u.pathname==='/api/screenscraper-image' && u.searchParams.has('token') && window.psnMediaUrlIsCurrent(u.href) ? u.href:'';}
catch (_) {return '';}
}
window.tryScreenScraperCoverFallback = function(img,category) {
if (!img || !img.isConnected) return false;
const cat=String(category||img.dataset.coverCategory||'').toLowerCase();
if (!['games','prototypes','ports','updates'].includes(cat)) return false;
const originalName=String(img.dataset.name||'').trim();
const mediaGame=window.psnUpdateMediaGame({cleanName:originalName,id:img.dataset.titleId,cTag:img.dataset.console},cat);
const platform=String(mediaGame.cTag||'').toLowerCase().replace(/[^a-z0-9]/g,'');
const isPort=cat==='ports';
const system=platformIds[platform] || (isPort ? 59:0);
const name=mediaGame.cleanName;
if (!system || normalize(name).length<3) return false;
const attempted=img.dataset.psnSsCoverTried==='1';
const renewal=attempted && img.dataset.psnSsCoverActive==='1' && img.dataset.psnSsCoverRenewed!=='1';
if(attempted && !renewal)return false;
img.dataset.psnSsCoverTried='1';
if(renewal)img.dataset.psnSsCoverRenewed='1';
img.dataset.psnSsCoverActive='0';
const identity=cat+':'+platform+':'+normalize(name)+':'+String(img.dataset.titleId||'');
img.__psnSsCoverIdentity=identity;
const stillCurrent=()=>img.isConnected && img.__psnSsCoverIdentity===identity &&
String(img.dataset.name||'').trim()===originalName;
getAssets(name,system,isPort,renewal,platform==='minis',img.dataset.titleId).then(data=>{
if(!stillCurrent())return;
const artwork=data?.extras?.images||[];
const candidates=['box-2D-front','box-2D'];
const regionRank={us:0,wor:1,eu:2,ss:3,fr:4};
let url='',bestRank=Infinity;
for(const item of artwork){
const typeRank=candidates.indexOf(item.type);
if(typeRank<0||item.kind!=='artwork')continue;
const candidateUrl=validImg(item.url);
if(!candidateUrl)continue;
const rank=typeRank*11+(regionRank[item.region]??10);
if(rank<bestRank){url=candidateUrl;bestRank=rank;}
}
if(!url){window.getOnlineCoverFallback?.(img);return;}
img.dataset.psnSsCoverActive='1';
img.dataset.coverSource='screenscraper-front';
img.src=url;
}).catch(()=>{if(stillCurrent())window.getOnlineCoverFallback?.(img);});
return true;
};
const launchBoxIndexes=new Map();
// Successful generated static indexes rarely change during a session.
// Failed loads keep their short retry windows; all three maps remain capped.
const STATIC_ARTWORK_INDEX_TTL=6*60*60*1000;
const artworkTimeLeft=deadline=>Math.max(0,deadline-Date.now());
function artworkWithin(job,deadline,fallback=null){
const remaining=artworkTimeLeft(deadline);
if(!remaining)return Promise.resolve(fallback);
let timer;
return Promise.race([Promise.resolve().then(job).catch(()=>fallback),new Promise(resolve=>{timer=setTimeout(()=>resolve(fallback),remaining);})]).finally(()=>clearTimeout(timer));
}
function artworkSignal(ms){return typeof AbortSignal.timeout==='function'?AbortSignal.timeout(ms):undefined;}
function trimArtworkIndexes(map,platform){
const hit=map.get(platform);if(hit){map.delete(platform);map.set(platform,hit);}
for(const [key,value] of map){if(map.size<=3)break;if(key!==platform&&value.settled)map.delete(key);}
}
const launchBoxSystems={57:'ps1',58:'ps2',59:'ps3',60:'ps4',61:'psp',62:'psvita',31:'pce',142:'neogeo'};
const launchBoxName=value=>String(value||'').replace(/[™®©]/g,' ').normalize('NFKD').replace(/[\u0300-\u036f]/g,'').toLowerCase().replace(/[^a-z0-9]+/g,' ').trim();
function launchBoxIndex(platform){
const old=launchBoxIndexes.get(platform);
if(old&&old.until>Date.now()){trimArtworkIndexes(launchBoxIndexes,platform);return old.promise;}
const base=location.protocol==='file:'?'https://ps3-pro.github.io/PSN-Content/resources/database/launchbox/':'../../resources/database/launchbox/';
const request=fetch(base+platform+'.json?v=3',{cache:'default',priority:'low',signal:typeof AbortSignal.timeout==='function'?AbortSignal.timeout(5000):undefined}).then(r=>r.ok?r.json():null).then(data=>data?.version===1&&data.platform===platform&&data.titles&&data.art?data:null).catch(()=>null);
const entry={until:Infinity,settled:false,promise:request.then(data=>{entry.settled=true;entry.until=Date.now()+(data?STATIC_ARTWORK_INDEX_TTL:300000);trimArtworkIndexes(launchBoxIndexes,platform);return data;})};
launchBoxIndexes.set(platform,entry);trimArtworkIndexes(launchBoxIndexes,platform);
return entry.promise;
}
function rankedArtworkRows(rows,valid,rank,limit){
const buckets=[[],[],[]];
for(const row of rows){
if(!valid(row))continue;
const bucket=buckets[rank(row)];
if(bucket.length<limit)bucket.push(row);
if(buckets[0].length===limit)break;
}
const result=[];
for(const bucket of buckets){
for(const row of bucket){
result.push(row);
if(result.length===limit)return result;
}
}
return result;
}
async function launchBoxArt(name,system,region='',allCandidates=false){
const platform=launchBoxSystems[system],key=launchBoxName(name);
if(!platform||!key||document.hidden)return null;
const index=await launchBoxIndex(platform);
if(!index||!Object.hasOwn(index.titles,key))return null;
const id=index.titles[key];
if(!/^\d+$/.test(id)||!Object.hasOwn(index.art,id))return null;
const item=index.art[id];
const regionKey=String(region||'').toLowerCase().trim();
const wanted=({us:'north america',usa:'north america',eu:'europe',eur:'europe',jp:'japan',jpn:'japan',as:'asia',asia:'asia',au:'australia'})[regionKey]||regionKey;
const urls={};
for(const type of ['front','back','spine','disc','box3d','background','texture','cart']){
const rank=r=>{const area=String(r[1]||'').toLowerCase();return wanted&&area===wanted?0:!area||area==='world'?1:2;};
const rows=rankedArtworkRows(Array.isArray(item[type])?item[type]:[],
r=>Array.isArray(r)&&typeof r[0]==='string'&&/^[a-z0-9_-]{1,100}\.(?:png|jpe?g|webp)$/i.test(r[0]),rank,allCandidates?4:1);
const row=rows[0];
if(row){const url=r=>'https://images.launchbox-app.com/'+encodeURIComponent(r[0]);urls[type]=allCandidates?rows.map(url):url(row);}
}
return urls;
}
window.__psnLaunchBoxMetadata=async function(name,consoleTag){
const tag=String(consoleTag||'').toLowerCase().replace(/[^a-z0-9]/g,'');
const platform=tag==='minis'?null:launchBoxSystems[platformIds[tag]];
const key=launchBoxName(cleanName(name));
if(!platform||!key||document.hidden)return null;
const index=await launchBoxIndex(platform);
if(!index||!Object.hasOwn(index.titles,key))return null;
const id=index.titles[key];
if(!/^\d+$/.test(id)||!index.meta||!Object.hasOwn(index.meta,id))return null;
const m=index.meta[id];
const names=values=>Array.isArray(values)?values.filter(v=>typeof v==='string'&&v.trim()&&v.length<=120).slice(0,6).map(name=>({name})):[];
const released=window.psnNormalizeReleaseDate(m.releaseDate||m.year||'');
return {developers:names(m.developers),publishers:names(m.publishers),genres:names(m.genres),tags:names(m.modes),released};
};
const libretroIndexes=new Map(),artworkRequests=new Map(),artworkDisabled=new Map(),artworkCapabilities=new Map();
function artworkConfig(base){
const old=artworkCapabilities.get(base);
if(old&&old.until>Date.now())return old.promise;
const entry={until:Infinity,promise:null};
entry.promise=fetch(base+'/api/artwork-fallback/config',{cache:'no-store',signal:artworkSignal(1800)}).then(r=>r.ok?r.json():null).then(data=>data?.ok?{steamgriddb:data.steamgriddb===true,gametdb:data.gametdb===true}:null).catch(()=>null).then(data=>{entry.until=Date.now()+(data?300000:60000);return data;});
artworkCapabilities.set(base,entry);while(artworkCapabilities.size>4)artworkCapabilities.delete(artworkCapabilities.keys().next().value);
return entry.promise;
}
const libretroRepos={ps1:['Sony_-_PlayStation'],ps2:['Sony_-_PlayStation_2'],ps3:['Sony_-_PlayStation_3','Sony_-_PlayStation_3_Downloadable'],ps4:['Sony_-_PlayStation_4'],psp:['Sony_-_PlayStation_Portable'],psvita:['Sony_-_PlayStation_Vita']};
const artworkRegion=region=>({usa:'us',eur:'eu',jpn:'jp',asia:'as',europe:'eu',japan:'jp','north america':'us'})[String(region||'').toLowerCase()]||String(region||'').toLowerCase();
function libretroIndex(platform){
const old=libretroIndexes.get(platform);
if(old&&old.until>Date.now()){trimArtworkIndexes(libretroIndexes,platform);return old.promise;}
const base=location.protocol==='file:'?'https://ps3-pro.github.io/PSN-Content/resources/database/libretro/':'../../resources/database/libretro/';
const entry={until:Infinity,settled:false,promise:null};
entry.promise=fetch(base+platform+'.json',{cache:'default',signal:artworkSignal(4000)}).then(r=>r.ok?r.json():null).then(data=>data?.version===1&&data.platform===platform&&data.titles?data:null).catch(()=>null).then(data=>{entry.settled=true;entry.until=Date.now()+(data?STATIC_ARTWORK_INDEX_TTL:300000);trimArtworkIndexes(libretroIndexes,platform);return data;});
libretroIndexes.set(platform,entry);trimArtworkIndexes(libretroIndexes,platform);return entry.promise;
}
async function libretroArt(name,system,kind,region=''){
const platform=launchBoxSystems[system],repos=libretroRepos[platform],key=launchBoxName(name);
if(!repos||!key||document.hidden)return [];
const index=await libretroIndex(platform);
if(!index||!Object.hasOwn(index.titles,key))return [];
const folder=kind==='front'?'Named_Boxarts':'Named_Snaps';
const wanted=artworkRegion(region),rank=r=>wanted&&r[2]===wanted?0:!r[2]||r[2]==='world'?1:2;
const rows=rankedArtworkRows(Array.isArray(index.titles[key][kind])?index.titles[key][kind]:[],r=>Array.isArray(r)&&repos.includes(r[0])&&typeof r[1]==='string'&&r[1].startsWith(folder+'/')&&r[1].split('/').length===2&&/\.png$/i.test(r[1])&&!/[\\\u0000-\u001f]/.test(r[1]),rank,2);
return rows.map(r=>'https://raw.githubusercontent.com/libretro-thumbnails/'+r[0]+'/master/'+r[1].split('/').map(encodeURIComponent).join('/'));
}
async function externalArtwork(name,system,kind,titleId='',region='',repair=false){
const base=baseServer(),disabledKey=base+':'+(kind==='gametdb'?'gametdb':'steamgriddb');
if(!base||document.hidden||(artworkDisabled.get(disabledKey)||0)>Date.now())return [];
const config=await artworkConfig(base);
if(document.hidden||!config?.[kind==='gametdb'?'gametdb':'steamgriddb'])return [];
const key=JSON.stringify([base,launchBoxName(name),system,kind,kind==='gametdb'?titleId:'',kind==='gametdb'?region:'']);
const old=artworkRequests.get(key);
if(old&&(old.pending||old.until>Date.now()&&(!repair||(old.repairUntil||0)>Date.now())))return old.promise;
if(old)artworkRequests.delete(key);
if(artworkRequests.size>=160){for(const [k,v] of artworkRequests){if(!v.pending){artworkRequests.delete(k);break;}}if(artworkRequests.size>=160)return Promise.resolve([]);}
let active=0;for(const value of artworkRequests.values())if(value.pending)active++;
if(active>=4)return Promise.resolve([]);
const entry={pending:true,until:Infinity,promise:null,repairUntil:repair?Date.now()+60000:0};
const query=new URLSearchParams({name:cleanName(name).slice(0,140),system:String(system),kind,titleId,region});
if(repair&&kind!=='gametdb')query.set('repair','1');
entry.promise=fetch(base+'/api/artwork-fallback?'+query,{cache:'no-store',signal:typeof AbortSignal.timeout==='function'?AbortSignal.timeout(8500):undefined}).then(async r=>{
if(r.status===404){artworkDisabled.set(disabledKey,Date.now()+60000);return [];}
if(!r.ok)return null;
const data=await r.json();if(!data?.ok||!Array.isArray(data.urls))return null;
if(data.configured===false)artworkDisabled.set(disabledKey,Date.now()+60000);
return data.urls.filter(raw=>{try{const u=new URL(raw);return u.protocol==='https:'&&!u.username&&!u.password&&!u.port&&(kind==='gametdb'?u.hostname==='art.gametdb.com':/^cdn\d*\.steamgriddb\.com$/.test(u.hostname))&&/\.(?:png|jpe?g|webp)$/i.test(u.pathname);}catch(_){return false;}}).slice(0,2);
}).catch(()=>null).then(async urls=>{entry.pending=false;entry.until=Date.now()+(urls?.length?24*60*60*1000:urls?60000:15000);if(urls===null&&repair&&old){entry.until=Date.now()+60000;return old.promise;}return urls||[];});
artworkRequests.set(key,entry);return entry.promise;
}
function selectHeroGameLogos(images){
const rank={us:0,wor:1,eu:2,ss:3,jp:4};
let first=null,second=null,firstRank=Infinity,secondRank=Infinity;
for(let i=0;i<images.length;i++){
if(!(i in images))continue;
const item=images[i];
if((item.type!=='wheel-hd'&&item.type!=='wheel')||!validImg(item.url))continue;
const regionRank=rank[item.region]??9;
if(!Number.isFinite(regionRank))return images.filter(item=>['wheel-hd','wheel'].includes(item.type)&&validImg(item.url)).sort((a,b)=>(a.type==='wheel-hd'?0:1)-(b.type==='wheel-hd'?0:1)||(rank[a.region]??9)-(rank[b.region]??9)).slice(0,2).map(item=>validImg(item.url));
const score=(item.type==='wheel-hd'?0:10)+regionRank;
if(score<firstRank){second=first;secondRank=firstRank;first=item;firstRank=score;}
else if(score<secondRank){second=item;secondRank=score;}
}
return (second?[first,second]:first?[first]:[]).map(item=>validImg(item.url));
}
window.psnResolveHeroGameLogos=async function(entry,repair=false){
if(entry?.showLogos!==true)return [];
const name=cleanName(entry?.title),serial=serialFor(entry?.btnId),category=String(entry?.cat||'').toLowerCase();
if(category!=='games'||!serial||!name||!baseServer()||document.hidden)return [];
const catalog=window.psnStoreCache?.games||window.psnStoreRenderCache?.games;
const game=Array.isArray(catalog)?catalog.find(item=>String(item?.titleId||item?.id||item?.titleID||'').toUpperCase()===serial):null;
const platform=String(game?.cTag||game?.console||'').toLowerCase().replace(/[^a-z0-9]/g,'');
const system=platformIds[platform]||(/^(?:NP[UEJHABK][AB]|B[LC][A-Z]{2})\d{5}$/.test(serial)?59:/^NP[A-Z][DH]\d{5}$/.test(serial)?(serial[3]==='D'?58:61):0);
const logos=await externalArtwork(name,system||59,'logo',serial,'',repair);
if(logos.length||!system||platform==='minis'||document.hidden)return logos;
const data=await getAssets(name,system,false,false,false,serial);
return selectHeroGameLogos(data?.extras?.images||[]);
};
window.__psnTryIndexedCover=function(img){
const cat=String(img.dataset.coverCategory||'').toLowerCase();
const platform=String(img.dataset.console||'').toLowerCase().replace(/[^a-z0-9]/g,'');
const name=String(img.dataset.name||''),system=platformIds[platform];
if(!['games','library','wishlist','favorites','favs'].includes(cat)||!system||platform==='minis'||!name||document.hidden)return false;
const identityFor=()=>JSON.stringify([String(img.dataset.coverCategory||'').toLowerCase(),String(img.dataset.console||'').toLowerCase().replace(/[^a-z0-9]/g,''),String(img.dataset.name||''),img.dataset.titleId,img.dataset.contentId,img.dataset.region]);
const identity=identityFor(),old=img.__psnArtworkAttempt;
if(old?.identity===identity)return old.pending;
const state={identity,pending:true};img.__psnArtworkAttempt=state;
const original=img.src,region=img.dataset.region||'',titleId=img.dataset.titleId||'';
const current=()=>img.isConnected&&img.__psnArtworkAttempt===state&&img.src===original&&identityFor()===identity;
const usable=image=>image.naturalWidth>=100&&image.naturalHeight>=100&&image.naturalWidth/image.naturalHeight<=1.4;
const deadline=Date.now()+8000;
const tryUrls=async urls=>{for(const url of urls||[]){if(!current()||document.hidden||!artworkTimeLeft(deadline))return null;if(!url||url===original)continue;const result=await loadFanartCandidate(url,usable,false,Math.min(2500,artworkTimeLeft(deadline)));if(result)return result.url;}return null;};
(async()=>{
const art=await artworkWithin(()=>launchBoxArt(name,system,region),Math.min(deadline,Date.now()+2500));
let url=await tryUrls([art?.front]);
if(url||!current())return url;
url=await tryUrls(await artworkWithin(()=>libretroArt(name,system,'front',region),Math.min(deadline,Date.now()+2000),[]));
if(url||!current())return url;
if(system===59&&/^B[A-Z]{3}\d{5}$/i.test(titleId.replace(/[-_ .]/g,''))){url=await tryUrls(await artworkWithin(()=>externalArtwork(name,system,'gametdb',titleId,region),Math.min(deadline,Date.now()+2200),[]));if(url||!current())return url;}
if(!current()||document.hidden)return null;
const urls=await artworkWithin(()=>externalArtwork(name,system,'cover'),deadline,[]);
const hit=await tryUrls(urls);if(hit||!urls.length||!current()||!artworkTimeLeft(deadline))return hit;
const fresh=await artworkWithin(()=>externalArtwork(name,system,'cover','','',true),deadline,[]);
return tryUrls(fresh.filter(url=>!urls.includes(url)));
})().catch(()=>null).then(url=>{
state.pending=false;if(!current())return;
if(url){img.dataset.coverSource=/steamgriddb\.com/i.test(url)?'steamgriddb':/libretro-thumbnails/i.test(url)?'libretro':/gametdb\.com/i.test(url)?'gametdb':'launchbox';img.src=url;}
else if(psnPdcEligible(titleId,platform)&&window.tryScreenScraperCoverFallback?.(img,cat))return;
else window.getOnlineCoverFallback(img);
});
return true;
};
const manualIndexes=new Map();
const archiveManualPlatforms=new Set(['ps1','ps2','ps3','ps4','psp','psvita']);
const manualMaxBytes=16*1024*1024;
function archiveManualIndex(platform){
const old=manualIndexes.get(platform);
if(old&&old.until>Date.now()){trimArtworkIndexes(manualIndexes,platform);return old.promise;}
const base=location.protocol==='file:'?'https://ps3-pro.github.io/PSN-Content/resources/database/manuals/':'../../resources/database/manuals/';
const entry={until:Infinity,settled:false,promise:null};
entry.promise=fetch(base+platform+'.json',{cache:'no-cache',signal:artworkSignal(5000)}).then(r=>r.ok&&Number(r.headers.get('Content-Length')||0)<=4*1024*1024?r.json():null).then(data=>data?.version===1&&data.platform===platform&&data.titles&&typeof data.titles==='object'?data:null).catch(()=>null).then(data=>{entry.settled=true;entry.until=Date.now()+(data?STATIC_ARTWORK_INDEX_TTL:60000);trimArtworkIndexes(manualIndexes,platform);return data;});
manualIndexes.set(platform,entry);trimArtworkIndexes(manualIndexes,platform);return entry.promise;
}
function manualTerritory(serial,region){
const id=serialFor(serial),r=caseRegion(region);
return ({usa:'us',eur:'eu',jpn:'jp',jap:'jp',as:'asi',asia:'asi',australia:'au',korea:'kr',brazil:'br',worldwide:'world'})[r]||r||(/^(?:B[LC]US|NPU|SLUS|SCUS|ULUS|UCUS)/.test(id)?'us':/^(?:B[LC]ES|NPE|SLES|SCES|ULES|UCES)/.test(id)?'eu':/^(?:B[LC]JS|NPJ|SLPS|SCPS|SLPM|ULJS|UCJS)/.test(id)?'jp':'');
}
async function archiveManuals(name,system,serial,region){
const platform=launchBoxSystems[system];if(!archiveManualPlatforms.has(platform))return [];
const index=await archiveManualIndex(platform),key=launchBoxName(cleanName(name));
if(!index)return null;
if(!Object.hasOwn(index.titles,key)||!Array.isArray(index.titles[key]))return [];
const wanted=manualTerritory(serial,region);
let count=0,only=null,exact=null,world=null,exactCount=0,worldCount=0;
for(const r of index.titles[key]){
if(!(Array.isArray(r)&&r.length===4&&typeof r[0]==='string'&&/^[A-Za-z0-9][A-Za-z0-9_.-]{0,179}$/.test(r[0])&&typeof r[1]==='string'&&r[1].length<=240&&/\.pdf$/i.test(r[1])&&!/[\\/\u0000-\u001f]/.test(r[1])&&typeof r[2]==='string'&&Number.isSafeInteger(r[3])&&r[3]>0&&r[3]<=manualMaxBytes))continue;
++count;only=r;
if(wanted&&r[2]===wanted){++exactCount;exact=r;}
if(r[2]==='world'){++worldCount;world=r;}
}
// Unknown territory is accepted only for an unambiguous exact-title item; never substitute another known territory.
const chosen=exactCount===1?exact:worldCount===1?world:count===1&&(!only[2]||!wanted)?only:null;
return chosen?['https://archive.org/download/'+encodeURIComponent(chosen[0])+'/'+encodeURIComponent(chosen[1])]:[];
}
// The signed URL changes hourly; use a bounded, non-expiring local cache for the public PDF identity.
const casePdfCacheName='psn-case-pdf-v1',casePdfCacheBudget=64*1024*1024,casePdfCacheCount=8;
let casePdfCacheWriting=false;
function casePdfCacheKey(raw){
try{
const u=new URL(raw,baseServer());
if(u.origin!==new URL(baseServer()).origin||u.pathname!=='/api/screenscraper-manual'||u.username||u.password)return '';
const token=u.searchParams.get('token');
if(!token||token.length>400||!/^[A-Za-z0-9_-]+\.[a-f0-9]{64}$/.test(token))return '';
const v=JSON.parse(atob(token.split('.')[0].replace(/-/g,'+').replace(/_/g,'/')));
if(!['manual','manuel'].includes(v.t)||!Number.isSafeInteger(v.s)||v.s<=0||!Number.isSafeInteger(v.g)||v.g<=0||typeof v.r!=='string'||!/^[a-z]{0,12}$/.test(v.r)||!Number.isSafeInteger(v.e)||v.e<=Date.now()/1000)return '';
const key=new URL('./__psn_case_pdf_cache__/',location.href);
key.searchParams.set('origin',u.origin);key.searchParams.set('system',String(v.s));key.searchParams.set('game',String(v.g));key.searchParams.set('region',v.r);
return key.href;
}catch(_){return '';}
}
const validCasePdf=bytes=>bytes?.length>=5&&bytes.length<=manualMaxBytes&&bytes[0]===37&&bytes[1]===80&&bytes[2]===68&&bytes[3]===70&&bytes[4]===45;
function casePdfCacheInfo(response){
const size=Number(response?.headers.get('Content-Length')),until=Number(response?.headers.get('X-PSN-Media-Cache-Until')),stored=Number(response?.headers.get('X-PSN-Case-Pdf-Stored'));
return Number.isSafeInteger(size)&&size>=5&&size<=manualMaxBytes&&Number.isFinite(until)&&until>0&&Number.isFinite(stored)&&stored>0&&until<=stored+86400000?{size,until,stored}:null;
}
function saveCasePdf(cache,key,bytes,until,pendingUrl=''){
if(!cache||casePdfCacheWriting||!validCasePdf(bytes)||!Number.isFinite(until)||until<=Date.now())return;
casePdfCacheWriting=true;
const stored=Date.now(),size=bytes.length;
let response;
// Copy before PDF.js transfers/detaches its input buffer; never hold more than one cache write.
try{response=new Response(bytes,{headers:{'Content-Type':'application/pdf','Content-Length':String(bytes.length),'X-PSN-Media-Cache-Until':String(Math.min(until,stored+86400000)),'X-PSN-Case-Pdf-Stored':String(stored)}});}
catch(_){casePdfCacheWriting=false;return;}
const write=async()=>{
if(pendingUrl&&await confirmCasePdfCache(pendingUrl))return;
const entries=[];let total=0;
for(const request of await cache.keys()){
const item=await cache.match(request),info=casePdfCacheInfo(item);
item?.body?.cancel().catch(()=>{});
if(!info||request.url===key){await cache.delete(request);continue;}
entries.push({request,...info});total+=info.size;
}
entries.sort((a,b)=>a.stored-b.stored);
while(entries.length&&(entries.length>=casePdfCacheCount||total+size>casePdfCacheBudget)){
const oldest=entries.shift();await cache.delete(oldest.request);total-=oldest.size;
}
await cache.put(key,response);
};
// Coordinate eviction across tabs when Web Locks is available; skip instead of queueing copies.
Promise.resolve().then(()=>navigator.locks?.request?navigator.locks.request(casePdfCacheName,{ifAvailable:true},lock=>lock?write():undefined):write())
.catch(()=>{}).finally(()=>{response.body?.cancel().catch(()=>{});casePdfCacheWriting=false;});
}
async function readCasePdfBody(response,signal){
if(signal?.aborted){await response.body?.cancel().catch(()=>{});throw signal.reason;}
if(!response.ok||Number(response.headers.get('Content-Length'))>manualMaxBytes){await response.body?.cancel();return null;}
if(!response.body){const buffer=await response.arrayBuffer();if(signal?.aborted)throw signal.reason;return buffer.byteLength<=manualMaxBytes?new Uint8Array(buffer):null;}
const reader=response.body.getReader(),chunks=[];let total=0;
const abort=()=>{reader.cancel().catch(()=>{});};
signal?.addEventListener('abort',abort,{once:true});
try{
if(signal?.aborted)throw signal.reason;
while(true){const {done,value}=await reader.read();if(signal?.aborted)throw signal.reason;if(done)break;total+=value.byteLength;if(total>manualMaxBytes){await reader.cancel();return null;}chunks.push(value);}
const declared=Number(response.headers.get('Content-Length'));if(declared>0&&(!response.headers.get('Content-Encoding')||response.headers.get('Content-Encoding')==='identity')&&total!==declared)throw Error('Incomplete PDF');
const result=new Uint8Array(total);let offset=0;for(const chunk of chunks){result.set(chunk,offset);offset+=chunk.byteLength;}return result;
}finally{signal?.removeEventListener('abort',abort);reader.releaseLock();}
}
function confirmCasePdfCache(url){
return new Promise(resolve=>{
const controller=navigator.serviceWorker?.controller;if(!controller){resolve(false);return;}
const channel=new MessageChannel();let timer;
const finish=ok=>{clearTimeout(timer);channel.port1.close();resolve(ok);};
channel.port1.onmessage=e=>finish(e.data?.ok===true);
timer=setTimeout(()=>finish(false),15000);
try{controller.postMessage({type:'psn-manual-cache-commit',url},[channel.port2]);}catch(_){finish(false);}
});
}
async function readCasePdf(url,signal){
if(signal?.aborted)throw signal.reason;
const key=casePdfCacheKey(url);let cache=null;
if(key&&window.caches){
try{
cache=await caches.open(casePdfCacheName);
const hit=await cache.match(key),info=casePdfCacheInfo(hit);
if(hit&&info){
const bytes=await readCasePdfBody(hit,signal);
if(validCasePdf(bytes)&&bytes.length===info.size){if(signal?.aborted)throw signal.reason;return bytes;}
}else hit?.body?.cancel().catch(()=>{});
// Expired/corrupt entries are ignored; the serialized writer removes them.
}catch(_){if(signal?.aborted)throw signal.reason;}
}
if(signal?.aborted)throw signal.reason;
let response,bytes;
try{response=await fetch(url,{signal,cache:'default',credentials:'omit'});bytes=await readCasePdfBody(response,signal);}
catch(error){
if(!key||signal?.aborted||response?.headers.get('X-PSN-Media-Transport')!=='worker')throw error;
const retry=new URL(url);retry.searchParams.set('psn-media-render-only','1');
response=await fetch(retry.href,{signal,cache:'no-store',credentials:'omit'});bytes=await readCasePdfBody(response,signal);
}
if(cache&&response.headers.get('X-PSN-Local-Cache-Owner')!=='service-worker'&&response.status===200&&validCasePdf(bytes)&&/^application\/pdf(?:;|$)/i.test(response.headers.get('Content-Type')||'')&&Number(response.headers.get('Content-Length'))===bytes.length&&!signal?.aborted)
saveCasePdf(cache,key,bytes,Number(response.headers.get('X-PSN-Media-Cache-Until')),response.headers.get('X-PSN-Local-Cache-Owner')==='pending'?url:'');
return bytes;
}
async function gameTdbCaseParts(system,serial){
const id=serialFor(serial);if(system!==59||!/^B[LC][UEJ]S\d{5}$/.test(id))return null;
const territory=({U:'US',E:'EN',J:'JA'})[id[2]];
if(!territory||!(await artworkConfig(baseServer()))?.gametdb)return null;
const url=(kind,extension)=>'https://art.gametdb.com/ps3/'+kind+'/'+territory+'/'+id+'.'+extension;
return {back:[url('backM','jpg')],disc:[url('discM','png'),url('disc','png')],texture:[url('coverfullM','jpg')]};
}
const caseCache=new Map();
const caseShapes={57:[1.10,.095,'#30343d'],58:[.71,.08,'#182c55'],59:[.82,.075,'#59616d'],60:[.77,.075,'#13366e'],61:[.58,.065,'#707780'],62:[.69,.075,'#224477'],31:[.72,.10,'#34353c'],142:[.72,.10,'#34353c']};
const caseRegion=value=>({'north america':'us',usa:'us',europe:'eu',eur:'eu',japan:'jp',jpn:'jp',asia:'asi',as:'asi'})[String(value||'').trim().toLowerCase()]||String(value||'').trim().toLowerCase();
function releaseDetachedCaseCanvas(image){
if(image?.tagName==='CANVAS'&&!image.isConnected){if(image.width)image.width=0;if(image.height)image.height=0;}
}
function discardCase(entry){
entry.disposed=true;clearTimeout(entry.expiryTimer);entry.controller.abort();entry.pdfTask?.destroy().catch(()=>{});
// Only evicted, unpinned entries reach here. Never clear a canvas still on screen.
for(const face of entry.faces.values())releaseDetachedCaseCanvas(face.image);
releaseDetachedCaseCanvas(entry.bookCover);releaseDetachedCaseCanvas(entry.bookPreview);
entry.pdfTask=null;entry.pdf=null;entry.bookCover=null;entry.bookPreview=null;entry.bookPageSize=null;entry.listeners.clear();entry.faces.clear();
}
function expireCase(key,entry){if(caseCache.get(key)===entry&&!entry.pins&&!entry.caseButtonWatched&&entry.until<=Date.now()){caseCache.delete(key);discardCase(entry);}}
function trimBookCover(canvas){
// Remove only narrow, solid white scan margins from the 3D thumbnail, never from the PDF.
const w=canvas.width,h=canvas.height;if(w<80||h<80)return canvas;
try{
const pixels=canvas.getContext('2d').getImageData(0,0,w,h).data;
const start=Math.floor(h*.08),end=Math.ceil(h*.92),limit=Math.floor(w*.12);
const white=x=>{let n=0;for(let y=start;y<end;y++){const i=(y*w+x)*4;if(pixels[i]>=244&&pixels[i+1]>=244&&pixels[i+2]>=244&&pixels[i+3]>=250)n++;}return n/(end-start);};
const margin=reverse=>{let n=0;while(n<=limit&&white(reverse?w-1-n:n)>=.985)n++;return n;};
const left=margin(false),right=margin(true);
if(left<2||right<2||left>limit||right>limit||white(left)>.85||white(w-1-right)>.85)return canvas;
const thumb=document.createElement('canvas');thumb.width=w-left-right;thumb.height=h;
thumb.getContext('2d').drawImage(canvas,left,0,thumb.width,h,0,0,thumb.width,h);return thumb;
}catch(_){return canvas;}
}
function trimCaseCache(){for(const [key,entry] of caseCache){if(caseCache.size<=2)break;if(!entry.pins&&!entry.caseButtonWatched){caseCache.delete(key);discardCase(entry);}}}
function warmGameCase(name,system,serial,region,original='',force=false,loadManual=force){
if(!name||!caseShapes[system]||document.hidden&&!force)return null;
const connection=navigator.connection||navigator.mozConnection||navigator.webkitConnection;
if(!force&&(connection?.saveData||/^(slow-2g|2g)$/.test(connection?.effectiveType||'')))return null;
const key=JSON.stringify([system,serialFor(serial)||normalize(name),caseRegion(region)]);
let old=caseCache.get(key);
if(old&&!old.pins&&!old.caseButtonWatched&&old.until<=Date.now()){caseCache.delete(key);discardCase(old);old=null;}
if(old){caseCache.delete(key);caseCache.set(key,old);old.offerOriginal(original);if(loadManual)old.startManual();return old;}
const entry={faces:new Map(),listeners:new Set(),controller:new AbortController(),disposed:false,pins:0,until:Infinity,expiryTimer:0,key,manualState:'idle',artworkSettled:false,pdf:null,pdfTask:null,bookCover:null,offerOriginal:null,startManual:null,manualPromise:null};
caseCache.set(key,entry);trimCaseCache();
const alive=()=>!entry.disposed;
const notify=()=>{if(alive())for(const listener of entry.listeners)listener();};
const best=(part,rank)=>alive()&&(entry.faces.get(part)?.rank??Infinity)>rank;
const put=(part,hit,rank,texture)=>{if(!best(part,rank))return;entry.faces.set(part,{...hit,rank,texture});notify();};
async function tryImages(part,urls,rank){
const candidates=new Set();
for(const url of urls){if(url)candidates.add(url);if(candidates.size===4)break;}
for(const url of candidates){
if(!best(part,rank))return;
const existing=entry.faces.get(part);if(existing?.url===url&&!existing.texture){put(part,existing,rank);return;}
const hit=await loadFanartCandidate(url,i=>i.naturalWidth>0&&i.naturalHeight>0&&i.naturalWidth*i.naturalHeight<=12000000,false,5000,entry.controller.signal);
if(!hit||!best(part,rank))continue;
const img=hit.image,limit=part==='disc'?1200:part==='spine'?720:1000,scale=Math.min(1,limit/Math.max(img.naturalWidth,img.naturalHeight));
if(scale<1){
try{const canvas=document.createElement('canvas');canvas.width=Math.max(1,Math.round(img.naturalWidth*scale));canvas.height=Math.max(1,Math.round(img.naturalHeight*scale));canvas.getContext('2d').drawImage(img,0,0,canvas.width,canvas.height);hit.image=canvas;img.removeAttribute('src');}catch(_){}
}
put(part,hit,rank);return;
}
if(part==='disc'&&candidates.size&&alive()&&!entry.faces.has('disc'))entry.discCandidateFailed=true;
}
let originalTried='';
entry.offerOriginal=url=>{if(url&&url!==originalTried&&best('front',3)&&normalizeCoverSrcForCache(url)){originalTried=url;tryImages('front',[url],3).catch(()=>{});}};
entry.offerOriginal(original);
const wanted=caseRegion(region);
const rankRegion=item=>{const r=String(item.region||'').toLowerCase();return r===wanted?0:['wor','world',''].includes(r)?1:['us','eu','en'].includes(r)?2:3;};
const getManualUrl=raw=>{try{const u=new URL(raw,baseServer());return u.origin===new URL(baseServer()).origin&&u.pathname==='/api/screenscraper-manual'&&u.searchParams.has('token')?u.href:'';}catch(_){return '';}};
const getScreenImages=(data,types,manual=false,limit=Infinity,unique=false)=>{
const buckets=new Array(4*types.length);
for(const image of data?.extras?.images||[]){
if(!image)continue;
const index=types.indexOf(image.type);
if(index<0||Number(image.system||data.extras.system)!==system)continue;
const bucket=rankRegion(image)*types.length+index;
(buckets[bucket]||= []).push(image);
}
const urls=[],seen=unique?new Set():null,resolve=manual?getManualUrl:validImg;
for(const bucket of buckets){
if(!bucket)continue;
for(const image of bucket){
const url=resolve(image.url);
if(!url||seen?.has(url))continue;
seen?.add(url);urls.push(url);
if(urls.length>=limit)return urls;
}
}
return urls;
};
const retroData=window.psnPdcLookup(serial,system);
const caseParts=['front','back','spine','disc'];
const retroTexture=retroData.then(row=>row?.texture&&alive()?tryCaseTexture([row.texture],-0.5):null).catch(()=>{});
const retroParts=Object.fromEntries(caseParts.map(part=>[part,retroData.then(async row=>{if(!alive()||!row)return;await tryImages(part,part==='front'?[row.frontLarge,row.front]:[row[part]],-1);}).catch(()=>{})]));
const launchData=launchBoxArt(cleanName(name),system,region,true).catch(()=>null);
const launchParts=Object.fromEntries(caseParts.map(part=>[part,launchData.then(async art=>{await retroParts[part];if(part!=='disc')await retroTexture;if(!alive()||!art)return;await tryImages(part,art[part]||[],0);if(part==='disc'&&[31,62,142].includes(system)&&best(part,.5))await tryImages(part,art.cart||[],.5);}).catch(()=>{})]));
const launch=Promise.all(Object.values(launchParts));
const ss=getAssets(name,system,false,false,false,serial,true).catch(()=>null);
async function tryCaseTexture(urls,rank){
if(!alive()||!best('back',rank)&&!best('spine',rank)&&!best('front',rank))return;
const shape=caseShapes[system],nominal=2*shape[0]+shape[1];
for(const url of urls.slice(0,3)){
if(!alive())return;
const hit=await loadFanartCandidate(url,i=>Math.abs(i.naturalWidth/i.naturalHeight-nominal)/nominal<.24&&i.naturalWidth*i.naturalHeight<=12000000,false,5000,entry.controller.signal);
if(!hit||!alive())continue;
const ratio=hit.image.naturalWidth/hit.image.naturalHeight,side=shape[1],panel=(ratio-side)/2;
for(const [part,width,offset] of [['back',panel,0],['spine',side,.5],['front',panel,1]])put(part,hit,rank,{size:`${ratio/width*100}% 100%`,position:`${offset*100}% center`});
break;
}
}
const artwork=ss.then(async data=>{
if(!alive())return;
entry.artworkIncomplete=!data?.ok||!!data.partial||!!data.retry;
await Promise.all(Object.entries({front:['box-2D-front','box-2D'],back:['box-2D-back'],spine:['box-2D-side'],disc:['support-2D','support-texture']}).map(async([part,types])=>{await launchParts[part];if(data?.extras&&best(part,1))await tryImages(part,getScreenImages(data,types,false,4,true),1);}));
const indexed=await launchData;
if(indexed)await tryCaseTexture(indexed.texture||[],1.5);
if(data?.extras)await tryCaseTexture(getScreenImages(data,['box-texture'],false,3),2);
}).catch(()=>{});
const additionalArtwork=Promise.allSettled([launch,artwork]).then(async()=>{
if(!alive()||!['back','spine','disc'].some(part=>best(part,2.5)))return;
const parts=await gameTdbCaseParts(system,serial);if(!parts||!alive())return;
await Promise.all([tryImages('back',parts.back,2.5),tryImages('disc',parts.disc,2.5)]);
await tryCaseTexture(parts.texture,2.5);
}).catch(()=>{});
function refreshCaseExpiry(){if(!alive())return;clearTimeout(entry.expiryTimer);const ttl=entry.manualState==='failed'?60000:30*60*1000;entry.until=Date.now()+ttl;entry.expiryTimer=setTimeout(()=>expireCase(key,entry),ttl+20);}
// A completed PDF stays warm; only an abandoned network lookup/download is cancelled.
// A separate attempt identity prevents an old cancellation from touching a reopened case.
entry.cancelManual=()=>{
const attempt=entry.manualAttempt;
if(!attempt||entry.manualState!=='loading'||attempt.phase==='decode')return;
entry.manualAttempt=null;entry.manualPromise=null;entry.manualState='idle';
attempt.controller.abort();refreshCaseExpiry();notify();
};
entry.startManual=()=>{
if(!alive()||entry.manualState!=='idle')return entry.manualPromise;
const controller=new AbortController(),attempt={controller,phase:'waiting'};
entry.manualAttempt=attempt;
const abort=()=>controller.abort();
entry.controller.signal.addEventListener('abort',abort,{once:true});
if(entry.controller.signal.aborted)abort();
const manualAlive=()=>alive()&&entry.manualAttempt===attempt&&!controller.signal.aborted;
entry.manualState='loading';notify();
entry.manualPromise=ss.then(async data=>{
if(!manualAlive())return;
const seenManuals=new Set();
const screenUrls=getScreenImages(data,['manuel','manual'],true).filter(url=>{
// Both media type aliases resolve to the same PDF for a system/game/region on the proxy.
let key=url;try{const token=new URL(url).searchParams.get('token');const v=JSON.parse(atob(token.split('.')[0].replace(/-/g,'+').replace(/_/g,'/')));if(['manuel','manual'].includes(v.t))key=JSON.stringify([v.s,v.g,v.r]);}catch(_){}
if(seenManuals.has(key))return false;seenManuals.add(key);return true;
});
async function tryManualUrls(urls){
for(const url of [...new Set(urls)].slice(0,3)){
if(!manualAlive())return false;
attempt.phase='waiting';
if(!entry.pins){entry.cancelManual();return false;}
let task=null,canvas=null;
try{
attempt.phase='fetch';
const signal=typeof AbortSignal.any==='function'&&typeof AbortSignal.timeout==='function'?AbortSignal.any([controller.signal,AbortSignal.timeout(25000)]):controller.signal;
const bytes=await readCasePdf(url,signal);
if(!bytes||!manualAlive()||!validCasePdf(bytes))continue;
attempt.phase='decode';
const pdfBase='https://cdnjs.cloudflare.com/ajax/libs/pdf.js/4.10.38/',lib=await import(pdfBase+'pdf.min.mjs');if(!manualAlive())return false;
lib.GlobalWorkerOptions.workerSrc=pdfBase+'pdf.worker.min.mjs';
task=lib.getDocument({data:bytes,isEvalSupported:false,enableXfa:false,disableFontFace:false,maxImageSize:16777216});entry.pdfTask=task;
const pdf=await task.promise;if(!manualAlive())return false;
const first=await pdf.getPage(1);if(!manualAlive())return false;
canvas=document.createElement('canvas');const v=first.getViewport({scale:1}),view=first.getViewport({scale:Math.min(1,420/Math.max(v.width,v.height))});canvas.width=Math.ceil(view.width);canvas.height=Math.ceil(view.height);
await first.render({canvasContext:canvas.getContext('2d'),viewport:view}).promise;if(!manualAlive())return false;
entry.pdf=pdf;entry.bookPreview=canvas;entry.bookPageSize={width:v.width,height:v.height};entry.bookCover=trimBookCover(canvas);entry.manualSource=url.startsWith('https://archive.org/')?'Internet Archive':url.startsWith('https://psxdatacenter.com/')?'PSX DataCenter':'ScreenScraper';entry.manualState='ready';return true;
}catch(_){if(task&&entry.pdfTask===task){entry.pdfTask=null;await task.destroy().catch(()=>{});}if(!manualAlive())return false;}
finally{if(canvas&&entry.bookPreview!==canvas)releaseDetachedCaseCanvas(canvas);}
}
return false;
}
if(await tryManualUrls(screenUrls)||!manualAlive())return;
attempt.phase='waiting';if(!entry.pins){entry.cancelManual();return;}
const retro=await retroData;
if(await tryManualUrls(retro?.manuals||[])||!manualAlive())return;
const archiveUrls=await archiveManuals(name,system,serial,region);
if(await tryManualUrls(archiveUrls||[])||!manualAlive())return;
entry.manualState=screenUrls.length||retro?.manuals?.length||archiveUrls===null||archiveUrls?.length||!data?.ok||data.partial||data.retry?'failed':'absent';
}).catch(()=>{if(manualAlive()){entry.manualState='failed';entry.pdfTask?.destroy().catch(()=>{});entry.pdfTask=null;entry.pdf=null;}}).finally(()=>{
entry.controller.signal.removeEventListener('abort',abort);
if(entry.manualAttempt===attempt){entry.manualAttempt=null;refreshCaseExpiry();notify();}
});
return entry.manualPromise;
};
if(loadManual)entry.startManual();
const frontFallback=Promise.allSettled([launch,artwork,additionalArtwork]).then(async()=>{if(!alive()||entry.faces.has('front'))return;await tryImages('front',await libretroArt(cleanName(name),system,'front',region),4);}).catch(()=>{});
entry.promise=Promise.allSettled([launch,artwork,additionalArtwork,frontFallback]).then(()=>{entry.artworkSettled=true;refreshCaseExpiry();notify();});
return entry;
}
function prefetchGameCase(game,category){
if(!game||category!=='games')return;
const tag=String(game.cTag||game.console||'').toLowerCase().replace(/[^a-z0-9]/g,'');if(tag==='minis')return;
const name=String(game.cleanName||game.name||game.title||'').trim();
let cover='';try{cover=getItemCover(game,category);}catch(_){}
return warmGameCase(name,psnPdcKnownOriginal(gameSerial(game))||platformIds[tag],gameSerial(game),game.region||'',cover);
}
const hasCaseExterior=entry=>!!entry&&!entry.disposed&&entry.faces.has('front')&&entry.faces.has('back');
function watchCaseButton(root,entry){
const button=root.querySelector('.psn-box-preview-btn');if(!button){root.__psnCaseUnwatch?.();return;}
if(button.__psnCaseEntry===entry&&root.__psnCaseUnwatch)return;
root.__psnCaseUnwatch?.();button.__psnCaseEntry=entry;button.hidden=true;
if(!entry||entry.disposed)return;
const token=root.dataset.openHydrationToken;
entry.caseButtonWatched=true;
const unwatch=()=>{
if(root.__psnCaseUnwatch!==unwatch)return;
delete root.__psnCaseUnwatch;delete button.__psnCaseEntry;
entry.listeners.delete(update);entry.caseButtonWatched=false;
expireCase(entry.key,entry);trimCaseCache();
};
const update=()=>{
if(!button.isConnected||root.dataset.openHydrationToken!==token||root.style.display==='none'){unwatch();return;}
button.hidden=!hasCaseExterior(entry);
if(!button.hidden)entry.listeners.delete(update);
};
root.__psnCaseUnwatch=unwatch;entry.listeners.add(update);update();
}
function modalCaseEntry(root,force=false){
const cover=root.querySelector('img.modal-img');if(!cover)return null;
const platform=String(cover.dataset.console||'').toLowerCase().replace(/[^a-z0-9]/g,'');
const name=String(root.dataset.gameName||cover.dataset.name||'');
const serial=gameSerial(root.__psnLastOpenedGame)||root.dataset.titleId||cover.dataset.titleId||'',region=root.dataset.gameRegion||cover.dataset.region||'';
return warmGameCase(name,psnPdcKnownOriginal(serial)||platformIds[platform],serial,region,cover.currentSrc||cover.src,force,false);
}
window.__psnOpenGameCase=function(){
const root=document.getElementById('game-modal'),cover=root?.querySelector('img.modal-img');
if(!root||!cover||!root.classList.contains('show')||document.getElementById('psn-game-case'))return;
const platform=String(cover.dataset.console||'').toLowerCase().replace(/[^a-z0-9]/g,''),system=psnPdcKnownOriginal(root.dataset.titleId||cover.dataset.titleId)||platformIds[platform];
if(!system||typeof HTMLDialogElement==='undefined')return;
const name=String(root.dataset.gameName||cover.dataset.name||''),token=root.dataset.openHydrationToken;
const entry=modalCaseEntry(root,true);watchCaseButton(root,entry);if(!hasCaseExterior(entry))return;
const dialog=document.createElement('dialog');
dialog.id='psn-game-case';dialog.setAttribute('aria-label','Game case');
dialog.innerHTML=`<div class="sys-modal-content psn-case-panel"><div class="sys-modal-header"><h2><span class="modal-title-main"><i class="fas fa-cube"></i><span>Game case</span></span><span class="modal-title-action-group"><button type="button" class="psn-case-download" aria-label="Download manual (PDF)" title="Download manual (PDF)"><i class="fas fa-download" aria-hidden="true"></i></button></span></h2><button type="button" class="sys-modal-close" aria-label="Close" title="Close"><i class="fas fa-times"></i></button></div><div class="sys-modal-body"><div class="psn-case-stage" tabindex="0" aria-label="Drag to rotate, tap the lid or press Enter to open"><div class="psn-case-position"><div class="psn-case-model"><div class="psn-case-face psn-case-back"><span class="psn-case-fallback">Back artwork unavailable</span></div><div class="psn-case-face psn-case-spine"><span class="psn-case-fallback"></span></div><div class="psn-case-face psn-case-edge"></div><div class="psn-case-face psn-case-top"></div><div class="psn-case-face psn-case-bottom"></div><div class="psn-case-face psn-case-tray"><div class="psn-case-disc-seat"></div><button class="psn-case-disc" type="button" aria-label="Inspect game media" hidden><img alt="Original game media"></button></div><div class="psn-case-lid"><div class="psn-case-face psn-case-front"><span class="psn-case-fallback">Front artwork unavailable</span></div><div class="psn-case-face psn-case-inside"><div class="psn-case-clips"></div><button class="psn-case-book" type="button" aria-label="Read booklet" hidden><canvas aria-label="Manual cover"></canvas></button></div></div></div></div></div><div class="psn-case-reader" hidden><div class="psn-case-paper" tabindex="0" aria-label="Tap left or right to turn pages, double-click or press Enter to zoom"><div class="psn-case-sheet"></div></div></div><div class="psn-case-inspect" hidden><div class="psn-case-media-flight"><div class="psn-case-media-model"><div class="psn-case-media-face psn-case-media-front"></div><div class="psn-case-media-face psn-case-media-back" aria-hidden="true"></div></div></div></div><div class="psn-case-note" role="status"></div><button type="button" class="psn-image-zoom-level psn-case-stage-zoom" aria-label="Reset zoom" title="Reset zoom">100%</button><span class="psn-image-gallery-counter psn-case-page-info" hidden aria-live="polite" aria-atomic="true"></span><button type="button" class="psn-image-zoom-level psn-case-reader-zoom" aria-label="Reset zoom" title="Reset zoom" hidden>100%</button></div></div><div class="psn-case-normal-footer"><div class="psn-case-thumbs psn-case-actions" role="group" aria-label="Game case controls"><button type="button" class="psn-case-action" data-case-action="toggle"><i class="fas fa-box-open" aria-hidden="true"></i><span>Open</span></button><button type="button" class="psn-case-action" data-case-action="front"><i class="far fa-image" aria-hidden="true"></i><span>Front</span></button><button type="button" class="psn-case-action" data-case-action="back"><i class="fas fa-undo" aria-hidden="true"></i><span>Back</span></button><button type="button" class="psn-case-action" data-case-action="spine"><i class="fas fa-book" aria-hidden="true"></i><span>Spine</span></button><button type="button" class="psn-case-action" data-case-action="disc"><i class="fas fa-compact-disc" aria-hidden="true"></i><span>Disc</span></button><button type="button" class="psn-case-action" data-case-action="manual"><i class="fas fa-book-open" aria-hidden="true"></i><span>Manual</span></button><button type="button" class="psn-case-action" data-case-action="reset" aria-label="Reset case position and zoom" title="Reset case position and zoom"><i class="fas fa-sync-alt" aria-hidden="true"></i><span>Reset</span></button></div></div><div class="psn-case-reader-footer" inert><div class="psn-case-thumbs" role="group" aria-label="Manual pages"></div></div><button type="button" class="psn-case-page-arrow psn-case-page-prev" aria-label="Previous page" title="Previous page" disabled><i class="fas fa-chevron-left" aria-hidden="true"></i></button><button type="button" class="psn-case-page-arrow psn-case-page-next" aria-label="Next page" title="Next page" disabled><i class="fas fa-chevron-right" aria-hidden="true"></i></button>`;
window.psnApplyImageViewerCursors(dialog);
const q=selector=>dialog.querySelector(selector),stage=q('.psn-case-stage'),model=q('.psn-case-model'),front=q('.psn-case-front'),back=q('.psn-case-back'),spine=q('.psn-case-spine'),disc=q('.psn-case-disc'),book=q('.psn-case-book'),reader=q('.psn-case-reader'),inspect=q('.psn-case-inspect'),note=q('.psn-case-note');
const shape=caseShapes[system];if(!shape)return;
dialog.style.setProperty('--case-ratio',shape[0]);stage.style.setProperty('--case-depth',shape[1]);stage.style.setProperty('--case-shell',shape[2]);
stage.classList.toggle('is-cartridge',[31,62,142].includes(system));stage.classList.toggle('is-umd',system===61);
spine.firstElementChild.textContent=name;
const current=()=>dialog.open&&dialog.isConnected&&!dialog.classList.contains('is-closing')&&root.classList.contains('show')&&root.dataset.openHydrationToken===token;
entry.pins++;entry.startManual();
let yaw=25,pitch=-8,zoom=1,opened=false,drag=null,manualState=entry.manualState,pdf=entry.pdf,pageNumber=1,pageZoom=1,renderTask=null,renderGeneration=0,discUrl='',lastToggle=-Infinity;
const faceState=new WeakMap();
const caseZoomButton=q('.psn-case-stage-zoom');
const caseZoomIndicator=window.psnCreateZoomIndicator(caseZoomButton,stage);
let renderedYaw,renderedPitch,renderedZoom;
const render=()=>{dialog.classList.remove('is-case-intro');caseZoomIndicator.update(zoom);
if(yaw!==renderedYaw||pitch!==renderedPitch||zoom!==renderedZoom)model.style.transform=`rotateX(${pitch}deg) rotateY(${yaw}deg) scale(${zoom})`;
if(yaw!==renderedYaw)model.style.setProperty('--case-glint-x',`${Math.sin(yaw*Math.PI/180)*48}%`);
if(pitch!==renderedPitch)model.style.setProperty('--case-glint-y',`${pitch*.65}%`);
renderedYaw=yaw;renderedPitch=pitch;renderedZoom=zoom;
};
const normalFooter=q('.psn-case-normal-footer'),caseActions=q('.psn-case-actions'),actionButtons=Array.from(caseActions.querySelectorAll('[data-case-action]'));
const toggleButton=q('[data-case-action="toggle"]'),discButton=q('[data-case-action="disc"]'),manualButton=q('[data-case-action="manual"]');
const toggleLabel=toggleButton.querySelector('span'),toggleIcon=toggleButton.querySelector('i'),discLabel=discButton.querySelector('span');
const setCaseText=(element,value)=>{if(element.textContent!==value)element.textContent=value;};
const setCaseAttribute=(element,key,value)=>{if(element.getAttribute(key)!==value)element.setAttribute(key,value);};
const manualReady=()=>manualState==='ready'&&!!pdf&&!!entry.bookCover;
const canOpenCase=()=>!!discUrl||manualReady();
function setCaseAction(button,state,disabled,hint){
if(button.disabled!==disabled)button.disabled=disabled;button.classList.toggle('is-unavailable',state==='unavailable');button.classList.toggle('is-pending',state==='pending');button.classList.toggle('is-failed',state==='failed');
const busy=String(state==='pending');if(button.getAttribute('aria-busy')!==busy)button.setAttribute('aria-busy',busy);
if(button.title!==hint)button.title=hint;if(button.getAttribute('aria-label')!==hint)button.setAttribute('aria-label',hint);
}
function syncCaseActions(){
const inspecting=!inspect.hidden;
setCaseText(toggleLabel,opened?'Close':'Open');
const toggleIconClass=opened?'fas fa-box':'fas fa-box-open';
if(toggleIcon.className!==toggleIconClass)toggleIcon.className=toggleIconClass;
setCaseAttribute(toggleButton,'aria-pressed',String(opened));
setCaseText(discLabel,inspecting?'Put back':solidMedia?'Media':'Disc');
const ready=manualReady(),canOpen=canOpenCase(),discPending=!discUrl&&!entry.artworkSettled,manualPending=!ready&&['idle','loading'].includes(manualState),pending=discPending||manualPending,discFailed=!discUrl&&!discPending&&(entry.artworkIncomplete||entry.discCandidateFailed);
const mediaLabel=solidMedia?'Media':'Disc';
for(const button of actionButtons)if(button!==discButton&&button!==manualButton&&button!==toggleButton){
const part=button.dataset.caseAction;
if(part==='spine'){
// The generated spine remains usable even without a scanned spine.
const waiting=!entry.faces.has('spine')&&!entry.artworkSettled;
setCaseAction(button,waiting?'pending':'available',inspecting,waiting?'Checking spine artwork…':'View spine');
}else if(button.disabled!==inspecting)button.disabled=inspecting;
}
setCaseAction(toggleButton,canOpen||opened?'available':pending?'pending':(manualState==='failed'||discFailed)?'failed':'unavailable',inspecting||!opened&&!canOpen,opened?'Close case':canOpen?'Open case':pending?'Checking case contents…':'Case contents unavailable');
setCaseAction(discButton,discUrl?'available':discPending?'pending':discFailed?'failed':'unavailable',!discUrl,inspecting?'Put back':discUrl?(opened?'Inspect '+mediaLabel.toLowerCase():'Open case to inspect '+mediaLabel.toLowerCase()):discPending?'Checking '+mediaLabel.toLowerCase()+'…':discFailed?'Could not load '+mediaLabel.toLowerCase():mediaLabel+' unavailable');
setCaseAction(manualButton,ready?'available':manualPending?'pending':manualState==='failed'?'failed':'unavailable',inspecting||!ready,ready?(opened?'Read manual':'Open case and read manual'):manualPending?'Checking manual…':manualState==='failed'?'Could not load manual':'Manual unavailable');
stage.classList.toggle('can-open-case',canOpen||opened);
setCaseAttribute(stage,'aria-label',canOpen||opened?'Drag to rotate, tap the lid or press Enter to '+(opened?'close':'open'):'Drag to rotate');
}
const status=()=>{syncCaseActions();if(!reader.hidden||!inspect.hidden)return;setCaseText(note,opened?'Tap the case to close · Select '+(discUrl&&manualReady()?'the disc or booklet':discUrl?(solidMedia?'the media':'the disc'):'the booklet'):canOpenCase()?'Drag to rotate · Tap the lid to open':!entry.artworkSettled||['idle','loading'].includes(manualState)?'Drag to rotate · Checking case contents…':'Drag to rotate · Case contents unavailable');};
const sync=()=>{
if(!current())return;
for(const [part,element,label] of [['front',front,'Front cover'],['back',back,'Back cover'],['spine',spine,'Spine'],['disc',disc,'Original game media']]){
const hit=entry.faces.get(part);if(!hit||faceState.get(element)===hit)continue;
if(hit.texture){element.replaceChildren();element.style.backgroundImage=`url("${hit.url}")`;element.style.backgroundSize=hit.texture.size;element.style.backgroundPosition=hit.texture.position;}
else{hit.image.alt=label;hit.image.setAttribute('aria-label',label);hit.image.draggable=false;element.style.backgroundImage='';element.replaceChildren(hit.image);}
faceState.set(element,hit);if(part==='disc'){discUrl=hit.url;disc.hidden=false;}
}
pdf=entry.pdf;manualState=entry.manualState;if(entry.bookCover&&book.firstElementChild!==entry.bookCover){book.replaceChildren(entry.bookCover);book.hidden=false;book.title=entry.manualSource?'Manual · '+entry.manualSource:'Manual';}status();
};
const paper=q('.psn-case-paper'),sheet=q('.psn-case-sheet'),prevPage=q('.psn-case-page-prev'),nextPage=q('.psn-case-page-next');
let pagePanX=0,pagePanY=0;
let displayedPage=0,displayedZoom=1,pageFlip=null,readerObserver=null,readerResize=0,readerSize='',pageBusy=false,resizePending=false,viewTimer=0,closeTimer=0,readerSession=0;
const reducedMotion=()=>matchMedia('(prefers-reduced-motion: reduce)').matches;
const readerFooter=q('.psn-case-reader-footer'),strip=q('.psn-case-reader-footer .psn-case-thumbs'),zoomButton=q('.psn-case-reader-zoom'),pageInfo=q('.psn-case-page-info');
const pageZoomIndicator=window.psnCreateZoomIndicator(zoomButton,paper);
const pageLabel=n=>n===1?'Cover':'Page '+n;
let thumbButtons=[],thumbSelected=null,thumbFocus=null,thumbFrame=0,thumbEpoch=0,thumbTask=null,thumbRunning=false,thumbActive=false;
const thumbCanvases=new Map(),thumbFailed=new Set();
function updatePageArrows(){
const prevDisabled=!pdf||pageNumber<=1,nextDisabled=!pdf||pageNumber>=pdf.numPages;
if(prevPage.disabled!==prevDisabled)prevPage.disabled=prevDisabled;
if(nextPage.disabled!==nextDisabled)nextPage.disabled=nextDisabled;
for(const button of [prevPage,nextPage,zoomButton]){const value=String(button.disabled||pageBusy);if(button.getAttribute('aria-disabled')!==value)button.setAttribute('aria-disabled',value);}
}
let zoomHintTimer=0,zoomHintTarget=null;
function clearZoomHint(){clearTimeout(zoomHintTimer);zoomHintTimer=0;zoomHintTarget?.classList.remove('is-zooming-in','is-zooming-out');zoomHintTarget=null;}
function hintZoom(target,inward){clearZoomHint();zoomHintTarget=target;target.classList.add(inward?'is-zooming-in':'is-zooming-out');zoomHintTimer=setTimeout(clearZoomHint,220);}
function syncPageIndicators(){const canvas=sheet.firstElementChild;zoomButton.hidden=pageInfo.hidden=!canvas;if(canvas)pageInfo.textContent=displayedPage+' / '+pdf.numPages;}
function renderPageZoom(instant=false){
const canvas=sheet.firstElementChild;if(!canvas)return;
const maxX=Math.max(0,(canvas.clientWidth*pageZoom-paper.clientWidth)/2),maxY=Math.max(0,(canvas.clientHeight*pageZoom-paper.clientHeight)/2);
pagePanX=Math.max(-maxX,Math.min(maxX,pagePanX));pagePanY=Math.max(-maxY,Math.min(maxY,pagePanY));
canvas.style.transition=instant||reducedMotion()?'none':'transform .18s cubic-bezier(.2,.8,.2,1)';canvas.style.transform=`translate3d(${pagePanX}px,${pagePanY}px,0) scale(${pageZoom})`;
paper.classList.toggle('is-zoomed',pageZoom>1);displayedZoom=pageZoom;pageZoomIndicator.update(pageZoom);
}
function setPageZoom(next,x=null,y=null,instant=false){
if(pageBusy||viewTimer||!current()||reader.hidden||!sheet.firstElementChild)return;
const value=Math.max(1,Math.min(4,Math.round(next*100)/100));if(value===pageZoom)return;
if(x!==null&&y!==null){const r=paper.getBoundingClientRect(),dx=x-r.left-r.width/2,dy=y-r.top-r.height/2;pagePanX=dx-(dx-pagePanX)*value/pageZoom;pagePanY=dy-(dy-pagePanY)*value/pageZoom;}
pageZoom=value;if(value===1)pagePanX=pagePanY=0;renderPageZoom(instant);
}
function cancelThumbWork(){++thumbEpoch;cancelAnimationFrame(thumbFrame);thumbFrame=0;thumbTask?.cancel();}
// Only viewer-owned canvases are released here; cached case artwork and PDF previews stay warm.
function releaseViewCanvas(canvas){if(canvas.width)canvas.width=0;if(canvas.height)canvas.height=0;}
function removeViewCanvas(canvas){canvas.remove();releaseViewCanvas(canvas);}
function replaceViewCanvas(container,canvas=null){
const previous=Array.from(container.children);
if(canvas)container.replaceChildren(canvas);else container.replaceChildren();
for(const old of previous)if(old!==canvas&&old.tagName==='CANVAS')releaseViewCanvas(old);
}
function clearThumbs(){strip.replaceChildren();for(const canvas of thumbCanvases.values())releaseViewCanvas(canvas);thumbCanvases.clear();thumbFailed.clear();thumbButtons=[];thumbSelected=null;thumbFocus=null;}
function setupThumbs(){
clearThumbs();thumbActive=true;const fragment=document.createDocumentFragment();
for(let n=1;n<=pdf.numPages;n++){const button=document.createElement('button'),label=document.createElement('span');button.type='button';button.className='psn-case-thumb';button.dataset.page=String(n);button.title=pageLabel(n);button.setAttribute('aria-label',pageLabel(n));button.tabIndex=-1;label.className='psn-case-thumb-number';label.textContent=n===1?'Cover':String(n);button.append(label);fragment.append(button);thumbButtons.push(button);}
thumbFocus=document.createElement('span');thumbFocus.className='psn-case-thumb-focus';thumbFocus.setAttribute('aria-hidden','true');fragment.append(thumbFocus);strip.append(fragment);
}
function syncThumbFocus(){
if(!thumbFocus||!thumbSelected)return;
const first=thumbFocus.style.opacity!=='1';
const width=thumbSelected.offsetWidth+'px',height=thumbSelected.offsetHeight+'px';
const transform=`translate3d(${thumbSelected.offsetLeft}px, ${thumbSelected.offsetTop}px, 0px)`;
if(first)thumbFocus.style.transition='none';
if(thumbFocus.style.width!==width)thumbFocus.style.width=width;
if(thumbFocus.style.height!==height)thumbFocus.style.height=height;
if(thumbFocus.style.transform!==transform)thumbFocus.style.transform=transform;
if(first){thumbFocus.style.opacity='1';void thumbFocus.offsetWidth;thumbFocus.style.removeProperty('transition');}
}
function selectThumb(n){
const button=thumbButtons[n-1];if(!button||thumbSelected===button)return;
const focused=thumbSelected===document.activeElement;
if(thumbSelected){thumbSelected.classList.remove('is-active');thumbSelected.removeAttribute('aria-current');thumbSelected.tabIndex=-1;}
thumbSelected=button;button.classList.add('is-active');button.setAttribute('aria-current','page');button.tabIndex=0;
if(focused)button.focus({preventScroll:true});
syncThumbFocus();
const bounds=strip.getBoundingClientRect(),b=button.getBoundingClientRect();
strip.scrollTo({left:strip.scrollLeft+b.left+b.width/2-bounds.left-bounds.width/2,behavior:reducedMotion()?'instant':'smooth'});
}
function thumbWindowBounds(){
const width=strip.clientWidth;
if(!thumbButtons.length||!width)return null;
const first=thumbButtons[0],step=thumbButtons.length>1?thumbButtons[1].offsetLeft-first.offsetLeft:first.offsetWidth;
if(step<=0)return null;
const scroll=strip.scrollLeft,left=Math.max(0,Math.floor(scroll/step)-2)+1,right=Math.min(thumbButtons.length-1,Math.ceil((scroll+width)/step)+2)+1;
return {left,right};
}
function thumbWindowContains(bounds,n){
return !!bounds&&n>=bounds.left&&n<=bounds.right;
}
function nearestMissingThumb(bounds){
if(!bounds)return 0;
let nearest=0,distance=Infinity;
for(let n=bounds.left;n<=bounds.right;n++){
if(thumbCanvases.has(n)||thumbFailed.has(n))continue;
const nextDistance=Math.abs(n-pageNumber);
if(nextDistance<distance){nearest=n;distance=nextDistance;}
}
return nearest;
}
function scheduleThumbs(){if(!thumbActive||thumbRunning||thumbFrame||pageBusy||reader.hidden||!current())return;thumbFrame=requestAnimationFrame(()=>{thumbFrame=0;renderThumbs();});}
async function renderThumbs(){
if(thumbRunning||!thumbActive||pageBusy||reader.hidden||!current())return;
thumbRunning=true;const epoch=thumbEpoch,active=()=>thumbActive&&epoch===thumbEpoch&&!pageBusy&&!reader.hidden&&current();
try{
while(active()){
const nearby=thumbWindowBounds(),selected=thumbSelected?Number(thumbSelected.dataset.page):0;
for(const [n,canvas] of thumbCanvases){if(n!==selected&&!thumbWindowContains(nearby,n)){removeViewCanvas(canvas);thumbCanvases.delete(n);}}
const n=nearestMissingThumb(nearby);if(!n)break;
let canvas=null,task=null;
try{
const page=await pdf.getPage(n);if(!active())break;
const v=page.getViewport({scale:1}),view=page.getViewport({scale:Math.min(1,Math.min(172,Math.max(100,Math.ceil(86*Math.min(2,window.devicePixelRatio||1))))/Math.max(v.width,v.height))});
canvas=document.createElement('canvas');canvas.width=Math.max(1,Math.ceil(view.width));canvas.height=Math.max(1,Math.ceil(view.height));canvas.setAttribute('aria-hidden','true');
task=page.render({canvasContext:canvas.getContext('2d'),viewport:view});thumbTask=task;await task.promise;
if(active()&&thumbWindowContains(thumbWindowBounds(),n)){thumbButtons[n-1].prepend(canvas);thumbCanvases.set(n,canvas);canvas=null;}
}catch(_){if(active())thumbFailed.add(n);}
finally{if(thumbTask===task)thumbTask=null;if(canvas)releaseViewCanvas(canvas);}
}
}finally{thumbRunning=false;if(thumbActive&&epoch!==thumbEpoch)scheduleThumbs();}
}
strip.addEventListener('scroll',scheduleThumbs,{passive:true});
strip.addEventListener('wheel',e=>{if(Math.abs(e.deltaY)<=Math.abs(e.deltaX)||strip.scrollWidth<=strip.clientWidth||e.ctrlKey)return;const old=strip.scrollLeft;strip.scrollLeft+=e.deltaY;if(strip.scrollLeft!==old)e.preventDefault();},{passive:false});
strip.addEventListener('click',e=>{const button=e.target.closest('.psn-case-thumb');if(button)goPage(Number(button.dataset.page));});
strip.addEventListener('pointerover',e=>{const button=e.target.closest('.psn-case-thumb');if(button&&!button.contains(e.relatedTarget)&&typeof playUiHover==='function')playUiHover();});
function stopPageFlip(){if(pageFlip){const flip=pageFlip;pageFlip=null;flip.animation.cancel();flip.reveal?.cancel();removeViewCanvas(flip.canvas);}}
function stopReaderWork(){++readerSession;downloadManual.disabled=true;clearZoomHint();pageZoomIndicator.hide();pagePoints.clear();pageTouch=pagePinch=lastPageTap=null;paper.classList.remove('is-dragging');thumbActive=false;cancelThumbWork();++renderGeneration;renderTask?.cancel();renderTask=null;stopPageFlip();pageBusy=false;resizePending=false;readerObserver?.disconnect();readerObserver=null;cancelAnimationFrame(readerResize);readerResize=0;readerSize='';updatePageArrows();}
function finishPage(gen){if(gen!==renderGeneration)return;syncPageIndicators();pageBusy=false;updatePageArrows();if(resizePending&&!reader.hidden&&current()){resizePending=false;showPage();}else scheduleThumbs();}
async function showPage(direction=0){
if(!pdf||reader.hidden||!current()||pageBusy)return;
pageBusy=true;cancelThumbWork();
const gen=++renderGeneration,requestedPage=pageNumber,requestedZoom=pageZoom;
updatePageArrows();
const active=()=>current()&&!reader.hidden&&gen===renderGeneration;
let canvas=null;
try{
const page=await pdf.getPage(requestedPage);if(!active())return;
const v=page.getViewport({scale:1});
const fit=Math.max(.01,Math.min((paper.clientWidth-12)/v.width,(paper.clientHeight-12)/v.height));
const cssScale=fit,scale=Math.min(cssScale*Math.max(2,Math.min(3,window.devicePixelRatio||1)),1800/Math.max(v.width,v.height));
const view=page.getViewport({scale});canvas=document.createElement('canvas');
canvas.setAttribute('aria-label','Manual page '+requestedPage);canvas.width=Math.ceil(view.width);canvas.height=Math.ceil(view.height);
canvas.style.width=(v.width*cssScale)+'px';canvas.style.height=(v.height*cssScale)+'px';
const task=page.render({canvasContext:canvas.getContext('2d'),viewport:view});renderTask=task;await task.promise;
if(renderTask===task)renderTask=null;if(!active())return;
const old=sheet.firstElementChild;
let animate=direction&&old&&displayedPage!==requestedPage&&displayedZoom===1&&requestedZoom===1&&typeof old.animate==='function'&&!reducedMotion()&&!resizePending;
if(animate){
const oldWidth=parseFloat(old.style.width),oldHeight=parseFloat(old.style.height),newWidth=parseFloat(canvas.style.width),newHeight=parseFloat(canvas.style.height);
const differentSize=Math.abs(oldWidth-newWidth)>1||Math.abs(oldHeight-newHeight)>1;

old.classList.add('psn-case-page-flip');old.setAttribute('aria-hidden','true');old.style.transformOrigin=direction>0?'left center':'right center';
sheet.insertBefore(canvas,old);
const angle=direction>0?-92:92;
const timing={duration:390,easing:'cubic-bezier(.25,.65,.35,1)',fill:'both'};
// Keep both sheets independently centered; reveal a different page format without resizing either sheet.
let reveal=null,animation=null;
try{
reveal=differentSize?canvas.animate([{opacity:0,clipPath:'inset(0 50% 0 50%)'},{opacity:1,clipPath:'inset(0 0 0 0)'}],timing):null;
animation=old.animate([{transform:'perspective(1100px) rotateY(0deg)',opacity:1},{transform:`perspective(1100px) rotateY(${angle*.7}deg)`,opacity:1,offset:.7},{transform:`perspective(1100px) rotateY(${angle}deg)`,opacity:0}],timing);
const flip={canvas:old,animation,reveal};pageFlip=flip;
animation.finished.catch(()=>{}).finally(()=>{if(pageFlip===flip){pageFlip=null;removeViewCanvas(old);reveal?.cancel();finishPage(gen);}});
}catch(_){
// The new page is already rendered; finish without a flip if WAAPI fails.
pageFlip=null;animation?.cancel();reveal?.cancel();replaceViewCanvas(sheet,canvas);animate=false;
}
}else replaceViewCanvas(sheet,canvas);
displayedPage=requestedPage;displayedZoom=requestedZoom;
if(!animate)renderPageZoom(true);else{paper.classList.remove('is-zoomed');pageZoomIndicator.update(pageZoom,false);}
selectThumb(requestedPage);note.classList.remove('is-reader-error');note.textContent='Tap edges to turn · Double-click or Enter to zoom · Esc to return';
if(!animate)finishPage(gen);
}catch(_){if(active()){renderTask=null;stopPageFlip();pageNumber=displayedPage||1;pageZoom=displayedZoom;note.classList.add('is-reader-error');note.textContent='Could not render this page.';finishPage(gen);}}
finally{if(canvas&&canvas.parentNode!==sheet)releaseViewCanvas(canvas);}
}
function observeReader(){
if(typeof ResizeObserver!=='function')return;
readerSize=paper.clientWidth+'x'+paper.clientHeight;
readerObserver=new ResizeObserver(()=>{const size=paper.clientWidth+'x'+paper.clientHeight;if(reader.hidden||size===readerSize)return;readerSize=size;syncThumbFocus();scheduleThumbs();if(pageBusy){resizePending=true;return;}cancelAnimationFrame(readerResize);readerResize=requestAnimationFrame(()=>{readerResize=0;if(pageBusy)resizePending=true;else showPage();});});readerObserver.observe(paper);
}
const caseToggleInterval=700;
function openCase(value,inspectMedia=false){
if(!current()||viewTimer||value===opened||value&&!canOpenCase()||(!inspectMedia&&performance.now()-lastToggle<caseToggleInterval))return false;
lastToggle=performance.now();opened=value;stage.classList.toggle('is-open',value);q('.psn-case-inside').inert=!value;q('.psn-case-tray').inert=!value;
yaw=value?0:25;pitch=value?-4:-8;zoom=1;caseZoomIndicator.update(1,false);render();status();return true;
}
caseActions.addEventListener('click',e=>{
const button=e.target.closest('[data-case-action]');if(!button||button.disabled||!current()||viewTimer||!reader.hidden)return;
const action=button.dataset.caseAction;
if(action==='disc'){if(inspect.hidden)showDisc();else returnDisc();return;}
if(action==='manual'){showBook();return;}
if(!inspect.hidden)return;
if(action==='toggle'){if(!openCase(!opened))return;}
else if(action==='reset'){
if(opened){if(!openCase(false))return;}
else {yaw+=((25-yaw+180)%360+360)%360-180;pitch=-8;zoom=1;render();}
}
else {
if(opened&&!openCase(false))return;
const angle=action==='back'?180:action==='spine'?90:0;
yaw+=((angle-yaw+180)%360+360)%360-180;pitch=0;render();
}
stage.focus({preventScroll:true});if(typeof playUiClick==='function')playUiClick();
});
caseActions.addEventListener('pointerover',e=>{const button=e.target.closest('[data-case-action]');if(button&&!button.disabled&&!button.contains(e.relatedTarget)&&typeof playUiHover==='function')playUiHover();});
function enterView(element){element.classList.remove('psn-case-view-leave');element.classList.add('psn-case-view-enter');}
function viewCase(){
if(viewTimer||!current()||(!reader.hidden&&dialog.classList.contains('is-closing')))return;
if(!inspect.hidden){returnDisc();return;}
const leaving=!reader.hidden?reader:!inspect.hidden?inspect:null;if(!leaving)return;
stopReaderWork();reader.inert=true;readerFooter.inert=true;leaving.classList.remove('psn-case-view-enter');leaving.classList.add('psn-case-view-leave');
const finish=()=>{viewTimer=0;if(!current())return;reader.hidden=true;reader.inert=false;inspect.hidden=true;leaving.classList.remove('psn-case-view-leave');dialog.classList.remove('is-reading');normalFooter.inert=false;note.classList.remove('is-reader-error');stage.hidden=false;enterView(stage);replaceViewCanvas(sheet);clearThumbs();displayedPage=0;stage.focus({preventScroll:true});status();};
if(typeof playUiBack==='function')playUiBack();if(reducedMotion())finish();else viewTimer=setTimeout(finish,300);
}
function goPage(n){if(!pdf||reader.hidden||pageBusy||viewTimer||!current())return;const next=Math.max(1,Math.min(pdf.numPages,n));if(next!==pageNumber){const direction=Math.sign(next-pageNumber);pageNumber=next;pageZoom=1;pageZoomIndicator.update(1,false);pagePanX=pagePanY=0;lastPageTap=null;showPage(direction);}}
function turnPage(delta){goPage(pageNumber+delta);}
function zoomPage(x=null,y=null){setPageZoom(pageZoom>1?1:2,x,y);}
function requestClose(){
if(!dialog.open||dialog.classList.contains('is-closing'))return;
dialog.classList.add('is-closing');dialog.classList.remove('is-visible','is-case-intro');caseZoomIndicator.hide();stopReaderWork();cancelBookFlight();discFlight?.cancel();clearTimeout(viewTimer);viewTimer=0;
if(typeof playUiBack==='function')playUiBack();
if(reducedMotion())dialog.close();else closeTimer=setTimeout(()=>dialog.close(),300);
}
function closeCurrentView(){
if(!current())return;
if(bookOpening||bookFlight){
if(bookOpening)clearTimeout(viewTimer);
cancelBookFlight();viewTimer=0;reader.hidden=true;reader.inert=false;readerFooter.inert=true;replaceViewCanvas(sheet);displayedPage=0;downloadManual.disabled=false;
dialog.classList.remove('is-reading');stage.hidden=false;stage.inert=false;normalFooter.inert=false;stage.focus({preventScroll:true});status();
if(typeof playUiBack==='function')playUiBack();return;
}
if(!reader.hidden||!inspect.hidden)viewCase();else requestClose();
}
dialog.__psnRequestClose=closeCurrentView;
dialog.addEventListener('cancel',e=>{e.preventDefault();closeCurrentView();});
dialog.addEventListener('close',()=>{caseZoomIndicator.hide();cancelBookFlight();discFlight?.cancel();discFlight=null;clearTimeout(viewTimer);clearTimeout(closeTimer);window.removeEventListener('keydown',caseKeys,true);stopReaderWork();replaceViewCanvas(sheet);clearThumbs();replaceViewCanvas(mediaFront);entry.listeners.delete(sync);entry.pins=Math.max(0,entry.pins-1);if(!entry.pins)entry.cancelManual();dialog.remove();expireCase(entry.key,entry);trimCaseCache();},{once:true});
q('.sys-modal-close').addEventListener('click',e=>{e.stopPropagation();closeCurrentView();});
const downloadManual=q('.psn-case-download');
downloadManual.addEventListener('mouseenter',()=>{if(!downloadManual.disabled&&typeof playUiHover==='function')playUiHover();});
downloadManual.addEventListener('click',async e=>{
e.stopPropagation();
if(!current()||reader.hidden||viewTimer||!pdf||downloadManual.disabled)return;
const session=readerSession,documentPdf=pdf;
const active=()=>current()&&readerSession===session&&pdf===documentPdf&&!reader.hidden;
downloadManual.disabled=true;
if(typeof playUiClick==='function')playUiClick();
let url='',link;
try{
const bytes=await documentPdf.getData();
if(!active()||viewTimer)return;
const filename=(name.replace(/[\x00-\x1f\x7f<>:"/\\|?*]/g,' ').replace(/\s+/g,' ').trim().slice(0,120).replace(/[. ]+$/,'')||'Game')+' - Manual.pdf';
url=URL.createObjectURL(new Blob([bytes],{type:'application/pdf'}));
link=document.createElement('a');link.href=url;link.download=filename;link.hidden=true;dialog.append(link);link.click();
}catch(_){if(active()){note.classList.add('is-reader-error');note.textContent='Could not download the manual. Please try again.';}}
finally{link?.remove();if(url)setTimeout(()=>URL.revokeObjectURL(url),1200);if(active())downloadManual.disabled=false;}
});
dialog.addEventListener('click',event=>{
if(event.target===dialog)closeCurrentView();
else if(event.target.closest('.sys-modal-header')||event.target===note){if(bookOpening||bookFlight)closeCurrentView();else if(!reader.hidden||!inspect.hidden)viewCase();}
});
let bookFlight=null,bookOpening=false;
function cancelBookFlight(){
bookOpening=false;
const flight=bookFlight;bookFlight=null;
if(flight){flight.motion?.cancel();flight.fade?.cancel();}
dialog.classList.remove('is-book-flight');stage.classList.remove('is-book-flight');
}
function showBook(){
if(!current()||viewTimer||!manualReady()||!inspect.hidden||!reader.hidden)return;
if(!opened&&!openCase(true,true))return;
// Measure the actual booklet only after the lid has finished opening.
const remaining=reducedMotion()?0:Math.max(0,caseToggleInterval-(performance.now()-lastToggle));
if(remaining>0){
bookOpening=true;stage.inert=true;normalFooter.inert=true;
viewTimer=setTimeout(()=>{viewTimer=0;bookOpening=false;if(!current())return;stage.inert=false;normalFooter.inert=false;showBookFromOpenCase();},remaining);
return;
}
showBookFromOpenCase();
}
function showBookFromOpenCase(){
if(!current()||viewTimer||!opened||!manualReady()||!reader.hidden||!inspect.hidden)return;
clearZoomHint();caseZoomIndicator.hide();stage.classList.remove('psn-case-view-enter');
const seat=book.getBoundingClientRect(),source=entry.bookPreview||entry.bookCover;
// Use the already decoded cover as the moving sheet. No second PDF fetch.
const preview=document.createElement('canvas');preview.width=source.width;preview.height=source.height;
try{preview.getContext('2d').drawImage(source,0,0);}catch(_){preview.width=preview.height=0;}
preview.setAttribute('aria-label','Manual page 1');
++readerSession;pageNumber=1;pageZoom=1;displayedPage=1;displayedZoom=1;pagePanX=pagePanY=0;
paper.classList.remove('is-zoomed');zoomButton.hidden=pageInfo.hidden=true;pageZoomIndicator.update(1,false);
dialog.classList.add('is-reading');normalFooter.inert=true;readerFooter.inert=true;stage.inert=true;reader.inert=true;
downloadManual.disabled=true;reader.hidden=false;reader.classList.remove('psn-case-view-enter','psn-case-view-leave');note.classList.remove('is-reader-error');note.textContent='Loading booklet…';
const fitPreview=()=>{const size=entry.bookPageSize||source;const fit=Math.max(.01,Math.min((paper.clientWidth-12)/size.width,(paper.clientHeight-12)/size.height));preview.style.width=size.width*fit+'px';preview.style.height=size.height*fit+'px';};
fitPreview();if(preview.width&&preview.height)replaceViewCanvas(sheet,preview);else{replaceViewCanvas(sheet);displayedPage=0;}
const target=preview.getBoundingClientRect();
const finish=()=>{
if(!current())return;
stage.hidden=true;stage.inert=false;cancelBookFlight();viewTimer=0;reader.inert=false;readerFooter.inert=false;downloadManual.disabled=false;
fitPreview();setupThumbs();observeReader();showPage();paper.focus({preventScroll:true});
};
if(typeof playUiModal==='function')playUiModal();
if(reducedMotion()||!seat.width||!target.width||typeof preview.animate!=='function'||!preview.width){finish();return;}
// The cover starts at its projected seat, lifts clear of the clips and
// grows into the first page. The case fades behind it, not before it.
dialog.classList.add('is-book-flight');stage.classList.add('is-book-flight');
const dx=seat.left+seat.width/2-target.left-target.width/2,dy=seat.top+seat.height/2-target.top-target.height/2;
const sx=seat.width/target.width,sy=seat.height/target.height;
const pose=`translate3d(${dx}px,${dy}px,0) scale(${sx},${sy})`;
const lift=`translate3d(${dx*.84}px,${dy*.84-12}px,0) scale(${sx*1.10},${sy*1.10}) rotate(-3deg)`;
const timing={duration:620,easing:'cubic-bezier(.22,.75,.25,1)',fill:'both'};
const flight={motion:null,fade:null};bookFlight=flight;viewTimer=-1;
try{
flight.motion=preview.animate([{transform:pose,boxShadow:'2px 3px 4px #0006'},{transform:lift,offset:.25},{transform:'none',boxShadow:'0 3px 14px #0005'}],timing);
flight.fade=stage.animate([{opacity:1},{opacity:1,offset:.18},{opacity:0}],timing);
const settle=()=>{if(bookFlight===flight)finish();};
flight.motion.finished.then(settle,settle);
}catch(_){if(bookFlight===flight)finish();}
}
const mediaFlight=q('.psn-case-media-flight'),mediaModel=q('.psn-case-media-model'),mediaFront=q('.psn-case-media-front'),solidMedia=[31,62,142,61].includes(system);
let discFlight=null,discYaw=0,discPitch=0,discDrag=null,discSkipClick=false;
inspect.classList.toggle('is-solid-media',solidMedia);
function renderDisc(){mediaModel.style.transform=`rotateX(${discPitch}deg) rotateY(${discYaw}deg)`;mediaModel.style.setProperty('--disc-glint',`${Math.sin(discYaw*Math.PI/180)*65}%`);mediaModel.style.setProperty('--disc-hue',`${discYaw+discPitch}deg`);}
function flyDisc(seat,mode,finish){
const target=mediaFlight.getBoundingClientRect(),dx=seat.left+seat.width/2-target.left-target.width/2,dy=seat.top+seat.height/2-target.top-target.height/2;
if(reducedMotion()||typeof mediaFlight.animate!=='function'||!target.width||!seat.width){finish();return;}
const tray=new DOMMatrixReadOnly(getComputedStyle(model).transform);
const size=Math.hypot(tray.m11,tray.m12,tray.m13)||1;
const pose=new DOMMatrix([tray.m11/size,tray.m12/size,tray.m13/size,0,tray.m21/size,tray.m22/size,tray.m23/size,0,tray.m31/size,tray.m32/size,tray.m33/size,0,0,0,0,1]);
const projectedX=Math.max(.1,Math.hypot(pose.m11,pose.m21)),projectedY=Math.max(.1,Math.hypot(pose.m12,pose.m22));
const seatScale=Math.max(.1,solidMedia?Math.min(seat.width/(target.width*projectedX),seat.height/(target.height*projectedY)):(seat.width/(target.width*projectedX)+seat.height/(target.height*projectedY))/2);
const seatTransform=`translate3d(${dx}px,${dy}px,0) scale(${seatScale}) rotateZ(0deg)`;
const centerTransform='translate3d(0,0,0) scale(1) rotateZ(0deg)';
const returning=mode==='back',spin=solidMedia?0:360;
const frames=returning
? [{transform:centerTransform},{transform:`translate3d(${dx}px,${dy}px,0) scale(${seatScale}) rotateZ(${-spin}deg)`}]
:[{transform:seatTransform},{transform:`translate3d(0,0,0) scale(1) rotateZ(${spin}deg)`}];
const timing={duration:returning?540:650,easing:'cubic-bezier(.22,.75,.25,1)',fill:'both'};
const orientation=returning?getComputedStyle(mediaModel).transform:pose.toString();
let poseAnimation=null,animation=null;
try{
poseAnimation=mediaModel.animate([{transform:orientation},{transform:returning?pose.toString():'matrix3d(1,0,0,0,0,1,0,0,0,0,1,0,0,0,0,1)'}],timing);
animation=mediaFlight.animate(frames,timing);discFlight=animation;viewTimer=-1;
const settle=()=>{if(discFlight===animation){discFlight=null;viewTimer=0;if(current())finish();}};
animation.finished.then(settle,settle).finally(()=>{poseAnimation.cancel();animation.cancel();});
}catch(_){poseAnimation?.cancel();animation?.cancel();discFlight=null;viewTimer=0;if(current())finish();}
}
function showDisc(){
if(!current()||viewTimer||!discUrl||!inspect.hidden||!reader.hidden)return;
if(!opened&&!openCase(true,true))return;
// Let the lid, tray position and model finish moving before measuring the disc seat.
// Reuse the existing view lock and its close-time cleanup; no extra media requests.
const remaining=reducedMotion()?0:Math.max(0,caseToggleInterval-(performance.now()-lastToggle));
if(remaining>0){
stage.inert=true;
viewTimer=setTimeout(()=>{viewTimer=0;stage.inert=false;showDiscFromOpenCase();},remaining);
return;
}
showDiscFromOpenCase();
}
function showDiscFromOpenCase(){
if(!current()||viewTimer||!opened||!discUrl||!inspect.hidden||!reader.hidden)return;
const source=entry.faces.get('disc')?.image;if(!source)return;
const seat=disc.getBoundingClientRect(),canvas=document.createElement('canvas');canvas.width=source.naturalWidth||source.width;canvas.height=source.naturalHeight||source.height;
try{canvas.getContext('2d').drawImage(source,0,0,canvas.width,canvas.height);}catch(_){return;}
canvas.setAttribute('aria-label','Original game media');replaceViewCanvas(mediaFront,canvas);
discYaw=0;discPitch=0;renderDisc();caseZoomIndicator.hide();stage.classList.remove('psn-case-view-enter');stage.classList.add('is-inspecting');stage.inert=true;inspect.hidden=false;syncCaseActions();inspect.focus({preventScroll:true});
note.textContent=solidMedia?'Tap to put it back':'Drag to rotate the disc · Tap to put it back';flyDisc(seat,'out',()=>{});if(typeof playUiModal==='function')playUiModal();
}
function returnDisc(){
if(!current()||viewTimer||inspect.hidden)return;
const finish=()=>{discYaw=0;discPitch=0;renderDisc();inspect.hidden=true;replaceViewCanvas(mediaFront);stage.classList.remove('is-inspecting');stage.inert=false;stage.focus({preventScroll:true});status();};
if(typeof playUiBack==='function')playUiBack();flyDisc(disc.getBoundingClientRect(),'back',finish);
}
book.addEventListener('click',showBook);disc.addEventListener('click',showDisc);
inspect.tabIndex=0;inspect.setAttribute('aria-label','Inspect media. Drag or use arrow keys to rotate. Enter to return.');
inspect.addEventListener('pointerdown',e=>{if(!e.isPrimary||e.button!==0)return;discSkipClick=false;if(solidMedia||viewTimer)return;discDrag={id:e.pointerId,x:e.clientX,y:e.clientY,sx:e.clientX,sy:e.clientY,moved:false};});
inspect.addEventListener('pointermove',e=>{if(discDrag?.id!==e.pointerId)return;if(!discDrag.moved&&Math.hypot(e.clientX-discDrag.sx,e.clientY-discDrag.sy)<5)return;if(!discDrag.moved){discDrag.moved=true;inspect.classList.add('is-dragging');inspect.setPointerCapture(e.pointerId);}discYaw=(discYaw+(e.clientX-discDrag.x)*.8)%360;discPitch=Math.max(-55,Math.min(55,discPitch-(e.clientY-discDrag.y)*.6));discDrag.x=e.clientX;discDrag.y=e.clientY;renderDisc();});
function stopDiscDrag(){if(discDrag?.moved)discSkipClick=true;discDrag=null;inspect.classList.remove('is-dragging');}
inspect.addEventListener('pointerup',stopDiscDrag);inspect.addEventListener('pointercancel',stopDiscDrag);inspect.addEventListener('lostpointercapture',e=>{if(e.target===inspect&&discDrag?.id===e.pointerId)stopDiscDrag();});
inspect.addEventListener('click',()=>{if(discSkipClick){discSkipClick=false;return;}viewCase();});
inspect.addEventListener('keydown',e=>{if(e.key==='Enter'||e.key===' '){e.preventDefault();if(!e.repeat)viewCase();}});
prevPage.addEventListener('click',()=>turnPage(-1));nextPage.addEventListener('click',()=>turnPage(1));for(const button of [prevPage,nextPage])button.addEventListener('mouseenter',()=>{if(!button.disabled&&!pageBusy&&typeof playUiArrow==='function')playUiArrow();});zoomButton.addEventListener('click',e=>{e.stopPropagation();if(pageZoom<=1.001||pageBusy||viewTimer)return;setPageZoom(1);if(typeof playUiClick==='function')playUiClick();});caseZoomButton.addEventListener('click',e=>{e.stopPropagation();if(!current()||viewTimer||stage.hidden||Math.abs(zoom-1)<=.001)return;zoom=1;render();if(typeof playUiClick==='function')playUiClick();});caseZoomButton.addEventListener('mouseenter',()=>{if(typeof playUiHover==='function')playUiHover();});zoomButton.addEventListener('mouseenter',()=>{if(!pageBusy&&typeof playUiHover==='function')playUiHover();});
let pageTouch=null,skipPageClick=false,pagePinch=null,lastPageTap=null;
const pagePoints=new Map();
paper.addEventListener('pointerdown',e=>{
if(e.target.closest('.psn-image-zoom-level')||e.button!==0||pageBusy||viewTimer)return;
if(!pagePoints.size)skipPageClick=false;
pagePoints.set(e.pointerId,{x:e.clientX,y:e.clientY});
if(pagePoints.size===2){const [a,b]=pagePoints.values(),r=paper.getBoundingClientRect(),x=(a.x+b.x)/2-r.left-r.width/2,y=(a.y+b.y)/2-r.top-r.height/2;pagePinch={distance:Math.max(1,Math.hypot(a.x-b.x,a.y-b.y)),zoom:pageZoom,x:(x-pagePanX)/pageZoom,y:(y-pagePanY)/pageZoom};pageTouch=null;skipPageClick=true;paper.classList.add('is-dragging');}
else if(pagePoints.size===1)pageTouch={id:e.pointerId,x:e.clientX,y:e.clientY,panX:pagePanX,panY:pagePanY,moved:false};
try{paper.setPointerCapture(e.pointerId);}catch(_){}
});
paper.addEventListener('pointermove',e=>{
if(!pagePoints.has(e.pointerId)||pageBusy||viewTimer)return;
pagePoints.set(e.pointerId,{x:e.clientX,y:e.clientY});
if(pagePinch&&pagePoints.size===2){const [a,b]=pagePoints.values(),r=paper.getBoundingClientRect();pageZoom=Math.max(1,Math.min(4,Math.round(pagePinch.zoom*Math.hypot(a.x-b.x,a.y-b.y)/pagePinch.distance*100)/100));pagePanX=(a.x+b.x)/2-r.left-r.width/2-pagePinch.x*pageZoom;pagePanY=(a.y+b.y)/2-r.top-r.height/2-pagePinch.y*pageZoom;renderPageZoom(true);return;}
if(pageTouch?.id!==e.pointerId)return;const dx=e.clientX-pageTouch.x,dy=e.clientY-pageTouch.y;if(Math.hypot(dx,dy)>5)pageTouch.moved=true;
if(pageZoom>1&&pageTouch.moved){skipPageClick=true;paper.classList.add('is-dragging');pagePanX=pageTouch.panX+dx;pagePanY=pageTouch.panY+dy;renderPageZoom(true);}
});
function endPagePointer(e,cancel=false){
if(!pagePoints.delete(e.pointerId))return;
if(pagePinch){if(!pagePoints.size){pagePinch=null;paper.classList.remove('is-dragging');}return;}
const touch=pageTouch;pageTouch=null;paper.classList.remove('is-dragging');if(!touch||cancel){skipPageClick=true;return;}
const dx=e.clientX-touch.x,dy=e.clientY-touch.y;
if(touch.moved||Math.hypot(dx,dy)>12){skipPageClick=true;if(pageZoom===1&&Math.abs(dx)>45&&Math.abs(dx)>Math.abs(dy))turnPage(dx<0?1:-1);return;}
if(e.pointerType==='touch'){const now=performance.now();if(lastPageTap&&now-lastPageTap.time<320&&Math.hypot(e.clientX-lastPageTap.x,e.clientY-lastPageTap.y)<28){lastPageTap=null;skipPageClick=true;zoomPage(e.clientX,e.clientY);}else lastPageTap={time:now,x:e.clientX,y:e.clientY};}
}
paper.addEventListener('pointerup',e=>endPagePointer(e));paper.addEventListener('pointercancel',e=>endPagePointer(e,true));paper.addEventListener('lostpointercapture',e=>{if(e.target===paper)endPagePointer(e,true);});
paper.addEventListener('click',e=>{if(e.target.closest('.psn-image-zoom-level')||skipPageClick||pageZoom>1)return;const r=paper.getBoundingClientRect(),x=(e.clientX-r.left)/r.width;if(x<.32)turnPage(-1);else if(x>.68)turnPage(1);});
paper.addEventListener('dblclick',e=>{if(e.pointerType==='touch'||e.sourceCapabilities?.firesTouchEvents||e.target.closest('.psn-image-zoom-level'))return;const r=paper.getBoundingClientRect(),x=(e.clientX-r.left)/r.width;if(pageZoom>1||(x>=.32&&x<=.68))zoomPage(e.clientX,e.clientY);});
paper.addEventListener('wheel',e=>{e.preventDefault();if(pageBusy||viewTimer)return;hintZoom(paper,e.deltaY<0);setPageZoom(pageZoom+(e.deltaY<0?.25:-.25),e.clientX,e.clientY);},{passive:false});
const touchPoints=new Map();let pinch=null,skipCaseClick=false;
stage.addEventListener('pointerdown',e=>{if(e.target.closest('.psn-image-zoom-level'))return;if(e.isPrimary&&!touchPoints.size)skipCaseClick=false;if(e.pointerType==='touch'){touchPoints.set(e.pointerId,{x:e.clientX,y:e.clientY});if(touchPoints.size===2){const [a,b]=touchPoints.values();pinch={distance:Math.max(1,Math.hypot(a.x-b.x,a.y-b.y)),zoom};drag=null;skipCaseClick=true;stage.classList.remove('is-dragging');}if(pinch)return;}if(!e.isPrimary||e.button!==0)return;drag={id:e.pointerId,x:e.clientX,y:e.clientY,startX:e.clientX,startY:e.clientY,target:e.target,moved:false};});
stage.addEventListener('pointermove',e=>{if(touchPoints.has(e.pointerId)){touchPoints.set(e.pointerId,{x:e.clientX,y:e.clientY});if(pinch&&touchPoints.size===2){const [a,b]=touchPoints.values();zoom=Math.max(.65,Math.min(opened?1.15:1.55,pinch.zoom*Math.hypot(a.x-b.x,a.y-b.y)/pinch.distance));render();return;}}if(drag?.id!==e.pointerId)return;if(!drag.moved&&Math.hypot(e.clientX-drag.startX,e.clientY-drag.startY)<5)return;if(!drag.moved){drag.moved=true;skipCaseClick=true;stage.classList.add('is-dragging');stage.setPointerCapture(e.pointerId);}yaw=(yaw+(e.clientX-drag.x)*.65)%360;if(opened)yaw=Math.max(-48,Math.min(48,yaw));pitch=Math.max(-45,Math.min(45,pitch-(e.clientY-drag.y)*.45));drag.x=e.clientX;drag.y=e.clientY;render();});
stage.addEventListener('pointerup',e=>{touchPoints.delete(e.pointerId);if(pinch){if(!touchPoints.size)pinch=null;return;}if(drag?.id!==e.pointerId)return;const state=drag;drag=null;stage.classList.remove('is-dragging');if(state.moved||state.target.closest('button'))return;if(state.target.closest(opened?'.psn-case-inside,.psn-case-tray':'.psn-case-front'))openCase(!opened);});
const cancelDrag=e=>{touchPoints.delete(e.pointerId);if(!touchPoints.size)pinch=null;if(drag?.id===e.pointerId){drag=null;skipCaseClick=true;stage.classList.remove('is-dragging');}};stage.addEventListener('pointercancel',cancelDrag);stage.addEventListener('lostpointercapture',e=>{if(e.target===stage)cancelDrag(e);});
stage.addEventListener('click',e=>{if(skipCaseClick&&e.detail>0){e.preventDefault();e.stopImmediatePropagation();}},true);
stage.addEventListener('wheel',e=>{e.preventDefault();if(viewTimer)return;hintZoom(stage,e.deltaY<0);zoom=Math.max(.65,Math.min(opened?1.15:1.55,zoom-e.deltaY*.001));render();},{passive:false});
function caseKeys(e){
if(!dialog.open||e.isComposing||e.ctrlKey||e.metaKey||e.altKey)return;
const consume=()=>{e.preventDefault();e.stopImmediatePropagation();};
if(e.key==='Escape'){consume();if(e.repeat||dialog.classList.contains('is-closing'))return;closeCurrentView();return;}
if(dialog.classList.contains('is-closing')){if(['Enter',' ','ArrowLeft','ArrowRight','ArrowUp','ArrowDown'].includes(e.key))consume();return;}
if(viewTimer&&inspect.hidden&&['Enter',' ','ArrowLeft','ArrowRight','ArrowUp','ArrowDown','PageUp','PageDown','Home','End','+','=','-','0'].includes(e.key)&&!e.target.closest?.('.sys-modal-close')){consume();return;}
if(!inspect.hidden&&['ArrowLeft','ArrowRight','ArrowUp','ArrowDown'].includes(e.key)){consume();if(!solidMedia&&!viewTimer){if(e.key==='ArrowLeft')discYaw-=25;if(e.key==='ArrowRight')discYaw+=25;if(e.key==='ArrowUp')discPitch=Math.max(-55,discPitch-15);if(e.key==='ArrowDown')discPitch=Math.min(55,discPitch+15);renderDisc();}return;}
if(!reader.hidden&&['ArrowLeft','ArrowRight','PageUp','PageDown','Home','End'].includes(e.key)){consume();if(!e.repeat){if(e.key==='Home')goPage(1);else if(e.key==='End')goPage(pdf?.numPages||1);else turnPage(['ArrowLeft','PageUp'].includes(e.key)?-1:1);}return;}
if(!reader.hidden&&['Enter',' '].includes(e.key)&&!e.target.closest?.('button')){consume();if(!e.repeat)zoomPage();return;}
if(['+','=','-','0'].includes(e.key)&&!e.target.closest?.('input,textarea')&&inspect.hidden){consume();if(!reader.hidden)setPageZoom(e.key==='0'?1:pageZoom+(e.key==='-'?-.25:.25));else{zoom=e.key==='0'?1:Math.max(.65,Math.min(opened?1.15:1.55,zoom+(e.key==='-'?-.1:.1)));render();}return;}
if(e.target!==stage)return;
if(e.key==='Enter'||e.key===' '){consume();if(!e.repeat)openCase(!opened);return;}
if(!['ArrowLeft','ArrowRight','ArrowUp','ArrowDown'].includes(e.key))return;consume();if(e.key==='ArrowLeft')yaw-=15;if(e.key==='ArrowRight')yaw+=15;if(opened)yaw=Math.max(-48,Math.min(48,yaw));if(e.key==='ArrowUp')pitch=Math.max(-45,pitch-10);if(e.key==='ArrowDown')pitch=Math.min(45,pitch+10);render();
}
dialog.addEventListener('keydown',e=>e.stopPropagation());
document.body.append(dialog);dialog.showModal();window.addEventListener('keydown',caseKeys,true);q('.psn-case-inside').inert=true;q('.psn-case-tray').inert=true;entry.listeners.add(sync);sync();render();stage.focus({preventScroll:true});
const position=q('.psn-case-position');
position.addEventListener('animationend',e=>{if(e.target===position&&e.animationName==='psnCaseIntro')dialog.classList.remove('is-case-intro');});
const stopIntro=()=>dialog.classList.remove('is-case-intro');
dialog.addEventListener('pointerdown',stopIntro,true);dialog.addEventListener('wheel',stopIntro,{capture:true,passive:true});dialog.addEventListener('keydown',stopIntro,true);
void q('.psn-case-panel').offsetWidth;dialog.classList.add('is-visible');if(!reducedMotion())dialog.classList.add('is-case-intro');if(typeof playUiModal==='function')playUiModal();
};
const warmImages = new Map();
// Keep in-flight resolutions addressable even when several other games are opened.
// The six-entry LRU limit applies to settled results, not ongoing requests.
function trimWarmFanart(){
let settled=0;
for(const entry of warmImages.values())if(!entry.inFlight)settled++;
for(const [key,entry] of warmImages){
if(settled<=6)break;
if(!entry.inFlight){warmImages.delete(key);settled--;}
}
}
const imageKey = (name,system,isPort,isMinis=false,titleId='') => (isPort?'port':isMinis?'minis':system)+':'+(serialFor(titleId,isPort)||normalize(name));
const bingFanart = new Map();
const fanartPlatforms = {59:'PS3',58:'PS2',57:'PS1',61:'PSP',62:'PS Vita',60:'PS4',31:'PC Engine',142:'Neo Geo'};
function loadFanartCandidate(url,validate,readPixels=false,timeoutMs=4500,signal=null,priority='low') {
return new Promise(resolve=>{
if(signal?.aborted){resolve(null);return;}
const image=new Image();
image.decoding='async';
image.fetchPriority=priority;
if(readPixels)image.crossOrigin='anonymous';
let settled=false;
const finish=ok=>{
if(settled)return;
settled=true;
clearTimeout(timeout);signal?.removeEventListener('abort',onAbort);
image.onload=image.onerror=null;
if(!ok)image.removeAttribute('src');
resolve(ok?{url,image}:null);
};
const timeout=setTimeout(()=>finish(false),Math.max(1,timeoutMs));
image.onload=()=>{try{finish(validate(image)&&(typeof window.psnMediaUrlIsCurrent!=='function'||window.psnMediaUrlIsCurrent(url)));}catch(_){finish(false);}};
image.onerror=()=>finish(false);
const onAbort=()=>finish(false);signal?.addEventListener('abort',onAbort,{once:true});
image.src=url;
});
}
function isUsableBingFanart(image) {
const w=image.naturalWidth,h=image.naturalHeight;
if(w<320||h<180||w/h<1.45||w/h>2.5||w*h>1920*1080)return false;
const canvas=document.createElement('canvas');
canvas.width=96;canvas.height=54;
const ctx=canvas.getContext('2d',{willReadFrequently:true});
if(!ctx)return false;
ctx.drawImage(image,0,0,96,54);
const pixels=ctx.getImageData(0,0,96,54).data;
// Reject broad uniform margins, including covers padded by the thumbnail service.
const margin=(vertical,reverse)=>{
const depth=vertical?96:54,length=vertical?54:96;
const offset=(line,point)=>{
const edge=reverse?depth-1-line:line;
return (vertical?point*96+edge:edge*96+point)*4;
};
const ref=offset(0,Math.floor(length/2));
let count=0;
for(let line=0;line<Math.ceil(depth*.15);line++){
let similar=0;
for(let point=0;point<length;point++){
const i=offset(line,point);
if(pixels[i+3]<24&&pixels[ref+3]<24||
Math.abs(pixels[i]-pixels[ref])<=18&&Math.abs(pixels[i+1]-pixels[ref+1])<=18&&
Math.abs(pixels[i+2]-pixels[ref+2])<=18&&Math.abs(pixels[i+3]-pixels[ref+3])<=24)similar++;
}
if(similar<length*.90)break;
count++;
}
return count/depth;
};
const left=margin(true,false);
if(left>=.15)return false;
const right=margin(true,true);
if(right>=.15||(left>=.08&&right>=.08))return false;
const top=margin(false,false);
if(top>=.15)return false;
const bottom=margin(false,true);
return bottom<.15&&!(top>=.08&&bottom>=.08);
}
const isUsableScreenshot=image=>image.naturalWidth>=240&&image.naturalHeight>=160&&image.naturalWidth/image.naturalHeight>=1.15;
// Native retro screenshots may be smaller than modern screenshots (e.g. 256x224).
const isUsableRetroScreenshot=image=>image.naturalWidth>=160&&image.naturalHeight>=120&&image.naturalWidth/image.naturalHeight>=1.1;
const screenshotValidator=system=>[57,58,61,31,142].includes(system)
? isUsableRetroScreenshot:isUsableScreenshot;
// Regions, the modal and a quick reopen can request the same screenshot concurrently.
// Share only the in-flight probe, without keeping a second cache of decoded images.
const screenshotFanartProbes=new Map();
function probeScreenshotFanart(url,validate){
const key=(validate===isUsableRetroScreenshot?'retro:':'standard:')+url;
const previous=screenshotFanartProbes.get(key);
if(previous)return previous;
if(screenshotFanartProbes.size>=8)return Promise.resolve(null);
const promise=loadFanartCandidate(url,validate,false,4500,null,'high')
.finally(()=>{if(screenshotFanartProbes.get(key)===promise)screenshotFanartProbes.delete(key);});
screenshotFanartProbes.set(key,promise);
return promise;
}
function firstUniqueMediaUrls(urls,limit) {
const unique=[];
for(const url of urls){
if(!url||unique.includes(url))continue;
unique.push(url);
if(unique.length===limit)break;
}
return unique;
}
async function warmScreenshotFanart(urls,validate=isUsableScreenshot,stillNeeded=null) {
if(document.hidden||(stillNeeded&&!stillNeeded()))return null;
for(const url of firstUniqueMediaUrls(urls,2)){
if(document.hidden||(stillNeeded&&!stillNeeded()))return null;
const result=await probeScreenshotFanart(url,validate);
if(result)return result;
}
return null;
}
function warmBingFanart(name,system,isPort,isMinis) {
if(document.hidden)return Promise.resolve(null);
const title=cleanName(name);
const platform=isMinis?'PlayStation Minis':isPort?'':fanartPlatforms[system]||'';
const key=JSON.stringify([normalize(title),platform]);
const now=Date.now();
const previous=bingFanart.get(key);
if(previous&&previous.until>now)return previous.promise;
if(previous)bingFanart.delete(key);
if(bingFanart.size>=12){
for(const [oldKey,oldEntry] of bingFanart){
if(!oldEntry.pending){bingFanart.delete(oldKey);break;}
}
if(bingFanart.size>=12)return Promise.resolve(null);
}
const query=[title,platform,'game wallpaper background'].filter(Boolean).join(' ');
const base='https://tse4.mm.bing.net/th?q='+encodeURIComponent(query);
const entry={pending:true,until:Infinity,promise:null};
entry.promise=(async()=>{
for(const size of ['1280&h=720','960&h=540','640&h=360']){
if(document.hidden)break;
const result=await loadFanartCandidate(base+'&w='+size,isUsableBingFanart,true,4500,null,'high');
if(result)return result;
}
return null;
})().catch(()=>null).then(result=>{
entry.pending=false;
entry.until=Date.now()+(result?12*60*60*1000:document.hidden?0:60000);
return result;
});
bingFanart.set(key,entry);
return entry.promise;
}
function isReadyFanart(entry,now=Date.now()) {
return entry?.status==='ready'&&entry.until>now&&!!entry.image?.complete&&
entry.image.naturalWidth>0&&(entry.image.currentSrc||entry.image.src)===entry.url&&
(typeof window.psnMediaUrlIsCurrent!=='function'||window.psnMediaUrlIsCurrent(entry.url,now));
}
function warmFanart(name,system,isPort=false,isMinis=false,titleId='') {
const key=imageKey(name,system,isPort,isMinis,titleId),now=Date.now();
const previous=warmImages.get(key);
if(previous&&(previous.inFlight||previous.until>now&&(previous.status!=='ready'||isReadyFanart(previous,now)))){
warmImages.delete(key);warmImages.set(key,previous);return previous.promise;
}
if(document.hidden)return Promise.resolve(null);
if(previous)warmImages.delete(key);
let active=0;
for(const value of warmImages.values())if(value.inFlight)active++;
// Bound rapid open/close churn while retaining the existing work for quick reopens.
if(active>=12)return Promise.resolve(null);
const entry={status:'pending',inFlight:true,until:now+12*60*1000,url:'',image:null,promise:null,screenshotUrls:[],earlyFallback:null};
// A local catalog match does not depend on ScreenScraper or the metadata pipeline.
entry.earlyFallback=(!isPort && titleId && [57,58,61].includes(system))
? Promise.resolve().then(()=>window.psnPdcLookup(titleId,system)).then(retro=>
entry.galleryHit||warmScreenshotFanart(retro?.screenshots||[],screenshotValidator(system)))
.then(hit=>{if(hit&&entry.status!=='ready'&&!entry.galleryHit)entry.galleryHit=hit;return hit;}).catch(()=>null)
:Promise.resolve(null);
const load=(url,allowRenew)=>new Promise(resolve=>{
const image=new Image();
image.decoding='async';
image.fetchPriority='high';
entry.image=image;entry.url=url;entry.status='loading';
let settled=false;
const finish=value=>{if(settled)return;settled=true;clearTimeout(timer);image.onload=image.onerror=null;if(!value)image.removeAttribute('src');resolve(value);};
const timer=setTimeout(()=>finish(null),4500);
image.onload=()=>{
const complete=()=>{
if(settled)return;
if(!image.naturalWidth||(typeof window.psnMediaUrlIsCurrent==='function'&&!window.psnMediaUrlIsCurrent(url))){finish(null);return;}
entry.status='ready';entry.source='background';entry.galleryHit=null;entry.until=Infinity;finish(url);
};
if(typeof image.decode==='function')image.decode().then(complete,complete);else complete();
};
image.onerror=async()=>{
if(allowRenew) {
const fresh=await artworkWithin(()=>getAssets(name,system,isPort,true,isMinis,titleId,false,'high'),Date.now()+2500);
if(settled)return;
const art=(fresh?.extras?.images||[]).find(item=>item.kind==='background'&&validImg(item.url));
const next=validImg(art?.url);
if(next && next!==url) {settled=true;clearTimeout(timer);image.onload=image.onerror=null;resolve(load(next,false));return;}
}
finish(null);
};
image.src=url;
});
entry.promise=getAssets(name,system,isPort,false,isMinis,titleId,false,'high').then(async data=>{
const images=data?.extras?.images||[];
const shots=images.filter(item=>item.kind==='screenshot');
entry.screenshotUrls=[...shots.filter(item=>item.type==='ss'),...shots.filter(item=>item.type!=='ss')].map(item=>validImg(item.url)).filter(Boolean);
const art=images.find(item=>item.kind==='background'&&validImg(item.url));
const url=validImg(art?.url);
if(url){const loaded=await load(url,true);if(loaded)return loaded;}
const absent=!!url||data?.ok===true&&!data.partial&&!data.retry&&
(data.found===false||(data.extras?.artworkChecked===true&&Array.isArray(data.extras.images)&&!images.some(item=>item.kind==='background')));
const acceptGallery=()=>{
const hit=entry.galleryHit;
if(!hit)return null;
if(!hit.image?.complete||!hit.image.naturalWidth||(hit.image.currentSrc||hit.image.src)!==hit.url||(typeof window.psnMediaUrlIsCurrent==='function'&&!window.psnMediaUrlIsCurrent(hit.url))){entry.galleryHit=null;return null;}
entry.image=hit.image;entry.url=hit.url;entry.status='ready';entry.source='gallery';entry.until=Date.now()+15*60*1000;
entry.galleryHit=null;
return entry.url;
};
if(entry.galleryHit){const gallery=acceptGallery();if(gallery)return gallery;}
if(!document.hidden){
entry.status='loading';
const deadline=Date.now()+8000;
const art=!isPort&&!isMinis?await artworkWithin(()=>launchBoxArt(name,system),Math.min(deadline,Date.now()+2500)):null;
let chosen=art?.background&&artworkTimeLeft(deadline)?await loadFanartCandidate(art.background,isUsableScreenshot,false,Math.min(2500,artworkTimeLeft(deadline)),null,'high'):null;
if(!chosen&&!isPort&&artworkTimeLeft(deadline)){
chosen=await artworkWithin(()=>entry.earlyFallback,deadline);
}
if(!chosen&&!isPort&&!isMinis&&!document.hidden){
const urls=await artworkWithin(()=>externalArtwork(name,system,'hero'),deadline,[]);
for(const candidate of urls){if(document.hidden||!artworkTimeLeft(deadline))break;chosen=await loadFanartCandidate(candidate,isUsableScreenshot,false,Math.min(2500,artworkTimeLeft(deadline)),null,'high');if(chosen)break;}
if(!chosen&&urls.length&&!document.hidden&&artworkTimeLeft(deadline)){
const fresh=await artworkWithin(()=>externalArtwork(name,system,'hero','','',true),deadline,[]);
for(const candidate of fresh.filter(url=>!urls.includes(url))){if(document.hidden||!artworkTimeLeft(deadline))break;chosen=await loadFanartCandidate(candidate,isUsableScreenshot,false,Math.min(2500,artworkTimeLeft(deadline)),null,'high');if(chosen)break;}
}
}
if(!chosen&&entry.galleryHit){const gallery=acceptGallery();if(gallery)return gallery;}
if(!chosen)chosen=await warmBingFanart(name,system,isPort,isMinis);
if(!chosen&&entry.galleryHit){const gallery=acceptGallery();if(gallery)return gallery;}
if(chosen){
entry.image=chosen.image;entry.url=chosen.url;entry.status='ready';entry.source='fallback';entry.until=Date.now()+(absent?12*60*60*1000:300000);
return entry.url;
}
}
entry.image=null;entry.url='';
entry.status=absent&&!document.hidden?'absent':'failed';entry.until=Date.now()+(document.hidden?0:absent?60000:15000);return null;
}).catch(()=>{entry.status='failed';entry.image=null;entry.url='';entry.until=Date.now()+(document.hidden?0:15000);return null;}).finally(()=>{
entry.inFlight=false;
// Completion refreshes LRU only for the original, still-owned entry.
if(warmImages.get(key)===entry){warmImages.delete(key);warmImages.set(key,entry);}
trimWarmFanart();
});
warmImages.set(key,entry);
trimWarmFanart();
return entry.promise;
}
let regionFanartPriority = null;
function fanartPriorityGate(entry) {
if(!entry||!['pending','loading'].includes(entry.status))return null;
if(!entry.priorityGate){
let timer;
entry.priorityGate=Promise.race([
Promise.resolve(entry.promise).catch(()=>null),
new Promise(resolve=>{timer=setTimeout(resolve,1500);})
]).finally(()=>clearTimeout(timer));
}
return entry.priorityGate;
}
function beginFanartPriority(game,category='games') {
game=window.psnUpdateMediaGame(game,category);
const cat=String(category||'').toLowerCase();
if(document.hidden||!game||!['games','prototypes','ports','updates'].includes(cat))return null;
const isPort=cat==='ports';
const consoleTag=String(game.cTag||game.console||'').toLowerCase().replace(/[^a-z0-9]/g,'');
const system=platformIds[consoleTag]||(isPort?59:0);
const name=String(game.cleanName||game.name||game.title||'').trim();
if(!system||normalize(name).length<3)return null;
const serial=gameSerial(game,isPort),key=imageKey(name,system,isPort,consoleTag==='minis',serial);
warmFanart(name,system,isPort,consoleTag==='minis',serial);
return {key,gate:fanartPriorityGate(warmImages.get(key))};
}
window.__psnStartFanartPriority = (game,category) => beginFanartPriority(game,category)?.gate || null;
window.__psnPrefetchRegionsFanart = function(game,category='games') {
const priority=beginFanartPriority(game,category);
if(!priority)return null;
if(regionFanartPriority?.key===priority.key&&regionFanartPriority.gate===priority.gate)return priority.gate;
regionFanartPriority=priority;
const startCase=()=>{if(regionFanartPriority===priority&&!document.hidden)prefetchGameCase(game,String(category||'').toLowerCase());};
if(priority.gate)priority.gate.then(startCase);else startCase();
return priority.gate;
};
window.__psnAfterRegionsFanart = function(game,category,job) {
const priority=beginFanartPriority(game,category);
if(!priority){if(!document.hidden)job();return;}
const selected=regionFanartPriority;
const run=()=>{if(!document.hidden&&regionFanartPriority===selected&&selected?.key===priority.key)job();};
if(priority.gate)priority.gate.then(run);else run();
};
window.__psnWaitRegionsFanart = function(game,category='games') {
game=window.psnUpdateMediaGame(game,category);
const cat=String(category||'').toLowerCase();
const consoleTag=String(game?.cTag||game?.console||'').toLowerCase().replace(/[^a-z0-9]/g,'');
const system=platformIds[consoleTag]||(cat==='ports'?59:0);
const name=String(game?.cleanName||game?.name||game?.title||'').trim();
const entry=system?warmImages.get(imageKey(name,system,cat==='ports',consoleTag==='minis',gameSerial(game,cat==='ports'))):null;
if(!entry||entry.status==='ready'||entry.status==='absent'||entry.status==='failed')return Promise.resolve();
return fanartPriorityGate(entry)||Promise.resolve();
};

const regionModalPrefetch = new Map();
const regionStorePrefetch = new Map();
let latestRegionScreenshotKey = '';
let regionScreenshotWarm = null;
function warmRegionScreenshots(key,urls) {
const connection=navigator.connection||navigator.mozConnection||navigator.webkitConnection;
if(document.hidden||connection?.saveData||/^(slow-2g|2g)$/.test(connection?.effectiveType||''))return;
const unique=firstUniqueMediaUrls(urls,3);
if(!unique.length)return;
if(regionScreenshotWarm?.key===key && unique.every(url=>regionScreenshotWarm.urls.includes(url)))return;
const previous=regionScreenshotWarm;
if(previous)for(let i=0;i<previous.images.length;i++) {
if(previous.key===key&&unique.includes(previous.urls[i]))continue;
const image=previous.images[i];
image.onload=null;image.onerror=null;
if(!image.complete)image.src='';
}
const entry={key,urls:unique,images:[]};
regionScreenshotWarm=entry;
for(const url of unique) {
const index=previous?.key===key?previous.urls.indexOf(url):-1;
if(index>=0){entry.images.push(previous.images[index]);continue;}
const image=new Image();
image.decoding='async';
image.fetchPriority='low';
image.src=url;
entry.images.push(image);
}
}
window.__psnPrefetchRegionsModal = function(game,category='games',prioritizeScreenshots=true) {
game=window.psnUpdateMediaGame(game,category);
if(document.hidden)return;
const cat=String(category||'').toLowerCase();
if(!game||!['games','prototypes','ports','updates'].includes(cat))return;
const isPort=cat==='ports';
const consoleTag=String(game.cTag||game.console||'').toLowerCase().replace(/[^a-z0-9]/g,'');
const system=platformIds[consoleTag]||(isPort?59:0);
const name=String(game.cleanName||game.name||game.title||'').trim();
if(!system||normalize(name).length<3)return;
const key=imageKey(name,system,isPort,consoleTag==='minis',gameSerial(game,isPort));
if(prioritizeScreenshots){latestRegionScreenshotKey=key;window.__psnPrefetchRegionsFanart(game,cat);}
const priorityGate=regionFanartPriority?.key===key?regionFanartPriority.gate:null;
const afterPriority=(job,delay)=>{const schedule=()=>setTimeout(job,delay);if(priorityGate)priorityGate.then(schedule);else schedule();};
const titleId=String(game.id||game.titleId||game.titleID||'').trim();
const contentId=String(game.contentId||game.contentID||'').trim();
const region=String(game.region||'').trim();
const override=window.getContentMetadataOverride?.({titleId,contentId},cat);
const liveOptions=buildGameLiveMetadataOptions(name,titleId,contentId,region,consoleTag,override);
// Keep artwork identity independent of metadata's release/edition hints.
const prefetchKey=JSON.stringify([key,liveOptions.name,liveOptions.releaseYear,liveOptions.platformHints]);
if(titleId&&typeof window.fetchPsnLiveMetadata==='function'){
const storeKey=JSON.stringify([cat,titleId,contentId,region,liveOptions.name]);
if(!regionStorePrefetch.has(storeKey)||regionStorePrefetch.get(storeKey).until<Date.now()){
const storeEntry={until:Date.now()+15*60*1000};
regionStorePrefetch.delete(storeKey);
regionStorePrefetch.set(storeKey,storeEntry);
while(regionStorePrefetch.size>24)regionStorePrefetch.delete(regionStorePrefetch.keys().next().value);
afterPriority(()=>{
if(regionStorePrefetch.get(storeKey)!==storeEntry)return;
if(document.hidden){regionStorePrefetch.delete(storeKey);return;}
window.fetchPsnLiveMetadata({...liveOptions,include:'psn',archiveFirst:true}).then(result=>{
if(!result?.psnStore&&!result?.archive?.length&&regionStorePrefetch.get(storeKey)===storeEntry)storeEntry.until=Date.now()+30000;
}).catch(()=>{
if(regionStorePrefetch.get(storeKey)===storeEntry)storeEntry.until=Date.now()+30000;
});
},180);
}
}
const existing=regionModalPrefetch.get(prefetchKey);
if(existing && existing.until>Date.now())return existing.promise;
const entry={until:Date.now()+15*60*1000,promise:null};
entry.promise=new Promise(resolve=>{
afterPriority(async()=>{
if(regionModalPrefetch.get(prefetchKey)!==entry){resolve();return;}
if(document.hidden){entry.until=Date.now()+15000;resolve();return;}
try{
const assets=getAssets(name,system,isPort,false,consoleTag==='minis',titleId);
const metadata=typeof window.fetchPsnLiveMetadata==='function'
? window.fetchPsnLiveMetadata({...liveOptions,include:'rawg'}).catch(()=>null)
:Promise.resolve(null);
const rawgTask=metadata.then(rawg=>{
const urls=Array.isArray(rawg?.rawg?.screenshots)?rawg.rawg.screenshots.filter(url=>/^https:\/\//i.test(url)):[];
if(urls.length){window.__psnWaitRegionsFanart(game,category).then(()=>{if(latestRegionScreenshotKey===key)warmRegionScreenshots(key,urls);});
const fanart=warmImages.get(key);if(fanart)Promise.resolve(fanart.promise).then(async url=>{if(url||document.hidden||latestRegionScreenshotKey!==key)return;const hit=await warmScreenshotFanart(urls,screenshotValidator(system),()=>latestRegionScreenshotKey===key);if(hit)rememberScreenshotFanart(key,hit);}).catch(()=>{});
}
return {rawg,urls};
});
const [extras,result]=await Promise.all([assets.catch(()=>null),rawgTask]);
if(!result.urls.length) {
const urls=(extras?.extras?.images||[]).filter(item=>item.kind==='screenshot').map(item=>validImg(item.url)).filter(Boolean);
window.__psnWaitRegionsFanart(game,category).then(()=>{if(latestRegionScreenshotKey===key)warmRegionScreenshots(key,urls);});
}
entry.until=Date.now()+(extras?.partial?15000:extras?.ok||result.rawg?.rawg?15*60*1000:30000);
}catch(_){entry.until=Date.now()+15000;}finally{resolve();}
},240);
});
regionModalPrefetch.delete(prefetchKey);
regionModalPrefetch.set(prefetchKey,entry);
while(regionModalPrefetch.size>8)regionModalPrefetch.delete(regionModalPrefetch.keys().next().value);
return entry.promise;
};

function stopFanartFade(root) {
const state=root?.__psnSsFadeState;
if(!state)return;
state.observer?.disconnect();
if(state.frame)cancelAnimationFrame(state.frame);
window.removeEventListener('resize',state.queue);
root.__psnSsFadeState=null;
}
window.__psnStopFanartFade = stopFanartFade;
function followSummaryFade(root,content,generation) {
stopFanartFade(root);
if(root.style.display!=='flex' || root.__psnFanartGeneration!==generation)return;
content.style.setProperty('--psn-ss-fade-start','66%');
content.style.setProperty('--psn-ss-fade-end','88%');
}
function rememberScreenshotFanart(key,hit){
if(!hit||!hit.image?.complete||!hit.image.naturalWidth||(hit.image.currentSrc||hit.image.src)!==hit.url||(typeof window.psnMediaUrlIsCurrent==='function'&&!window.psnMediaUrlIsCurrent(hit.url)))return;
const entry=warmImages.get(key);
if(isReadyFanart(entry))return;
if(entry?.inFlight){
// Keep the preferred background's priority, but don't lose a decoded fallback.
if(!entry.galleryHit)entry.galleryHit=hit;
return;
}
const ready={status:'ready',source:'gallery',url:hit.url,image:hit.image,promise:Promise.resolve(hit.url),until:Date.now()+15*60*1000,screenshotUrls:entry?.screenshotUrls||[]};
warmImages.delete(key);warmImages.set(key,ready);trimWarmFanart();
}
window.__psnPrepareGameModalFanart = function(root,game,category,requestToken) {
game=window.psnUpdateMediaGame(game,category);
const cat=String(category||'').toLowerCase();
if(!root||!game||!['games','prototypes','ports','updates'].includes(cat))return;
const isPort=cat==='ports';
const consoleTag=String(game.cTag||game.console||'').toLowerCase().replace(/[^a-z0-9]/g,'');
const system=platformIds[consoleTag]||(isPort?59:0);
const name=String(game.cleanName||game.name||game.title||'').trim();
if(!system||normalize(name).length<3)return;
const content=root.querySelector('.sys-modal-content');
if(!content)return;
const token=String(requestToken||'');
const generation=Number(root.__psnFanartGeneration||0);
const lookupTitleId=gameSerial(game,isPort)||serialFor(root.dataset.titleId,isPort);
const identity=imageKey(name,system,isPort,consoleTag==='minis',lookupTitleId);
const preparingKey=token+'|'+identity+'|'+generation;
const titleId=String(root.dataset.titleId||'');
const contentId=String(root.dataset.contentId||'');
const valid=()=>root.isConnected&&root.style.display==='flex'&&
String(root.dataset.openHydrationToken||'')===token&&
String(root.dataset.titleId||'')===titleId&&
String(root.dataset.contentId||'')===contentId&&
root.__psnFanartGeneration===generation;
const startCase=()=>{
if(!valid())return;
if(document.hidden){root.__psnFanartCaseDeferred=preparingKey;return;}
root.__psnFanartCaseDeferred=null;
if(cat==='games'&&root.querySelector('.psn-box-preview-btn'))watchCaseButton(root,modalCaseEntry(root,true));
else prefetchGameCase(game,cat);
};
if(root.__psnSsPreparingFanart===preparingKey){
// The modal can rebuild its buttons without changing the fanart generation.
const gate=fanartPriorityGate(warmImages.get(identity));
if(gate)gate.then(startCase);else startCase();
return;
}
root.__psnSsPreparingFanart=preparingKey;
let appliedKind='',appliedUrl='';
const apply=(url,kind='fallback')=>{
if(!url||!valid()||document.hidden||(typeof window.psnMediaUrlIsCurrent==='function'&&!window.psnMediaUrlIsCurrent(url)))return false;
const active=content.classList.contains('psn-ss-fanart');
if(active&&!(appliedKind==='gallery'&&kind==='background'&&url!==appliedUrl))return false;
if(!active&&/url\s*\(/i.test(getComputedStyle(content).backgroundImage))return false;
content.style.setProperty('--psn-ss-modal-bg',`url("${url}")`);
content.classList.add('psn-ss-fanart');
appliedKind=kind;appliedUrl=url;
followSummaryFade(root,content,generation);
return true;
};
const warmed=warmImages.get(identity);
if(isReadyFanart(warmed)){
apply(warmed.url,warmed.source);
startCase();
return;
}
if(warmed?.status==='ready')warmImages.delete(identity);
const fanart=warmFanart(name,system,isPort,consoleTag==='minis',lookupTitleId);
const fanartEntry=warmImages.get(identity);
const priorityGate=fanartPriorityGate(fanartEntry);
if(priorityGate)priorityGate.then(startCase);else startCase();
const validateScreenshot=screenshotValidator(system);
const usableHit=hit=>!!hit?.image?.complete&&validateScreenshot(hit.image)&&
(hit.image.currentSrc||hit.image.src)===hit.url&&
(typeof window.psnMediaUrlIsCurrent!=='function'||window.psnMediaUrlIsCurrent(hit.url));
// Preload and modal share one resolution; decoded fallback images stay off-screen until it settles.
let fanartSettled=false,screenshotPending=false,galleryQueued=false,libretroTried=false;
// A probe already started for this identity belongs to its cache, not to the modal.
// The loop still checks valid() before starting another batch.
const stillNeedsGallery=()=>!isReadyFanart(warmImages.get(identity));
const triedScreenshots=new Set();
const galleryImages=()=>Array.from(root.querySelectorAll('#modal-screenshots img.screenshot-item'),image=>{
try{const u=new URL(image.currentSrc||image.src,document.baseURI);return u.protocol==='https:'?{url:u.href,image}:null;}catch(_){return null;}
}).filter(Boolean);
const acceptScreenshot=hit=>{
if(!fanartSettled||!usableHit(hit))return false;
rememberScreenshotFanart(identity,hit);
const cached=warmImages.get(identity);
return isReadyFanart(cached)?apply(cached.url,cached.source):apply(hit.url,'gallery');
};
const useGallery=async()=>{
if(!valid()||document.hidden||content.classList.contains('psn-ss-fanart'))return;
if(!fanartSettled){
// Stage a decoded screenshot, never display it while the preferred lookup is pending.
if(fanartEntry&&['pending','loading'].includes(fanartEntry.status)&&!usableHit(fanartEntry.galleryHit)){
const hit=galleryImages().find(usableHit);if(hit)fanartEntry.galleryHit=hit;
}
return;
}
if(screenshotPending){
// A gallery image may finish while a slower candidate is being probed.
if(fanartSettled){
for(const hit of galleryImages())if(usableHit(hit)&&acceptScreenshot(hit))return;
}
galleryQueued=true;return;
}
screenshotPending=true;
try{
if(!valid()||document.hidden||content.classList.contains('psn-ss-fanart'))return;
const ready=warmImages.get(identity);if(isReadyFanart(ready)){apply(ready.url,ready.source);return;}
// Reuse decoded gallery images rather than downloading their bytes again.
const rows=galleryImages();
for(const hit of rows){
if(usableHit(hit)&&acceptScreenshot(hit))return;
}
const candidates=[...new Set(rows.map(row=>row.url))].filter(url=>!triedScreenshots.has(url)).slice(0,Math.max(0,4-triedScreenshots.size));
for(let index=0;index<candidates.length;index+=2){
if(!valid()||document.hidden||content.classList.contains('psn-ss-fanart'))return;
const batch=candidates.slice(index,index+2);
batch.forEach(url=>triedScreenshots.add(url));
const fallback=await warmScreenshotFanart(batch,validateScreenshot,stillNeedsGallery);
if(fallback&&acceptScreenshot(fallback))return;
}
// Other gallery providers must finish before the ScreenScraper/libretro fallback.
if(!fanartSettled||!valid()||document.hidden||root.__psnGalleryMetadataPending||galleryQueued||content.classList.contains('psn-ss-fanart'))return;
const remaining=(fanartEntry?.screenshotUrls||[]).filter(url=>!triedScreenshots.has(url)).slice(0,2);
remaining.forEach(url=>triedScreenshots.add(url));
if(remaining.length){
const fallback=await warmScreenshotFanart(remaining,validateScreenshot,stillNeedsGallery);
if(fallback&&acceptScreenshot(fallback))return;
}
if(!libretroTried&&!isPort&&consoleTag!=='minis'&&valid()&&!document.hidden&&!galleryQueued&&!root.__psnGalleryMetadataPending&&!content.classList.contains('psn-ss-fanart')){
const urls=await libretroArt(name,system,'screenshot').catch(()=>[]);
if(!valid()||document.hidden||galleryQueued||root.__psnGalleryMetadataPending||content.classList.contains('psn-ss-fanart'))return;
libretroTried=true;
const candidates=urls.filter(url=>!triedScreenshots.has(url));
candidates.forEach(url=>triedScreenshots.add(url));
const fallback=await warmScreenshotFanart(candidates,validateScreenshot,stillNeedsGallery);
if(fallback){if(!valid())rememberScreenshotFanart(identity,fallback);else if(!galleryQueued&&!root.__psnGalleryMetadataPending)acceptScreenshot(fallback);}
}
}finally{
screenshotPending=false;
if(galleryQueued){galleryQueued=false;if(valid())useGallery();}
}
};
root.__psnUseGalleryFanart=useGallery;
const gallery=root.querySelector('#modal-screenshots');
if(gallery&&!gallery.__psnFanartLoadBound){
gallery.__psnFanartLoadBound=true;
gallery.addEventListener('load',event=>{
if(event.target?.matches?.('img.screenshot-item'))root.__psnUseGalleryFanart?.();
},true);
}
fanartEntry?.earlyFallback?.then(hit=>{if(fanartSettled&&usableHit(hit))acceptScreenshot(hit);}).catch(()=>{});
fanart.then(url=>{
fanartSettled=true;
if(url&&isReadyFanart(fanartEntry)&&fanartEntry.url===url)apply(url,fanartEntry.source);
else {
const hit=fanartEntry?.galleryHit;
if(fanartEntry)fanartEntry.galleryHit=null;
if(usableHit(hit))rememberScreenshotFanart(identity,hit);
// A retained DOM image may have changed src or expired during the lookup.
// Always let the gallery resolve again if no background was applied.
useGallery();
}
});
useGallery();
};
// Keep completed bytes/results while the browser is hidden; refresh only the
// still-open modal on return, never rebuild or prefetch the catalog.
document.addEventListener('visibilitychange',()=>{
if(document.hidden)return;
const root=document.getElementById('game-modal');
if(!root||root.style.display!=='flex'||!root.dataset.openHydrationToken||
root.classList.contains('psn-card-morph-closing'))return;
const category=root.dataset.storeCategory,game=root.__psnLastOpenedGame;
if(!game)return;
if(root.querySelector('.sys-modal-content')?.classList.contains('psn-ss-fanart')){
if(root.__psnFanartCaseDeferred===root.__psnSsPreparingFanart)
window.__psnPrepareGameModalFanart(root,game,category,root.dataset.openHydrationToken);
return;
}
const mediaGame=window.psnUpdateMediaGame(game,category);
const tag=String(mediaGame?.cTag||mediaGame?.console||'').toLowerCase().replace(/[^a-z0-9]/g,'');
const isPort=category==='ports',system=platformIds[tag]||(isPort?59:0);
if(!system)return;
const name=String(mediaGame?.cleanName||mediaGame?.name||mediaGame?.title||'').trim();
const key=imageKey(name,system,isPort,tag==='minis',gameSerial(mediaGame,isPort)||serialFor(root.dataset.titleId,isPort));
const entry=warmImages.get(key);
if(entry?.inFlight){root.__psnUseGalleryFanart?.();return;}
if(isReadyFanart(entry)||!entry||entry.until<=Date.now()){
root.__psnSsPreparingFanart=null;
window.__psnPrepareGameModalFanart(root,game,category,root.dataset.openHydrationToken);
}else root.__psnUseGalleryFanart?.();
},{passive:true});
window.__psnGetScraperSummary = async function(name,consoleTag,titleId='') {
const platform = String(consoleTag || '').toLowerCase().replace(/[^a-z0-9]/g,'');
const system = platformIds[platform];
if (!system || !name || String(name).length < 3) return '';
const result = await getAssets(name,system,false,false,platform==='minis',titleId);
return result?.found && result.extras?.summaryEnglishChecked === true ? String(result.extras.summary || '').trim():'';
};
function screenshotMediaIdentity(raw) {
try {
const url=new URL(raw,document.baseURI);
if(url.protocol!=='https:'||!/^[a-z0-9-]+\.onrender\.com$/.test(url.hostname)||url.pathname!=='/api/screenscraper-image')return '';
const token=url.searchParams.get('token')||'';
if(token.length>400||!/^[A-Za-z0-9_-]+\.[a-f0-9]{64}$/.test(token))return '';
const data=JSON.parse(atob(token.split('.')[0].replace(/-/g,'+').replace(/_/g,'/')));
return Number.isSafeInteger(data.s)&&Number.isSafeInteger(data.g)&&['ss','sstitle'].includes(data.t)&&typeof data.r==='string'
?JSON.stringify([data.s,data.g,data.t,data.r]):'';
}catch(_){return '';}
}
window.__psnRenewCachedModalScreenshot = async function(root,raw) {
const identity=screenshotMediaIdentity(raw);
if(!identity||!root?.isConnected)return '';
const category=String(root.dataset.storeCategory||'').toLowerCase();
if(!['games','prototypes','ports','updates'].includes(category))return '';
const img=root.querySelector('img.modal-img');
const game=window.psnUpdateMediaGame(root.__psnLastOpenedGame||{cleanName:img?.dataset.name,id:root.dataset.titleId,cTag:img?.dataset.console},category);
const platform=String(game?.cTag||game?.console||'').toLowerCase().replace(/[^a-z0-9]/g,'');
const isPort=category==='ports',system=platformIds[platform]||(isPort?59:0);
const name=String(game?.cleanName||game?.name||'');
if(!system||name.length<3)return '';
const fresh=await getAssets(name,system,isPort,true,platform==='minis',gameSerial(game,isPort)||root.dataset.titleId);
for(const item of fresh?.extras?.images||[]){
if(item.kind!=='screenshot')continue;
const url=validImg(item.url);
if(url&&screenshotMediaIdentity(url)===identity)return url;
}
return '';
};
window.__psnApplyScraperSupplement = async function(root,name,titleId,requestToken) {
if(!root || !root.isConnected) return;
if(root.style.display !== 'flex' || (requestToken && String(root.dataset.openHydrationToken||'') !== String(requestToken))) return;
const category=String(root.dataset.storeCategory||'').toLowerCase();
if(!['games','prototypes','ports','updates'].includes(category)) return;
const img=root.querySelector('img.modal-img');
const mediaGame=window.psnUpdateMediaGame({cleanName:name,id:titleId,cTag:img?.dataset.console||root.__psnLastOpenedGame?.cTag},category);
const consoleTag=String(mediaGame.cTag||'').toLowerCase().replace(/[^a-z0-9]/g,'');
const isPort=category==='ports';
const system=platformIds[consoleTag] || (isPort?59:0);
name=mediaGame.cleanName;
if(!system||!name||name.length<3) return;
const match=()=>root.isConnected&&root.style.display==='flex'&&String(root.dataset.titleId||'')===String(titleId||'')&&(!requestToken||String(root.dataset.openHydrationToken||'')===String(requestToken));
const isMinis=consoleTag==='minis';
window.__psnPrepareGameModalFanart?.(root,root.__psnLastOpenedGame||{cleanName:name,cTag:consoleTag},category,requestToken);
root.__psnUseGalleryFanart?.();
const assets=getAssets(name,system,isPort,false,isMinis,titleId);
const wrapper=root.querySelector('#modal-screenshots-wrapper');
const screenshots=root.querySelector('#modal-screenshots');
const summary=root.querySelector('#modal-summary');
const renderRetroGallery=async()=>{
if(!screenshots||screenshots.querySelector('img.screenshot-item')||!['games','updates'].includes(category)||!psnPdcEligible(titleId,consoleTag))return;
const override=window.getContentMetadataOverride?.({titleId:root.dataset.titleId,contentId:root.dataset.contentId},category);
if(Array.isArray(override?.screenshots))return;
const retro=await window.psnPdcLookup(titleId,consoleTag).catch(()=>null);
if(!match()||screenshots.querySelector('img.screenshot-item'))return;
const urls=[...new Set(retro?.screenshots||[])].slice(0,6);
if(!urls.length)return;
disarmModalScreenshotSkeletonSizing(screenshots);
screenshots.replaceChildren(...urls.map((url,index)=>{
const tile=document.createElement('span');tile.className='modal-screenshot-tile';
const image=document.createElement('img');image.className='screenshot-item';image.decoding='async';window.setPsnModalScreenshotSrc(image,url);image.alt='Gameplay screenshot';
image.onclick=()=>openImageModal(index,urls,{gallery:true,sourceElement:image});
tile.onmouseenter=()=>{if(typeof playUiHover==='function')playUiHover();};
tile.onclick=event=>{if(event.target===tile)image.click();};tile.appendChild(image);return tile;
}));
if(wrapper)wrapper.style.display='flex';setGameModalNoScreenshots(root,false);
window.scheduleCarouselArrowSync?.(screenshots);root.__psnUseGalleryFanart?.();
};
await renderRetroGallery();
if(!match())return;
const data=await assets;
if(!match()||!data?.found||!data.extras) return;
const ext=data.extras;
if(summary && (/No description available\.?/i.test(summary.textContent||'') || !String(summary.textContent||'').trim()) && ext.summary) {
summary.innerHTML='<span style="font-size:10px;color:color-mix(in srgb, var(--text-muted) 82%, #fff 18%);font-weight:bold;letter-spacing:1px;display:block;margin-bottom:8px"><i class="fas fa-align-left"></i> Summary</span>'+escapeText(ext.summary).replace(/\n/g,'<br>');
}
if(screenshots && root.__psnScraperAppliedToken !== requestToken) {
const originals=screenshots.querySelector('img.screenshot-item');
let manuallyControlled=false;
if(typeof window.getContentMetadataOverride==='function') {
try {
const override=window.getContentMetadataOverride({titleId:root.dataset.titleId,contentId:root.dataset.contentId},category);
manuallyControlled=Array.isArray(override?.screenshots);
} catch(_) {}
}
if(!originals && !manuallyControlled) {
const uniqueShots=new Map();
for(const item of ext.images||[]){
if(item.kind!=='screenshot')continue;
const url=validImg(item.url);
if(url&&!uniqueShots.has(url)){
uniqueShots.set(url,item);
if(uniqueShots.size===3)break;
}
}
const shots=[...uniqueShots.values()];
const urls=[...uniqueShots.keys()];
if(urls.length) {
const tiles=urls.map((url,index)=>{
const tile=document.createElement('span');tile.className='modal-screenshot-tile';
const image=document.createElement('img');image.className='screenshot-item';
image.loading='lazy';image.decoding='async';window.setPsnModalScreenshotSrc(image,url);image.alt='Gameplay screenshot';
image.onerror=async()=>{
if(!match()||!image.isConnected||image.dataset.psnSsRenewed)return;
image.dataset.psnSsRenewed='1';
const fresh=await getAssets(name,system,isPort,true,isMinis,titleId);
if(!match()||!image.isConnected||!screenshots.contains(image))return;
const replacements=(fresh?.extras?.images||[]).filter(item=>item.kind==='screenshot'&&validImg(item.url));
const original=shots[index];
const originalIdentity=screenshotMediaIdentity(url);
const equivalent=replacements.find(item=>originalIdentity?screenshotMediaIdentity(validImg(item.url))===originalIdentity:item.type===original.type&&item.region===original.region&&item.gameId===original.gameId&&item.system===original.system);
const next=validImg(equivalent?.url);
if(next&&next!==image.src){urls[index]=next;window.setPsnModalScreenshotSrc(image,next);}
};
tile.onmouseenter=()=>{if(typeof playUiHover==='function')playUiHover();};
tile.onclick=event=>{if(event.target===tile)image.click();};
image.onclick=()=>{if(typeof openImageModal==='function')openImageModal(index,urls,{gallery:true,sourceElement:image});};
tile.appendChild(image);return tile;
});
disarmModalScreenshotSkeletonSizing(screenshots);
screenshots.replaceChildren(...tiles);
if(wrapper)wrapper.style.display='flex';
setGameModalNoScreenshots(root,false);
if(summary)['height','min-height','max-height','flex'].forEach(prop=>summary.style.removeProperty(prop));
if(typeof window.scheduleCarouselArrowSync==='function')window.scheduleCarouselArrowSync(screenshots);
}
}
root.__psnScraperAppliedToken=requestToken;
root.__psnUseGalleryFanart?.();
}
};
})();
