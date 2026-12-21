
(()=>{
const mouseHover=window.matchMedia?.('(any-hover: hover) and (any-pointer: fine)');
const reducedMotion=window.matchMedia?.('(prefers-reduced-motion: reduce)');
const TOUCH_PRELOAD_MS=150,TOUCH_HOLD_MS=350,TOUCH_MOVE_LIMIT=12;
const systems ={ps3:59,ps2:58,ps1:57,psx:57,psp:61,minis:59,psv:62,psvita:62,vita:62,ps4:60,pce:31,pcengine:31,neogeo:142};
const cache = new Map(),pending = new Map(),failures = new Map(),lookupRetryAfter = new Map();
const PREVIEW_LOOKUP_TIMEOUT_MS=65000,PREVIEW_WAIT_LIMIT_MS=68000,PREVIEW_MEDIA_START_LIMIT_MS=25000;
const lookupErrorStreak=new Map();
let videoBlockedUntil=0,recentVideoErrors=[];
const mediaLookupFailures=new Map();
const cardVideos=new Map(),modalVideos=new WeakMap();
const memoryGB=Number(navigator.deviceMemory)||0;
const MAX_CARD_VIDEOS=memoryGB>0&&memoryGB<=2?6:memoryGB>=8?24:12;
const MAX_CROSS_VIEW_VIDEOS=memoryGB>0&&memoryGB<=2?3:memoryGB>=8?8:6;
const MAX_LOOKUP_RESULTS=1000,VIDEO_RECHECK_MS=12*60*60*1000,HOVER_REVEAL_DELAY_MS=320;
let previewScope='',sessionKeys=null,lookupStorage=null;
const sessionPrefix='psn-ss-gameplay-v3:';
function getLookupStorage(){
if(lookupStorage)return lookupStorage;
try{const store=window.localStorage;store.getItem(sessionPrefix+'probe');return lookupStorage=store;}
catch(_){return window.sessionStorage;}
}
const localVideoCache='psn-gameplay-files-v1';
const localChecks=new Map(),localBypass=new Map();
let localWorkerReady=false,localWorkerVersion=0;
const gameplayCacheMetrics={localFileHits:0,lookupMemoryHits:0,lookupStorageHits:0,lookupShared:0,lookupNetwork:0,lookupCancelled:0,completionRequests:0,shortHoverCompletionSkipped:0};
const videoCacheWorkerUrl=location.protocol==='https:'||location.protocol==='http:'?new URL('gameplay-cache-sw.js',location.href).href:'';
function checkVideoCacheWorker(){
localWorkerReady=false;localWorkerVersion=0;
const controller=navigator.serviceWorker?.controller;
if(!videoCacheWorkerUrl||controller?.scriptURL!==videoCacheWorkerUrl||typeof MessageChannel!=='function')return;
const channel=new MessageChannel();
const timer=setTimeout(()=>channel.port1.close(),1000);
channel.port1.onmessage=event=>{
clearTimeout(timer);channel.port1.close();
if(navigator.serviceWorker.controller===controller&&(event.data?.version>=2&&event.data?.version<=7)){
localWorkerReady=true;localWorkerVersion=event.data.version;syncGameplayPriority(true);
}
};
try{controller.postMessage({type:'psn-gameplay-cache-version'},[channel.port2]);}catch(_){clearTimeout(timer);channel.port1.close();}
}
function initVideoCacheWorker(){
if(!videoCacheWorkerUrl||!window.isSecureContext||!navigator.serviceWorker||!window.caches)return;
navigator.serviceWorker.addEventListener('controllerchange',checkVideoCacheWorker);
checkVideoCacheWorker();
navigator.serviceWorker.getRegistration().then(reg=>{
if(reg&&[reg.active,reg.waiting,reg.installing].some(worker=>worker&&worker.scriptURL!==videoCacheWorkerUrl))return;
return navigator.serviceWorker.register(videoCacheWorkerUrl);
}).then(()=>checkVideoCacheWorker()).catch(()=>{});
}
initVideoCacheWorker();
window.__psnGameplayCacheStatus=async()=>{
const controller=navigator.serviceWorker?.controller;
let entries=0,bytes=0;
try{const store=await caches.open(localVideoCache);const keys=await store.keys();entries=keys.length;
for(const key of keys){const response=await store.match(key);bytes+=Number(response?.headers.get('Content-Length'))||0;response?.body?.cancel().catch(()=>{});}
}catch(_){}
const worker=await new Promise(resolve=>{
if(!controller||typeof MessageChannel!=='function')return resolve(null);
const channel=new MessageChannel(),timer=setTimeout(()=>{channel.port1.close();resolve(null);},1000);
channel.port1.onmessage=e=>{clearTimeout(timer);channel.port1.close();resolve(e.data);};
try{controller.postMessage({type:'psn-gameplay-cache-diagnostics'},[channel.port2]);}catch(_){clearTimeout(timer);channel.port1.close();resolve(null);}
});
return{controlled:controller?.scriptURL===videoCacheWorkerUrl,ready:localWorkerReady,version:localWorkerVersion,entries,bytes,metrics:{...gameplayCacheMetrics},worker};
};
let videoPersistenceRequested=false;
function requestVideoCachePersistence(){
if(videoPersistenceRequested||!navigator.storage?.persist)return;
videoPersistenceRequested=true;
try{
const key='psn-video-persistence-requested';
if(sessionStorage.getItem(key))return;
sessionStorage.setItem(key,'1');
}catch(_){}
Promise.resolve().then(()=>navigator.storage.persisted?.()).then(persisted=>{
if(!persisted)return navigator.storage.persist();
}).catch(()=>{});
}
function setPreviewSource(video,url){
const steam=!!window.__psnExtraMediaUrl?.(url,'trailer');
if(steam){video.dataset.previewProvider='steam';video.title='Steam trailer';video.removeAttribute('crossorigin');}
if(!steam&&videoCacheWorkerUrl&&navigator.serviceWorker?.controller?.scriptURL===videoCacheWorkerUrl){
video.crossOrigin='anonymous';
requestVideoCachePersistence();
}
video.__psnSourceAssignedAt=performance.now();
video.src=url;
}
function getSessionKeys(){
if(sessionKeys)return sessionKeys;
sessionKeys=new Map();
const store=getLookupStorage();
for(let i=0;i<store.length;i++){
const key=store.key(i);
if(key?.startsWith(sessionPrefix))sessionKeys.set(key,true);
}
return sessionKeys;
}
function touchSessionKey(key){
const keys=getSessionKeys();keys.delete(key);keys.set(key,true);
while(keys.size>MAX_LOOKUP_RESULTS){
const oldest=keys.keys().next().value;getLookupStorage().removeItem(oldest);keys.delete(oldest);
}
}
function writeGameplayStorage(store,key,value){
try{store.setItem(key,value);return true;}catch(error){
if(error?.name!=='QuotaExceededError'&&error?.name!=='NS_ERROR_DOM_QUOTA_REACHED'&&error?.code!==22&&error?.code!==1014)return false;
}
const keys=getSessionKeys(),expired=[],negatives=[],positives=[],now=Date.now();
for(const candidate of keys.keys()){
if(candidate===key||!candidate.startsWith(sessionPrefix))continue;
const raw=store.getItem(candidate);
if(raw===null){keys.delete(candidate);continue;}
let saved;try{saved=JSON.parse(raw);}catch(_){}
(saved?.data?.found===true?positives:!saved||!Number.isFinite(saved.expires)||saved.expires<=now?expired:negatives).push(candidate);
}
for(const candidate of expired.concat(negatives,positives).slice(0,16)){
store.removeItem(candidate);keys.delete(candidate);
try{store.setItem(key,value);return true;}catch(error){
if(error?.name!=='QuotaExceededError'&&error?.name!=='NS_ERROR_DOM_QUOTA_REACHED'&&error?.code!==22&&error?.code!==1014)return false;
}
}
return false;
}
const negativeLookupTtl=7*86400000;
const negativeResultTtl=data=>Number(data?.indexSnapshotAt)>0?86400000:negativeLookupTtl;
function lookupExpiry(data){
if(!data?.found){
const now=Date.now(),checkedAt=Number(data?.reason==='no_video'?data.videoCheckedAt:data?.negativeCheckedAt)||0;
const ttl=negativeResultTtl(data);
const observed=Number(data?.indexSnapshotAt)||0;
const cap=observed>0?observed+86400000:Infinity;
return Math.max(now,Math.min(cap,checkedAt>0&&checkedAt<=now+60000?Math.min(now+ttl,checkedAt+ttl):now+ttl));
}
try{
const raw=new URL(validProxy(data.fallbackUrl)).searchParams.get('token').split('.')[0];
const expiry=Number(JSON.parse(atob(raw.replace(/-/g,'+').replace(/_/g,'/'))).e)*1000;
if(Number.isFinite(expiry)&&expiry>0)return Math.max(Date.now(),expiry-60000);
}catch(_){}
return Date.now()+10*60*1000;
}
const negativeMatchVersion =(info,reason)=>{
if(reason==='no_video')return 11;
if(info.system===58&&info.titleId==='NPED00147')return 19;
const name=String(info.name||'').normalize('NFKD').replace(/[\u0300-\u036f]/g,'').toLowerCase().replace(/[^a-z0-9]+/g,' ').trim();
return /^[a-z][a-z0-9 ]{2,} (?:0|zero)$/.test(name)?21:17;
};
function sessionResult(info,clear=false){
try{
const key=sessionPrefix+info.key;
const store=getLookupStorage();
if(clear){localChecks.delete(info.key);store.removeItem(key);sessionKeys?.delete(key);return null;}
const saved=JSON.parse(store.getItem(key)||'null');
const negative=saved?.data?.found===false&&['no_video','no_match','no_close_match','search_unresolved'].includes(saved.data.reason)&&saved.matchVersion===negativeMatchVersion(info,saved.data.reason);
const sameServer=!!base()&&saved?.base===base();
if(negative){
const green=saved.data.reason==='no_video',field=green?'videoCheckedAt':'negativeCheckedAt';
let checkedAt=Number(saved.data[field])||0;
if(!checkedAt&&Number.isFinite(saved.expires))checkedAt=saved.expires-(green?15:3)*60000;
const now=Date.now();
if(checkedAt>0&&checkedAt<=now+60000){
const ttl=negativeResultTtl(saved.data);
const expires=Math.min(now+ttl,checkedAt+ttl,Number(saved.data.indexSnapshotAt)>0?Number(saved.data.indexSnapshotAt)+86400000:Infinity);
if(saved.expires!==expires||saved.data[field]!==checkedAt){
saved.data[field]=checkedAt;saved.expires=expires;
if(expires>now)try{store.setItem(key,JSON.stringify(saved));}catch(_){}
}
}
}
const reusableNegative=negative&&(saved.data.reason==='no_video'||sameServer);
if(saved?.expires>Date.now()&&(reusableNegative||(sameServer&&saved.data?.found===true&&validProxy(saved.data.fallbackUrl)))){touchSessionKey(key);return saved;}
if(saved&&!(!base()||sameServer&&saved.data?.found===true&&validProxy(saved.data.fallbackUrl))){store.removeItem(key);sessionKeys?.delete(key);}
}catch(_){}
return null;
}
function saveSessionResult(info,data,expires){
if(data?.found!==false&&(!data?.found||!validProxy(data.fallbackUrl)))return;
try{
const key=sessionPrefix+info.key;
const store=getLookupStorage();
const serialized=JSON.stringify({
expires,base:base(),matchVersion:negativeMatchVersion(info,data.reason),data:data.found?{found:true,fallbackUrl:data.fallbackUrl}:{ok:true,found:false,reason:data.reason,...(Number(data.indexSnapshotAt)>0?{indexSnapshotAt:Number(data.indexSnapshotAt)}:{}),...(data.reason==='no_video'?{videoCheckedAt:Number(data.videoCheckedAt)>0&&Number(data.videoCheckedAt)<=Date.now()+60000?Number(data.videoCheckedAt):expires-negativeResultTtl(data)}:{negativeCheckedAt:Number(data.negativeCheckedAt)>0&&Number(data.negativeCheckedAt)<=Date.now()+60000?Number(data.negativeCheckedAt):expires-negativeLookupTtl})}
});
if(writeGameplayStorage(store,key,serialized))touchSessionKey(key);
}catch(_){}
}
function rememberResult(key,data,until){
cache.delete(key);cache.set(key,{value:data,until,base:base()});
while(cache.size>MAX_LOOKUP_RESULTS)cache.delete(cache.keys().next().value);
}
function gameplayMemoryEntry(key){
const entry=cache.get(key);
if(!entry)return null;
if(entry.until<=Date.now()||
(entry.value?.reason!=='no_video'&&entry.base!==base())){
cache.delete(key);return null;
}
return entry;
}
window.addEventListener('storage',event=>{
if(event.key!==null&&!event.key.startsWith(sessionPrefix))return;
try{if(event.storageArea!==getLookupStorage())return;}catch(_){return;}
if(event.key===null){cache.clear();pending.clear();localChecks.clear();lookupRetryAfter.clear();lookupErrorStreak.clear();sessionKeys=null;return;}
const key=event.key.slice(sessionPrefix.length);
cache.delete(key);
pending.delete(key);
localChecks.delete(key);
lookupRetryAfter.delete(key);
lookupErrorStreak.delete(key);
if(sessionKeys){
sessionKeys.delete(event.key);
if(event.newValue!==null)sessionKeys.set(event.key,true);
}
});
const base =()=> getMetadataServerBaseCompat();
const cleanName = value => String(value||'').replace(/[™®©]/g,' ').replace(/\b(?:tm|registered)\b/gi,' ').replace(/\s*[[(](?:usa|eur|europe|japan|jpn|ps3|ps2|psp|ps1|ps4)[)\]]/gi,'').replace(/\b(?:digital version)\b/gi,'').trim();
const normalized = value => cleanName(value).normalize('NFKD').replace(/[\u0300-\u036f]/g,'').toLowerCase().replace(/&/g,' and ').replace(/\b(?:the|a|an)\b/g,' ').replace(/[^a-z0-9]+/g,' ').trim();
let active = null,touchPress=null,heldClick=null,touchObserver=null;
let priorityWorker=null,priorityBusy=false;
function syncGameplayPriority(force=false){
const controller=navigator.serviceWorker?.controller;
const busy=!!(active||touchPress?.info);
if(!controller||controller.scriptURL!==videoCacheWorkerUrl)return;
if(!force&&controller===priorityWorker&&busy===priorityBusy)return;
try{controller.postMessage({type:'psn-gameplay-cache-priority',busy});priorityWorker=controller;priorityBusy=busy;}catch(_){}
}
const videoSamples=[];
window.__psnGameplayVideoDiagnostics=()=>videoSamples.map(sample=>({...sample}));
function cardFrom(target){
const card=target?.closest?.('.game-card');
if(!card||!card.isConnected||card.matches('.recently-visited-placeholder,.store-item-unavailable'))return null;
if((card.matches('[data-missing="true"]')||!card.closest('#database-grid,#view-explore,#view-trending,#wishlist-grid,#ps3-local-grid,#ps3-favs-grid'))&&
!card.matches('#subview-online-revived .revived-snap-slot > .game-card'))return null;
return card.querySelector('.game-img-container > img.game-img')?card:null;
}
function demoGameplayIdentity(name,system,platform){
// Catalog display cleanup sees trademark symbols; media lookup sees the
// stripped name. Reapply the existing explicit demo aliases here, without
// modifying the displayed title, serial or any full-game title.
const demoName=name.replace(/\s{2,}/g,' ');
const aliased=typeof stripDemoTitleMarkers==='function'?stripDemoTitleMarkers(demoName):demoName;
name=aliased.length>=3?aliased:demoName;
// Convention labels are not sequel numbers. Only strip explicit trailing
// event + year in demos; keep real years and unrelated subtitles intact.
const eventBase=name.replace(/\s+(?:[-–—:]\s*)?(?:\(\s*|\[\s*)?(?:E3|Gamescom|Tokyo Game Show|TGS)\s+(?:19\d{2}|20\d{2})\s*[\])]?$/i,'').trim();
if(eventBase.length>=3)name=eventBase;
const lookupName=normalized(name);
if(!lookupName||/^[A-Z]{4}\d{5}$/.test(name.toUpperCase().replace(/[-_ .]/g,'')))return null;
const isMinis=platform==='minis';
return{name,system,isPort:false,titleId:'',isMinis,key:'demo:'+(isMinis?'minis':system)+':'+lookupName};
}
function identity(card){
const img=card.querySelector('.game-img-container > img.game-img');
const category=String(img.dataset.coverCategory||card.dataset.storeCategory||'').toLowerCase();
if(!['games','demos','prototypes','ports','updates'].includes(category))return null;
const mediaGame=window.psnUpdateMediaGame({cleanName:img.dataset.name||img.getAttribute('alt')||'',id:img.dataset.titleId||card.dataset.titleId,cTag:img.dataset.console||card.dataset.console},category);
const platform=String(mediaGame.cTag||'').toLowerCase().replace(/[^a-z0-9]/g,'');
const isPort=category==='ports';
const system=systems[platform]||(isPort?59:0);if(!system)return null;
const name=cleanName(mediaGame.cleanName);
if(name.length<3||name.length>140)return null;
const serial=String(img.dataset.titleId||card.dataset.titleId||'').trim().toUpperCase().replace(/[-_ .]/g,'');
if(category==='demos')return demoGameplayIdentity(name,system,platform);
const titleId=!isPort&&/^[A-Z]{4}\d{5}$/.test(serial)?serial:'';
if(titleId&&name.toUpperCase().replace(/[-_ .]/g,'')===titleId)return null;
return{name,system,isPort,titleId,isMinis:platform==='minis',key:(isPort?'port':platform==='minis'?'minis':system)+':'+(titleId||normalized(name))};
}
function localMediaUrl(raw){
try{
const proxy=validProxy(raw);if(!proxy||!videoCacheWorkerUrl)return '';
const url=new URL(proxy);if(!serverUrls.includes(url.origin))return '';
const token=url.searchParams.get('token')||'';
if(!/^[A-Za-z0-9_-]+\.[a-f0-9]{64}$/.test(token))return '';
const v=JSON.parse(atob(token.split('.')[0].replace(/-/g,'+').replace(/_/g,'/')));
const host=v.h||'api.screenscraper.fr';
if(!Number.isSafeInteger(v.s)||v.s<=0||!Number.isSafeInteger(v.g)||v.g<=0||!['video','video-normalized'].includes(v.t)||!Number.isSafeInteger(v.e)||!/^(?:[a-z0-9-]+\.)*screenscraper\.fr$/i.test(host))return '';
return new URL('./__psn_gameplay_cache__/'+[v.s,v.g,v.t,host].join('-'),videoCacheWorkerUrl).href;
}catch(_){return '';}
}
function isLocalSource(raw){
return !!(videoCacheWorkerUrl&&typeof raw==='string'&&raw.startsWith(new URL('./__psn_gameplay_cache__/',videoCacheWorkerUrl).href));
}
function validSource(data){return data?.provider==='steam'?window.__psnExtraMediaUrl?.(data.fallbackUrl,'trailer')||'':data?.local&&isLocalSource(data.fallbackUrl)?data.fallbackUrl:validProxy(data?.fallbackUrl);}
const steamPreviewFailures=new Map();
function canSteamFallback(info){return (steamPreviewFailures.get(info.key)||0)<=Date.now()&&!!window.__psnResolveExtraMedia&&!info.isPort&&!info.isMinis&&!info.key.startsWith('demo:');}
function shouldTrySteam(data,info){return canSteamFallback(info)&&data?.found===false&&data.ok!==false&&data.partial!==true&&data.retry!==true&&['no_video','no_match','no_close_match'].includes(data.reason);}
async function getResult(info,renew=false,needed=null,negativeAlreadyChecked=false){
const data=await getScreenScraperResult(info,renew,needed,negativeAlreadyChecked);
if(!shouldTrySteam(data,info)||document.hidden||(needed&&!needed()))return data;
const urls=await window.__psnResolveExtraMedia(info.name,info.system,'trailer');
if(document.hidden||(needed&&!needed()))return null;
const url=urls?.find(u=>window.__psnExtraMediaUrl?.(u,'trailer'));
return url?{ok:true,found:true,provider:'steam',fallbackUrl:url}:data;
}
function getScreenScraperResult(info,renew=false,needed=null,negativeAlreadyChecked=false){
if(!renew&&!negativeAlreadyChecked){const negative=cachedPreviewNegative(info);if(negative)return Promise.resolve(negative);}
const network=()=>{if(needed&&!needed()){gameplayCacheMetrics.lookupCancelled++;return null;}return getNetworkResult(info,renew);};
if(renew||!localWorkerReady||(localBypass.get(info.key)||0)>Date.now())return Promise.resolve(network());
const requestBase=base();
let check=localChecks.get(info.key);
if(check?.requestBase!==requestBase)check=null;
if(!check){
check=(async()=>{
try{
const storageKey=sessionPrefix+info.key;
const readStored=()=>{try{return getLookupStorage().getItem(storageKey);}catch(_){return undefined;}};
const initialStored=readStored();
const saved=JSON.parse(initialStored||'null');
let raw=cache.get(info.key)?.base===requestBase?cache.get(info.key)?.value?.fallbackUrl:null;
if(saved?.base===requestBase&&saved.data?.found===true)raw=saved.data.fallbackUrl;
const url=localMediaUrl(raw);
if(url){
const response=await(await caches.open(localVideoCache)).match(url);
if(response){
const bytes=Number(response.headers.get('Content-Length'));
response.body?.cancel().catch(()=>{});
if(Number.isSafeInteger(bytes)&&bytes>=12&&bytes<=32*1024*1024&&localWorkerReady&&
localChecks.get(info.key)===check&&base()===requestBase&&readStored()===initialStored&&
(localBypass.get(info.key)||0)<=Date.now()){
try{touchSessionKey(sessionPrefix+info.key);}catch(_){}
gameplayCacheMetrics.localFileHits++;
return{found:true,local:true,fallbackUrl:url};
}
}
}
}catch(_){}
return null;
})().finally(()=>{if(localChecks.get(info.key)===check)localChecks.delete(info.key);});
check.requestBase=requestBase;
localChecks.set(info.key,check);
}
return check.then(result=>{
if(needed&&!needed()){gameplayCacheMetrics.lookupCancelled++;return null;}
if(base()!==requestBase||(localBypass.get(info.key)||0)>Date.now())return network();
const negative=cachedPreviewNegative(info);
return negative||result||network();
});
}
function transientPreviewError(data){
return data?.retry!==false&&data?.configured!==false&&!['api_auth','not_configured','invalid_video_url','api_rejected'].includes(data?.reason);
}
function rememberLookupBackoff(key,data){
if(!transientPreviewError(data))return;
const now=Date.now(),old=lookupErrorStreak.get(key);
const count=old&&now-old.at<15*60000?Math.min(3,old.count+1):1;
const delay=data?.reason==='api_incomplete_response'?60000*2**(count-1):60000;
const until=Math.max(now+delay,data?.retryAt||0,lookupRetryAfter.get(key)||0);
lookupErrorStreak.delete(key);lookupErrorStreak.set(key,{count,at:now});
lookupRetryAfter.delete(key);lookupRetryAfter.set(key,until);
while(lookupErrorStreak.size>250)lookupErrorStreak.delete(lookupErrorStreak.keys().next().value);
while(lookupRetryAfter.size>250)lookupRetryAfter.delete(lookupRetryAfter.keys().next().value);
return until;
}
function previewBlockedUntil(key){
return lookupRetryAfter.get(key)||0;
}
function cachedPreviewNegative(info){
const entry=gameplayMemoryEntry(info.key);
if(entry?.until>Date.now()){
if(entry.value?.found===false&&entry.value.ok!==false&&['no_video','no_match','no_close_match','search_unresolved'].includes(entry.value.reason))return entry.value;
if(entry.value?.found===true&&validProxy(entry.value.fallbackUrl))return null;
}
const saved=sessionResult(info);
if(saved?.data?.found!==false)return null;
rememberResult(info.key,saved.data,saved.expires);gameplayCacheMetrics.lookupStorageHits++;
return saved.data;
}
function getNetworkResult(info,renew=false){
if(renew){cache.delete(info.key);sessionResult(info,true);}
const entry=gameplayMemoryEntry(info.key);
if(entry&&entry.until>Date.now()&&(!entry.value.found||validProxy(entry.value.fallbackUrl))){
gameplayCacheMetrics.lookupMemoryHits++;rememberResult(info.key,entry.value,entry.until);return Promise.resolve(entry.value);
}
if(entry)cache.delete(info.key);
if(!renew){const saved=sessionResult(info);if(saved){gameplayCacheMetrics.lookupStorageHits++;rememberResult(info.key,saved.data,saved.expires);return Promise.resolve(saved.data);}}
const requestBase=base();
if(!requestBase)return Promise.resolve({ok:false,retry:true,reason:'server_config_pending'});
const shared=pending.get(info.key);
if(shared?.requestBase===requestBase){gameplayCacheMetrics.lookupShared++;return shared;}
const blockedUntil=lookupRetryAfter.get(info.key)||0;
if(Date.now()<blockedUntil)return Promise.resolve({ok:false,retry:true,reason:'local_cooldown',retryAt:blockedUntil});
gameplayCacheMetrics.lookupNetwork++;
const storageKey=sessionPrefix+info.key;
const readStored=()=>{try{return getLookupStorage().getItem(storageKey);}catch(_){return undefined;}};
const initialStored=readStored();
const superseded=()=>{
if(base()!==requestBase)return{ok:false,retry:true,reason:'server_config_pending'};
const currentStored=readStored();
if(pending.get(info.key)===promise&&(initialStored===undefined||currentStored===undefined||initialStored===currentStored))return null;
const saved=sessionResult(info);
if(saved){rememberResult(info.key,saved.data,saved.expires);return saved.data;}
return{ok:false,retry:true,reason:'cache_changed'};
};
const controller=new AbortController();
const deadline=setTimeout(()=>controller.abort(),PREVIEW_LOOKUP_TIMEOUT_MS);
const url=requestBase+'/api/gameplay-preview?name='+encodeURIComponent(info.name)+'&system='+info.system+(info.isPort?'&port=1':'')+(info.isMinis?'&minis=1':'')+(info.titleId?'&titleId='+encodeURIComponent(info.titleId):'');
const hint=window.__psnScreenScraperBaseHint?.(info.name)||'';
const request=resolved=>base()===requestBase
? fetch(url+resolved,{cache:'no-store',signal:controller.signal})
:Promise.reject(new Error('server_changed'));
const promise=(typeof hint==='string'?request(hint):hint.then(request))
.then(async response=>{
const data=await response.json().catch(()=>null);
if(controller.signal.aborted)throw new Error('lookup_timeout');
if(response.status===429||response.status>=500){
if(data?.configured===false)return{ok:false,data:{ok:false,retry:false,reason:'not_configured'}};
const header=response.headers?.get('Retry-After');
const seconds=header!=null&&header!==''?(Number.isFinite(Number(header))?Number(header):(Date.parse(header)-Date.now())/1000):NaN;
const retryAt=Math.max(Date.now()+Math.max(1000,Number.isFinite(seconds)?seconds*1000:(response.status===429?60000:response.status===503?5000:2000)),Math.min(Date.now()+86400000,Number(data?.retryAt)||0));
return{ok:false,data:{...data,ok:false,retry:data?.retry!==false,reason:data?.reason||(response.status===429?'rate_limited':'api_unavailable'),retryAt}};
}
return{ok:response.ok,data:response.ok?data:{...data,ok:false,retry:response.status>=500&&data?.retry!==false,reason:data?.reason||'api_unavailable'}};
})
.then(({ok,data})=>{
const newer=superseded();if(newer)return newer;
if(ok&&data?.ok===true&&data?.partial!==true&&data?.retry!==true&&typeof data?.found==='boolean'&&(data.found?validProxy(data.fallbackUrl):['no_match','no_close_match','no_video','search_unresolved'].includes(data.reason))){
lookupRetryAfter.delete(info.key);lookupErrorStreak.delete(info.key);
const expires=lookupExpiry(data);
rememberResult(info.key,data,expires);
saveSessionResult(info,data,expires);
return data;
}
const failure=ok&&data?.found===true&&data?.ok===true&&data?.partial!==true&&data?.retry!==true&&!validProxy(data.fallbackUrl)?{ok:false,retry:false,reason:'invalid_video_url'}:{...data,ok:false,retry:data?.retry!==false,reason:data?.reason||'api_unavailable'};
const retryAt=rememberLookupBackoff(info.key,failure);
return retryAt?{...failure,retryAt}:failure;
}).catch(()=>{
const newer=superseded();if(newer)return newer;
const failure={ok:false,retry:true,reason:controller.signal.aborted?'lookup_timeout':'network_error',...(controller.signal.aborted?{retryAt:Date.now()+20000}:{})};
return{...failure,retryAt:rememberLookupBackoff(info.key,failure)};
}).finally(()=>{clearTimeout(deadline);if(pending.get(info.key)===promise)pending.delete(info.key);});
promise.requestBase=requestBase;
pending.set(info.key,promise);return promise;
}
function validProxy(raw){
try{const currentBase=base();const url=new URL(raw,currentBase);return url.origin===new URL(currentBase).origin&&url.pathname==='/api/gameplay-video'&&url.searchParams.has('token')?url.href:'';}
catch(_){return '';}
}
function dispose(video){
if(!video||video.__psnPreviewDisposed)return;
video.__psnPreviewDisposed=true;
video.pause();video.removeAttribute('src');video.load();video.remove();
}
function rememberCard(parent,video){
for(const[node,old]of cardVideos){
if(old===video && node!==parent){cardVideos.delete(node);continue;}
if(node.isConnected&&old.isConnected)continue;
cardVideos.delete(node);
if(old!==active?.video)dispose(old);
}
cardVideos.delete(parent);cardVideos.set(parent,video);
while(cardVideos.size>MAX_CARD_VIDEOS){
const[node,old]=cardVideos.entries().next().value;
cardVideos.delete(node);
if(old!==active?.video)dispose(old);
}
}
function modalFrom(target){
const cover=target?.closest?.('#game-modal.show .modal-cover-wrapper');
return cover?.isConnected&&!cover.classList.contains('no-trailer')?cover:null;
}
function modalIdentity(cover){
const img=cover.querySelector('img.modal-img');
if(!img)return null;
const category=String(img.dataset.coverCategory||'').toLowerCase();
if(!['games','demos','prototypes','ports','updates'].includes(category))return null;
const isPort=category==='ports';
const mediaGame=window.psnUpdateMediaGame({cleanName:img.dataset.name||'',id:img.dataset.titleId||cover.closest('#game-modal')?.dataset.titleId,cTag:img.dataset.console},category);
const platform=String(mediaGame.cTag||'').toLowerCase().replace(/[^a-z0-9]/g,'');
const system=systems[platform]||(isPort?59:0);if(!system)return null;
const name=cleanName(mediaGame.cleanName);
if(name.length<3||name.length>140)return null;
const serial=String(img.dataset.titleId||cover.closest('#game-modal')?.dataset.titleId||'').trim().toUpperCase().replace(/[-_ .]/g,'');
if(category==='demos')return demoGameplayIdentity(name,system,platform);
const titleId=!isPort&&/^[A-Z]{4}\d{5}$/.test(serial)?serial:'';
return{name,system,isPort,titleId,isMinis:platform==='minis',key:(isPort?'port':platform==='minis'?'minis':system)+':'+(titleId||normalized(name))};
}
let regionWarm=null,parkedHost=null,modalWarm=null,handoff=null;
const parkedVideos=new Map();
// Match the existing decoder-cap classes. More RAM permits faster revisits,
// without holding unused players indefinitely or evicting disk/URL caches.
// Unknown memory keeps the middle budget (as with the existing decoder cap).
const PREPARED_VIDEO_IDLE_MS=memoryGB>0&&memoryGB<=2?120000:memoryGB>=8?600000:300000;
let idleVideoTimer=0,idleVideoDue=0;
function scheduleIdleVideoCleanup(){
let due=Infinity;
for(const video of parkedVideos.values())due=Math.min(due,video.__psnPreviewIdleUntil||Infinity);
if(regionWarm?.video)due=Math.min(due,regionWarm.video.__psnPreviewIdleUntil||Infinity);
const next=Number.isFinite(due)?due:0;
if(idleVideoTimer&&idleVideoDue===next)return;
if(idleVideoTimer)clearTimeout(idleVideoTimer);
idleVideoTimer=0;idleVideoDue=next;
if(next)idleVideoTimer=setTimeout(reapIdleVideos,Math.max(0,next-Date.now()));
}
function releaseRegionWarmVideo(warm){
const video=warm?.video;
if(!video)return;
warm.video=null;warm.host?.remove();warm.host=null;
dispose(video);
}
function reapIdleVideos(){
if(idleVideoTimer)clearTimeout(idleVideoTimer);
idleVideoTimer=0;idleVideoDue=0;
const now=Date.now();
for(const[key,video]of parkedVideos){
if(!video.__psnPreviewIdleUntil||video.__psnPreviewIdleUntil>now)continue;
parkedVideos.delete(key);dispose(video);
}
if(regionWarm?.video?.__psnPreviewIdleUntil&&regionWarm.video.__psnPreviewIdleUntil<=now)releaseRegionWarmVideo(regionWarm);
if(parkedHost&&!parkedHost.childNodes.length){parkedHost.remove();parkedHost=null;}
scheduleIdleVideoCleanup();
}
function getParkedHost(){
if(!parkedHost||!parkedHost.isConnected){
parkedHost=document.createElement('div');
parkedHost.setAttribute('aria-hidden','true');
parkedHost.setAttribute('data-psn-transient-visual','1');
parkedHost.setAttribute('data-psn-gameplay-parking','1');
parkedHost.style.cssText='position:fixed;left:-10000px;top:0;width:1px;height:1px;overflow:hidden;visibility:hidden;pointer-events:none;';
document.body.appendChild(parkedHost);
}
return parkedHost;
}
function trimParkedVideos(reserve=0){
const now=Date.now();
for(const[key,video]of parkedVideos){
if(video.isConnected&&!video.error&&now-Number(video.dataset.preparedAt||0)<=VIDEO_RECHECK_MS&&
(!video.__psnPreviewIdleUntil||video.__psnPreviewIdleUntil>now))continue;
parkedVideos.delete(key);dispose(video);
}
if(!parkedVideos.size){scheduleIdleVideoCleanup();return;}
// The sum is an upper bound (some live roles may share one element). When
// neither cap can be exceeded, avoid constructing and walking a live Set.
const liveUpper=cardVideos.size+Number(!!active?.video)+Number(!!regionWarm?.video)+Number(!!touchPress?.video)+Number(!!modalWarm?.video)+Number(!!handoff?.video);
if((!previewScope||parkedVideos.size<=MAX_CROSS_VIEW_VIDEOS)&&parkedVideos.size+liveUpper+reserve<=MAX_CARD_VIDEOS){
scheduleIdleVideoCleanup();return;
}
const live=new Set(cardVideos.values());
if(active?.video)live.add(active.video);
if(regionWarm?.video)live.add(regionWarm.video);
if(touchPress?.video)live.add(touchPress.video);
if(modalWarm?.video)live.add(modalWarm.video);
if(handoff?.video)live.add(handoff.video);
let foreign=0;
if(previewScope&&parkedVideos.size>MAX_CROSS_VIEW_VIDEOS){
for(const video of parkedVideos.values())if(video.__psnPreviewScope!==previewScope)foreign++;
for(const[key,video]of parkedVideos){
if(foreign<=MAX_CROSS_VIEW_VIDEOS)break;
if(video.__psnPreviewScope===previewScope)continue;
parkedVideos.delete(key);dispose(video);foreign--;
}
}
while(parkedVideos.size&&parkedVideos.size+live.size+reserve>MAX_CARD_VIDEOS){
const[key,video]=parkedVideos.entries().next().value;
parkedVideos.delete(key);dispose(video);
}
scheduleIdleVideoCleanup();
}
function isPreviewFullyBuffered(video){
try{
const duration=video.duration;
if(!Number.isFinite(duration)||duration<=0)return false;
const buffered=video.buffered;
return buffered.length===1&&buffered.start(0)<.1&&buffered.end(0)>=duration-.1;
}catch(_){return false;}
}
function parkVideo(video,finishShown=false){
if(!video)return;
for(const[node,old]of cardVideos)if(old===video)cardVideos.delete(node);
if(video.error||!video.dataset.previewKey||video.__psnPreviewDisposed){dispose(video);return;}
const complete=isPreviewFullyBuffered(video);
if(!complete&&(finishShown||video.readyState<2||video.networkState===2)){
dispose(video);return;
}
const key=video.dataset.previewKey;
const previous=parkedVideos.get(key);
if(previous&&previous!==video)dispose(previous);
video.pause();video.classList.remove('is-ready');
video.__psnPreviewIdleUntil=Date.now()+PREPARED_VIDEO_IDLE_MS;
parkedVideos.delete(key);parkedVideos.set(key,video);
getParkedHost().appendChild(video);
trimParkedVideos();
}
function adoptParkedVideo(info,parent,isModal){
const video=parkedVideos.get(info.key);
if(!video)return null;
parkedVideos.delete(info.key);
scheduleIdleVideoCleanup();
if(video.error||!video.isConnected||Date.now()-Number(video.dataset.preparedAt||0)>VIDEO_RECHECK_MS||
(video.__psnPreviewIdleUntil&&Date.now()>=video.__psnPreviewIdleUntil)){
dispose(video);return null;
}
video.__psnPreviewScope=previewScope||video.__psnPreviewScope;
parent.appendChild(video);
if(isModal)modalVideos.set(parent,video);else rememberCard(parent,video);
return video;
}
function hasPreparedVideo(key){
if(active&&!active.card.isConnected)stop();
const now=Date.now();
trimParkedVideos();
for(const[node,video]of cardVideos){
if(node.isConnected&&video.isConnected&&!video.error&&now-Number(video.dataset.preparedAt||0)<=VIDEO_RECHECK_MS)continue;
cardVideos.delete(node);
if(video!==active?.video)dispose(video);
}
if(parkedVideos.has(key))return true;
if(active?.video?.dataset.previewKey===key&&usablePrepared(active.video))return true;
if(modalWarm?.key===key&&usablePrepared(modalWarm.video))return true;
if(handoff?.video?.dataset.previewKey===key&&usablePrepared(handoff.video))return true;
if(touchPress?.info?.key===key&&touchPress.video?.isConnected&&!touchPress.video.error&&!touchPress.video.__psnPreviewDisposed)return true;
if(regionWarm?.key===key&&regionWarm.video?.isConnected&&!regionWarm.video.error&&now-Number(regionWarm.video.dataset.preparedAt||0)<=VIDEO_RECHECK_MS&&
(!regionWarm.video.__psnPreviewIdleUntil||regionWarm.video.__psnPreviewIdleUntil>now))return true;
for(const video of cardVideos.values())if(video.dataset.previewKey===key)return true;
return false;
}
function bindPreviewEvents(video,info){
if(video.__psnPreviewBound)return;
video.__psnPreviewBound=true;
video.addEventListener('playing',()=>{
if(active?.video===video){
if(!active.sampled){
active.sampled=true;
const now=performance.now();
videoSamples.push({key:info.key,input:active.touch?'touch':'mouse',source:isLocalSource(video.dataset.previewUrl)?'local':active.lookupDone?'network-or-http-cache':'prepared',lookupWaitMs:active.lookupDone?Math.round(active.lookupDone-active.started):0,sourceToPlayingMs:video.__psnSourceAssignedAt?Math.round(now-video.__psnSourceAssignedAt):null,firstPlayingMs:Math.round(now-active.started)});
if(videoSamples.length>50)videoSamples.shift();
}
revealVideo(active,video);recentVideoErrors=[];videoBlockedUntil=0;mediaLookupFailures.delete(info.key);}
});
const refresh=()=>{if(active?.video===video)updateProgress(active,video);};
for(const name of['progress','loadedmetadata','loadeddata','canplay','durationchange'])video.addEventListener(name,refresh);
video.addEventListener('error',()=>{
if(video.__psnPreviewDisposed)return;
const now=Date.now();
if(modalWarm?.video===video)modalWarm.video=null;
if(handoff?.video===video){clearTimeout(handoff.timer);handoff=null;}
if(isLocalSource(video.dataset.previewUrl)){
localBypass.delete(info.key);localBypass.set(info.key,now+60000);
while(localBypass.size>250)localBypass.delete(localBypass.keys().next().value);
if(regionWarm?.video===video){regionWarm.state='error';regionWarm.retryAfter=0;releaseRegionWarmVideo(regionWarm);}
if(parkedVideos.get(info.key)===video)parkedVideos.delete(info.key);
scheduleIdleVideoCleanup();
for(const[node,old]of cardVideos)if(old===video)cardVideos.delete(node);
if(active?.modal&&modalVideos.get(active.card)===video)modalVideos.delete(active.card);
const current=active?.video===video?active:null;
if(current){clearTimeout(current.timer);current.video=null;current.lookup=null;}
dispose(video);
if(current&&previewAllowed(current)){
current.lookupDone=null;
if(!current.progress)armProgress(current,current.modal?current.card:current.card.querySelector('.game-img-container'));
if(current.progress)armProgressDeadline(current,current.progress,PREVIEW_WAIT_LIMIT_MS);
current.lookup=getNetworkResult(info);play(current,info);
}
return;
}
if(video.dataset.previewProvider==='steam'){
steamPreviewFailures.delete(info.key);steamPreviewFailures.set(info.key,now+60000);
while(steamPreviewFailures.size>128)steamPreviewFailures.delete(steamPreviewFailures.keys().next().value);
if(regionWarm?.video===video){regionWarm.state='error';regionWarm.retryAfter=now+30000;releaseRegionWarmVideo(regionWarm);}
if(parkedVideos.get(info.key)===video)parkedVideos.delete(info.key);
scheduleIdleVideoCleanup();
for(const[node,old]of cardVideos)if(old===video)cardVideos.delete(node);
const current=active?.video===video?active:null;
if(current){if(current.modal&&modalVideos.get(current.card)===video)modalVideos.delete(current.card);if(!current.progress)armProgress(current,current.modal?current.card:current.card.querySelector('.game-img-container'));showProgressStatus(current,'error');stop(true,false,false);}
dispose(video);return;
}
recentVideoErrors=recentVideoErrors.filter(item=>now-item.at<30000&&item.key!==info.key);recentVideoErrors.push({key:info.key,at:now});
if(recentVideoErrors.length>=3)videoBlockedUntil=Math.max(videoBlockedUntil,now+Math.min(60000,5000*2**Math.min(4,recentVideoErrors.length-3)));
for(const[key,until]of failures)if(until<=now)failures.delete(key);
failures.set(info.key,now+(video.error?.code===2?3000:15000));
while(failures.size>250)failures.delete(failures.keys().next().value);
const previousFailure=mediaLookupFailures.get(info.key)||0;
if(video.error?.code!==2&&previousFailure&&now-previousFailure<300000){cache.delete(info.key);sessionResult(info,true);mediaLookupFailures.delete(info.key);}
else{mediaLookupFailures.delete(info.key);mediaLookupFailures.set(info.key,now);}
while(mediaLookupFailures.size>250)mediaLookupFailures.delete(mediaLookupFailures.keys().next().value);
if(regionWarm?.video===video){regionWarm.state='error';regionWarm.retryAfter=now+30000;releaseRegionWarmVideo(regionWarm);}
if(parkedVideos.get(info.key)===video)parkedVideos.delete(info.key);
scheduleIdleVideoCleanup();
for(const[node,old]of cardVideos)if(old===video)cardVideos.delete(node);
if(active?.modal&&modalVideos.get(active.card)===video)modalVideos.delete(active.card);
const current=active?.video===video?active:null;
if(current){
if(!current.progress)armProgress(current,current.modal?current.card:current.card.querySelector('.game-img-container'));
if(video.error?.code===2){
clearTimeout(current.timer);current.video=null;current.lookup=null;dispose(video);
retryPreview(current,info,{reason:'video_network_error',retry:true});return;
}
showProgressStatus(current,'error');stop(true);
}
dispose(video);
});
}
function adoptRegionVideo(info,parent,isModal){
const warm=regionWarm;
const video=warm?.key===info.key?warm.video:null;
if(!video)return null;
if(!video.isConnected||video.error||Date.now()-Number(video.dataset.preparedAt||0)>VIDEO_RECHECK_MS||
(video.__psnPreviewIdleUntil&&Date.now()>=video.__psnPreviewIdleUntil)){
releaseRegionWarmVideo(warm);scheduleIdleVideoCleanup();
return null;
}
for(const[node,old]of cardVideos)if(old===video)cardVideos.delete(node);
video.__psnPreviewScope=previewScope||video.__psnPreviewScope;
parent.appendChild(video);
warm.host?.remove();warm.host=null;warm.video=null;
scheduleIdleVideoCleanup();
if(isModal)modalVideos.set(parent,video);else rememberCard(parent,video);
bindPreviewEvents(video,info);
return video;
}
function usablePrepared(video,requireConnected=true){
return !!(video&&(!requireConnected||video.isConnected)&&!video.error&&!video.__psnPreviewDisposed&&Date.now()-Number(video.dataset.preparedAt||0)<=VIDEO_RECHECK_MS);
}
function moveToWarmHost(video){
for(const[node,old]of cardVideos)if(old===video)cardVideos.delete(node);
video.pause();video.classList.remove('is-ready');
getParkedHost().appendChild(video);
}
const MIN_BACKGROUND_COMPLETION_VIEW_MS=1000;
function requestGameplayCompletion(video){
if(!video?.__psnCacheFinishEligible||!validProxy(video.dataset.previewUrl)||isLocalSource(video.dataset.previewUrl))return false;
const controller=navigator.serviceWorker?.controller;
if(controller?.scriptURL!==videoCacheWorkerUrl)return false;
try{controller.postMessage({type:'psn-gameplay-cache-finish',url:video.dataset.previewUrl});gameplayCacheMetrics.completionRequests++;return true;}catch(_){return false;}
}
function finishPrepared(video){
if(!video)return;
if(video.__psnModalCacheConfirmed)requestGameplayCompletion(video);
parkVideo(video,!!video.__psnModalCacheConfirmed&&localWorkerVersion>=5);
}
function releaseHandoff(){
const old=handoff;handoff=null;
if(old){clearTimeout(old.timer);finishPrepared(old.video);}
}
function holdForModal(video){
if(!usablePrepared(video)){dispose(video);return;}
releaseHandoff();moveToWarmHost(video);
const entry={video,timer:null};handoff=entry;
entry.timer=setTimeout(()=>{if(handoff===entry)releaseHandoff();},900);
}
function takeHandoff(info,parent,isModal){
if(handoff?.video?.dataset.previewKey!==info.key)return null;
const entry=handoff;handoff=null;clearTimeout(entry.timer);
const video=entry.video;
if(!usablePrepared(video)){dispose(video);return null;}
parent.appendChild(video);
if(isModal)modalVideos.set(parent,video);else rememberCard(parent,video);
return video;
}
function takeModalWarm(info,parent,isModal){
if(!isModal||modalWarm?.key!==info.key||!modalWarm.video)return null;
const video=modalWarm.video;modalWarm.video=null;
if(!usablePrepared(video)){dispose(video);return null;}
parent.appendChild(video);modalVideos.set(parent,video);
return video;
}
function releaseModalWarm(){
const old=modalWarm;modalWarm=null;
if(active?.modal)stop();
if(old?.video)finishPrepared(old.video);
}
window.__psnReleaseModalGameplay=releaseModalWarm;
window.__psnPrepareModalGameplay=function(root){
const cover=root?.querySelector('.modal-cover-wrapper:not(.no-trailer)');
const info=cover&&modalIdentity(cover);
if(!info||document.hidden||reducedMotion?.matches){releaseModalWarm();return;}
if(modalWarm?.key===info.key){
if(active?.modal&&active.card!==cover)stop();
modalWarm.cover=cover;return;
}
releaseModalWarm();
const warm={key:info.key,cover,video:null};modalWarm=warm;
if(active&&!active.modal)stop(false,active.key===info.key);
const adopt=()=>{
let video=takeHandoff(info,getParkedHost(),true)||adoptParkedVideo(info,getParkedHost(),true)||adoptRegionVideo(info,getParkedHost(),true);
if(!video){
for(const candidate of cardVideos.values())if(candidate.dataset.previewKey===info.key&&usablePrepared(candidate)){video=candidate;break;}
}
if(video){modalVideos.delete(getParkedHost());moveToWarmHost(video);warm.video=video;return true;}
return false;
};
if(adopt())return;
const connection=navigator.connection||navigator.mozConnection||navigator.webkitConnection;
if(connection?.saveData||/^(slow-2g|2g)$/.test(connection?.effectiveType||''))return;
getResult(info,false,()=>modalWarm===warm&&warm.cover.isConnected&&modalVisible()&&!document.hidden).then(data=>{
if(modalWarm!==warm||!warm.cover.isConnected||!modalVisible()||document.hidden||reducedMotion?.matches)return;
if(active?.modal&&active.key===info.key)return;
if(adopt()||hasPreparedVideo(info.key))return;
const url=data?.found?validSource(data):'';
if(!url||(failures.get(info.key)||0)>Date.now()||Date.now()<videoBlockedUntil)return;
trimParkedVideos(1);
const video=document.createElement('video');
video.className='psn-gameplay-preview-video';video.muted=true;video.defaultMuted=true;video.playsInline=true;
video.loop=true;video.preload='metadata';video.setAttribute('aria-hidden','true');video.setAttribute('disablepictureinpicture','');
video.dataset.previewUrl=url;video.dataset.previewKey=info.key;video.dataset.preparedAt=String(Date.now());
video.__psnPreviewScope=previewScope;
warm.video=video;bindPreviewEvents(video,info);
getParkedHost().appendChild(video);setPreviewSource(video,url);
}).catch(()=>{});
};
function regionGameInfo(game,category){
game=window.psnUpdateMediaGame(game,category);
const cat=String(category||'').toLowerCase();
if(!game||!['games','demos','prototypes','ports','updates'].includes(cat))return null;
const isPort=cat==='ports';
const platform=String(game.cTag||game.console||'').toLowerCase().replace(/[^a-z0-9]/g,'');
const system=systems[platform]||(isPort?59:0);
const name=cleanName(game.cleanName||game.name||game.title||'');
if(!system||name.length<3||name.length>140)return null;
const serial=String(game.titleId||game.titleID||game.id||'').trim().toUpperCase().replace(/[-_ .]/g,'');
if(cat==='demos')return demoGameplayIdentity(name,system,platform);
const titleId=!isPort&&/^[A-Z]{4}\d{5}$/.test(serial)?serial:'';
return{name,system,isPort,titleId,isMinis:platform==='minis',key:(isPort?'port':platform==='minis'?'minis':system)+':'+(titleId||normalized(name))};
}
window.__psnPrefetchRegionsGameplay=function(game,category='games'){
if(document.hidden)return;
const info=regionGameInfo(game,category);
if(!info)return;
if(regionWarm?.key===info.key){
if(regionWarm.state==='pending')return;
if((regionWarm.state==='missing'||regionWarm.state==='error')&&Date.now()<regionWarm.retryAfter)return;
if(regionWarm.state==='found'&&hasPreparedVideo(info.key))return;
}
const prior=regionWarm;
regionWarm=null;
if(prior){
if(prior.video && prior.video!==active?.video)parkVideo(prior.video);
prior.host?.remove();
}
scheduleIdleVideoCleanup();
const warm={key:info.key,video:null,host:null,state:'pending',retryAfter:0};
regionWarm=warm;
getResult(info,false,()=>regionWarm===warm&&!document.hidden).then(async data=>{
if(regionWarm!==warm)return;
const url=data?.found?validSource(data):'';
if(!url){
warm.state=data?.found===false&&data?.ok!==false?'missing':'error';
warm.retryAfter=warm.state==='missing'?Date.now()+120000:Math.max(Date.now()+1000,Number(data?.retryAt)||previewBlockedUntil(info.key)||Date.now()+30000);
return;
}
warm.state='found';
const connection=navigator.connection||navigator.mozConnection||navigator.webkitConnection;
if(reducedMotion?.matches||(!mouseHover?.matches&&!navigator.maxTouchPoints)||document.hidden||connection?.saveData||/^(slow-2g|2g)$/.test(connection?.effectiveType||''))return;
if(regionWarm!==warm||document.hidden||(active&&active.key!==info.key)||hasPreparedVideo(info.key))return;
trimParkedVideos(1);
const host=document.createElement('div');
host.setAttribute('aria-hidden','true');
host.setAttribute('data-psn-transient-visual','1');
host.setAttribute('data-psn-gameplay-parking','1');
host.style.cssText='position:fixed;left:-10000px;top:0;width:1px;height:1px;overflow:hidden;visibility:hidden;pointer-events:none;';
const video=document.createElement('video');
video.className='psn-gameplay-preview-video';
video.muted=true;video.defaultMuted=true;video.playsInline=true;
video.loop=true;video.preload='metadata';
video.setAttribute('aria-hidden','true');video.setAttribute('disablepictureinpicture','');
video.dataset.previewUrl=url;video.dataset.previewKey=info.key;video.dataset.preparedAt=String(Date.now());
video.__psnPreviewScope=previewScope||'view-browse';
warm.video=video;warm.host=host;
video.__psnPreviewIdleUntil=Date.now()+PREPARED_VIDEO_IDLE_MS;
bindPreviewEvents(video,info);
host.appendChild(video);document.body.appendChild(host);
setPreviewSource(video,url);
scheduleIdleVideoCleanup();
}).catch(()=>{if(regionWarm===warm){warm.state='error';warm.retryAfter=Date.now()+30000;}});
};
window.__psnPrefetchBrowseGameplay=function(game,category='games'){
const info=regionGameInfo(game,category);
if(!info||hasPreparedVideo(info.key))return;
window.__psnPrefetchRegionsGameplay(game,category);
};
let browseSinglePreviewTimer=0,browseSinglePreviewRequest=0;
window.__psnScheduleBrowseSingleGameplay=function(game,category='games'){
clearTimeout(browseSinglePreviewTimer);
const request=++browseSinglePreviewRequest;
if(!game||document.hidden)return;
const info=regionGameInfo(game,category);
if(!info)return;
const check=remaining=>{
if(request!==browseSinglePreviewRequest||document.hidden)return;
const browse=document.getElementById('view-browse');
const grid=document.getElementById('database-grid');
if(!browse||getComputedStyle(browse).display==='none'||!document.getElementById('search-input')?.value.trim())return;
const cards=grid?.querySelectorAll(':scope > .game-card:not(.skeleton-card)');
if(cards?.length===1&&identity(cards[0])?.key===info.key){
window.__psnPrefetchBrowseGameplay(game,category);
}else if(remaining>0){
browseSinglePreviewTimer=setTimeout(()=>check(remaining-1),220);
}
};
browseSinglePreviewTimer=setTimeout(()=>check(3),260);
};
function progressBar(parent){
let bar=parent.querySelector(':scope > .psn-gameplay-preview-progress');
if(!bar){
bar=document.createElement('div');bar.className='psn-gameplay-preview-progress';bar.setAttribute('aria-hidden','true');
bar.setAttribute('data-psn-transient-visual','1');
bar.appendChild(document.createElement('span'));parent.appendChild(bar);
}
return bar;
}
function hideProgress(current){
clearTimeout(current.progressDeadline);current.progressDeadline=null;
const bar=current.progress;
if(!bar)return;
clearTimeout(bar.__psnRemovalTimer);
bar.classList.remove('is-loading','is-checking','is-no-video','is-no-match','is-error');
current.progress=null;
bar.__psnRemovalTimer=setTimeout(()=>{if(!bar.classList.contains('is-loading')&&!bar.classList.contains('is-no-video')&&!bar.classList.contains('is-no-match')&&!bar.classList.contains('is-error'))bar.remove();},220);
}
function showProgressStatus(current,status){
if(active!==current||!current.progress)return;
clearTimeout(current.progressDeadline);current.progressDeadline=null;
const bar=current.progress;
clearTimeout(bar.__psnRemovalTimer);
bar.firstElementChild.style.transform='scaleX(1)';
bar.classList.remove('is-loading','is-checking','is-no-video','is-no-match','is-error');
bar.classList.add(status==='no-video'?'is-no-video':status==='no-match'?'is-no-match':'is-error');
const duration=status==='no-video'||status==='no-match'?860:720;
bar.__psnRemovalTimer=setTimeout(()=>{if(current.progress===bar)hideProgress(current);},duration);
}
function updateProgress(current,video){
const bar=current.progress;
if(!bar||active!==current)return;
let ratio=0;
const duration=video?.duration;
if(Number.isFinite(duration)&&duration>0){
try{
const buffered=video.buffered;
for(let i=0;i<buffered.length;i++){
if(buffered.start(i)<=0.1)ratio=Math.max(ratio,buffered.end(i)/duration);
}
}catch(_){}
}
current.bufferRatio=Math.max(current.bufferRatio||0,Math.min(1,ratio));
if(current.bufferRatio>0&&bar.classList.contains('is-checking'))bar.classList.remove('is-checking');
const fill='scaleX('+Number(current.bufferRatio.toFixed(3))+')';
if(bar.firstElementChild.style.transform!==fill)bar.firstElementChild.style.transform=fill;
}
function armProgressDeadline(current,bar,remaining){
clearTimeout(current.progressDeadline);
current.progressDeadline=setTimeout(()=>{
if(active!==current||current.progress!==bar)return;
if(!current.video)rememberLookupBackoff(current.key,{retry:true,reason:'lookup_timeout'});
showProgressStatus(current,'error');
stop(true,false,false);
},Math.max(0,remaining));
}
function armProgress(current,parent){
if(!parent)return;
const bar=progressBar(parent);
clearTimeout(bar.__psnRemovalTimer);
bar.classList.remove('is-no-video','is-no-match','is-error');
current.progress=bar;
current.bufferRatio=0;
bar.firstElementChild.style.transform='scaleX(0)';
bar.classList.add('is-loading','is-checking');
const now=performance.now();
armProgressDeadline(current,bar,current.lookupDone!=null?PREVIEW_MEDIA_START_LIMIT_MS:PREVIEW_WAIT_LIMIT_MS-(now-current.started));
}
function stop(keepProgress=false,transfer=false,finish=true){
if(!active)return;
const old=active;active=null;
syncGameplayPriority();
touchObserver?.disconnect();touchObserver=null;
clearTimeout(old.timer);clearTimeout(old.progressDeadline);old.progressDeadline=null;
if(!keepProgress)hideProgress(old);
if(old.video){
if(old.cacheConfirmed&&old.revealedAt!=null&&performance.now()-old.revealedAt>=MIN_BACKGROUND_COMPLETION_VIEW_MS)old.video.__psnCacheFinishEligible=true;
if(old.modal&&modalVideos.get(old.card)===old.video)modalVideos.delete(old.card);
if(old.cacheConfirmed&&old.modal)old.video.__psnModalCacheConfirmed=true;
if(finish&&old.modal&&modalWarm?.key===old.key&&usablePrepared(old.video,false)&&!document.hidden&&(isPreviewFullyBuffered(old.video)||(old.video.readyState>=2&&old.video.networkState!==2))){
if(modalWarm.video&&modalWarm.video!==old.video)finishPrepared(modalWarm.video);
moveToWarmHost(old.video);modalWarm.video=old.video;return;
}
if(transfer&&usablePrepared(old.video)){
if(old.cacheConfirmed)old.video.__psnModalCacheConfirmed=true;
holdForModal(old.video);return;
}
if(finish&&(old.cacheConfirmed||old.video.__psnModalCacheConfirmed)&&!isLocalSource(old.video.dataset.previewUrl)){
if(old.video.__psnCacheFinishEligible)requestGameplayCompletion(old.video);
else gameplayCacheMetrics.shortHoverCompletionSkipped++;
}
old.video.pause();old.video.classList.remove('is-ready');
parkVideo(old.video,!finish||((old.cacheConfirmed||old.video.__psnModalCacheConfirmed)&&localWorkerVersion>=5));
}
}
function previewAllowed(current){
return !window.psnLabOff?.("gameplay")&&active===current&&current.card.isConnected&&!document.hidden&&!window.isPsnScrollHoverLocked()&&
(current.modal?modalVisible():!modalVisible());
}
function retryPreview(current,info,data){
if(!previewAllowed(current))return;
if(data?.reason==='local_cooldown' && !current.progress)return;
showProgressStatus(current,'error');
const sample={key:info.key,input:current.touch?'touch':'mouse',source:'error',reason:data?.reason||'api_unavailable',attempt:1,lookupWaitMs:Math.round(performance.now()-current.started),firstPlayingMs:null};
videoSamples.push(sample);if(videoSamples.length>50)videoSamples.shift();
}
function revealVideo(current,video){
if(current.video!==video||!previewAllowed(current))return;
const delay=current.revealAt-Date.now();
if(delay>0){
clearTimeout(current.timer);
current.timer=setTimeout(()=>revealVideo(current,video),delay);
}else if(video.readyState>=2&&!video.paused){
video.classList.add('is-ready');hideProgress(current);
if(current.revealedAt==null)current.revealedAt=performance.now();
if(!current.cacheConfirmed&&validProxy(video.dataset.previewUrl)&&!isLocalSource(video.dataset.previewUrl)){
current.cacheConfirmed=true;
const controller=navigator.serviceWorker?.controller;
if(controller?.scriptURL===videoCacheWorkerUrl){
try{controller.postMessage({type:'psn-gameplay-cache-confirm',url:video.dataset.previewUrl});}catch(_){}
}
}
}
}
function cachedVideo(current,info,parent){
const registry=current.modal?modalVideos:cardVideos;
let video=registry.get(parent);
if(video&&(!usablePrepared(video)||video.dataset.previewKey!==info.key)){
registry.delete(parent);dispose(video);video=null;
}
const wasRegistered=!!video;
video=video||takeModalWarm(info,parent,current.modal)||takeHandoff(info,parent,current.modal)||
adoptParkedVideo(info,parent,current.modal)||adoptRegionVideo(info,parent,current.modal);
if(!usablePrepared(video)||video.dataset.previewKey!==info.key)return false;
current.video=video;
if(video.preload==='metadata')video.preload='auto';
if(!current.modal&&(wasRegistered||cardVideos.get(parent)!==video))rememberCard(parent,video);
if(video.readyState<2){
if(!current.progress)armProgress(current,parent);
updateProgress(current,video);
 }
schedulePlayback(current,video,parent);
return true;
}
function schedulePlayback(current,video,parent){
const start=()=>{
if(!previewAllowed(current)||current.video!==video)return;
video.play().catch(()=>{
if(active!==current||current.video!==video||video.classList.contains('is-ready')||video.error?.code===2)return;
if(!current.progress)armProgress(current,parent);
showProgressStatus(current,'error');stop(true);
});
};
const delay=current.modal||current.touch?0:current.revealAt-Date.now();
if(delay>0)current.timer=setTimeout(start,delay);else start();
}
async function play(current,info,initialParent=null){
const parent=initialParent||(current.modal?current.card:current.card.querySelector('.game-img-container'));
if(!parent){if(active===current)hideProgress(current);return;}
if(!initialParent&&cachedVideo(current,info,parent))return;
const data=await(current.lookup||getResult(info,false,()=>previewAllowed(current)));
if(!previewAllowed(current))return;
current.lookupDone=performance.now();
if(cachedVideo(current,info,parent))return;
if(!data?.found){
if(data?.ok!==false&&data?.found===false&&data?.partial!==true&&data?.retry!==true&&['no_video','no_match','no_close_match','search_unresolved'].includes(data.reason)){
if(!current.progress)armProgress(current,parent);
showProgressStatus(current,data.reason==='no_video'?'no-video':'no-match');
}
else retryPreview(current,info,data);
return;
}
if(!data.local&&(failures.get(info.key)||0)>Date.now()){retryPreview(current,info,{reason:'video_cooldown',retry:true});return;}
let url=validSource(data);
if(!url){retryPreview(current,info,{reason:'invalid_video_url',retry:false});return;}
if(!data.local&&data.provider!=='steam'&&(localBypass.get(info.key)||0)>Date.now()){const fresh=new URL(url);fresh.searchParams.set('psn-cache-bypass','1');url=fresh.href;}
let video=(current.modal?modalVideos.get(parent):cardVideos.get(parent))||
takeModalWarm(info,parent,current.modal)|| takeHandoff(info,parent,current.modal)|| adoptParkedVideo(info,parent,current.modal)|| adoptRegionVideo(info,parent,current.modal);
if(video&&(video.dataset.previewKey!==info.key||video.dataset.previewUrl!==url||Date.now()-Number(video.dataset.preparedAt||0)>VIDEO_RECHECK_MS)){
if(current.modal)modalVideos.delete(parent);else cardVideos.delete(parent);
dispose(video);video=null;
}
if(!video){
trimParkedVideos(1);
video=document.createElement('video');
video.className='psn-gameplay-preview-video';video.muted=true;video.defaultMuted=true;video.playsInline=true;
video.loop=true;video.preload='auto';video.setAttribute('aria-hidden','true');video.setAttribute('disablepictureinpicture','');
video.dataset.previewUrl=url;video.dataset.previewKey=info.key;video.dataset.preparedAt=String(Date.now());
video.__psnPreviewScope=previewScope;
bindPreviewEvents(video,info);
parent.appendChild(video);setPreviewSource(video,url);
if(current.modal)modalVideos.set(parent,video);
}
current.video=video;
if(!current.modal&&cardVideos.get(parent)!==video)rememberCard(parent,video);
if(video.readyState<2){
if(!current.progress)armProgress(current,parent);
else armProgressDeadline(current,current.progress,PREVIEW_MEDIA_START_LIMIT_MS);
}
schedulePlayback(current,video,parent);
}
let rearmAfterModal=false;
function modalVisible(){
const modal=document.getElementById('game-modal');
return !!(modal &&(modal.classList.contains('show')|| modal.style.display==='flex'));
}
function startPreview(target,touch=false,prepared=null,resolved=null){
if(window.psnLabOff?.("gameplay"))return false;
if(document.hidden||reducedMotion?.matches||(touch?window.isPsnScrollHoverLocked():window.isPsnMouseHoverBlocked()))return false;
const modal=resolved?resolved.modal:modalFrom(target);
if(!modal&&modalVisible())return false;
const card=resolved?resolved.card:modal||cardFrom(target);
if(!card||(active&&active.card===card))return false;
stop();
const info=modal?modalIdentity(modal):identity(card);
if(!info)return false;
if(!modal){
const scope=card.closest('.view-section')?.id||card.closest('[id$="-grid"]')?.id||'';
if(scope&&scope!==previewScope){previewScope=scope;trimParkedVideos();}
}
rearmAfterModal=false;
if(regionWarm&&regionWarm.key!==info.key&&regionWarm.video?.networkState===2){
const warm=regionWarm;regionWarm=null;
parkVideo(warm.video);warm.host?.remove();scheduleIdleVideoCleanup();
}
const current={card,key:info.key,modal:!!modal,touch,timer:null,lookup:null,video:null,progress:null,bufferRatio:0,started:performance.now(),revealAt:Date.now()+(touch?0:HOVER_REVEAL_DELAY_MS)};active=current;
// Count intent time toward the existing reveal delay.
if(!touch&&!modal&&!prepared){
current.timer=setTimeout(()=>{
current.timer=null;
if(!previewAllowed(current)||window.isPsnMouseHoverBlocked()||!card.matches(':hover')||identity(card)?.key!==current.key){
if(active===current)stop();return;
}
beginPreview(current,info,card,modal,touch,prepared);
},150);
return true;
}
return beginPreview(current,info,card,modal,touch,prepared);
}
function beginPreview(current,info,card,modal,touch,prepared){
syncGameplayPriority();
if(touch)watchTouchCard(current);
const parent=modal?card:card.querySelector('.game-img-container');
if(parent&&cachedVideo(current,info,parent))return true;
const negative=cachedPreviewNegative(info);
if(parent&&negative&&!shouldTrySteam(negative,info)&&previewAllowed(current)){
current.progress=progressBar(parent);
showProgressStatus(current,negative.reason==='no_video'?'no-video':'no-match');
return true;
}
if(Date.now()>=previewBlockedUntil(info.key))armProgress(current,parent);
if(!previewAllowed(current)){stop();return false;}
if(parent&&prepared?.info?.key===info.key&&prepared.video&&!prepared.video.error&&!prepared.video.__psnPreviewDisposed){
const video=prepared.video;prepared.video=null;
video.__psnPreviewScope=previewScope;
parent.appendChild(video);rememberCard(parent,video);
if(cachedVideo(current,info,parent))return true;
}
current.lookup=prepared?.info?.key===info.key&&prepared.lookup?prepared.lookup:getResult(info,false,()=>previewAllowed(current),true);
play(current,info,parent);
return true;
}
function watchTouchCard(current){
touchObserver=new MutationObserver(()=>{
if(active===current&&(!previewAllowed(current)||current.view?.style.display==='none'))stop();
});
current.view=current.card.closest('.view-section');
for(let node=current.card.parentElement;node;node=node.parentElement){
touchObserver.observe(node,{childList:true,...(node===current.view?{attributes:true,attributeFilter:['style']}:{})});
if(node===document.body)break;
}
const modal=document.getElementById('game-modal');
if(modal)touchObserver.observe(modal,{attributes:true,attributeFilter:['class','style']});
}
function prepareTouchPress(press){
if(touchPress!==press||press.confirming||!press.card.isConnected||document.hidden||modalVisible()||reducedMotion?.matches||window.isPsnScrollHoverLocked())return;
if(press.modal)return;
const info=identity(press.card);
if(!info||hasPreparedVideo(info.key)||(failures.get(info.key)||0)>Date.now()||Date.now()<videoBlockedUntil)return;
const connection=navigator.connection||navigator.mozConnection||navigator.webkitConnection;
if(connection?.saveData||/^(slow-2g|2g)$/.test(connection?.effectiveType||''))return;
press.info=info;
syncGameplayPriority();
press.lookup=getResult(info,false,()=>!window.isPsnScrollHoverLocked()&&(touchPress===press||(press.activated&&active?.touch&&active.card===press.card&&active.key===info.key)));
press.lookup.then(data=>{
if(touchPress!==press||press.confirming||!press.card.isConnected||document.hidden||modalVisible()||reducedMotion?.matches||Date.now()<videoBlockedUntil||hasPreparedVideo(info.key))return;
const url=data?.found?validSource(data):'';
if(!url)return;
trimParkedVideos(1);
const video=document.createElement('video');
video.className='psn-gameplay-preview-video';video.muted=true;video.defaultMuted=true;video.playsInline=true;
video.loop=true;video.preload='auto';video.setAttribute('aria-hidden','true');video.setAttribute('disablepictureinpicture','');
video.dataset.previewUrl=url;video.dataset.previewKey=info.key;video.dataset.preparedAt=String(Date.now());
video.__psnPreviewScope=press.card.closest('.view-section')?.id||press.card.closest('[id$="-grid"]')?.id||previewScope;
press.video=video;
bindPreviewEvents(video,info);
getParkedHost().appendChild(video);setPreviewSource(video,url);
}).catch(()=>{if(touchPress===press)releaseTouchWarm(press);});
}
function releaseTouchWarm(press,transfer=false){
clearTimeout(press.preloadTimer);
if(press.video){const video=press.video;press.video=null;if(transfer)holdForModal(video);else parkVideo(video);}
}
function cancelTouchPress(stopPreview=false,transfer=false){
const press=touchPress;touchPress=null;
if(press){
syncGameplayPriority();
clearTimeout(press.timer);
releaseTouchWarm(press,transfer&&!press.activated);
if(stopPreview&&press.activated&&active?.touch&&active.card===press.card)stop();
}
}
window.__psnStopTouchGameplay=function(){
cancelTouchPress(true);
if(active?.touch)stop();
};
window.addEventListener('psn-scroll-hover-start',()=>{cancelTouchPress(false);stop(false,false,false);});
function mouseInput(event){return !window.psnLabOff?.('gameplay')&&event.pointerType==='mouse'&&!event.buttons&&!reducedMotion?.matches&&!window.isPsnMouseHoverBlocked();}
document.addEventListener('pointerover',event=>{
if(mouseInput(event)&&!touchPress){
lastPointerType='mouse';
if(active?.card.contains(event.target)&&active.card.contains(event.relatedTarget))return;
const modal=modalFrom(event.target);
const target=modal||cardFrom(event.target);
if(target && !target.contains(event.relatedTarget))startPreview(event.target,false,null,{modal,card:target});
}
},{passive:true});
document.addEventListener('psn-game-card-identity-ready',event=>{
if(lastPointerType==='mouse'&&!touchPress&&!active&&document.hasFocus()&&!window.isPsnMouseHoverBlocked()&&event.target?.matches?.('.game-card:hover'))startPreview(event.target);
});
window.addEventListener('psn-game-modal-closed',()=>{
releaseModalWarm();
rearmAfterModal=!reducedMotion?.matches;
if(lastPointerType==='mouse'&&rearmAfterModal&&!window.isPsnMouseHoverBlocked()){
const hovered=document.querySelector('.game-card:hover');
if(hovered)startPreview(hovered);
}
});
let lastPointerType='';
window.addEventListener('pointerdown',event=>{
lastPointerType=event.pointerType;
heldClick=null;
cancelTouchPress(true);
const modal=modalFrom(event.target);
const clickedCard=cardFrom(event.target);
stop(false,!!(clickedCard&&active?.card===clickedCard&&!active.modal));
if(window.psnLabOff?.('gameplay')||reducedMotion?.matches||document.hidden||window.isPsnScrollHoverLocked()||(!modal&&modalVisible())||(event.pointerType!=='touch'&&event.pointerType!=='pen')||event.isPrimary===false||event.button!==0)return;
if(event.target?.closest?.('button,a,input,select,textarea,label,[role="button"],.btn-mini,.btn-mini-round,.fav-btn,.wish-btn,.action-btn'))return;
const card=modal||clickedCard;
if(!card)return;
const press={card,modal:!!modal,pointerId:event.pointerId,x:event.clientX,y:event.clientY,activated:false,confirming:false,timer:null,preloadTimer:null,info:null,lookup:null,video:null};
touchPress=press;
press.preloadTimer=setTimeout(()=>prepareTouchPress(press),TOUCH_PRELOAD_MS);
press.timer=setTimeout(()=>{
if(touchPress!==press)return;
if(!card.isConnected||document.hidden||(press.modal?!modalVisible():modalVisible())){cancelTouchPress(true);return;}
press.confirming=true;
press.activated=startPreview(card,true,press);
releaseTouchWarm(press);
if(press.activated)heldClick={card};
},TOUCH_HOLD_MS);
},{capture:true,passive:true});
document.addEventListener('pointermove',event=>{
const press=touchPress;
if(press&&event.pointerId===press.pointerId&&Math.hypot(event.clientX-press.x,event.clientY-press.y)>TOUCH_MOVE_LIMIT){cancelTouchPress(true);return;}
if(event.pointerType==='mouse'){
lastPointerType='mouse';
if(rearmAfterModal&&!active&&mouseInput(event))startPreview(event.target);
}
},{passive:true});
window.addEventListener('pointerup',event=>{
if(touchPress?.pointerId===event.pointerId)cancelTouchPress(false,true);
},{capture:true,passive:true});
window.addEventListener('pointercancel',event=>{
if(touchPress?.pointerId===event.pointerId)cancelTouchPress(true);
},{capture:true,passive:true});
window.addEventListener('click',event=>{
if(heldClick&&event.detail!==0&&heldClick.card.contains(event.target)){
heldClick=null;event.preventDefault();event.stopImmediatePropagation();return;
}
if(active?.touch)stop();
},true);
document.addEventListener('pointerout',event=>{
if(event.pointerType==='mouse'&&active&&!active.touch&&active.card.contains(event.target)&&(!event.relatedTarget||!active.card.contains(event.relatedTarget)))stop();
},{passive:true});
document.addEventListener('visibilitychange',()=>{if(document.hidden){cancelTouchPress(true);releaseModalWarm();releaseHandoff();stop();}else reapIdleVideos();});
document.addEventListener('click',event=>{if(active?.modal&&event.target.closest('.modal-cover-wrapper'))stop();},true);
window.addEventListener('blur',()=>{cancelTouchPress(true);stop();});
window.addEventListener('pagehide',()=>{cancelTouchPress(true);releaseModalWarm();releaseHandoff();stop();});
window.addEventListener('psn-lab-change',e=>{if(e.detail.changed.includes('gameplay')&&window.psnLabOff('gameplay')){heldClick=null;cancelTouchPress(true);stop();}});
document.addEventListener('scroll',event=>{
const card=touchPress?.card||(active?.touch?active.card:null);
if(card&&(!card.isConnected||event.target===document||event.target?.contains?.(card))){cancelTouchPress(true);if(active?.touch)stop();}
else if(active&&!active.touch&&(!active.card.isConnected||!active.card.matches(':hover')))stop();
},{passive:true,capture:true});
})();
