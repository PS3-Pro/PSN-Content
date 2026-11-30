'use strict';

/* V16: import BEFORE the existing gameplay-cache-sw.js code. Keeps existing cache keys and logic intact.
 * This module routes only network misses made by the existing service worker.
 * No new fetch-event handler, no replacement of local storage, no credential forwarding.
 */
(()=>{
  'use strict';
  const nativeFetch=self.fetch.bind(self);
  const configUrl='https://raw.githubusercontent.com/PS3-Pro/PSN-Content/refs/heads/main/resources/server/endpoints.json';
  const paths=new Set(['/api/gameplay-video','/api/screenscraper-manual','/api/screenscraper-image']);
  const metrics={worker:0,renderFallback:0,workerFailure:0,disabled:0,providerStatus:0};
  let config=null,loadedUntil=0,loading=null,blockedUntil=0,failures=0,failureEpoch=0;
  function origin(raw,pattern){try{const u=new URL(raw);return u.protocol==='https:'&&pattern.test(u.hostname)&&!u.port&&!u.username&&!u.password&&u.pathname==='/'&&!u.search&&!u.hash?u.origin:'';}catch{return '';}}
  function getConfig(){
    if(Date.now()<loadedUntil)return Promise.resolve(config);
    if(loading)return loading;
    loading=(async()=>{
      let next=null;
      try{
        const res=await nativeFetch(configUrl,{cache:'no-cache',redirect:'error',credentials:'omit',signal:AbortSignal.timeout(2500)});
        if(res.ok){const text=await res.text();if(text.length<=4096){const data=JSON.parse(text);const worker=origin(data.mediaWorkerOrigin,/^[a-z0-9-]+\.[a-z0-9-]+\.workers\.dev$/);const servers=Array.isArray(data.servers)&&data.servers.length<=16?data.servers.map(v=>origin(v,/^[a-z0-9-]+\.onrender\.com$/)):[];if(data.mediaWorkerEnabled!==false&&worker&&servers.length&&servers.every(Boolean))next={worker,servers:[...new Set(servers)]};}}
      }catch{}
      if(next?.worker!==config?.worker||JSON.stringify(next?.servers)!==JSON.stringify(config?.servers)){blockedUntil=0;failures=0;}
      config=next;loadedUntil=Date.now()+60000;return config;
    })().finally(()=>loading=null);
    return loading;
  }
  function noteFailure(){metrics.workerFailure++;failureEpoch++;failures=Math.min(6,failures+1);blockedUntil=Math.max(blockedUntil,Date.now()+Math.min(300000,15000*2**(failures-1)));}
  function checkCandidate(input,init){
    try{
      // All routes are public GETs carrying signed, short-lived tokens. Do not rewrite other fetches.
      const raw=typeof input==='string'||input instanceof URL?input:input.url;
      const u=new URL(raw,self.registration.scope);
      if(u.protocol!=='https:'||!(/^[a-z0-9-]+\.onrender\.com$/).test(u.hostname)||u.port||u.username||u.password||!paths.has(u.pathname))return null;
      const token=u.searchParams.get('token');if(!token||token.length>400||!(/^[A-Za-z0-9_-]+\.[a-f0-9]{64}$/).test(token))return null;
      const req=new Request(input,init);if(req.method!=='GET'||req.mode!=='cors'||req.cache==='only-if-cached')return null;
      return {u,req};
    }catch{return null;}
  }
  self.fetch=function(input,init){
    const candidate=checkCandidate(input,init);
    if(!candidate||typeof AbortSignal.any!=='function'||typeof AbortSignal.timeout!=='function')return nativeFetch(input,init);
    return (async()=>{
      const {u,req}=candidate;
      const original=()=>nativeFetch(req);
      if(req.signal.aborted)throw req.signal.reason||new DOMException('Aborted','AbortError');
      const settings=await getConfig();
      if(req.signal.aborted)throw req.signal.reason||new DOMException('Aborted','AbortError');
      if(!settings||!settings.servers.includes(u.origin)){metrics.disabled++;return original();}
      if(Date.now()<blockedUntil){metrics.renderFallback++;return original();}
      const url=new URL(u.pathname,settings.worker);url.searchParams.set('token',u.searchParams.get('token'));url.searchParams.set('render',u.origin);if(u.searchParams.get('psn-background')==='1')url.searchParams.set('psn-background','1');
      const h=new Headers();for(const k of ['Range','If-Range','If-None-Match','If-Modified-Since']){const v=req.headers.get(k);if(v!==null)h.set(k,v);}
      const epoch=failureEpoch;
      const abort=new AbortController(),signal=AbortSignal.any([req.signal,abort.signal]);
      // Only time out the attempt to receive headers. Never abort a healthy body after this timer.
      const timer=setTimeout(()=>abort.abort(),u.pathname==='/api/screenscraper-manual'?9000:7000);
      let response;
      try{
        response=await nativeFetch(url.href,{method:'GET',mode:'cors',credentials:'omit',headers:h,signal,cache:req.cache,redirect:'error',referrerPolicy:'no-referrer'});
      }catch(e){if(req.signal.aborted)throw e;}
      finally{clearTimeout(timer);}
      if(req.signal.aborted){abort.abort();response?.body?.cancel().catch(()=>{});throw req.signal.reason||new DOMException('Aborted','AbortError');}
      if(response?.headers.get('X-PSN-Media-Transport')==='worker'&&response.headers.get('X-PSN-Media-Fallback')!=='1'){
        metrics.worker++;if(epoch===failureEpoch){failures=0;blockedUntil=0;}if(response.status>=400)metrics.providerStatus++;
        // The existing cache stores using the original Render request's media identity, not this URL.
        if(!response.body)return response;
        // Once headers/bytes have reached the player, never splice another representation.
        // Mark a broken body for the next retry; normal cancellation is not an outage.
        const reader=response.body.getReader();let cancelled=false;
        const body=new ReadableStream({async pull(controller){try{const {done,value}=await reader.read();if(done)controller.close();else controller.enqueue(value);}catch(error){if(!cancelled&&!req.signal.aborted)noteFailure();controller.error(error);}},cancel(reason){cancelled=true;return reader.cancel(reason);}});
        return new Response(body,{status:response.status,statusText:response.statusText,headers:response.headers});
      }
      abort.abort();try{await response?.body?.cancel();}catch{}
      noteFailure();metrics.renderFallback++;
      if(req.signal.aborted)throw req.signal.reason||new DOMException('Aborted','AbortError');
      return original();
    })();
  };
  self.addEventListener('message',event=>{if(event.data?.type==='psn-media-router-diagnostics')event.ports[0]?.postMessage({metrics:{...metrics},enabled:!!config,blockedUntil});});
})();

// Gameplay and public-media cache.

const CACHE = 'psn-gameplay-files-v1';
const META_CACHE = 'psn-gameplay-files-meta-v1';
const PARTS_CACHE = 'psn-gameplay-ranges-v1';
const MIB = 1024 * 1024, GIB = 1024 * MIB;
const DEFAULT_BYTES = GIB, HIGH_BYTES = 2 * GIB;
const MAX_FILE = 32 * MIB, MAX_PART = 4 * MIB, MAX_PARTS_BYTES = 16 * MIB, MAX_PARTS = 24;
const LOCAL_PREFIX = new URL('./__psn_gameplay_cache__/',self.registration.scope).href;
const INDEX_KEY = new URL('./__psn_gameplay_cache_index__', self.registration.scope).href;
let indexPromise, indexQueue = Promise.resolve();
const ENDPOINTS_URL = 'https://raw.githubusercontent.com/PS3-Pro/PSN-Content/refs/heads/main/resources/server/endpoints.json';
let videoServerOrigins = new Set(), videoServerConfigRequest = null, videoServerConfigCheckedAt = 0, videoServerConfigValidAt = 0;
const VIDEO_CONFIG_STALE_MS = 5*60*1000;
function parsePsnServerEndpoints(data) {
  if (!Array.isArray(data?.servers) || !data.servers.length || data.servers.length > 16) throw new Error('Invalid server list');
  return [...new Set(data.servers.map(value => {
    if (typeof value !== 'string') throw new Error('Invalid server URL');
    const url = new URL(value);
    if (url.protocol !== 'https:' || !/^[a-z0-9-]+\.onrender\.com$/.test(url.hostname) || url.username || url.password || url.port || url.pathname !== '/' || url.search || url.hash) throw new Error('Invalid server origin');
    return url.origin;
  }))];
}
function isVideoServerCandidate(request, message=false) {
  if (request.method !== 'GET' || (!message && request.destination !== 'video') || request.mode !== 'cors') return false;
  try {
    const url = new URL(request.url);
    return url.protocol === 'https:' && /^[a-z0-9-]+\.onrender\.com$/.test(url.hostname) && !url.port && !url.username && !url.password && url.pathname === '/api/gameplay-video' && url.searchParams.has('token');
  } catch (_) { return false; }
}
function ensureVideoServerConfig() {
  if (videoServerConfigRequest) return videoServerConfigRequest;
  if (Date.now() - videoServerConfigCheckedAt < 30000) {
    if(Date.now()-videoServerConfigValidAt>VIDEO_CONFIG_STALE_MS)videoServerOrigins.clear();
    return Promise.resolve();
  }
  videoServerConfigCheckedAt = Date.now();
  videoServerConfigRequest = (async () => {
    try {
      const response = await fetch(ENDPOINTS_URL,{cache:'no-cache',redirect:'error',signal:AbortSignal.timeout(5000)});
      if (!response.ok) throw new Error('HTTP '+response.status);
      const text = await response.text();
      if (text.length > 16384) throw new Error('Invalid configuration size');
      videoServerOrigins = new Set(parsePsnServerEndpoints(JSON.parse(text)));
      videoServerConfigValidAt=Date.now();
    } catch (_) { if(Date.now()-videoServerConfigValidAt>VIDEO_CONFIG_STALE_MS)videoServerOrigins.clear(); }
    finally { videoServerConfigRequest = null; }
  })();
  return videoServerConfigRequest;
}
let capturing = null, captureOpening = null, completion = null;
const confirmed = new Map(), completionAttempts = new Map();
const foregroundClients = new Set(), deferred = new Map();
let completionWake=null;
const IDLE_DELAY=900, MAX_DEFERRED=4;
function enqueueCompletion(url,id,retries=0){
  if(retries>2)return;
  let key;try{key=mediaKey(new Request(url,{mode:'cors'}),true);}catch(_){return;}
  if(!key)return;
  const old=deferred.get(key);
  deferred.delete(key);deferred.set(key,{url,id,key,retries:Math.max(retries,old?.retries||0),until:Date.now()+300000});
  while(deferred.size>MAX_DEFERRED)deferred.delete(deferred.keys().next().value);
}
function interruptBackground(){
  if(completion&&!completion.interrupted&&!completion.networkDone){
    completion.interrupted=true;completion.controller.abort();
    record('background-paused',completion.key);
  }
  if(capturing?.background)capturing.interrupt();
}
function scheduleCompletion(){
  if(completionWake)return completionWake;
  if(!deferred.size||completion)return Promise.resolve();
  completionWake=(async()=>{
    await new Promise(resolve=>setTimeout(resolve,IDLE_DELAY));
    // A closed tab must not hold the priority lock forever.
    for(const id of [...foregroundClients]){
      try{if(!await self.clients.get(id))foregroundClients.delete(id);}catch(_){}
    }
    if(foregroundClients.size||completion||capturing||captureOpening)return;
    for(const [id,job] of deferred)if(job.until<=Date.now())deferred.delete(id);
    const job=[...deferred.values()].pop();if(!job)return;
    deferred.delete(job.key);
    return finishShownVideo(job.url,job.id,job.retries);
  })().finally(()=>{
    completionWake=null;
    if(!foregroundClients.size&&!capturing&&!captureOpening&&!completion&&deferred.size)return scheduleCompletion();
  });
  return completionWake;
}
const recentCacheEvents = [];
function record(kind,key,bytes=0,details={}){
  recentCacheEvents.push({kind,key:key?.split('/').pop(),bytes,...details});
  if(recentCacheEvents.length>40)recentCacheEvents.shift();
}
function confirmationKey(clientId,url){return clientId+'|'+url;}
function wasConfirmed(id){return (confirmed.get(id)||0)>Date.now();}

self.addEventListener('install',event=>event.waitUntil(self.skipWaiting()));
self.addEventListener('activate', event => event.waitUntil(self.clients.claim()));
self.addEventListener('message',event=>{
  if(event.data?.type==='psn-gameplay-cache-version')event.ports[0]?.postMessage({version:6});
  if(event.data?.type==='psn-gameplay-cache-priority'&&event.source?.id){
    if(event.data.busy===true){foregroundClients.add(event.source.id);interruptBackground();}
    else {foregroundClients.delete(event.source.id);event.waitUntil(scheduleCompletion());}
  }
  if(event.data?.type==='psn-gameplay-cache-diagnostics')event.ports[0]?.postMessage({events:recentCacheEvents.slice(),capturing:!!capturing,completing:!!completion,foreground:foregroundClients.size,deferred:deferred.size});
  if(event.data?.type==='psn-gameplay-cache-confirm'||event.data?.type==='psn-gameplay-cache-finish'){
    const url=event.data.url;
    if(typeof url!=='string'||!event.source?.id)return;
    const sourceId=event.source.id, type=event.data.type;
    let request;
    try{request=new Request(url,{mode:'cors'});if(!isVideoServerCandidate(request,true))return;}catch(_){return;}
    event.waitUntil((async()=>{
    await ensureVideoServerConfig();
    if(!mediaKey(request,true))return;
    const id=confirmationKey(sourceId,url);
    for(const [key,until] of confirmed)if(until<=Date.now())confirmed.delete(key);
    confirmed.set(id,Date.now()+30000);
    while(confirmed.size>64)confirmed.delete(confirmed.keys().next().value);
    if(capturing?.id===id){capturing.confirm();if(type==='psn-gameplay-cache-finish')capturing.finish?.();}
    if(type==='psn-gameplay-cache-finish'){enqueueCompletion(url,id);await scheduleCompletion();}
    })());
  }
});

function mediaKey(request, message=false) {
  if (request.method !== 'GET' || (!message && request.destination !== 'video') || request.mode !== 'cors') return null;
  try {
    const url = new URL(request.url);
    if (!videoServerOrigins.has(url.origin) || url.pathname !== '/api/gameplay-video') return null;
    const token = url.searchParams.get('token') || '';
    if (!/^[A-Za-z0-9_-]+\.[a-f0-9]{64}$/.test(token)) return null;
    const raw = token.split('.')[0].replace(/-/g, '+').replace(/_/g, '/');
    const v = JSON.parse(atob(raw));
    if (!Number.isSafeInteger(v.s) || v.s <= 0 || !Number.isSafeInteger(v.g) || v.g <= 0 ||
        !['video','video-normalized'].includes(v.t) || !Number.isSafeInteger(v.e) || v.e <= Date.now()/1000 ||
        !/^(?:[a-z0-9-]+\.)*screenscraper\.fr$/i.test(v.h || 'api.screenscraper.fr')) return null;
    // These public previews are keyed by media identity, not the rotating signed URL.
    return new URL('./__psn_gameplay_cache__/' + [v.s,v.g,v.t,v.h || 'api.screenscraper.fr'].join('-'), self.registration.scope).href;
  } catch (_) { return null; }
}
function parseRange(value, size) {
  const match = /^bytes=(\d*)-(\d*)$/.exec(value || '');
  if (!match || (!match[1] && !match[2])) return null;
  const a = match[1] ? Number(match[1]) : null;
  const b = match[2] ? Number(match[2]) : null;
  if ((a !== null && !Number.isSafeInteger(a)) || (b !== null && !Number.isSafeInteger(b))) return null;
  if (a === null) return b > 0 ? [Math.max(0,size-b),size-1] : null;
  return a < size && (b === null || b >= a) ? [a,Math.min(b === null ? size-1 : b,size-1)] : null;
}
function mp4Response(response){
  return /^video\/mp4(?:;|$)/i.test(response.headers.get('Content-Type')||'')&&
    (!response.headers.get('Content-Encoding')||response.headers.get('Content-Encoding')==='identity');
}
function completeLength(response) {
  if(!mp4Response(response))return 0;
  const declared=response.headers.get('Content-Length');
  if(response.status===200)return validSize(Number(declared))?Number(declared):0;
  if(response.status!==206)return 0;
  const range=/^bytes 0-(\d+)\/(\d+)$/.exec(response.headers.get('Content-Range')||'');
  const total=Number(range?.[2]);
  return range&&validSize(total)&&Number(range[1])===total-1&&(!declared||Number(declared)===total)?total:0;
}
function unknownComplete(response){return response.status===200&&mp4Response(response)&&!response.headers.has('Content-Length');}
function validSize(size) {
  return Number.isSafeInteger(size) && size >= 12 && size <= MAX_FILE;
}
function withIndex(task) {
  const result = indexQueue.then(task);
  indexQueue = result.catch(()=>{});
  return result;
}
async function loadIndex(cache) {
  if (!indexPromise) indexPromise = (async()=>{
    let meta, old = new Map();
    try {
      meta = await caches.open(META_CACHE);
      const response = await meta.match(INDEX_KEY);
      if (response) old = new Map(await response.json());
    } catch (_) {}
    const entries = new Map(), keys = await cache.keys();
    // Reconcile once per worker lifetime; preserve existing complete videos from v1.
    for (let i=0;i<keys.length;i+=16) {
      await Promise.all(keys.slice(i,i+16).map(async request=>{
        const response = await cache.match(request);
        const bytes = Number(response?.headers.get('Content-Length'));
        response?.body?.cancel().catch(()=>{});
        if (!validSize(bytes)) {await cache.delete(request);return;}
        const previous = old.get(request.url);
        const stored = Number(response.headers.get('X-PSN-Stored-At')) || 0;
        const used = previous?.bytes===bytes && Number.isFinite(previous.used) ? Math.max(stored,previous.used) : stored;
        entries.set(request.url,{bytes,used});
      }));
    }
    return {meta,entries};
  })().catch(error=>{indexPromise=null;throw error;});
  return indexPromise;
}
async function persistIndex(state) {
  try {
    if (!state.meta) state.meta = await caches.open(META_CACHE);
    await state.meta.put(INDEX_KEY,new Response(JSON.stringify([...state.entries]),{headers:{'Content-Type':'application/json'}}));
  } catch (_) {}
}
let touchFlush;
async function touch(cache,key) {
  const changed=await withIndex(async()=>{
    const state=await loadIndex(cache), saved=state.entries.get(key);
    if(!saved)return false;
    saved.used=Date.now();return true;
  });
  if(!changed)return;
  if(!touchFlush)touchFlush=new Promise(resolve=>setTimeout(resolve,500)).then(()=>{
    touchFlush=null;
    return withIndex(async()=>persistIndex(await loadIndex(cache)));
  });
  return touchFlush;
}
function storageBudget(estimate,total) {
  const quota=Number(estimate?.quota), usage=Number(estimate?.usage);
  if (!Number.isFinite(quota)||quota<=0||!Number.isFinite(usage)||usage<0) return DEFAULT_BYTES-MAX_PARTS_BYTES;
  const other=Math.max(0,usage-total);
  const reserve=Math.min(512*MIB,quota*.1);
  const available=Math.max(0,quota-other-reserve);
  const target=quota>=20*GIB&&available>=8*GIB?HIGH_BYTES:DEFAULT_BYTES;
  return Math.max(0,Math.floor(Math.min(target,quota*.1,available*.25)-MAX_PARTS_BYTES));
}
async function save(cache, key, chunks, size) {
  return withIndex(async()=>{
    const state = await loadIndex(cache), entries = state.entries;
    let total = 0;
    for (const entry of entries.values()) total += entry.bytes;
    let estimate;
    try {estimate=await self.navigator.storage?.estimate?.();} catch (_) {}
    const budget=storageBudget(estimate,total);
    const previous=entries.get(key);
    const candidates=[...entries].filter(([id])=>id!==key).sort((a,b)=>a[1].used-b[1].used);
    try {
      let needed=total-(previous?.bytes||0)+(size<=budget?size:0);
      for (const [id,entry] of candidates) {
        if (needed<=budget) break;
        await cache.delete(id);entries.delete(id);needed-=entry.bytes;
      }
      if (size>budget || needed>budget) {
        if (previous&&needed+previous.bytes>budget) {await cache.delete(key);entries.delete(key);}
        return;
      }
      const now=Date.now();
      await cache.put(key,new Response(new Blob(chunks,{type:'video/mp4'}),{headers:{
        'Content-Type':'video/mp4','Content-Length':String(size),'X-PSN-Stored-At':String(now)
      }}));
      entries.set(key,{bytes:size,used:now});
    } finally {await persistIndex(state);}
  });
}
async function cachedResponse(cache,key,request) {
  const saved = await cache.match(key);
  if (!saved) return null;
  const size = Number(saved.headers.get('Content-Length'));
  if (!validSize(size)) {saved.body?.cancel().catch(()=>{});await cache.delete(key);return null;}
  const headers = {'Content-Type':'video/mp4','Content-Length':String(size),'Accept-Ranges':'bytes',
    'Cache-Control':'no-store','Access-Control-Allow-Origin':'*','X-PSN-Video-Cache':'BROWSER'};
  const range = request.headers.get('Range');
  if (!range || request.headers.has('If-Range')) return new Response(saved.body,{headers});
  const bounds = parseRange(range,size);
  if (!bounds) {saved.body?.cancel().catch(()=>{});return new Response(null,{status:416,headers:{'Content-Range':'bytes */'+size,'Accept-Ranges':'bytes','Access-Control-Allow-Origin':'*'}});}
  const [start,end] = bounds;
  headers['Content-Length'] = String(end-start+1);
  headers['Content-Range'] = `bytes ${start}-${end}/${size}`;
  return new Response(sliceStream(saved.body,start,end+1),{status:206,headers});
}
function sliceStream(body,start,end){
  const reader=body.getReader();let offset=0,closed=false;
  const cancel=reason=>{if(closed)return Promise.resolve();closed=true;return reader.cancel(reason).catch(()=>{});};
  return new ReadableStream({
    async pull(controller){
      try{
        while(offset<end){
          const {done,value}=await reader.read();
          if(done)throw new Error('Incomplete cached range');
          const from=Math.max(0,start-offset),to=Math.min(value.byteLength,end-offset);
          offset+=value.byteLength;
          if(to>from){controller.enqueue(value.subarray(from,to));break;}
        }
        if(offset>=end){controller.close();cancel();}
      }catch(error){cancel();controller.error(error);}
    },cancel
  });
}
function partialInfo(response){
  if(response.status!==206||!/^video\/mp4(?:;|$)/i.test(response.headers.get('Content-Type')||'')||
    response.headers.get('Content-Encoding')&&response.headers.get('Content-Encoding')!=='identity')return null;
  const m=/^bytes (\d+)-(\d+)\/(\d+)$/.exec(response.headers.get('Content-Range')||'');
  if(!m)return null;
  const [start,end,total]=m.slice(1).map(Number),size=end-start+1;
  if(![start,end,total].every(Number.isSafeInteger)||!validSize(total)||start<0||end>=total||size<=0||size>MAX_FILE||(response.headers.has('Content-Length')&&size!==Number(response.headers.get('Content-Length'))))return null;
  return {start,end,total,size};
}
function strongVideoTag(response){
  const tag=response?.headers.get('ETag')||'';
  return !/^"psn-[a-f0-9]{24}"$/.test(tag)&&tag.length<=512&&/^"[\x21\x23-\x7e\x80-\xff]*"$/.test(tag)?tag:'';
}
function partPrefix(request,key){
  // The signature identifies a single signed media generation; never join ranges from different tokens.
  const sig=new URL(request.url).searchParams.get('token').split('.')[1];
  return key+'?part='+sig+'-';
}
function parsePart(url){
  const m=/[?]part=[a-f0-9]{64}-(\d+)-(\d+)-(\d+)-(\d+)$/.exec(url);
  if(!m)return null;
  const [start,end,total,stored]=m.slice(1).map(Number),size=end-start+1;
  if(![start,end,total,stored].every(Number.isSafeInteger)||!validSize(total)||start<0||end>=total||size<=0||size>MAX_PART)return null;
  return {start,end,total,stored,size};
}
async function cachedPart(request,key,resume){
  const range=request.headers.get('Range');
  if(request.headers.has('If-Range'))return null;
  // A previous capture may still be committing the interrupted prefix.
  await partsQueue;
  const parts=await caches.open(PARTS_CACHE),prefix=partPrefix(request,key);
  const keys=await parts.keys();
  const entries=keys.filter(req=>req.url.startsWith(prefix)).map(req=>({req,p:parsePart(req.url)})).filter(x=>x.p);
  if(resume&&entries.some(x=>x.p.start===0&&x.p.size>=256*1024))resume.hasPrefix=true;
  if(!range)return null;
  // A range may span multiple stored pieces. Never join different totals or signatures.
  for(const total of new Set(entries.map(x=>x.p.total))){
    const bounds=parseRange(range,total);if(!bounds)continue;
    const [start,end]=bounds,plan=[];let offset=start;
    while(offset<=end){
      const next=entries.filter(x=>x.p.total===total&&x.p.start<=offset&&x.p.end>=offset).sort((a,b)=>b.p.end-a.p.end)[0];
      if(!next)break;
      const last=Math.min(end,next.p.end);
      plan.push({ ...next,from:offset-next.p.start,to:last-next.p.start+1 });offset=last+1;
    }
    if(offset<=end)continue;
    // Validate and acquire all cache responses before returning a successful range.
    const bodies=[];let valid=true,tag=null;
    for(const item of plan){
      const saved=await parts.match(item.req);
      if(!saved?.body||Number(saved.headers.get('Content-Length'))!==item.p.size){saved?.body?.cancel().catch(()=>{});valid=false;break;}
      const current=strongVideoTag(saved);
      if(!current||(tag!==null&&tag!==current)){saved.body.cancel().catch(()=>{});valid=false;break;}
      tag=current;bodies.push(sliceStream(saved.body,item.from,item.to));
    }
    if(!valid){for(const body of bodies)body.cancel().catch(()=>{});continue;}
    let index=0,reader=null,cancelled=false;
    const closeRemaining=reason=>{cancelled=true;if(reader)reader.cancel(reason).catch(()=>{});for(let i=index;i<bodies.length;i++)bodies[i].cancel(reason).catch(()=>{});};
    const stream=bodies.length===1?bodies[0]:new ReadableStream({
      async pull(controller){
        try{while(!cancelled){
          if(!reader){if(index===bodies.length){controller.close();return;}reader=bodies[index++].getReader();}
          const item=await reader.read();if(cancelled)return;
          if(item.done){reader.releaseLock();reader=null;continue;}
          controller.enqueue(item.value);return;
        }}catch(error){closeRemaining(error);controller.error(error);}
      },cancel:closeRemaining
    });
    return new Response(stream,{status:206,headers:{
      'Content-Type':'video/mp4','Content-Length':String(end-start+1),'Content-Range':`bytes ${start}-${end}/${total}`,
      'Accept-Ranges':'bytes','Cache-Control':'no-store','Access-Control-Allow-Origin':'*','X-PSN-Video-Cache':'BROWSER-RANGE',...(tag?{'ETag':tag}:{})
    }});
  }
  return null;
}
let partsQueue=Promise.resolve();
function savePart(request,key,part,chunks){
  const task=partsQueue.then(()=>writePart(request,key,part,chunks));
  partsQueue=task.catch(()=>{});return task;
}
async function writePart(request,key,part,chunks){
  if(!part.tag)return; // Never persist unvalidated fragments for cross-transport assembly.
  let estimate;try{estimate=await self.navigator.storage?.estimate?.();}catch(_){}
  if(estimate?.quota>0&&estimate.quota-estimate.usage<64*MIB)return;
  const cache=await caches.open(PARTS_CACHE),prefix=partPrefix(request,key),keys=await cache.keys();
  let total=0,entries=[];
  for(const req of keys){
    const p=parsePart(req.url);
    if(!p){await cache.delete(req);continue;}
    if(req.url.startsWith(prefix)){
      const saved=await cache.match(req),tag=strongVideoTag(saved);saved?.body?.cancel().catch(()=>{});
      if(!saved||tag!==(part.tag||'')||p.total!==part.total){await cache.delete(req);continue;}
    }
    if(req.url.startsWith(prefix)&&p.total===part.total&&p.start<=part.start&&p.end>=part.end)return;
    if(req.url.startsWith(prefix)&&p.total===part.total&&part.start<=p.start&&part.end>=p.end){await cache.delete(req);continue;}
    total+=p.size;entries.push({req,...p});
  }
  entries.sort((a,b)=>a.stored-b.stored);
  while(entries.length>=MAX_PARTS||total+part.size>MAX_PARTS_BYTES){const entry=entries.shift();if(!entry)return;await cache.delete(entry.req);total-=entry.size;}
  const url=prefix+[part.start,part.end,part.total,Date.now()].join('-');
  await cache.put(url,new Response(new Blob(chunks,{type:'video/mp4'}),{headers:{'Content-Type':'video/mp4','Content-Length':String(part.size),...(part.tag?{'ETag':part.tag}:{})}}));
}
// Keep received bytes on an intentional priority interruption, without another request.
function saveInterrupted(request,key,chunks,start,total,tag=''){
  if(!validSize(total)||!chunks.length||start>=total)return Promise.resolve();
  const task=partsQueue.then(()=>writeInterrupted(request,key,chunks,start,total,tag));
  partsQueue=task.catch(()=>{});return task;
}
async function writeInterrupted(request,key,chunks,start,total,tag){
  let offset=start,used=0,pieces=[],size=0;
  for(const bytes of chunks){
    let pos=0;
    while(pos<bytes.byteLength&&used<MAX_PARTS_BYTES&&offset+size<total){
      const take=Math.min(bytes.byteLength-pos,MAX_PART-size,MAX_PARTS_BYTES-used,total-offset-size);
      if(!take)break;
      pieces.push(bytes.subarray(pos,pos+take));pos+=take;used+=take;size+=take;
      if(size===MAX_PART){await writePart(request,key,{start:offset,end:offset+size-1,total,size,tag},pieces);offset+=size;pieces=[];size=0;}
    }
    if(used>=MAX_PARTS_BYTES)break;
  }
  if(size)await writePart(request,key,{start:offset,end:offset+size-1,total,size,tag},pieces);
  if(used)record('interrupted-range-saved',key,used);
}
async function readPrefix(request,key){
  await partsQueue;
  const cache=await caches.open(PARTS_CACHE),prefix=partPrefix(request,key);
  const entries=(await cache.keys()).filter(req=>req.url.startsWith(prefix)).map(req=>({req,p:parsePart(req.url)})).filter(x=>x.p);
  let offset=0,total=0,tag=null;const chunks=[];
  while(true){
    const next=entries.filter(x=>x.p.start<=offset&&x.p.end>=offset&&(!total||x.p.total===total)).sort((a,b)=>b.p.end-a.p.end)[0];
    if(!next)break;
    const saved=await cache.match(next.req);if(!saved)break;
    const current=strongVideoTag(saved);
    if(!current||(tag!==null&&tag!==current)){saved.body?.cancel().catch(()=>{});break;}
    const bytes=new Uint8Array(await saved.arrayBuffer());if(bytes.length!==next.p.size)break;
    tag=current;
    total=next.p.total;chunks.push(bytes.subarray(offset-next.p.start));offset=next.p.end+1;
  }
  return {chunks,offset,total,tag:tag||''};
}
function removeParts(key){
  const task=partsQueue.then(async()=>{
    const cache=await caches.open(PARTS_CACHE);
    for(const req of await cache.keys())if(req.url.startsWith(key+'?part='))await cache.delete(req);
  });
  partsQueue=task.catch(()=>{});return task;
}
async function finishShownVideo(url,id,retries=0){
  let request,key;
  try{request=new Request(url,{mode:'cors',credentials:'omit'});key=mediaKey(request,true);}catch(_){return;}
  if(!key||completion||capturing||captureOpening||foregroundClients.size)return;
  const job={id,key,controller:new AbortController(),interrupted:false,promise:null};completion=job;
  const allowed=()=>!job.interrupted&&!foregroundClients.size&&!capturing&&!captureOpening;
  job.promise=(async()=>{
    let timer,downloaded=[],downloadStart=0,downloadTotal=0,downloadTag='',attempted=false;
    try{
      const cache=await caches.open(CACHE);
      if(!allowed())return;
      const hit=await cache.match(key);if(hit){hit.body?.cancel().catch(()=>{});return;}
      const prefix=await readPrefix(request,key);
      if(!allowed())return;
      const second=await cache.match(key);if(second){second.body?.cancel().catch(()=>{});return;}
      if(!allowed())return;
      if(prefix.total&&prefix.offset===prefix.total){job.networkDone=true;await save(cache,key,prefix.chunks,prefix.total);const saved=await cache.match(key);if(saved){saved.body?.cancel().catch(()=>{});await removeParts(key);record('assembled',key,prefix.total);}return;}
      if((completionAttempts.get(key)||0)>Date.now())return;
      completionAttempts.delete(key);completionAttempts.set(key,Date.now()+60000);attempted=true;
      while(completionAttempts.size>128)completionAttempts.delete(completionAttempts.keys().next().value);
      timer=setTimeout(()=>job.controller.abort(),120000);
      const headers=new Headers();if(prefix.offset){headers.set('Range','bytes='+prefix.offset+'-');if(prefix.tag)headers.set('If-Range',prefix.tag);}
      const backgroundUrl=new URL(url);backgroundUrl.searchParams.set('psn-background','1');
      const fetchBackground=rangeHeaders=>fetch(new Request(backgroundUrl.href,{mode:'cors',credentials:'omit',headers:rangeHeaders,signal:job.controller.signal}));
      let response;
      try{response=await fetchBackground(headers);}catch(error){if(!prefix.tag||!allowed())throw error;response=await fetchBackground(new Headers());}
      if(prefix.offset&&allowed()&&(response.status===416||response.status===206&&strongVideoTag(response)!==prefix.tag)){
        response.body?.cancel().catch(()=>{});response=await fetchBackground(new Headers());
      }
      if(!allowed()){response.body?.cancel().catch(()=>{});return;}
      const full=completeLength(response),unknown=unknownComplete(response);
      const range=/^bytes (\d+)-(\d+)\/(\d+)$/.exec(response.headers.get('Content-Range')||'');
      const tail=!!(prefix.offset&&(strongVideoTag(response)===prefix.tag)&&response.status===206&&mp4Response(response)&&range&&Number(range[1])===prefix.offset&&Number(range[3])===prefix.total&&Number(range[2])===prefix.total-1&&(!response.headers.has('Content-Length')||Number(response.headers.get('Content-Length'))===prefix.total-prefix.offset));
      if(!response.body||(!full&&!unknown&&!tail)){response.body?.cancel().catch(()=>{});return;}
      let size=tail?prefix.offset:0;const expected=tail?prefix.total:full;
      downloadStart=size;downloadTotal=expected;downloadTag=strongVideoTag(response);
      const reader=response.body.getReader();
      try{
        while(allowed()){
          const item=await reader.read();if(item.done)break;
          size+=item.value.byteLength;
          if(size>MAX_FILE||(expected&&size>expected)){await reader.cancel();downloaded=[];return;}
          downloaded.push(item.value);
        }
        if(!allowed()){reader.cancel().catch(()=>{});return;}
      }finally{reader.releaseLock();}
      if(!validSize(size)||(expected&&size!==expected))return;
      job.networkDone=true;
      await save(cache,key,tail?[...prefix.chunks,...downloaded]:downloaded,size);
      const saved=await cache.match(key);if(saved){saved.body?.cancel().catch(()=>{});await removeParts(key);record('completed',key,size);downloaded=[];}
    }catch(_){if(!job.interrupted)record('completion-error',key);}
    finally{
      clearTimeout(timer);
      if(!job.networkDone&&downloaded.length){
        try{await saveInterrupted(request,key,downloaded,downloadStart,downloadTotal,downloadTag);}catch(_){}
      }
      if(job.interrupted){
        if(attempted)completionAttempts.delete(key);
        enqueueCompletion(url,id,retries+1);
      }
    }
  })().finally(()=>{if(completion===job)completion=null;});
  return job.promise;
}
// Resume an open-ended initial media range only when the existing signed generation
// has a validated contiguous prefix. Never concatenate a mismatched upstream range.
async function resumeInitialRange(request,key,signal){
  const prefix=await readPrefix(request,key).catch(()=>null);
  if(!prefix||prefix.offset<256*1024||!validSize(prefix.total)||prefix.offset>prefix.total)return null;
  if(signal.aborted)throw new DOMException('Aborted','AbortError');
  const partialRequest=!!request.headers.get('Range'),status=partialRequest?206:200;
  const fullHeaders={'Content-Type':'video/mp4','Content-Length':String(prefix.total),'Accept-Ranges':'bytes','Cache-Control':'no-store','Access-Control-Allow-Origin':'*'};
  if(prefix.tag)fullHeaders.ETag=prefix.tag;
  if(partialRequest)fullHeaders['Content-Range']=`bytes 0-${prefix.total-1}/${prefix.total}`;
  if(prefix.offset===prefix.total){record('range-prefix-local',key,prefix.offset);return new Response(new Blob(prefix.chunks,{type:'video/mp4'}),{status,headers:fullHeaders});}
  const headers=new Headers(request.headers);headers.set('Range',`bytes=${prefix.offset}-`);if(prefix.tag)headers.set('If-Range',prefix.tag);
  let tail;try{tail=await fetch(new Request(request,{headers,signal}));}catch(error){if(!prefix.tag||signal.aborted)throw error;return null;}
  const range=/^bytes (\d+)-(\d+)\/(\d+)$/.exec(tail.headers.get('Content-Range')||'');
  const validTail=(strongVideoTag(tail)===prefix.tag)&&tail.status===206&&mp4Response(tail)&&tail.body&&range&&Number(range[1])===prefix.offset&&Number(range[2])===prefix.total-1&&Number(range[3])===prefix.total&&(!tail.headers.has('Content-Length')||Number(tail.headers.get('Content-Length'))===prefix.total-prefix.offset);
  if(!validTail){
    // A source ignoring Range may send a complete 200; return that response as-is.
    // Preserve upstream errors rather than generating another request, except a bad range.
    if(tail.status!==206&&tail.status!==416)return tail;
    tail.body?.cancel().catch(()=>{});return null;
  }
  const reader=tail.body.getReader();let index=0,received=prefix.offset;
  const joined=new ReadableStream({
    async pull(controller){
      if(index<prefix.chunks.length){controller.enqueue(prefix.chunks[index++]);return;}
      try{
        const item=await reader.read();
        if(item.done){if(received!==prefix.total)throw new Error('Incomplete resumed video');controller.close();return;}
        received+=item.value.byteLength;
        if(received>prefix.total)throw new Error('Invalid resumed video length');
        controller.enqueue(item.value);
      }catch(error){reader.cancel().catch(()=>{});controller.error(error);}
    },cancel(reason){return reader.cancel(reason).catch(()=>{});}
  });
  const responseHeaders=new Headers(tail.headers);for(const [name,value] of Object.entries(fullHeaders))responseHeaders.set(name,value);
  if(!partialRequest)responseHeaders.delete('Content-Range');
  record('range-prefix-resumed',key,prefix.offset);
  return new Response(joined,{status,headers:responseHeaders});
}
async function handle(request,key,done,localOnly=false,clientId='') {
  if(!localOnly&&(request.headers.has('If-None-Match')||request.headers.has('If-Modified-Since')||request.headers.has('If-Range'))){done();return fetch(request);}
  let cache;
  const resume={hasPrefix:false};
  try {
    cache = await caches.open(CACHE);
    const bypass=!localOnly&&new URL(request.url).searchParams.get('psn-cache-bypass')==='1';
    const hit=bypass?null:await cachedResponse(cache,key,request);
    if(hit){record('hit',key);touch(cache,key).catch(()=>{}).finally(done);return hit;}
    if(!localOnly&&!bypass){const partial=await cachedPart(request,key,resume).catch(()=>null);if(partial){record('range-hit',key);done();return partial;}}
  } catch (_) {cache=null;}
  if(localOnly){done();return new Response(null,{status:404,headers:{'Cache-Control':'no-store'}});}
  const id=confirmationKey(clientId,request.url);
  interruptBackground();
  let response, upstreamAbort;
  const networkStarted=performance.now();
  let onAbort=()=>upstreamAbort?.abort();
  const abortListener=()=>onAbort();
  // Detach the single capture candidate from the media element's abort signal.
  // Speculative transfers are still aborted; a genuinely shown preview may finish its existing response.
  const opening=cache&&!capturing&&!captureOpening?{}:null;
  const releaseOpening=()=>{if(opening&&captureOpening===opening)captureOpening=null;};
  const finishUncaptured=()=>{
    releaseOpening();
    if(opening&&!foregroundClients.size&&!capturing&&!captureOpening&&deferred.size)Promise.resolve(scheduleCompletion()).finally(done);
    else done();
  };
  if(opening){
    captureOpening=opening;
    upstreamAbort=new AbortController();
    request.signal.addEventListener('abort',abortListener,{once:true});
    if(request.signal.aborted)upstreamAbort.abort();
  }
  const cleanup=()=>request.signal.removeEventListener('abort',abortListener);
  try {
    const initialRange=request.headers.get('Range');
    if(upstreamAbort&&resume.hasPrefix&&(!initialRange||initialRange==='bytes=0-')&&!request.headers.has('If-Range'))response=await resumeInitialRange(request,key,upstreamAbort.signal);
    if(!response)response=await fetch(upstreamAbort?new Request(request,{signal:upstreamAbort.signal}):request);
  } catch (error) {cleanup();finishUncaptured();throw error;}
  const timing=String(response.headers.get('Server-Timing')||'');
  const duration=name=>{const value=new RegExp('(?:^|,\\s*)'+name+';dur=([0-9.]+)').exec(timing);return value?Number(value[1]):null;};
  record('network-headers',key,0,{status:response.status,range:request.headers.get('Range')||'',headersMs:Math.round(performance.now()-networkStarted),providerQueueMs:duration('provider_queue'),providerHeadersMs:duration('upstream_headers')});
  const completeSize=completeLength(response),unknown=unknownComplete(response),part=completeSize||unknown?null:partialInfo(response);
  const total=Number((response.headers.get('Content-Range')||'').split('/')[1]||response.headers.get('Content-Length'));
  if(total>MAX_FILE){completionAttempts.set(key,Date.now()+60000);while(completionAttempts.size>128)completionAttempts.delete(completionAttempts.keys().next().value);}
  const tag=strongVideoTag(response);if(part)part.tag=tag;
  const size=completeSize||part?.size||0;
  if (!cache || capturing || (!size&&!unknown) || !response.body || !upstreamAbort) {
    record('network-uncached',key,size||0);finishUncaptured();return response;
  }
  let reader;
  try{reader=response.body.getReader();}catch(error){upstreamAbort.abort();cleanup();finishUncaptured();throw error;}
  let chunks=[],received=0,collect=true,finished=false,playerClosed=false,playerController;
  let confirmedPlayback=wasConfirmed(id),pumping=null,drainRequested=false;
  let resolveCapture;const captureDone=new Promise(resolve=>{resolveCapture=resolve;});
  const capture={id,done:captureDone,background:false,
    confirm(){if(collect&&!finished)confirmedPlayback=true;},
    finish(){if(collect&&!finished){confirmedPlayback=true;capture.background=true;if(playerClosed&&!foregroundClients.size){drainRequested=true;pump();}}},
    interrupt(){
      if(finished||!collect||!capture.background)return;
      finished=true;drainRequested=false;
      const receivedChunks=chunks;
      if(!playerClosed){playerClosed=true;try{playerController.error(new DOMException('Preview superseded','AbortError'));}catch(_){}}
      cancelUpstream();record('capture-paused',key,received);
      const saved=saveInterrupted(request,key,receivedChunks,part?.start||0,part?.total||completeSize,tag).catch(()=>{});
      release(saved);
    }};
  capturing=capture;releaseOpening();
  const release=(saving=Promise.resolve())=>{
    if(!collect)return;
    collect=false;chunks=[];if(capturing===capture)capturing=null;clearTimeout(timer);
    Promise.resolve(saving).finally(()=>{resolveCapture();const wake=scheduleCompletion();Promise.resolve(wake).finally(done);});
  };
  const preservePartial=()=>collect&&(confirmedPlayback||received>=256*1024)&&received?saveInterrupted(request,key,chunks,part?.start||0,part?.total||completeSize,tag).catch(()=>{}):Promise.resolve();
  const closePlayer=()=>{if(!playerClosed){playerClosed=true;try{playerController.close();}catch(_){}}};
  const cancelUpstream=()=>{upstreamAbort.abort();reader.cancel().catch(()=>{});cleanup();};
  const commit=async()=>{
    if(!collect)return;
    const complete=chunks;chunks=[];clearTimeout(timer);
    try{
      if(part){if(part.size<=MAX_PART)await savePart(request,key,part,complete);else await saveInterrupted(request,key,complete,part.start,part.total,tag);record('range-saved',key,Math.min(received,MAX_PARTS_BYTES));}
      else{
        await save(cache,key,complete,received);
        const saved=await cache.match(key);
        if(saved){
          saved.body?.cancel().catch(()=>{});record('saved',key,received);await removeParts(key);
        }else {completionAttempts.set(key,Date.now()+60000);while(completionAttempts.size>128)completionAttempts.delete(completionAttempts.keys().next().value);record('storage-skipped',key,size);}
      }
    }catch(_){record('storage-error',key,size);}finally{release();}
  };
  const abandon=()=>{
    if(finished)return;
    playerClosed=true;
    if(confirmedPlayback&&collect){
      capture.background=true;
      if(foregroundClients.size){capture.interrupt();return;}
      drainRequested=true;pump();return;
    }
    finished=true;record('cancelled',key,received);cancelUpstream();release(preservePartial());
  };
  const timer=setTimeout(()=>{
    if(!collect)return;
    record('capture-timeout',key,received);release(preservePartial());drainRequested=false;
    if(playerClosed){finished=true;cancelUpstream();}
  },120000);
  function pump(){
    if(pumping||finished)return pumping;
    pumping=(async()=>{
      try{
        do{
          const item=await reader.read();
          if(finished)return;
          if(item.done){
            finished=true;cleanup();closePlayer();
            if(collect&&(unknown?validSize(received):received===size))await commit();else release(preservePartial());
            return;
          }
          if(collect){
            received+=item.value.byteLength;
            if(received<=(unknown?MAX_FILE:size))chunks.push(item.value);else{completionAttempts.set(key,Date.now()+60000);while(completionAttempts.size>128)completionAttempts.delete(completionAttempts.keys().next().value);release();}
          }
          if(!playerClosed){try{playerController.enqueue(item.value);}catch(_){playerClosed=true;}}
          // Do not depend on the player making another pull to observe EOF.
          if(collect&&!unknown&&received===size){
            finished=true;cleanup();closePlayer();
            reader.cancel().catch(()=>{});await commit();return;
          }
          if(playerClosed&&!(confirmedPlayback&&collect)){abandon();return;}
        }while(drainRequested&&collect);
      }catch(error){
        finished=true;cleanup();release(preservePartial());
        if(!playerClosed){playerClosed=true;try{playerController.error(error);}catch(_){}}
      }
    })().finally(()=>{pumping=null;if(drainRequested&&collect&&!finished)pump();});
    return pumping;
  }
  const stream=new ReadableStream({
    start(controller){playerController=controller;},
    pull(){return pump();},
    cancel(){abandon();}
  });
  onAbort=abandon;
  if(request.signal.aborted)abandon();
  record('capture-start',key,size);
  return new Response(stream,{status:response.status,statusText:response.statusText,headers:response.headers});
}
const EXTRA_CACHE='psn-public-media-v1';
const EXTRA_PREFIX=new URL('./__psn_public_media_cache__/',self.registration.scope).href;
const EXTRA_LIMIT=128*MIB, EXTRA_ENTRIES=256, EXTRA_TTL=86400000, EXTRA_MANUAL_RETAIN=7*86400000;
const EXTRA_TYPES=new Set(['ss','sstitle','fanart','box-2D','box-3D','box-2D-back','box-2D-front','box-2D-side','box-texture','support-2D','support-texture','wheel','wheel-hd','wheel-carbon','wheel-steel','steamgrid','screenmarquee','manuel','manual']);
let extraIndexPromise=null,extraWriteQueue=Promise.resolve(),extraWrites=0;
const extraInflight=new Map();
function waitExtra(job,signal,ms){
  if(signal.aborted)return Promise.resolve(false);
  return new Promise(resolve=>{
    let timer,finished=false;
    const finish=value=>{if(finished)return;finished=true;clearTimeout(timer);signal.removeEventListener('abort',abort);resolve(value);};
    const abort=()=>finish(false);
    timer=setTimeout(abort,ms);signal.addEventListener('abort',abort,{once:true});
    job.then(finish,abort);
  });
}
function extraCandidate(request,networkOnly=false){
  if(request.method!=='GET'||!['cors','no-cors'].includes(request.mode)||request.cache==='only-if-cached'||(!networkOnly&&(request.headers.has('Range')||request.headers.has('If-Range')||request.headers.has('If-None-Match')||request.headers.has('If-Modified-Since')||['no-store','reload','no-cache'].includes(request.cache))))return null;
  try{
    const url=new URL(request.url),manual=url.pathname==='/api/screenscraper-manual';
    if(url.protocol!=='https:'||!/^[a-z0-9-]+\.onrender\.com$/.test(url.hostname)||url.port||url.username||url.password||(!manual&&url.pathname!=='/api/screenscraper-image'))return null;
    if(manual?(request.mode!=='cors'||request.destination!==''):(request.destination!=='image'&&!(request.mode==='cors'&&request.destination==='')))return null;
    const token=url.searchParams.get('token')||'';
    if(token.length>400||! /^[A-Za-z0-9_-]+\.[a-f0-9]{64}$/.test(token))return null;
    const v=JSON.parse(atob(token.split('.')[0].replace(/-/g,'+').replace(/_/g,'/')));
    if(!Number.isSafeInteger(v.s)||v.s<1||v.s>2000||!Number.isSafeInteger(v.g)||v.g<=0||!EXTRA_TYPES.has(v.t)||typeof v.r!=='string'||! /^[a-z]{0,12}$/.test(v.r)||!Number.isSafeInteger(v.e)||v.e<=Date.now()/1000||manual!==['manual','manuel'].includes(v.t))return null;
    // Keep providers/origins and media types separate; do not use the rotating token in the key.
    const key=EXTRA_PREFIX+[url.hostname,v.s,v.g,manual?'manuel':v.t,v.r||'_'].join('/');
    return {origin:url.origin,manual,key,legacyKey:manual?EXTRA_PREFIX+[url.hostname,v.s,v.g,'manual',v.r||'_'].join('/'):null};
  }catch(_){return null;}
}
function extraInfo(response,manual,retain=false){
  if(!response||response.status!==200||response.type==='opaque'||response.redirected||!response.body)return null;
  const type=response.headers.get('Content-Type')||'',bytes=Number(response.headers.get('Content-Length'));
  const until=Number(response.headers.get('X-PSN-Media-Cache-Until'));
  if(!(manual?/^application\/pdf(?:;|$)/i:/^image\/(?:jpeg|png|webp)(?:;|$)/i).test(type)||!Number.isSafeInteger(bytes)||bytes<1||bytes>(manual?16:4)*MIB||!Number.isSafeInteger(until)||until>Date.now()+EXTRA_TTL+300000)return null;
  const etag=response.headers.get('ETag')||'';
  const retainUntil=manual&&strongVideoTag(response)?until+EXTRA_MANUAL_RETAIN:until;
  if((retain?retainUntil:until)<=Date.now())return null;
  if(/\bno-store\b/i.test(response.headers.get('Cache-Control')||'')||response.headers.get('Content-Encoding')&&!/^identity$/i.test(response.headers.get('Content-Encoding')))return null;
  return {bytes,until,retainUntil,etag};
}
function getExtraIndex(cache){
  if(!extraIndexPromise)extraIndexPromise=(async()=>{
    const entries=new Map();
    for(const request of await cache.keys()){
      const key=request.url;
      const response=await cache.match(request,{ignoreVary:true});
      const manual=/\/(?:manual|manuel)\//.test(key.slice(EXTRA_PREFIX.length));
      const info=key.startsWith(EXTRA_PREFIX)&&extraInfo(response,manual,true);
      response?.body?.cancel().catch(()=>{});
      if(info)entries.set(key,info);else await cache.delete(request,{ignoreVary:true});
    }
    return new Map([...entries].sort((a,b)=>a[1].until-b[1].until));
  })().catch(error=>{extraIndexPromise=null;throw error;});
  return extraIndexPromise;
}
function storeExtra(cache,key,response,info){
  const task=extraWriteQueue.then(async()=>{
    const index=await getExtraIndex(cache);
    let estimate;try{estimate=await self.navigator.storage?.estimate?.();}catch(_){}
    if(estimate?.quota>0&&estimate.quota-estimate.usage<64*MIB+info.bytes){response.body?.cancel().catch(()=>{});return;}
    let bytes=0;
    for(const [url,entry] of index){
      if(entry.retainUntil<=Date.now()&&url!==key){await cache.delete(url,{ignoreVary:true});index.delete(url);}else if(url!==key)bytes+=entry.bytes;
    }
    while(index.size-(index.has(key)?1:0)>=EXTRA_ENTRIES||bytes+info.bytes>EXTRA_LIMIT){const candidate=[...index].find(([url])=>url!==key);if(!candidate)break;const [url,entry]=candidate;await cache.delete(url,{ignoreVary:true});index.delete(url);bytes-=entry.bytes;}
    // Cache.put only commits after the complete response body has been received.
    await cache.put(key,response);index.delete(key);index.set(key,info);record('media-saved',key,info.bytes);
  });
  extraWriteQueue=task.catch(()=>{});
  return task.catch(()=>{response.body?.cancel().catch(()=>{});});
}
async function handleExtra(request,entry,done){
  await ensureVideoServerConfig();
  if(!videoServerOrigins.has(entry.origin)){done();return fetch(request);}
  let cache;
  const cached=async()=>{
    if(!cache)return null;
    try{
      let hit=await cache.match(entry.key,{ignoreVary:true});
      if(!extraInfo(hit,entry.manual)&&entry.legacyKey){hit?.body?.cancel().catch(()=>{});hit=await cache.match(entry.legacyKey,{ignoreVary:true});}
      const info=extraInfo(hit,entry.manual);
      if(info){record('media-hit',entry.key,info.bytes);return hit;}
      hit?.body?.cancel().catch(()=>{});
    }catch(_){}
    return null;
  };
  try{cache=await caches.open(EXTRA_CACHE);}catch(_){}
  const hit=await cached();if(hit){done();return hit;}
  const existing=extraInflight.get(entry.key);
  if(existing){
    // Keep the original response streaming. A concurrent caller waits briefly for the
    // completed cache entry, then falls back to its own request if necessary.
    await waitExtra(existing,request.signal,entry.manual?12000:1200);
    if(request.signal.aborted){done();throw new DOMException('Aborted','AbortError');}
    const shared=await cached();if(shared){record('media-shared',entry.key);done();return shared;}
  }
  let job,resolveJob;
  if(cache&&!extraInflight.has(entry.key)&&extraInflight.size<16){
    job=new Promise(resolve=>{resolveJob=resolve;});extraInflight.set(entry.key,job);
  }
  const finishJob=value=>{if(job){if(extraInflight.get(entry.key)===job)extraInflight.delete(entry.key);resolveJob(value);}done();};
  // Public media: fetch readable responses for <img> too; never cache opaque bodies.
  let response,stale;
  try{
    if(cache&&entry.manual){
      try{
        stale=await cache.match(entry.key,{ignoreVary:true});
        if(!extraInfo(stale,true,true)&&entry.legacyKey){stale?.body?.cancel().catch(()=>{});stale=await cache.match(entry.legacyKey,{ignoreVary:true});}
        const old=extraInfo(stale,true,true);
        if(old&&old.until<=Date.now()&&old.etag){
          const headers=new Headers(request.headers);headers.set('If-None-Match',old.etag);
          let validation;
          try{validation=await fetch(new Request(request,{headers,cache:'no-store'}));}catch(error){if(request.signal.aborted)throw error;}
          if(validation?.status===304){
            const until=Number(validation.headers.get('X-PSN-Media-Cache-Until'));
            if(validation.headers.get('ETag')===old.etag&&Number.isSafeInteger(until)&&until>Date.now()&&until<=Date.now()+EXTRA_TTL+300000){
              const merged=new Headers(stale.headers);merged.set('X-PSN-Media-Cache-Until',String(until));merged.set('Cache-Control',validation.headers.get('Cache-Control')||'private, max-age=0');
              response=new Response(stale.body,{status:200,headers:merged});stale=null;record('media-revalidated',entry.key,old.bytes);
            }
          }else if(validation)response=validation;
        }
      }catch(error){if(request.signal.aborted)throw error;}finally{stale?.body?.cancel().catch(()=>{});}
    }
    if(!response)response=await fetch(request.mode==='no-cors'?new Request(request,{mode:'cors',credentials:'omit'}):request);
  }catch(error){
    finishJob(false);if(request.mode==='no-cors'&&!request.signal.aborted)return fetch(request);throw error;
  }
  const info=extraInfo(response,entry.manual);
  if(cache&&info&&extraWrites<2){
    let copy;
    try{copy=response.clone();}catch(_){}
    if(copy){extraWrites++;storeExtra(cache,entry.key,copy,info).finally(()=>{extraWrites--;finishJob(true);});return response;}
  }
  finishJob(false);return response;
}
self.addEventListener('fetch',event=>{
  const request=event.request;
  const extra=extraCandidate(request);
  if(extra){
    let done;event.waitUntil(new Promise(resolve=>{done=resolve;}));
    event.respondWith(handleExtra(request,extra,done).catch(error=>{done();throw error;}));return;
  }
  const extraNetwork=extraCandidate(request,true);
  if(extraNetwork){
    event.respondWith((async()=>{
      try{return await fetch(request.mode==='no-cors'?new Request(request,{mode:'cors',credentials:'omit'}):request);}
      catch(error){if(request.mode==='no-cors'&&!request.signal.aborted)return fetch(request);throw error;}
    })());return;
  }
  const localOnly=request.method==='GET'&&request.destination==='video'&&request.url.startsWith(LOCAL_PREFIX)&&
    /^\d+-\d+-video(?:-normalized)?-(?:[a-z0-9-]+\.)*screenscraper\.fr$/i.test(request.url.slice(LOCAL_PREFIX.length));
  if(!localOnly&&!isVideoServerCandidate(request))return;
  let done;
  event.waitUntil(new Promise(resolve=>{done=resolve;}));
  event.respondWith((async()=>{
    if(!localOnly)await ensureVideoServerConfig();
    const key=localOnly?request.url:mediaKey(request);
    if(!key){done();return fetch(request);}
    return handle(request,key,done,localOnly,event.clientId);
  })().catch(error=>{done();throw error;}));
});
