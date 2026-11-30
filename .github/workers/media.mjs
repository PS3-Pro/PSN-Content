// PRIVATE DEPLOYMENT: do not commit or publish this source.
const PRIVATE_MEDIA_WORKER_KEY = "4aa7fb65e71fcdd8ea30399bd54969f20f6c08166937f567fce2372fc6fe630b";
// Cloudflare Worker: streaming transport plus bounded edge cache for images, manuals and small videos. No R2, KV or Stream.
const ROUTES={'/api/gameplay-video':'video','/api/screenscraper-manual':'manual','/api/screenscraper-image':'image'};
const MAX={video:32*1024*1024,manual:16*1024*1024,image:4*1024*1024};
const EXPOSE='Content-Type, Content-Length, Content-Range, Content-Encoding, Accept-Ranges, ETag, Last-Modified, Retry-After, X-PSN-Media-Cache-Until, X-PSN-Media-Transport, X-PSN-Media-Fallback, X-PSN-Video-Error, X-PSN-Video-Upstream, X-PSN-Video-Cache, X-PSN-Edge-Cache';
function headers(){return new Headers({'Access-Control-Allow-Origin':'*','Access-Control-Allow-Methods':'GET, OPTIONS','Access-Control-Allow-Headers':'Range, If-Range, If-None-Match, If-Modified-Since, Content-Type','Access-Control-Max-Age':'600','Access-Control-Expose-Headers':EXPOSE,'Cache-Control':'no-store','X-Content-Type-Options':'nosniff','X-PSN-Media-Transport':'worker'});}
function fail(status,reason,fallback=false,more={}){const h=headers();if(fallback)h.set('X-PSN-Media-Fallback','1');h.set('X-PSN-Video-Error',reason);for(const [k,v] of Object.entries(more))if(v)h.set(k,v);return new Response(null,{status,headers:h});}
function renderOrigin(raw){try{const u=new URL(raw);return u.protocol==='https:'&&/^[a-z0-9-]+\.onrender\.com$/.test(u.hostname)&&!u.username&&!u.password&&!u.port&&u.pathname==='/'&&!u.search&&!u.hash?u.origin:null;}catch{return null;}}
// Trusted central routing list. Never send the shared secret to a client-selected URL
// unless that exact origin is present in the project's published allowlist.
const ENDPOINTS_URL='https://raw.githubusercontent.com/PS3-Pro/PSN-Content/refs/heads/main/resources/server/endpoints.json';
let endpointConfig=null,endpointUntil=0,endpointLoading=null,endpointValidAt=0,endpointError='config_not_loaded';
const ENDPOINT_MAX_STALE=300000;
async function getEndpointConfig(ctx){
  if(Date.now()<endpointUntil){if(Date.now()-endpointValidAt>ENDPOINT_MAX_STALE)endpointConfig=null;return endpointConfig;}
  const usable=endpointConfig&&Date.now()-endpointValidAt<ENDPOINT_MAX_STALE;
  if(endpointLoading){if(usable){ctx.waitUntil(endpointLoading);return endpointConfig;}return endpointLoading;}
  endpointLoading=(async()=>{
    let next=null;
    try{
      // Workers with older compatibility dates reject redirect:error and Request.cache.
      // Explicitly refuse redirects, and bypass the Cloudflare cache without those options.
      const r=await fetch(ENDPOINTS_URL,{redirect:'manual',headers:{'Cache-Control':'no-cache','Pragma':'no-cache'},cf:{cacheTtl:0,cacheEverything:false},signal:AbortSignal.timeout(5000)});
      if(!r.ok){const status=r.status;void r.body?.cancel().catch(()=>{});throw Error(status>=300&&status<400?'config_redirect':'config_http_'+status);}
      const raw=await r.text();if(raw.length>16384)throw Error('config_size');
      let d;try{d=JSON.parse(raw);}catch{throw Error('config_json');}
      if(!Array.isArray(d.servers)||!d.servers.length||d.servers.length>16)throw Error('config_servers');
      const servers=d.servers.map(renderOrigin);if(servers.some(v=>!v))throw Error('config_origin');
      if(d.mediaWorkerEnabled!==false){next={servers:new Set(servers),edgeVideo:d.mediaVideoEdgeCache!==false,edgeManual:d.mediaManualEdgeCache!==false};endpointError='';}else endpointError='config_disabled';
      endpointValidAt=Date.now();
      endpointConfig=next;endpointUntil=Date.now()+60000;return next;
    }catch(error){
      const message=String(error?.message||'');
      endpointError=/^config_(?:redirect|http_[0-9]{3}|size|json|servers|origin)$/.test(message)?message:error?.name==='TimeoutError'||error?.name==='AbortError'?'config_timeout':'config_fetch_failed';
      if(Date.now()-endpointValidAt>ENDPOINT_MAX_STALE)endpointConfig=null;
      endpointUntil=Date.now()+15000;return endpointConfig;
    }
  })().finally(()=>endpointLoading=null);
  if(usable){ctx.waitUntil(endpointLoading);return endpointConfig;}return endpointLoading;
}
function upstreamUrl(raw){const u=new URL(raw);if(u.protocol!=='https:'||!/^(?:[a-z0-9-]+\.)*screenscraper\.fr$/i.test(u.hostname)||u.port||u.username||u.password)throw Error('invalid_upstream');return u;}
function etag(v){return typeof v==='string'&&v.length<=512&&/^(?:W\/)?"[\x21\x23-\x7e\x80-\xff]*"$/.test(v)?v:'';}
function date(v){return v&&v.length<=64&&Number.isFinite(Date.parse(v))?new Date(Date.parse(v)).toUTCString():'';}
function notModified(req,tag,modified){const value=req.headers.get('If-None-Match');if(value!==null){if(value.trim()==='*')return true;return !!tag&&(value.match(/(?:W\/)?"[\x21\x23-\x7e\x80-\xff]*"/g)||[]).some(x=>x.replace(/^W\//,'')===tag.replace(/^W\//,''));}const since=date(req.headers.get('If-Modified-Since'));return !!(since&&modified&&Date.parse(modified)<=Date.parse(since));}
function ifRangeMatches(v,tag,modified){if(!v)return true;return etag(v)?!v.startsWith('W/')&&v===tag:!!(date(v)&&date(v)===modified);}
function parseRange(raw){if(!raw)return null;const m=/^bytes=(\d*)-(\d*)$/.exec(raw);if(!m||(!m[1]&&!m[2])||raw.length>80)return false;const a=m[1]?Number(m[1]):null,b=m[2]?Number(m[2]):null;if((a!==null&&!Number.isSafeInteger(a))||(b!==null&&!Number.isSafeInteger(b))||(a===null&&b<1)||(a!==null&&b!==null&&a>b))return false;return {a,b};}
function resolveRange(r,n){if(!r||!n)return null;const start=r.a===null?Math.max(0,n-r.b):r.a,end=r.a===null||r.b===null?n-1:Math.min(n-1,r.b);return start>=n?false:{start,end};}
function part(raw){const m=/^bytes (\d+)-(\d+)\/(\d+)$/.exec(raw||'');if(!m)return null;const [start,end,total]=m.slice(1).map(Number);return [start,end,total].every(Number.isSafeInteger)&&start>=0&&start<=end&&end<total&&total<=MAX.video?{start,end,total}:null;}
function validLength(h,limit){const v=h.get('Content-Length');if(v===null)return 0;if(!/^\d+$/.test(v))return -1;const n=Number(v);return Number.isSafeInteger(n)&&n>0&&n<=limit?n:-1;}
function contentType(kind,bytes){if(kind==='video')return bytes.length>=12&&String.fromCharCode(...bytes.subarray(4,8))==='ftyp'?'video/mp4':'';if(kind==='manual')return bytes.length>=5&&String.fromCharCode(...bytes.subarray(0,5))==='%PDF-'?'application/pdf':'';if(bytes.length<48)return '';if(bytes[0]===255&&bytes[1]===216)return 'image/jpeg';if(bytes[0]===137&&String.fromCharCode(...bytes.subarray(1,4))==='PNG')return 'image/png';if(String.fromCharCode(...bytes.subarray(0,4))==='RIFF'&&String.fromCharCode(...bytes.subarray(8,12))==='WEBP')return 'image/webp';return '';}
async function control(env,path,body,signal){return fetch(env.render+path,{method:'POST',headers:{'Authorization':'Bearer '+env.MEDIA_WORKER_SHARED_SECRET,'Content-Type':'application/json'},body:JSON.stringify(body),redirect:'manual',signal:signal?AbortSignal.any([signal,AbortSignal.timeout(5000)]):AbortSignal.timeout(4000)});}
async function release(env,id,status){if(!id)return;for(let i=0;i<2;i++){try{const r=await control(env,'/api/internal/media-release',{id,status},AbortSignal.timeout(1500));await r.body?.cancel();if(r.ok||r.status===403)return;}catch{}}}
async function upstream(raw,h,signal){let url=upstreamUrl(raw);for(let i=0;i<=4;i++){const r=await fetch(url.href,{headers:h,signal,redirect:'manual',cf:{cacheTtl:0,cacheEverything:false}});if(![301,302,303,307,308].includes(r.status))return r;const next=r.headers.get('Location');await r.body?.cancel();if(!next||i===4)throw Error('redirect');url=upstreamUrl(new URL(next,url).href);}throw Error('redirect');}
async function attempt(req,env,ctx,kind,token,alias,range,forceFull=false,deadline=Date.now()+9000){
  const ac=new AbortController();let timer=setTimeout(()=>ac.abort(),Math.max(0,deadline-Date.now()));const signal=ac.signal;
  let id=Array.from(crypto.getRandomValues(new Uint8Array(24)),v=>v.toString(16).padStart(2,'0')).join(''),status=0,reader=null,finished=false,handedOff=false,retrying=false,fallbackPending=false,leaseRequested=false,leaseAcknowledged=false;
  const abort=()=>{ac.abort();if(handedOff)ctx.waitUntil(cleanup());};req.signal.addEventListener('abort',abort,{once:true});if(req.signal.aborted)abort();
  const cleanup=async()=>{if(finished)return;finished=true;clearTimeout(timer);req.signal.removeEventListener('abort',abort);ac.abort();const cancelling=Promise.resolve().then(()=>reader?.cancel()).catch(()=>{});if(leaseRequested)await release(env,id,status);/* Do not hold the provider slot behind a stuck cancel. */void cancelling;};
  const fallback=(status,reason,more={})=>{fallbackPending=true;return fail(status,reason,true,more);};
  const finishStream=()=>{ctx.waitUntil(cleanup());};
  const expire=()=>{if(handedOff&&!finished)finishStream();};signal.addEventListener('abort',expire,{once:true});
  try{
    if(signal.aborted||Date.now()>=deadline)throw Error('aborted');
    leaseRequested=true;const auth=await control(env,'/api/internal/media-lease',{leaseId:id,kind,token,alias,background:new URL(req.url).searchParams.get('psn-background')==='1'},signal);
    if(!auth.ok){if([400,403,429,503].includes(auth.status))leaseRequested=false;let reason='';try{reason=(await auth.json()).reason||'';}catch{}if(auth.status===429)return {response:fail(429,'provider_limited',false,{'Retry-After':auth.headers.get('Retry-After')||'60'})};if(auth.status===403&&reason==='invalid_token')return {response:fail(403,'invalid_token')};if(reason==='provider_busy')return {response:fail(503,'provider_busy',false,{'Retry-After':auth.headers.get('Retry-After')||'2'})};return {response:fallback(503,auth.status===403?'worker_control_denied':auth.status===404?'worker_control_missing':auth.status>=300&&auth.status<400?'worker_control_redirect':'worker_admission_unavailable')};}
    const lease=await auth.json();if(!/^[a-f0-9]{48}$/.test(lease.id||''))throw Error('invalid_lease');id=lease.id;leaseAcknowledged=true;
    const h=new Headers({'Accept-Encoding':'identity','User-Agent':'PSN-Content/1.0'});
    const bypass=kind==='video'&&new URL(req.url).searchParams.get('psn-cache-bypass')==='1';
    const none=bypass?null:req.headers.get('If-None-Match'),since=bypass?'':date(req.headers.get('If-Modified-Since')),ifRange=req.headers.get('If-Range');
    if(bypass)h.set('Cache-Control','no-cache');
    if(none!==null&&none.length<=8192)h.set('If-None-Match',none);else if(since)h.set('If-Modified-Since',since);
    const requested=kind==='video'&&range&&!forceFull&&(!ifRange||(etag(ifRange)&&!ifRange.startsWith('W/'))||date(ifRange));
    if(requested){h.set('Range',req.headers.get('Range'));if(ifRange)h.set('If-Range',ifRange);}
    const u=await upstream(lease.url,h,signal);status=u.status;
    if(status===404&&kind==='manual'&&alias==='manuel'){await u.body?.cancel();retrying=true;return {retry:'manual'};}
    if(requested&&(status===403||(status===416&&(ifRange||!/^bytes \*\/\d+$/.test(u.headers.get('Content-Range')||''))))){await u.body?.cancel();retrying=true;return {retry:'full'};}
    if([429,430,431].includes(status)){await u.body?.cancel();return {response:fail(429,'provider_limited',false,{'Retry-After':'60'})};}
    if(status===404){await u.body?.cancel();return {response:fail(404,'media_not_found')};}
    if(status===416&&requested){await u.body?.cancel();return {response:fail(416,'range_not_satisfiable',false,{'Content-Range':u.headers.get('Content-Range')})};}
    if(![200,206,304].includes(status)){await u.body?.cancel();fallbackPending=[401,403,500,502,503,504].includes(status);return {response:fail(502,'upstream_unavailable',[401,403,500,502,503,504].includes(status))};}
    const tag=etag(u.headers.get('ETag')),modified=date(u.headers.get('Last-Modified'));
    const out=headers();if(tag)out.set('ETag',tag);if(modified)out.set('Last-Modified',modified);
    out.set('Cache-Control',kind==='video'?'no-store, no-transform':'private, max-age=86400, no-transform');out.set('X-PSN-Media-Cache-Until',String(Date.now()+86400000));
    if(status===304){await u.body?.cancel();if(!h.has('If-None-Match')&&!h.has('If-Modified-Since'))return {response:fallback(502,'invalid_304')};return {response:new Response(null,{status:304,headers:out})};}
    if(u.headers.get('Content-Encoding')&&!/^identity$/i.test(u.headers.get('Content-Encoding'))){await u.body?.cancel();return {response:fallback(502,'invalid_encoding')};}
    if(!bypass&&notModified(req,tag,modified)){await u.body?.cancel();return {response:new Response(null,{status:304,headers:out})};}
    const declared=validLength(u.headers,MAX[kind]);if(declared<0||!u.body){await u.body?.cancel();return {response:fallback(502,'invalid_media_length')};}
    let bounds=null,length=declared,code=200;
    if(status===206){const p=part(u.headers.get('Content-Range'));const expected=p&&resolveRange(range,p.total);if(kind!=='video'||!p||!requested||!expected||p.start!==expected.start||p.end>expected.end||(range.a===null&&p.end!==expected.end)||(declared&&declared!==p.end-p.start+1)){await u.body.cancel();return {response:fallback(502,'invalid_range')};}if(ifRange&&!ifRangeMatches(ifRange,tag,modified)){await u.body.cancel();retrying=true;return {retry:'full'};}code=206;length=p.end-p.start+1;out.set('Content-Range',`bytes ${p.start}-${p.end}/${p.total}`);if(p.start!==0||p.end<11){if(!/^video\/mp4(?:;|$)/i.test(u.headers.get('Content-Type')||'')){await u.body.cancel();return {response:fallback(502,'invalid_media_type')};}bounds={partial:true};}}
    else if(kind==='video'&&range&&ifRangeMatches(ifRange,tag,modified)&&declared){const b=resolveRange(range,declared);if(b===false){await u.body.cancel();return {response:fail(416,'range_not_satisfiable',false,{'Content-Range':`bytes */${declared}`})};}if(b&&(b.start||b.end<declared-1)){bounds=b;code=206;out.set('Content-Range',`bytes ${b.start}-${b.end}/${declared}`);}}
    reader=u.body.getReader();let initial=[],prefix=new Uint8Array(kind==='image'?48:12),prefixSize=0;
    if(!bounds?.partial){const required=kind==='image'?48:kind==='manual'?7:12;while(prefixSize<required){const {done,value}=await reader.read();if(done)break;if(!value?.length)continue;initial.push(value);const n=Math.min(value.length,prefix.length-prefixSize);prefix.set(value.subarray(0,n),prefixSize);prefixSize+=n;}const type=contentType(kind,prefix.subarray(0,prefixSize));if(!type){if(kind==='manual'&&String.fromCharCode(...prefix.subarray(0,7)).toUpperCase()==='NOMEDIA'){if(alias==='manuel'){retrying=true;return {retry:'manual'};}return {response:fail(404,'media_not_found')};}return {response:fallback(502,'invalid_media_signature')};}out.set('Content-Type',type);}else out.set('Content-Type','video/mp4');
    const start=bounds&&!bounds.partial?bounds.start:0,end=bounds&&!bounds.partial?bounds.end+1:length||0;
    const sendLength=end?end-start:0;if(sendLength)out.set('Content-Length',String(sendLength));if(kind==='video'){out.set('Accept-Ranges','bytes');out.set('X-PSN-Video-Cache','STREAM');}if(kind==='manual')out.set('Content-Disposition','inline; filename="screenscraper-manual.pdf"');
    // Stream with backpressure, at most the signature prefix plus one incoming chunk retained.
    let seen=0;const stream=new ReadableStream({async pull(c){try{while(true){if(signal.aborted)throw Error('aborted');const next=initial.length?{done:false,value:initial.shift()}:await reader.read();if(next.done){if((length&&seen!==length)||(end&&seen<end))throw Error('incomplete');c.close();finishStream();return;}const value=next.value,offset=seen;seen+=value.length;if(seen>MAX[kind]||(length&&seen>length))throw Error('length');const from=Math.max(0,start-offset),to=end?Math.min(value.length,end-offset):value.length;if(to>from)c.enqueue(value.subarray(from,to));if(end&&end<length&&seen>=end){c.close();finishStream();return;}if(to>from)return;}}catch(e){c.error(e);finishStream();}},cancel(){finishStream();}});
    let body=stream;
    // Cloudflare derives Content-Length from FixedLengthStream, not a manually set header.
    if(sendLength&&typeof FixedLengthStream==='function'){const fixed=new FixedLengthStream(sendLength);stream.pipeTo(fixed.writable).catch(()=>finishStream());body=fixed.readable;}
    const response=new Response(body,{status:code,headers:out});if(signal.aborted)throw Error('aborted');clearTimeout(timer);timer=setTimeout(()=>ac.abort(),kind==='video'?120000:22000);handedOff=true;return {response};
  }catch{fallbackPending=true;return {response:fail(signal.aborted?504:502,leaseAcknowledged?'provider_transport_failed':'worker_admission_uncertain',true,{'Retry-After':'2'})};}finally{if(!handedOff){const pending=cleanup();if(retrying||fallbackPending)await pending;else ctx.waitUntil(pending);}}
}
// Only full, signed media representations are stored. Tokens and credentials never enter cache keys.
// Video edge caching is optional in central endpoints.json (mediaVideoEdgeCache:false).
const EDGE_TTL=48*3600, EDGE_AUTH_TTL=300000, EDGE_AUTH_MAX=512;
const EDGE_MAX={image:MAX.image,manual:MAX.manual,video:8*1024*1024};
const EDGE_IMAGE_TYPES=new Set(['ss','sstitle','fanart','box-2D','box-3D','box-2D-back','box-2D-front','box-2D-side','box-texture','support-2D','support-texture','wheel','wheel-hd','wheel-carbon','wheel-steel','steamgrid','screenmarquee']);
const edgeAuth=new Map();
async function edgeDigest(value){const digest=await crypto.subtle.digest('SHA-256',new TextEncoder().encode(value));return Array.from(new Uint8Array(digest),x=>x.toString(16).padStart(2,'0')).join('');}
async function mediaEdgeKey(req,render,token,kind){
  try{
    const v=JSON.parse(atob(token.split('.')[0].replace(/-/g,'+').replace(/_/g,'/'))),now=Date.now()/1000;
    if(!Number.isSafeInteger(v.s)||v.s<1||v.s>2000||!Number.isSafeInteger(v.g)||v.g<1||!Number.isSafeInteger(v.e)||v.e<=now)return null;
    if(kind==='video'){v.h=v.h||'api.screenscraper.fr';if(!['video','video-normalized'].includes(v.t)||typeof v.h!=='string'||! /^(?:[a-z0-9-]+\.)*screenscraper\.fr$/i.test(v.h))return null;}
    else if(typeof v.r!=='string'||! /^[a-z]{0,12}$/.test(v.r)||(kind==='image'?!EDGE_IMAGE_TYPES.has(v.t):!['manual','manuel'].includes(v.t)))return null;
    const identity=[render,v.s,v.g,v.t,kind==='video'?v.h:v.r];
    const [id,proof]=await Promise.all([edgeDigest(JSON.stringify(identity)),edgeDigest(render+'\n'+token)]);
    return {kind,key:new Request(new URL('/__psn_edge_'+kind+'_v2__/'+id,req.url).href),legacy:kind==='image'?new Request(new URL('/__psn_edge_image_v1__/'+proof,req.url).href):null,ttl:EDGE_TTL,proof,identity:v};
  }catch{return null;}
}
function rememberEdgeAuth(entry){
  const until=Math.min(Date.now()+EDGE_AUTH_TTL,entry.identity.e*1000);if(until<=Date.now())return;
  edgeAuth.delete(entry.proof);edgeAuth.set(entry.proof,until);
  while(edgeAuth.size>EDGE_AUTH_MAX)edgeAuth.delete(edgeAuth.keys().next().value);
}
async function validateEdgeAuth(entry,token,env,signal){
  if(entry.identity.e*1000<=Date.now())return false;
  if((edgeAuth.get(entry.proof)||0)>Date.now())return true;
  try{
    const path=entry.kind==='image'?'/api/internal/media-validate-image':'/api/internal/media-validate';
    const r=await control(env,path,{token,kind:entry.kind},AbortSignal.any([signal,AbortSignal.timeout(1500)]));
    if(r.status===403){let reason='';try{reason=(await r.json()).reason;}catch{}return reason==='invalid_token'?false:null;}
    if(!r.ok){r.body?.cancel().catch(()=>{});return null;}
    const data=await r.json();if(!['s','g','t',entry.kind==='video'?'h':'r','e'].every(k=>data[k]===entry.identity[k])||entry.identity.e*1000<=Date.now())return false;
    rememberEdgeAuth(entry);return true;
  }catch{return null;}
}
function fixedEdgeBody(body,length){if(typeof FixedLengthStream!=='function')return body;const stream=new FixedLengthStream(length);body.pipeTo(stream.writable).catch(()=>{});return stream.readable;}
function edgeMediaValid(r,kind){const n=Number(r?.headers.get('Content-Length')),type=r?.headers.get('Content-Type')||'';return r?.status===200&&r.body&&Number.isSafeInteger(n)&&n>0&&n<=EDGE_MAX[kind]&&(kind==='image'?/^image\/(?:jpeg|png|webp)(?:;|$)/i:kind==='video'?/^video\/mp4(?:;|$)/i:/^application\/pdf(?:;|$)/i).test(type)&&!r.headers.has('Set-Cookie')&&!r.headers.has('Content-Encoding')&&!r.headers.has('Content-Range');}
function storeEdge(entry,response,ctx){
  const ch=new Headers(response.headers);ch.set('Cache-Control','public, max-age='+entry.ttl+', no-transform');ch.delete('Expires');ch.delete('Vary');ch.delete('Content-Range');ch.delete('X-PSN-Edge-Cache');
  const copy=response.clone();ctx.waitUntil(caches.default.put(entry.key,new Response(fixedEdgeBody(copy.body,Number(ch.get('Content-Length'))),{status:200,headers:ch})).catch(()=>{}));
}
// Slice a complete cached representation with backpressure, without allocating the full video.
function sliceEdge(body,start,end){let offset=0;const reader=body.getReader();return new ReadableStream({async pull(c){try{while(true){const {done,value}=await reader.read();if(done){if(offset<=end)throw Error('incomplete edge range');c.close();return;}const base=offset;offset+=value.byteLength;const from=Math.max(0,start-base),to=Math.min(value.byteLength,end+1-base);if(to>from)c.enqueue(value.subarray(from,to));if(offset>end){c.close();reader.cancel().catch(()=>{});return;}if(to>from)return;}}catch(e){c.error(e);reader.cancel().catch(()=>{});}},cancel(reason){return reader.cancel(reason).catch(()=>{});}});}
async function readMediaEdge(entry,token,env,req,ctx,range){
  let hit;
  try{
    if(!entry)return null;
    if(new URL(req.url).searchParams.get('psn-cache-bypass')==='1'){
      // Untrusted tokens must not evict shared entries.
      const auth=await validateEdgeAuth(entry,token,env,req.signal);if(auth===false)return fail(403,'invalid_token');if(auth===true){try{await caches.default.delete(entry.key);}catch{}}return null;
    }
    hit=await caches.default.match(entry.key);let legacy=false;
    if(!edgeMediaValid(hit,entry.kind)&&entry.legacy){hit?.body?.cancel().catch(()=>{});hit=await caches.default.match(entry.legacy);legacy=true;}
    if(!edgeMediaValid(hit,entry.kind)){hit?.body?.cancel().catch(()=>{});return null;}
    const authorized=await validateEdgeAuth(entry,token,env,req.signal);
    if(authorized!==true){hit.body.cancel().catch(()=>{});return authorized===false?fail(403,'invalid_token'):null;}
    const h=new Headers(hit.headers),n=Number(h.get('Content-Length')),tag=etag(h.get('ETag')),modified=date(h.get('Last-Modified'));h.set('Cache-Control','private, max-age=0, no-transform');h.set('X-PSN-Edge-Cache','HIT');
    if(legacy){try{storeEdge(entry,hit,ctx);}catch{}}
    if(notModified(req,tag,modified)){hit.body.cancel().catch(()=>{});h.delete('Content-Length');h.delete('Content-Range');return new Response(null,{status:304,headers:h});}
    if(entry.kind==='video'&&range&&ifRangeMatches(req.headers.get('If-Range'),tag,modified)){
      const b=resolveRange(range,n);if(b===false){hit.body.cancel().catch(()=>{});return fail(416,'range_not_satisfiable',false,{'Content-Range':`bytes */${n}`,'X-PSN-Edge-Cache':'HIT'});}
      if(b){const size=b.end-b.start+1;h.set('Content-Length',String(size));h.set('Content-Range',`bytes ${b.start}-${b.end}/${n}`);return new Response(fixedEdgeBody(sliceEdge(hit.body,b.start,b.end),size),{status:206,headers:h});}
    }
    return new Response(fixedEdgeBody(hit.body,n),{status:200,headers:h});
  }catch{hit?.body?.cancel().catch(()=>{});return null;}
}
function saveMediaEdge(entry,response,ctx){try{
  if(!entry||response.headers.get('X-PSN-Media-Fallback')==='1')return response;
  // A 206 is cacheable only when it covers every byte of the representation.
  const p=entry.kind==='video'&&response.status===206?part(response.headers.get('Content-Range')):null;
  if(p&&p.start===0&&p.end===p.total-1&&p.total<=EDGE_MAX.video&&Number(response.headers.get('Content-Length'))===p.total&&/^video\/mp4(?:;|$)/i.test(response.headers.get('Content-Type')||'')&&!response.headers.has('Content-Encoding')&&!response.headers.has('Set-Cookie')&&response.body){
    rememberEdgeAuth(entry);response.headers.set('X-PSN-Edge-Cache','MISS');storeEdge(entry,response,ctx);return response;
  }
  if(!edgeMediaValid(response,entry.kind))return response;
  rememberEdgeAuth(entry);response.headers.set('X-PSN-Edge-Cache','MISS');storeEdge(entry,response,ctx);return response;
}catch{return response;}}
export default {async fetch(req,env,ctx){const u=new URL(req.url),kind=ROUTES[u.pathname];if(!kind)return fail(404,'not_found');if(req.method==='OPTIONS')return new Response(null,{status:204,headers:headers()});if(req.method!=='GET')return fail(405,'method_not_allowed');if(String(env.MEDIA_WORKER_ENABLED||'')==='0'||PRIVATE_MEDIA_WORKER_KEY.length<32)return fail(503,'worker_disabled',true);const token=u.searchParams.get('token')||'';if(token.length>400||!(/^[A-Za-z0-9_-]+\.[a-f0-9]{64}$/).test(token))return fail(403,'invalid_token');const range=parseRange(req.headers.get('Range'));if(range===false)return fail(416,'unsupported_range');if(kind!=='video'&&range)return fail(503,'range_not_supported_here',true);const config=await getEndpointConfig(ctx);const render=renderOrigin(u.searchParams.get('render'));if(!config)return fail(503,endpointError||'config_unavailable',true);if(!render||!config.servers.has(render))return fail(503,'render_origin_not_allowed',true);const transportEnv={render,MEDIA_WORKER_SHARED_SECRET:PRIVATE_MEDIA_WORKER_KEY};const deadline=Date.now()+9000;const edge=(kind==='image'||kind==='video'&&config.edgeVideo||kind==='manual'&&config.edgeManual)?await mediaEdgeKey(req,render,token,kind):null;const hit=await readMediaEdge(edge,token,transportEnv,req,ctx,range);if(hit)return hit;let result=await attempt(req,transportEnv,ctx,kind,token,'manuel',range,false,deadline);if(result.retry&&Date.now()>=deadline)return fail(504,'provider_timeout',false,{'Retry-After':'2'});if(result.retry==='manual')result=await attempt(req,transportEnv,ctx,kind,token,'manual',range,false,deadline);else if(result.retry==='full')result=await attempt(req,transportEnv,ctx,kind,token,'manuel',range,true,deadline);const response=result.response||fail(502,'worker_retry_failed',false);return edge?saveMediaEdge(edge,response,ctx):response;}};
