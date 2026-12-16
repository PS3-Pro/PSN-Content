'use strict';

// Additional, read-only media fallbacks. Provider strategy inspired by GameShelf (MIT): https://github.com/dieldosh/GameShelf. No downloads, database writes or boot work.
// Title and platform checks are intentionally conservative: ambiguity is a miss.
const platforms = {
  31:/\b(?:PC Engine|TurboGrafx-16)\b/i, 57:/\bPlayStation\b(?!\s*(?:[2345]|Portable|Vita|Network|Store))/i,
  58:/\bPlayStation 2\b/i, 59:/\bPlayStation 3\b/i, 60:/\bPlayStation 4\b/i,
  61:/\b(?:PlayStation Portable|PSP)\b/i, 62:/\b(?:PlayStation Vita|PS Vita)\b/i, 142:/\bNeo Geo\b/i
};
const platformCategories={31:['TurboGrafx-16 games','PC Engine games'],57:['PlayStation (console) games','PlayStation (console)-only games'],58:['PlayStation 2 games','PlayStation 2-only games'],59:['PlayStation 3 games','PlayStation 3-only games'],60:['PlayStation 4 games','PlayStation 4-only games'],61:['PlayStation Portable games','PlayStation Portable-only games'],62:['PlayStation Vita games','PlayStation Vita-only games'],142:['Neo Geo games','Neo Geo (system) games']};
const pcCategories=['Windows games','Windows-only games','Linux games','MacOS games','Mac OS games','MacOS-only games','Linux-only games'];
function hasCategory(page,names){const set=new Set(names.map(s=>'category:'+s.toLowerCase()));return (Array.isArray(page?.categories)?page.categories:[]).some(c=>set.has(String(c.title||'').toLowerCase()));}
const pcRelease=page=>/\b(?:Microsoft Windows|Windows|PC|Linux|macOS)\b/i.test(String(page.extract||''))||hasCategory(page,pcCategories);
const steamHosts = new Set(['shared.akamai.steamstatic.com','cdn.akamai.steamstatic.com','video.akamai.steamstatic.com','cdn.cloudflare.steamstatic.com','shared.cloudflare.steamstatic.com','video.cloudflare.steamstatic.com','cdn.fastly.steamstatic.com','shared.fastly.steamstatic.com','video.fastly.steamstatic.com','steamcdn-a.akamaihd.net','media.steampowered.com','cdn.akamai.steamstatic.com']);
const norm = value => String(value||'').replace(/[™®©]/g,'').normalize('NFKD').replace(/[\u0300-\u036f]/g,'').replace(/[’']/g,'').toLowerCase().replace(/[^a-z0-9]+/g,' ').trim();
const pageName = t => norm(String(t||'').replace(/\s*\((?:(?:19|20)\d\d\s+)?video game\)\s*$/i,''));
function sourceUrl(raw,kind){
  try {
    const u=new URL(raw);
    if(u.protocol!=='https:'||u.port||u.username||u.password||u.hash)return '';
    const wiki=u.hostname==='upload.wikimedia.org'&&/^\/wikipedia\/commons\//.test(u.pathname);
    if(kind==='trailer')return steamHosts.has(u.hostname)&&/\.mp4$/i.test(u.pathname)&&/^\/(?:store_item_assets|store_trailers|steam\/apps|steam\/trailers|apps)\//.test(u.pathname)?u.href:'';
    if(wiki&&/\.(?:png|jpe?g|webp)$/i.test(u.pathname))return u.href;
    if(kind==='logo'&&steamHosts.has(u.hostname)&&/^\/(?:store_item_assets|steam\/apps|apps)\//.test(u.pathname)&&/\.png$/i.test(u.pathname))return u.href;
  }catch(_){}
  return '';
}
function exactPage(pages,name,system){
  const key=norm(name);
  const matches=Object.values(pages||{}).filter(p=>pageName(p.title)===key&&/\bvideo game\b/i.test(String(p.description||'')+' '+String(p.extract||''))&&(platforms[system]?.test(String(p.extract||''))||hasCategory(p,platformCategories[system]||[]))&&!p.pageprops?.disambiguation&&p.pageprops?.disambiguation!==''&&Number.isSafeInteger(p.pageid));
  return matches.length===1?matches[0]:null;
}
function exactSteam(items,name){
  const rows=(Array.isArray(items)?items:[]).filter(i=>(!i.type||i.type==='app')&&Number.isSafeInteger(Number(i.id))&&Number(i.id)>0);
  const ids=predicate=>[...new Set(rows.filter(predicate).map(i=>Number(i.id)))];
  const key=norm(name),exact=ids(i=>norm(i.name)===key);
  if(exact.length)return exact.length===1?exact[0]:null;
  // A GOTY edition can feature the same base game; never accept remaster/sequel/other subtitle.
  const goty=ids(i=>norm(i.name).replace(/\s+(?:game of the year(?: edition)?|goty(?: edition)?)$/,'')===key);
  return goty.length===1?goty[0]:null;
}
function fileNameMatches(title,name,kind){
  const raw=String(title||'').replace(/^File:/i,'').replace(/\.[a-z0-9]+$/i,'');
  const role=kind==='logo'?/\b(?:logo|wordmark)\b/i:/\b(?:cover|box ?art|boxshot|packshot)\b/i;
  if(!role.test(raw.replace(/_/g,' ')))return false;
  return norm(raw.replace(/_/g,' ').replace(/\b(?:logo|wordmark|cover|box ?art|boxshot|packshot|official|transparent|title|front|artwork)\b/gi,' '))===norm(name);
}
function commonsImage(p,kind){
  const ii=p?.imageinfo?.[0],license=String(ii?.extmetadata?.LicenseShortName?.value||'').trim();
  // Only public-domain / CC0 files are rendered without a separate attribution UI.
  if(!/^(?:public domain|cc0(?: 1\.0)?|pd)$/i.test(license)||!/^image\/(?:jpeg|png|webp|svg\+xml)$/.test(String(ii?.mime||'')))return '';
  const w=Number(ii.thumbwidth||ii.width),h=Number(ii.thumbheight||ii.height);
  if(!Number.isFinite(w)||!Number.isFinite(h)||w<100||h<(kind==='logo'?30:100)||w/h<(kind==='logo'?.5:.55)||w/h>(kind==='logo'?12:1.25))return '';
  return sourceUrl(ii.thumburl||ii.url,kind);
}
function steamFormat(format,filename,kind){
  if(typeof format!=='string'||typeof filename!=='string'||!filename||!format.includes('$'+'{FILENAME}'))return '';
  const root=kind==='trailer'?'https://video.akamai.steamstatic.com/store_trailers/':'https://shared.akamai.steamstatic.com/store_item_assets/';
  const raw=(/^https:\/\//i.test(format)?format:root+format.replace(/^\/+/, '')).replace('$'+'{FILENAME}',filename);
  return sourceUrl(raw,kind);
}
function steamTrailers(data){
  const rows=[...(Array.isArray(data?.highlights)?data.highlights:[]),...(Array.isArray(data?.other_trailers)?data.other_trailers:[])].slice(0,5);
  const result=[];
  for(const type of ['microtrailer','trailer_480p']){
    for(const t of rows){
      const files=Array.isArray(t[type])?t[type]:t[type]?[t[type]]:[];
      for(const file of files){
        const u=steamFormat(t.trailer_url_format,file?.filename,'trailer');
        if(u)result.push(u);
      }
    }
  }
  return [...new Set(result)].slice(0,4);
}
function createMediaSources({requestJson,head=globalThis.fetch,now=Date.now}){
  const cache=new Map(),pending=new Map();
  const UA='PSN-Content/1.0 (https://github.com/PS3-Pro/PSN-Content; media lookup)';
  let active=0,calls=0,windowStart=now();
  const blocked=new Map();
  async function json(host,path,params,deadline){
    const time=now();
    if(time-windowStart>=60000){windowStart=time;calls=0;}
    if(calls>=45||time>=deadline||(blocked.get(host)||0)>time)throw Error('busy');
    calls++;
    const u=new URL('https://'+host+path);
    for(const [k,v] of Object.entries(params))u.searchParams.set(k,String(v));
    const r=await requestJson(u,{headers:{'User-Agent':UA,Accept:'application/json'},timeoutMs:Math.min(3000,Math.max(100,deadline-time)),hardDeadline:true});
    const provider=({'en.wikipedia.org':'wiki','commons.wikimedia.org':'commons','store.steampowered.com':'steam_store','api.steampowered.com':'steam_api'})[host]||'media';
    if(r.status===429||r.status===403){blocked.set(host,now()+60000);throw Error(provider+'_rate_limit');}
    if(!r.ok||!r.data||r.data.error)throw Error(provider+'_upstream');
    return r.data;
  }
  function memo(key,job){
    const hit=cache.get(key);
    if(hit?.until>now()){cache.delete(key);cache.set(key,hit);return Promise.resolve(hit.value);}
    if(pending.has(key))return pending.get(key);
    if(pending.size>=12)return Promise.reject(Error('busy'));
    const p=Promise.resolve().then(job).then(value=>{
      cache.set(key,{value,until:now()+((Array.isArray(value)?value.length:value)?6*3600000:30*60000)});
      while(cache.size>512)cache.delete(cache.keys().next().value);
      return value;
    }).finally(()=>pending.delete(key));
    pending.set(key,p);return p;
  }
  const wiki=(name,system,deadline)=>memo('wiki:'+system+':'+norm(name),async()=>{
    const data=await json('en.wikipedia.org','/w/api.php',{action:'query',format:'json',generator:'search',gsrsearch:name+' video game',gsrlimit:6,prop:'description|extracts|pageprops|pageimages|categories',exintro:1,explaintext:1,exlimit:6,pilicense:'free',piprop:'name',ppprop:'disambiguation',cllimit:20,clcategories:[...(platformCategories[system]||[]),...pcCategories].map(c=>'Category:'+c).join('|')},deadline);
    return exactPage(data.query?.pages,name,system);
  });
  const steamId=(name,deadline)=>memo('steam-id:'+norm(name),async()=>{
    const r=await json('store.steampowered.com','/api/storesearch/',{term:name,l:'english',cc:'US'},deadline);
    if(!Array.isArray(r.items))throw Error('steam_search');
    return exactSteam(r.items,name);
  });
  const steamAssets=(id,deadline)=>memo('steam-assets:'+id,async()=>{
    const r=await json('api.steampowered.com','/IStoreBrowseService/GetItems/v1/',{input_json:JSON.stringify({ids:[{appid:id}],context:{language:'english',country_code:'US',steam_realm:1},data_request:{include_assets:true,include_trailers:true}})},deadline);
    const item=r.response?.store_items?.find(i=>Number(i.appid)===id);
    if(!item||item.item_type!==undefined&&Number(item.item_type)!==0)throw Error('steam_item');
    return {logo:steamFormat(item.assets?.asset_url_format,item.assets?.library_logo,'logo'),trailers:steamTrailers(item.trailers)};
  });
  async function verifyTrailer(url,deadline){
    const time=now();
    if(time>=deadline)throw Error('deadline');
    const r=await head(url,{method:'HEAD',redirect:'error',signal:AbortSignal.timeout(Math.min(2500,Math.max(100,deadline-time)))});
    if(r.status===404||r.status===410)return false;
    if(!r.ok)throw Error('trailer_unavailable');
    const bytes=Number(r.headers.get('content-length')),mime=String(r.headers.get('content-type')||'');
    return Number.isSafeInteger(bytes)&&bytes>=12&&bytes<=16*1024*1024&&/^video\/mp4\b/i.test(mime);
  }
  async function verifyLogo(raw,deadline){
    const url=sourceUrl(raw,'logo'),time=now();
    if(!url||time>=deadline)return false;
    const response=await head(url,{method:'HEAD',redirect:'error',signal:AbortSignal.timeout(Math.min(1800,Math.max(100,deadline-time)))});
    if(response.status===404||response.status===410)return false;
    if(!response.ok)throw Error('steam_logo_unavailable');
    const size=Number(response.headers.get('content-length'));
    return Number.isSafeInteger(size)&&size>=24&&size<=2*1024*1024&&/^image\/png\b/i.test(String(response.headers.get('content-type')||''));
  }
  async function classicTrailer(id,deadline){
    const old=await json('store.steampowered.com','/api/appdetails',{appids:id,filters:'movies'},deadline);
    const entry=old[String(id)];
    if(entry?.success!==true)throw Error('steam_movies');
    for(const m of (Array.isArray(entry.data?.movies)?entry.data.movies:[]).slice(0,2)){
      const u=sourceUrl(m?.mp4?.['480'],'trailer');
      if(u&&await verifyTrailer(u,deadline))return [u];
    }
    return [];
  }
  async function commons(name,kind,page,deadline){
    const props={action:'query',format:'json',prop:'imageinfo',iiprop:'url|size|mime|extmetadata',iiurlwidth:kind==='logo'?600:450,iiextmetadatafilter:'LicenseShortName'};
    if(kind==='cover'){
      if(!fileNameMatches(page.pageimage,name,'cover'))return [];
      const r=await json('commons.wikimedia.org','/w/api.php',{...props,titles:'File:'+page.pageimage},deadline);
      return Object.values(r.query?.pages||{}).map(p=>commonsImage(p,kind)).filter(Boolean).slice(0,1);
    }
    const r=await json('commons.wikimedia.org','/w/api.php',{...props,generator:'search',gsrnamespace:6,gsrsearch:name+' logo',gsrlimit:8},deadline);
    return [...new Set(Object.values(r.query?.pages||{}).filter(p=>fileNameMatches(p.title,name,kind)).map(p=>commonsImage(p,kind)).filter(Boolean))].slice(0,2);
  }
  async function work(name,system,kind){
    const deadline=now()+7200;
    const page=await wiki(name,system,deadline);
    if(!page)return [];
    if(kind==='cover')return commons(name,kind,page,deadline);
    if(kind==='wiki-logo')return commons(name,'logo',page,deadline);
    // A Steam match alone is not proof that it is the original console release.
    // Require independent evidence that this very game was also released for PC.
    let steamError=null;
    if(pcRelease(page)){
      try {
        const id=await steamId(name,deadline);
        if(id){
          let data=null,assetError=null;
          try{data=await steamAssets(id,deadline);}catch(e){assetError=e;}
          if(kind==='logo'){
            if(data?.logo)return [data.logo];
            // The traditional official library-logo URLs also work for some
            // older games when the store browse API is incomplete.
            for(const base of ['https://cdn.akamai.steamstatic.com/steam/apps/','https://shared.akamai.steamstatic.com/store_item_assets/steam/apps/']){
              const u=base+id+'/logo.png';
              try{if(await verifyLogo(u,deadline))return [u];}catch(e){assetError=e;}
            }
          }else{
            let unavailable=false;
            for(const u of (data?.trailers||[]).slice(0,2)){
              try{if(await verifyTrailer(u,deadline))return [u];}catch(_){unavailable=true;}
            }
            // A failure of GetItems must not disable the older store movies API.
            const old=await classicTrailer(id,deadline);
            if(old.length)return old;
            if(unavailable)throw Error('trailer_unavailable');
          }
          if(assetError)throw assetError;
        }
      }catch(e){steamError=e;}
    }
    if(kind==='logo'){
      const urls=await commons(name,kind,page,deadline);
      if(urls.length)return urls;
    }
    if(steamError)throw steamError;
    return [];
  }
  function lookup(name,system,kind){
    const key='result:'+system+':'+kind+':'+norm(name);
    const hit=cache.get(key);
    if(hit?.until>now())return Promise.resolve(hit.value);
    if(pending.has(key))return pending.get(key);
    if(active>=2)return Promise.reject(Error('busy'));
    active++;
    return memo(key,()=>work(name,system,kind)).finally(()=>{active--;});
  }
  return {lookup};
}
function registerMediaSources(app,setCors,requestJson){
  const source=createMediaSources({requestJson});
  app.options('/api/media-source-fallback',(req,res)=>{setCors(res);res.status(204).end();});
  app.get('/api/media-source-fallback',async(req,res)=>{
    setCors(res);res.setHeader('Cache-Control','no-store');
    const name=String(req.query.name||'').trim(),system=Number(req.query.system),kind=String(req.query.kind||'');
    if(name.length>140||norm(name).length<3||!Object.hasOwn(platforms,system)||!['cover','logo','wiki-logo','trailer'].includes(kind))return res.status(400).json({ok:false});
    try{const urls=await source.lookup(name,system,kind);return res.json({ok:true,urls});}
    catch(e){res.setHeader('Retry-After','30');const known=/^(?:busy|deadline|(?:wiki|commons|steam_store|steam_api)_(?:rate_limit|upstream)|steam_search|steam_item|steam_movies|steam_logo_unavailable|trailer_unavailable)$/.test(String(e?.message||''))?e.message:'media_unavailable';return res.status(503).json({ok:false,retry:true,reason:known});}
  });
}
module.exports={registerMediaSources,createMediaSources,sourceUrl,exactPage,exactSteam,fileNameMatches,commonsImage,steamTrailers,steamFormat};
