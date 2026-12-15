const fs=require('fs'),vm=require('vm'),assert=require('node:assert/strict'),path=require('node:path');
// Run with Node from any directory: node .github/scripts/test-region-prefetch.cjs
const tick=()=>new Promise(resolve=>setTimeout(resolve,2));
const game=(id)=>({id,cleanName:'Game '+id,cTag:'ps3',region:'US'});
const A=game('NPUB12345'),B=game('NPEB12345'),C=game('NPJB12345');
function deferred(){let resolve;const promise=new Promise(r=>resolve=r);return {promise,resolve};}
function fixture(file,options={}){
 const source=fs.readFileSync(file,'utf8'),start=source.indexOf('let regionFanartPriority = null;'),end=source.indexOf('function stopFanartFade(',start);
 assert(start>=0&&end>start);
 const calls={meta:[],assets:[],images:[],removed:[],waits:[],cases:[],galleryProbes:[]},gateByKey=new Map(),dataById=new Map(),invalid=new Set();
 const doc={hidden:false},network={effectiveType:'4g',saveData:false};
 for(const g of [A,B,C]) dataById.set(g.id,options.rawg===false?[]:[1,2,3,4].map(i=>'https://example.test/'+g.id+'/'+i));
 class Img{constructor(){this.complete=false;this.onload=null;this.onerror=null;}
 set src(v){this._src=v;if(v)calls.images.push(v);else calls.removed.push('empty');}
 get src(){return this._src;}removeAttribute(k){assert.equal(k,'src');calls.removed.push(this._src);this._src='';}}
 const window={psnUpdateMediaGame:x=>x,getContentMetadataOverride:()=>null,
 psnMediaUrlIsCurrent:u=>!invalid.has(u),
 fetchPsnLiveMetadata:async o=>{calls.meta.push([o.id,o.include]);if(o.include==='psn')return {psnStore:true};return {rawg:{screenshots:dataById.get(o.id)}};}};
 const warmImages=new Map();
 const ctx=vm.createContext({window,document:doc,navigator:{connection:network},Image:Img,Date,
 setTimeout:(fn,ms)=>setTimeout(fn,ms===1500?1000:0),clearTimeout,Promise,JSON,Map,Set,
 platformIds:{ps3:59}, normalize:s=>String(s).toLowerCase(),gameSerial:g=>g?.id||'',imageKey:(n,s,p,m,id)=>s+':'+id,
 warmImages, warmFanart:(n,s,p,m,id)=>{const key=s+':'+id;if(!warmImages.has(key)){const gate=gateByKey.get(key);warmImages.set(key,{status:gate?'pending':'ready',promise:gate?.promise||Promise.resolve('bg')});}return warmImages.get(key).promise;},
 prefetchGameCase:g=>calls.cases.push(g.id),buildGameLiveMetadataOptions:(n,id)=>({id,name:n,releaseYear:2000,platformHints:['ps3']}),
 getAssets:async(n,s,p,r,m,id)=>{calls.assets.push(id);return {ok:true,extras:{images:options.rawg===false?[{kind:'screenshot',url:'https://example.test/'+id+'/extra'}]:[]}};},
 firstUniqueMediaUrls:(urls,n)=>[...new Set(urls.filter(Boolean))].slice(0,n),
 validImg:x=>x,screenshotValidator:()=>()=>true,
 warmScreenshotFanart:async(urls,v,current)=>{if(!current||current())calls.galleryProbes.push(urls[0]);return null;},
 rememberScreenshotFanart:()=>{},
 });
 vm.runInContext(source.slice(start,end),ctx);
 const originalWait=window.__psnWaitRegionsFanart;
 window.__psnWaitRegionsFanart=(g,c)=>{calls.waits.push(g.id);return options.delayWait?.get(g.id)?.promise||originalWait(g,c);};
 return {window,calls,ctx,network,doc,invalid,gateByKey,run:(g,primary=true)=>window.__psnPrefetchRegionsModal(g,'games',primary),open:g=>window.__psnStartFanartPriority(g,'games'),cache:()=>vm.runInContext('regionModalPrefetch.size',ctx)};
}
async function settle(f,g,priority=true){await f.run(g,priority);await tick();}
async function scenario(file){
 const s={};
 // Secondary warmed metadata before it is selected: no duplicate API work.
 let f=fixture(file);await settle(f,A);await settle(f,B,false);
 s.secondaryWaits=f.calls.waits.filter(x=>x===B.id).length;
 const before=f.calls.meta.length;await settle(f,B);
 s.promotedImages=f.calls.images.filter(x=>x.includes(B.id)).length;
 s.promotionMetadata=f.calls.meta.length-before;
 s.released=f.calls.removed.length;
 // Selected different game opens while old deferred image batch is still queued.
 let delay=deferred();f=fixture(file,{delayWait:new Map([[A.id,delay]])});await settle(f,A);f.open(B);delay.resolve();await tick();
 s.staleLoads=f.calls.images.length;
 // Same selected modal retains in-flight warming.
 delay=deferred();f=fixture(file,{delayWait:new Map([[A.id,delay]])});await settle(f,A);f.open(A);delay.resolve();await tick();s.same=f.calls.images.length;
 // Save-data does not request optional neighboring metadata.
 f=fixture(file);f.network.saveData=true;await settle(f,B,false);s.saveDataMeta=f.calls.meta.length;s.saveDataAssets=f.calls.assets.length;
 // Selected with no rawg uses extras; cached secondary promotes extras.
 f=fixture(file,{rawg:false});await settle(f,A);await settle(f,B,false);await settle(f,B);s.extra=f.calls.images.filter(x=>x.includes(B.id)).length;
 // Expired signed links are excluded from promotion.
 f=fixture(file);await settle(f,B,false);for(let i=1;i<=3;i++)f.invalid.add('https://example.test/'+B.id+'/'+i);await settle(f,B);s.expired=f.calls.images.length;
 // A-B-A switching with out of order pending waits: only current selection starts images.
 delay=deferred();f=fixture(file,{delayWait:new Map([[A.id,delay]])});await settle(f,A);await settle(f,B);await settle(f,A);delay.resolve();await tick();
 s.returnA=f.calls.images.filter(x=>x.includes(A.id)).length;s.returnB=f.calls.images.filter(x=>x.includes(B.id)).length;
 // Repeated prefetch retains max3 images and doesn't duplicate API calls.
 f=fixture(file);for(let i=0;i<5;i++)await settle(f,A);s.repeated={images:f.calls.images.length,metadata:f.calls.meta.length,assets:f.calls.assets.length};
 // Opening another item must invalidate delayed secondary media/case callbacks.
 f=fixture(file);delay=deferred();f.gateByKey.set('59:'+A.id,delay);f.window.__psnPrefetchRegionsFanart(A,'games');let other=0;f.window.__psnAfterRegionsFanart(A,'games',()=>other++);f.open(B);delay.resolve('bg');await tick();s.staleOtherMedia=other;s.staleCase=f.calls.cases.filter(x=>x===A.id).length;
 // Hidden tab never starts new prefetch.
 f=fixture(file);f.doc.hidden=true;await settle(f,A);s.hidden=f.calls.meta.length;
 return s;
}
(async()=>{
 const root=path.resolve(__dirname,'../..'),web=path.join(root,'files/website');
 const active=fs.readFileSync(path.join(web,'modern.html'),'utf8').match(/modern-assets\/game-media\.[a-f0-9]+\.js/)[0];
 const old=await scenario(process.argv[2]||path.join(web,'modern-assets/game-media.977fa657.js')),next=await scenario(process.argv[3]||path.join(web,active));
 console.log(JSON.stringify({old,next},null,2));
 assert.equal(old.secondaryWaits,1);assert.equal(next.secondaryWaits,0);
 assert.equal(old.promotedImages,0);assert.equal(next.promotedImages,3);assert.equal(next.promotionMetadata,0);
 assert.equal(next.released,3);assert.equal(old.staleLoads,3);assert.equal(next.staleLoads,0);assert.equal(next.same,3);
 assert.equal(old.saveDataMeta,2);assert.equal(next.saveDataMeta,0);assert.equal(next.saveDataAssets,0);
 assert.equal(next.extra,1);assert.equal(next.expired,0);assert.equal(next.returnA,3);assert.equal(next.returnB,3);
 assert.deepEqual(next.repeated,{images:3,metadata:2,assets:1});assert.equal(next.hidden,0);assert.equal(old.staleOtherMedia,1);assert.equal(next.staleOtherMedia,0);assert.equal(next.staleCase,0);
 console.log('11 prefetch scenarios, before/after assertions passed');
})().catch(e=>{console.error(e);process.exitCode=1;});
