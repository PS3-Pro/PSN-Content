const assert=require('node:assert/strict'),fs=require('node:fs'),vm=require('node:vm'),path=require('node:path');
const read=p=>fs.readFileSync(p,'utf8');
function section(s,a,b){const i=s.indexOf(a),j=s.indexOf(b,i+1);assert(i>=0&&j>i,a);return s.slice(i,j);}
function clock(){
 let now=1000,id=0,timers=new Map();
 return {Date:{now:()=>now},setTimeout(fn,ms){const key=++id;timers.set(key,{fn,at:now+ms});return key;},clearTimeout(k){timers.delete(k);},
  move(ms,run=true){const end=now+ms;if(run){for(;;){const next=[...timers].sort((a,b)=>a[1].at-b[1].at)[0];if(!next||next[1].at>end)break;now=Math.max(now,next[1].at);timers.delete(next[0]);next[1].fn();}}now=end;},count:()=>timers.size,now:()=>now};
}
function loaderFixture(code,{connected=false,observer=true,icon=true}={}){
 let linked=connected,tag=null,adds=0,disconnected=0,observeCallback;
 const time=clock(), winListeners=new Map(),docListeners=new Map();
 const status={classList:{contains:key=>key==='status-dot-connected'&&linked}};
 const window={MutationObserver:observer?function(){}:undefined,addEventListener:(k,f)=>winListeners.set(k,f),removeEventListener:k=>winListeners.delete(k)};
 const document={hidden:false,getElementById:k=>k==='global-status-icon'?(icon?status:null):k==='ps3-pad-page-js'?tag:null,
 createElement(){return {remove(){tag=null;}};},head:{appendChild(s){tag=s;adds++;}},
 addEventListener:(k,f)=>docListeners.set(k,f),removeEventListener:k=>docListeners.delete(k)};
 function MutationObserver(cb){observeCallback=cb;this.observe=()=>{};this.disconnect=()=>{disconnected++;};}
 vm.runInNewContext(code,{window,document,MutationObserver,isPs3CurrentlyConnected:()=>linked,setTimeout:time.setTimeout});
 return {state:()=>({adds,disconnected,tag,win:winListeners.size,doc:docListeners.size}),link(v){linked=v;observeCallback?.();},time,wake(){winListeners.get('online')?.();}};
}
function testLoader(code){
 let f=loaderFixture(code);assert.equal(f.state().adds,0);f.link(false);assert.equal(f.state().adds,0);
 f.link(true);assert.equal(f.state().adds,1);f.link(true);f.wake();assert.equal(f.state().adds,1);f.state().tag.onload();
 assert.equal(f.state().disconnected,1);assert.equal(f.state().win,0);assert.equal(f.state().doc,0);
 f=loaderFixture(code,{connected:true});assert.equal(f.state().adds,1);f.link(false);f.link(true);assert.equal(f.state().adds,1);
 f=loaderFixture(code,{connected:true});f.state().tag.onerror();assert.equal(f.time.count(),1);f.time.move(1000);assert.equal(f.state().adds,2);
 f.state().tag.onerror();f.time.move(10000);assert.equal(f.state().adds,2);f.link(false);f.link(true);assert.equal(f.state().adds,3);
 f=loaderFixture(code,{connected:true});f.state().tag.onerror();f.link(false);f.time.move(1000);assert.equal(f.state().adds,1);f.link(true);assert.equal(f.state().adds,2);
 f=loaderFixture(code,{observer:false});assert.equal(f.state().adds,1);
 f=loaderFixture(code,{icon:false});assert.equal(f.state().adds,1);
 console.log('7 loader scenarios passed');
}
function testPadBoot(source){
 const start=source.indexOf('function bootPadPage(){'),end=source.indexOf("if(document.readyState === 'loading')",start);
 assert(start>=0&&end>start);
 let linked=true,loadCalls=0,disable=0,mark=0,refresh=0,observe;
 const events=new Map(),icon={},launcher={dataset:{},addEventListener(){}},exit={addEventListener(){}};
 const window={MutationObserver:function(){},addEventListener(k,f){events.set(k,f);},psnReportSlowLayoutTask(){}};
 const document={hidden:false,body:{classList:{contains:()=>false}},getElementById:k=>k==='ps3-pad-launch-btn'?launcher:k==='global-status-icon'?icon:k==='ps3-pad-exit'?exit:null,
 querySelectorAll:()=>[],addEventListener(){}};
 const ctx=vm.createContext({window,document,performance:{now:()=>0},MutationObserver:function(f){observe=f;this.observe=()=>{};},
 padBooted:false,keyboardPadCustomBindings:null,manualPadOpen:false,padHistoryActive:false,manualCloseUntilPortrait:false,
 loadPadKeyboardBindings:()=>{loadCalls++;return {};},rebuildPadKeyboardMap(){},renderPadKeyboardGuide(){},renderPadKeyboardSettingsGrid(){},
 loadPadGameMode(){},bindPadGameModeToggle(){},bindPadKeyboardSettings(){},bindPadControllerInfo(){},bindPadKeyboardGuideHandle(){},setupPadPageAudioFeedback(){},bindPhysicalGamepadEvents(){},bindPadButton(){},bindPadAnalog(){},bindPadKeyboard(){},
 setupPadLauncherDragHint(){},setupPadLauncherAudioFeedback(){},makePadLauncherDraggable(){},handlePadFullscreenExit(){},
 isPs3LinkedForPad:()=>linked,isVirtualPadPageActive:()=>false,disableVirtualPadSession:()=>disable++,markMobilePadCapability:()=>mark++,
 isPadUserLoggedIn:()=>true,refreshPadPage:()=>refresh++,setTimeout(){throw Error('Unexpected initial timer');}});
 vm.runInContext(source.slice(start,end)+';bootPadPage();bootPadPage();',ctx);
 assert.equal(loadCalls,1);assert.equal(disable,1);assert.equal(mark,1);assert(events.has('psn-main-interactivity-change'));
 events.get('psn-main-interactivity-change')();assert.equal(refresh,1);assert.equal(mark,2);
 linked=false;observe();linked=true;observe();assert.equal(disable,2);assert.equal(mark,4);
 console.log('Pad boot idempotence, initial capability, interactivity and reconnect orchestration passed');
}
function mediaFixture(source){
 const time=clock(),created=[],disposed=[],document={hidden:false,body:null};
 class Element{
  constructor(tag){this.tag=tag;this.dataset={};this.childNodes=[];this.parentNode=null;this.classList={remove(){}};this.style={};this.readyState=4;this.networkState=1;this.paused=true;this.error=null;this.duration=2;this.buffered={length:1,start:()=>0,end:()=>2};}
  get isConnected(){return this===document.body||!!this.parentNode?.isConnected;}
  appendChild(el){el.remove();this.childNodes.push(el);el.parentNode=this;return el;}
  remove(){if(this.parentNode){const n=this.parentNode.childNodes.indexOf(this);if(n>=0)this.parentNode.childNodes.splice(n,1);this.parentNode=null;}}
  setAttribute(){}removeAttribute(k){if(k==='src')this.src='';}
  pause(){this.paused=true;}load(){disposed.push(this);} 
 }
 document.body=new Element('body');document.createElement=t=>{const el=new Element(t);if(t==='video')created.push(el);return el;};
 const ctx=vm.createContext({window:{psnUpdateMediaGame:g=>g},document,navigator:{connection:{effectiveType:'4g'},maxTouchPoints:1},
   reducedMotion:{matches:false},mouseHover:{matches:true},systems:{ps3:59},cleanName:s=>s,normalized:s=>s.toLowerCase(),Date:time.Date,setTimeout:time.setTimeout,clearTimeout:time.clearTimeout,
   MAX_CARD_VIDEOS:6,MAX_CROSS_VIEW_VIDEOS:3,VIDEO_RECHECK_MS:43200000,cardVideos:new Map(),modalVideos:new WeakMap(),active:null,touchPress:null,previewScope:'view-browse',
   failures:new Map(),videoBlockedUntil:0,bindPreviewEvents(){},rememberCard:(n,v)=>ctx.cardVideos.set(n,v),stop(){},setPreviewSource:(v,url)=>v.src=url,
   getResult:async()=>({found:true,url:'https://example.test/video.mp4'}),validSource:d=>d.url,previewBlockedUntil:()=>0});
 vm.runInContext(section(source,'function dispose(video){','function rememberCard(')+section(source,'let regionWarm=null','function bindPreviewEvents(')+section(source,'function adoptRegionVideo(','function usablePrepared(')+section(source,'function regionGameInfo(','window.__psnPrefetchBrowseGameplay='),ctx);
 const run=(s)=>vm.runInContext(s,ctx);
 const video=(key)=>{const v=document.createElement('video');v.dataset.previewKey=key;v.dataset.preparedAt=String(time.now());v.__psnPreviewScope='view-browse';document.body.appendChild(v);return v;};
 return {ctx,time,created,disposed,run,video,async region(id='NPUB31848'){ctx.window.__psnPrefetchRegionsGameplay({id,cleanName:'Test game',cTag:'ps3'},'games');await Promise.resolve();await Promise.resolve();},park(v){ctx.v=v;run('parkVideo(v)');},adopt(v,region=false){ctx.parent=document.createElement('div');document.body.appendChild(ctx.parent);ctx.info={key:v};return run((region?'adoptRegionVideo':'adoptParkedVideo')+'(info,parent,false)');}};
}
async function testMedia(old,next){
 let f=mediaFixture(old);await f.region();assert.equal(f.created.length,1);f.time.move(120000);assert.equal(f.run('!!regionWarm.video'),true);
 f=mediaFixture(next);assert.equal(f.time.count(),0);await f.region();assert.equal(f.created.length,1);assert.equal(f.time.count(),1);const prepared=f.created[0];assert(prepared.isConnected);f.time.move(119999);assert(prepared.isConnected);f.time.move(1);assert(!prepared.isConnected);assert.equal(f.run('regionWarm.state'),'found');assert.equal(f.run('regionWarm.host'),null);assert.equal(f.time.count(),0);
 // Adoption of the prepared region must cancel the deadline for the live video.
 f=mediaFixture(next);await f.region();let v=f.created[0];f.time.move(60000);assert.equal(f.adopt('59:NPUB31848',true),v);assert.equal(f.time.count(),0);f.time.move(180000);assert(v.isConnected);assert.equal(f.disposed.length,0);
 // Parked video reuse, then refresh its idle lease when parked again.
 f=mediaFixture(next);v=f.video('a');f.park(v);f.time.move(60000);assert.equal(f.adopt('a'),v);assert.equal(f.time.count(),0);f.park(v);f.time.move(60000);assert(v.isConnected);f.time.move(60000);assert(!v.isConnected);assert.equal(f.time.count(),0);
 // One timer for multiple leases; later videos are not removed early.
 f=mediaFixture(next);const a=f.video('a');f.park(a);f.time.move(30000);const b=f.video('b');f.park(b);assert.equal(f.time.count(),1);f.time.move(90000);assert(!a.isConnected&&b.isConnected);assert.equal(f.time.count(),1);f.time.move(30000);assert(!b.isConnected);assert.equal(f.time.count(),0);
 // Throttled tab timers: visibility resumption cleans expired resources.
 f=mediaFixture(next);await f.region();v=f.created[0];f.time.move(120001,false);f.run('reapIdleVideos()');assert(!v.isConnected);assert.equal(f.time.count(),0);
 // Expired element cannot be adopted even before its delayed timer fires.
 f=mediaFixture(next);v=f.video('a');f.park(v);f.time.move(120001,false);assert.equal(f.adopt('a'),null);assert(!v.isConnected);assert.equal(f.time.count(),0);
 f=mediaFixture(next);await f.region();v=f.created[0];f.time.move(120001,false);assert.equal(f.adopt('59:NPUB31848',true),null);assert(!v.isConnected);assert.equal(f.time.count(),0);
 // Existing cap and cross-view caches preserved; no polling while empty.
 f=mediaFixture(next);for(let i=0;i<10;i++)f.park(f.video('k'+i));assert.equal(f.run('parkedVideos.size'),6);assert.equal(f.time.count(),1);f.time.move(120000);assert.equal(f.run('parkedVideos.size'),0);assert.equal(f.time.count(),0);
 // Re-warming the same game after expiry is possible: state isn't negative.
 f=mediaFixture(next);await f.region();f.time.move(120000);await f.region();assert.equal(f.created.length,2);assert.equal(f.time.count(),1);
 console.log('10 media lifecycle scenarios passed (old baseline retains region video after 120s)');
}
(async()=>{
 const args=process.argv.slice(2);
 const web=path.resolve(__dirname,'../../files/website');
 let loader,old,next,pad;
 if(args.length===4){[loader,old,next,pad]=args.map(read);}else{
 const html=read(path.join(web,'modern.html')),preview=html.match(/modern-assets\/gameplay-preview\.[a-f0-9]+\.js/)[0];
 loader=section(html,'// PS3 virtual controller:','</script>');
 old=read(path.join(web,'modern-assets/gameplay-preview.80e51ea1.js'));next=read(path.join(web,preview));
 pad=read(path.join(web,html.match(/modern-assets\/controller-navigation\.[a-f0-9]+\.js/)[0]));
 }
 testLoader(loader);testPadBoot(pad);await testMedia(old,next);
})().catch(e=>{console.error(e);process.exitCode=1;});
