'use strict';
const fs=require('node:fs'),vm=require('node:vm'),assert=require('node:assert/strict');
const html=fs.readFileSync(process.argv[2]||'files/website/modern.html','utf8');
const start=html.indexOf('// PSN site gamepad navigation:');
assert.ok(start>=0);
const end=html.indexOf('\n})();\n',start);
assert.ok(end>start);
const source=html.slice(start,end+6);
function harness(options={}){
const events=new Map(),docEvents=new Map(),toggleEvents=new Map(),frames=new Map(),actions=[],saved=new Map();
let serial=0,virtual=false,hidden=false,focused=true,menu=false,overlay=null,boot=null,back=null,observer=null,editing=null,active='home',mobile=false,linked=false,logged=true,disclaimer=false,exiting=false,searchVisible=false;
const add=(list,event,fn)=>{const a=list.get(event)||[];a.push(fn);list.set(event,a)};
const fire=(list,event,data={})=>{for(const f of list.get(event)||[])f(data)};
function node(name,extra={}){return {name,id:name,visible:true,textContent:'',dataset:{},classList:{add(){}},matches:()=>false,click(){actions.push('click:'+name)},blur(){actions.push('blur:'+name)},dispatchEvent(e){actions.push('key:'+e.key+(e.repeat?':repeat':''));},...extra};}
const toggle=node('toggle',{checked:true,disabled:false,addEventListener:(k,f)=>add(toggleEvents,k,f)});
const setting=node('setting',{classList:{add(x){actions.push('setting:'+x)}}});
const status=node('status',{style:{display:'none'}});
const tabNames=['home','social','store','online','library'];
const desktops=Object.fromEntries(tabNames.map(t=>[t,node('top-nav-'+t,{click(){active=t;actions.push('tab:'+t)}})]));
const mobiles=Object.fromEntries(tabNames.map(t=>[t,node('mobile-'+t,{dataset:{tab:t},click(){active=t;actions.push('tab:'+t)}})]));
let guideWrites=0;
const dataset=new Proxy({},{set(o,k,v){guideWrites++;o[k]=v;return true;},deleteProperty(o,k){guideWrites++;delete o[k];return true;}});
const dummy=node('body',{dataset}),card=node('card'),close=node('close',{textContent:'Close',matches:()=>true});
const launcher=node('virtual-pad-launcher',{disabled:false,click(){actions.push('launch:virtual-pad');}});
const search=node('search-input');
let pad=null,detailsModal=null,cardPool=null,openedGame=null,lookup=null;
const detailCard=node('detail-card',{isConnected:true,dataset:{exploreIndex:'0'},
matches:q=>q.startsWith('.game-card:not('),
querySelector:q=>q.includes('.game-img')?{dataset:{titleId:'NPUB12345',contentId:'UP0000-NPUB12345_00-GAME000000000000',coverCategory:'games'}}:null,
closest:()=>cardPool,click(){actions.push('click:detail-card');detailsModal.style.display='flex';}});
const modal=node('game-modal',{style:{display:'none'}});
detailsModal=modal;
cardPool={querySelectorAll:()=>[detailCard]};
const doc={
body:dummy,activeElement:dummy,hasFocus:()=>focused,
get hidden(){return hidden;},
getElementById(id){if(id.startsWith('top-nav-'))return mobile?null:desktops[id.slice(8)];return id==='game-modal'?modal:id==='search-input'?search:id==='ps3-pad-launch-btn'?launcher:id==='site-gamepad-navigation-toggle'?toggle:id==='site-gamepad-navigation-setting'?setting:id==='site-gamepad-navigation-status'?status:null;},
querySelector(q){if(q==='select[aria-expanded="true"],.psn-site-select-menu:not([hidden])')return menu?dummy:null;if(q==='.top-nav a.active')return mobile?null:desktops[active];if(q==='.nps-liquid-switcher__option.active')return mobiles[active];if(q.startsWith('.nps-liquid-switcher__option[data-tab='))return mobiles[q.match(/"([^"]+)"/)[1]];if(q.includes('browse-nav-return-bar'))return back;return null;},
addEventListener:(k,f)=>add(docEvents,k,f),removeEventListener:(k,f)=>docEvents.set(k,(docEvents.get(k)||[]).filter(x=>x!==f))
};
dummy.classList={contains:s=>Boolean({'ps3-pad-page-active':virtual,'ps3-pad-user-logged':logged,'ps3-pad-console-connected':linked,'ps3-pad-disclaimer-pending':disclaimer,'ps3-pad-session-exiting':exiting}[s])};
let checks=0;
const ctx={document:doc,window:{addEventListener:(k,f)=>add(events,k,f),removeEventListener:(k,f)=>events.set(k,(events.get(k)||[]).filter(x=>x!==f)),
getPsnStoreExactCategoryLookup:()=>lookup,openModal(i,summary,compact,origin,opts){openedGame=opts;actions.push('open:details');modal.style.display='flex';}},navigator:options.unsupported?{}:{getGamepads(){checks++;return pad?[pad]:[];}},
localStorage:{getItem:k=>k==='psnSiteGamepadNavigation'?(options.disabled?'0':null):null,setItem:(k,v)=>saved.set(k,v)},
requestAnimationFrame:f=>{frames.set(++serial,f);return serial},cancelAnimationFrame:id=>frames.delete(id),
KeyboardEvent:class{constructor(type,opts){Object.assign(this,opts);}},
MutationObserver:class{constructor(f){observer=f;}observe(){}disconnect(){observer=null;}},
lastKeyboardAt:0,keyboardTarget:null,get keyboardEditingTarget(){return editing;},
getVisibleLoginBoot:()=>boot,getKeyboardOverlayScope:()=>overlay,
isElementVisibleForKeyboard:n=>Boolean(n&&(n===search?searchVisible:n.visible)),
isKeyboardNativeControl:n=>Boolean(n?.native),
isDedicatedKeyboardSurfaceOpen:()=>false,
clearKeyboardTarget(){ctx.keyboardTarget=null;actions.push('clear');},
setKeyboardTarget(n){ctx.keyboardTarget=n;actions.push('focus:'+n.name);return true;},
activateKeyboardTarget(n){actions.push('activate:'+n.name);if(n===detailCard&&n.dataset.libraryDetails==='available')modal.style.display='flex';return true;},
collectKeyboardCandidates:scope=>scope?[close]:[card],
getDefaultKeyboardTarget:a=>a[0]
};
vm.createContext(ctx);vm.runInContext(source,ctx);
function connect(mapping='standard',held=[],id='standard-pad') {pad={index:0,id,mapping,connected:true,buttons:Array.from({length:17},()=>({pressed:false,value:0})),axes:[0,0,0,0]};held.forEach(i=>{pad.buttons[i].pressed=true});fire(events,'gamepadconnected');}
function step(time){assert.equal(frames.size,1,'expected one active frame');const [id,f]=frames.entries().next().value;frames.delete(id);f(time);}
function setButton(i,value){pad.buttons[i].pressed=value;}
function pulse(i,t){setButton(i,true);step(t);setButton(i,false);step(t+1);}
return {actions,ctx,doc,toggle,status,saved,connect,step,pulse,setButton,card,close,frames,
guide:()=>dataset.psnSitePad,guideWrites:()=>guideWrites,padId:id=>{pad.id=id;},checks:()=>checks,setAxes:(x,y)=>{pad.axes[0]=x;pad.axes[1]=y;},
link(v){linked=v;},logged(v){logged=v;},disclaimer(v){disclaimer=v;},exiting(v){exiting=v;},searchVisible(v){searchVisible=v;},pressure(i,v){pad.buttons[i].value=v;},pointer(){fire(docEvents,'pointerdown');},
setOverlay(v){overlay=v?{contains:n=>n===close,querySelectorAll:()=>[close]}:null;},
setMenu(v){menu=v;},setEditing(v){editing=v;},setMobile(v){mobile=v;},setBack(v){back=v?node('browse-back'):null;},
setBoot(v){boot=v?{classList:{contains:()=>false}}:null;},
virtual(v){virtual=v;if(observer)observer();},hide(v){hidden=v;fire(docEvents,'visibilitychange');},
blur(){focused=false;fire(events,'blur');},focus(){focused=true;fire(events,'focus');},
disconnect(){pad=null;fire(events,'gamepaddisconnected');},change(v){toggle.checked=v;fire(toggleEvents,'change');},
event(name){fire(events,name);},
detailCard,modal,focusCard(){ctx.keyboardTarget=detailCard;},openGame:()=>openedGame,
setLookup(game){lookup={contentMap:new Map([[detailCard.querySelector('.game-img').dataset.contentId, {item:game}]]),idMap:new Map()};},
closeDetails(){modal.style.display='none';fire(events,'psn-game-modal-closed');},
flushFrames(t){const queued=[...frames.values()];frames.clear();for(const cb of queued)cb(t);},
clear(){actions.length=0;}};
}
function test(name,fn){fn();console.log('PASS '+name);}
test('unsupported / no connected gamepad is idle',()=>{
let h=harness({unsupported:true});assert.equal(h.toggle.disabled,true);assert.equal(h.status.style.display,'');assert.equal(h.frames.size,0);
h=harness();assert.equal(h.frames.size,0);assert.equal(h.checks(),1);h.connect('');assert.equal(h.frames.size,0);
});
test('disabled preference and toggle persistence',()=>{const h=harness({disabled:true});h.connect();assert.equal(h.frames.size,0);h.change(true);assert.equal(h.saved.get('psnSiteGamepadNavigation'),'1');assert.equal(h.frames.size,1);h.change(false);assert.equal(h.frames.size,0);assert.equal(h.saved.get('psnSiteGamepadNavigation'),'0');});
test('held cross on connection cannot activate a card; initial cross focuses, next activates once',()=>{const h=harness();h.connect('standard',[0]);h.step(0);h.step(1000);assert.deepEqual(h.actions,[]);h.setButton(0,false);h.step(1001);h.pulse(0,1100);assert.deepEqual(h.actions,['focus:card']);h.setButton(0,true);h.step(1200);h.step(2200);assert.equal(h.actions.filter(x=>x==='activate:card').length,1);});
test('D-pad immediate movement, repeat delay, rate limit, and release',()=>{const h=harness();h.connect();h.step(0);h.setButton(15,true);h.step(10);h.step(200);assert.deepEqual(h.actions,['key:ArrowRight']);h.step(330);h.step(400);h.step(455);assert.deepEqual(h.actions,['key:ArrowRight','key:ArrowRight:repeat','key:ArrowRight:repeat']);h.setButton(15,false);h.step(600);h.step(1000);assert.equal(h.actions.length,3);});
test('left stick dead zone, hysteresis and dominant direction',()=>{const h=harness();h.connect();h.step(0);h.setAxes(.35,0);h.step(10);assert.equal(h.actions.length,0);h.setAxes(-.8,.2);h.step(20);assert.equal(h.actions.at(-1),'key:ArrowLeft');h.setAxes(-.48,.1);h.step(200);assert.equal(h.actions.length,1);h.setAxes(0,0);h.step(210);h.setAxes(.1,-.8);h.step(220);assert.equal(h.actions.at(-1),'key:ArrowUp');});
test('shoulder tabs wrap, do not repeat and support mobile',()=>{const h=harness();h.connect();h.step(0);h.setButton(4,true);h.step(10);h.step(1010);assert.equal(h.actions.filter(x=>x==='tab:library').length,1);h.setButton(4,false);h.step(1020);h.setMobile(true);h.pulse(5,1030);assert.ok(h.actions.includes('tab:home'));});
test('modal focus isolation, Circle closes only active overlay',()=>{const h=harness();h.connect();h.step(0);h.pulse(0,10);h.setOverlay(true);h.pulse(0,20);assert.equal(h.actions.at(-1),'focus:close');assert.ok(!h.actions.includes('activate:card'));h.pulse(5,30);assert.ok(!h.actions.some(x=>x.startsWith('tab:')));h.pulse(1,40);assert.ok(h.actions.includes('click:close'));});
test('Circle returns from contextual Browse; dropdown uses Escape/Enter',()=>{const h=harness();h.connect();h.step(0);h.setBack(true);h.pulse(1,10);assert.ok(h.actions.includes('click:browse-back'));h.setBack(false);h.setMenu(true);h.pulse(0,20);h.pulse(1,30);assert.ok(h.actions.includes('key:Enter')&&h.actions.includes('key:Escape'));});
test('editing is not submitted on controller confirm; Circle exits',()=>{const h=harness();h.connect();h.step(0);h.setEditing(h.card);h.pulse(0,10);h.pulse(15,20);assert.equal(h.actions.length,0);h.pulse(1,30);assert.deepEqual(h.actions,['key:Escape']);});
test('Virtual Pad pauses the website and releases inputs before resuming',()=>{const h=harness();h.connect();h.step(0);h.setButton(15,true);h.virtual(true);h.step(10);assert.equal(h.frames.size,0);assert.equal(h.actions.length,0);h.virtual(false);assert.equal(h.frames.size,1);h.step(20);assert.equal(h.actions.length,0);h.setButton(15,false);h.step(21);h.pulse(15,30);assert.deepEqual(h.actions,['key:ArrowRight']);});
test('visibility, focus, pagehide and disconnect stop polling; resume requires neutral',()=>{const h=harness();h.connect();h.step(0);h.hide(true);assert.equal(h.frames.size,0);h.hide(false);h.step(10);h.blur();assert.equal(h.frames.size,0);h.focus();h.step(20);h.event('pagehide');assert.equal(h.frames.size,0);h.event('pageshow');h.step(30);h.disconnect();assert.equal(h.frames.size,0);});
test('boot transitions consume no controller actions; repeated wake has one frame',()=>{const h=harness();h.connect();h.event('focus');h.event('gamepadconnected');assert.equal(h.frames.size,1);h.step(0);h.setBoot(true);h.pulse(0,10);h.pulse(15,20);h.pulse(5,30);assert.equal(h.actions.length,0);});

test('controller guides are absent when unsupported, disconnected, unmapped, or disabled',()=>{
  for(const opt of [{unsupported:true},{disabled:true},{}]){
    const h=harness(opt);assert.equal(h.guide(),undefined);assert.equal(h.guideWrites(),0);
    h.connect(opt.disabled||opt.unsupported?'standard':'');assert.equal(h.guide(),undefined);assert.equal(h.guideWrites(),0);
  }
});
test('PlayStation hints appear on connect, Xbox labels on recognized controller, no frame writes',()=>{
  const h=harness();h.connect('standard',[],'Wireless Controller (Sony)');assert.equal(h.guide(),'ps');assert.equal(h.guideWrites(),1);
  for(let i=0;i<60;i++)h.step(i*16);assert.equal(h.guideWrites(),1);
  h.padId('Xbox Wireless Controller');h.step(1000);assert.equal(h.guide(),'xbox');assert.equal(h.guideWrites(),2);
  h.disconnect();assert.equal(h.guide(),undefined);assert.equal(h.guideWrites(),3);
});
test('controller guide follows setting, visibility, focus, page lifetime and Virtual Pad suspension',()=>{
  const h=harness();h.connect();h.step(0);assert.equal(h.guide(),'ps');
  h.virtual(true);h.step(10);assert.equal(h.guide(),undefined);
  h.virtual(false);assert.equal(h.guide(),'ps');h.step(20);
  h.hide(true);assert.equal(h.guide(),undefined);h.hide(false);assert.equal(h.guide(),'ps');
  h.blur();assert.equal(h.guide(),undefined);h.focus();assert.equal(h.guide(),'ps');
  h.event('pagehide');assert.equal(h.guide(),undefined);h.event('pageshow');assert.equal(h.guide(),'ps');
  h.change(false);assert.equal(h.guide(),undefined);h.change(true);assert.equal(h.guide(),'ps');
  h.disconnect();assert.equal(h.guide(),undefined);assert.equal(h.frames.size,0);
});

test('Triangle focuses and activates only the already visible search box, never changes tabs',()=>{
 const h=harness();h.connect();h.step(0);h.pulse(3,10);assert.deepEqual(h.actions,[]);
 h.searchVisible(true);h.setButton(3,true);h.step(20);h.step(1000);h.setButton(3,false);h.step(1001);
 assert.deepEqual(h.actions,['focus:search-input','activate:search-input']);
 h.searchVisible(false);h.pulse(3,1050);assert.equal(h.actions.length,2);
});
test('Triangle is blocked behind dialogs, login, open dropdowns and editing',()=>{
 const h=harness();h.connect();h.step(0);h.searchVisible(true);
 h.setOverlay(true);h.pulse(3,10);h.setOverlay(false);
 h.setBoot(true);h.pulse(3,20);h.setBoot(false);
 h.setMenu(true);h.pulse(3,30);h.setMenu(false);h.setEditing(h.card);h.pulse(3,40);
 assert.deepEqual(h.actions,[]);
});
test('Square opens Virtual Pad exactly once only when released and PS3 connected',()=>{
 const h=harness();h.connect();h.step(0);h.pulse(2,10);assert.deepEqual(h.actions,[]);
 h.link(true);h.setButton(2,true);h.step(20);h.step(1000);assert.deepEqual(h.actions,[]);
 h.setButton(2,false);h.pressure(2,.5);h.step(1010);assert.deepEqual(h.actions,[]);
 h.pressure(2,0);h.step(1020);assert.deepEqual(h.actions,['clear','launch:virtual-pad']);
 h.step(1030);assert.equal(h.actions.length,2);
});
test('Square does not launch behind overlay, logged out, disclaimer, exiting, or after connection loss',()=>{
 const h=harness();h.connect();h.step(0);h.link(true);
 h.logged(false);h.pulse(2,10);h.logged(true);h.disclaimer(true);h.pulse(2,20);h.disclaimer(false);h.exiting(true);h.pulse(2,30);h.exiting(false);
 h.setOverlay(true);h.pulse(2,40);h.setOverlay(false);h.setMenu(true);h.pulse(2,50);h.setMenu(false);
 h.setButton(2,true);h.step(60);h.link(false);h.setButton(2,false);h.step(61);
 assert.deepEqual(h.actions,[]);
});
test('Square held through connect, resumed focus or competing input cannot open Virtual Pad',()=>{
 const h=harness();h.link(true);h.connect('standard',[2]);h.step(0);h.setButton(2,false);h.step(10);assert.deepEqual(h.actions,[]);
 h.setButton(2,true);h.step(20);h.blur();h.focus();h.step(30);h.setButton(2,false);h.step(31);assert.ok(!h.actions.includes('launch:virtual-pad'));h.clear();
 h.setButton(2,true);h.step(40);h.pointer();h.setButton(2,false);h.step(41);assert.deepEqual(h.actions,[]);
 h.setButton(2,true);h.step(50);h.setButton(15,true);h.step(51);h.setButton(2,false);h.setButton(15,false);h.step(52);
 assert.ok(!h.actions.includes('launch:virtual-pad'));
});
test('Square and Triangle remain suspended in the real Virtual Pad; guide resumes only after exit',()=>{
 const h=harness();h.link(true);h.searchVisible(true);h.connect();h.step(0);h.pulse(2,10);assert.equal(h.actions.at(-1),'launch:virtual-pad');
 h.virtual(true);h.step(20);assert.equal(h.frames.size,0);assert.equal(h.guide(),undefined);
 h.setButton(3,true);h.virtual(false);h.step(30);h.setButton(3,false);h.step(31);
 assert.ok(!h.actions.includes('activate:search-input'));assert.equal(h.guide(),'ps');
});

test('Options/Start/Menu opens exact game modal once; held button never repeats',()=>{
 const h=harness();h.connect('standard',[],'PLAYSTATION(R)3 Controller (Vendor: 054c Product: 0268)');h.step(0);assert.equal(h.guide(),'ps3');
 const game={id:'NPUB12345',contentId:'UP0000-NPUB12345_00-GAME000000000000'};
 h.setLookup(game);h.focusCard();h.setButton(9,true);h.step(10);h.step(1000);
 assert.equal(h.actions.filter(x=>x==='open:details').length,1);
 assert.equal(h.openGame().game,game);assert.equal(h.openGame().category,'games');
 assert.equal(h.actions.at(-1),'clear');
 h.setButton(9,false);h.step(1001);h.closeDetails();h.flushFrames(1010);
 assert.equal(h.actions.at(-1),'focus:detail-card');assert.equal(h.frames.size,1);
});
test('Options never chooses a different Title ID or falls back to a partial match',()=>{
 const h=harness();h.connect();h.step(0);h.focusCard();h.setLookup({id:'NPUB99999'});
 h.pulse(9,10);assert.equal(h.actions.length,0);
 h.setLookup({id:'NPUB12345',contentId:'UP0000-NPUB12345_00-GAME000000000000'});h.setOverlay(true);h.pulse(9,20);h.setOverlay(false);
 h.setEditing(h.card);h.pulse(9,30);h.setEditing(null);h.setMenu(true);h.pulse(9,40);
 assert.equal(h.actions.length,0);
});
test('Options opens existing library detail action and close returns focus',()=>{
 const h=harness();h.connect();h.step(0);h.focusCard();h.detailCard.dataset.libraryDetails='available';h.pulse(9,10);
 assert.ok(h.actions.includes('activate:detail-card'));h.closeDetails();h.flushFrames(20);
 assert.equal(h.actions.at(-1),'focus:detail-card');
});
test('focus restoration never steals focus after mouse interaction or targets a recycled card',()=>{
 const h=harness();h.connect();h.step(0);h.focusCard();h.setLookup({id:'NPUB12345',contentId:'UP0000-NPUB12345_00-GAME000000000000'});h.pulse(9,10);
 h.pointer();h.closeDetails();h.step(20);assert.ok(!h.actions.includes('focus:detail-card'));
 h.focusCard();h.pulse(9,30);h.detailCard.dataset.titleId='NPUB99999';h.closeDetails();h.flushFrames(40);
 assert.ok(!h.actions.includes('focus:detail-card'));
});
test('Options ignores grouped/non-game target and requires neutral input on connection',()=>{
 const h=harness();h.connect('standard',[9]);h.step(0);h.focusCard();h.setLookup({id:'NPUB12345',contentId:'UP0000-NPUB12345_00-GAME000000000000'});
 h.setButton(9,false);h.step(10);assert.equal(h.actions.length,0);
 h.detailCard.matches=()=>false;h.pulse(9,20);assert.equal(h.actions.length,0);
});
