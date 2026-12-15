const assert=require('node:assert/strict'),vm=require('node:vm'),fs=require('node:fs');
const path=require('node:path');
const html=fs.readFileSync(process.argv[2]||path.resolve(__dirname,'../../files/website/modern.html'),'utf8');
const scripts=[...html.matchAll(/<script\b[^>]*>([\s\S]*?)<\/script>/gi)].map(m=>m[1]);
const season=scripts.find(s=>s.includes('const psnMusicFade ='));
const game=scripts.find(s=>s.includes('window.psnGameTheme = {'));
assert(season&&game,'Modern music scripts not found');
const src=season+'\n'+game;
const flush=async()=>{for(let i=0;i<12;i++)await Promise.resolve();};
function fixture({christmas=false,found=true,holdGame=false}={}){
let now=0,serial=0,frames=new Map(),timers=new Map(),nodes=[],winEvents={},docEvents={},gameResolve;
const handlers=(obj,name,fn)=>{(obj[name]??=[]).push(fn);};
class Element {
constructor(tag){this.tag=tag;this.id='';this.paused=true;this.volume=1;this.readyState=4;this.currentTime=0;this.duration=99;this.loop=false;this.attrs={};this.style={};this.events={};this.ended=false;this.error=null;this.classList={contains:()=>false,toggle:()=>{}};}
set src(v){this.attrs.src=v;this.currentTime=0;} get src(){return this.attrs.src;}
setAttribute(k,v){this.attrs[k]=v;} getAttribute(k){return this.attrs[k]??null;} hasAttribute(k){return k in this.attrs;} removeAttribute(k){delete this.attrs[k];}
addEventListener(n,f){handlers(this.events,n,f);}
emit(n){for(const f of this.events[n]??[])f();}
play(){this.paused=false;if(holdGame&&this.id==='psn-game-theme-audio'){return new Promise(r=>{gameResolve=r;});}return Promise.resolve();}
pause(){const notify=!this.paused;this.paused=true;if(notify) this.emit('pause');}
load(){this.paused=true;this.currentTime=0;this.ended=false;}querySelector(sel){if(sel==='source')return {src:'https://example.com/modern.mp3'};return null;}
}
const make=(id,tag='audio')=>{const e=new Element(tag);e.id=id;nodes.push(e);return e;};
const normal=make('background_music');normal.volume=.35;normal.paused=false;
const toggle=make('audio-toggle','input');toggle.checked=true;
const modal=make('game-modal','div');modal.style.display='flex';
const boot=make('ps5-boot-container','div');boot.style.display='none';
const document={hidden:false,getElementById:id=>nodes.find(n=>n.id===id)||null,createElement:tag=>new Element(tag),
body:{appendChild:e=>nodes.push(e)},documentElement:{classList:{contains:()=>christmas}},addEventListener:(n,f)=>handlers(docEvents,n,f)};
const window={__allowBackgroundMusicPlayback:true,isProfileLoaded:true,addEventListener:(n,f)=>handlers(winEvents,n,f),psnUpdateMediaGame:i=>i,runPsnAfterHomeInteractive:()=>{},isPsnMouseHoverBlocked:()=>false,isPsnScrollHoverLocked:()=>false};
const result={ok:true,found,availability:'verified',url:found?'https://api.audius.co/v1/tracks/abc/stream':'',title:'Test',provider:'Audius'};
const ctx=vm.createContext({document,window,URL,navigator:{},performance:{now:()=>now},Date:{now:()=>now},requestAnimationFrame:f=>{frames.set(++serial,f);return serial;},cancelAnimationFrame:id=>frames.delete(id),setTimeout:(f,d)=>{timers.set(++serial,{f,at:now+d});return serial;},clearTimeout:id=>timers.delete(id),getMetadataServerBaseCompat:()=>'',fetch:async()=>({ok:true,json:async()=>result})});
vm.runInContext(src+'\nwindow.season=psnSeasonalBackgroundMusic;',ctx);
async function advance(ms){let target=now+ms;while(now<target){now=Math.min(target,now+10);for(const [id,t] of [...timers])if(t.at<=now){timers.delete(id);t.f();}const todo=[...frames];frames.clear();for(const [,f] of todo)f(now);await flush();}}
return {normal,toggle,modal,document,window,music:window.psnGameTheme,season:window.season,game:document.getElementById('psn-game-theme-audio'),advance,frames,resolveGame:()=>gameResolve?.(),vis:()=>{for(const f of docEvents.visibilitychange??[])f();}};
}
function near(a,b){assert(Math.abs(a-b)<.005,a+' vs '+b);}
(async()=>{
let f=fixture();f.music.open('Test game','games');await flush();await f.advance(325);
assert(!f.normal.paused&&!f.game.paused);near(f.normal.volume,.175);near(f.game.volume,.14);
await f.advance(325);assert(f.normal.paused&&!f.game.paused);near(f.game.volume,.28);assert.equal(f.frames.size,0);
f.music.stop();await f.advance(325);assert(!f.normal.paused&&!f.game.paused);near(f.normal.volume,.175);near(f.game.volume,.14);
f.music.stop();await f.advance(325);assert(f.game.paused&&!f.normal.paused);assert(!f.game.hasAttribute('src'));near(f.normal.volume,.35);assert.equal(f.frames.size,0);
f.music.stop();await f.advance(650);assert(f.game.paused&&!f.normal.paused);assert(!f.game.hasAttribute('src'));near(f.normal.volume,.35);assert.equal(f.frames.size,0);
console.log('PASS open and close overlap, repeated closing after fade and cleanup');
f=fixture();f.music.open('Test game','games');await flush();await f.advance(650);
f.music.toggle();await f.advance(210);assert(!f.game.paused&&!f.normal.paused);f.music.toggle();await flush();await f.advance(650);assert(f.normal.paused&&!f.game.paused);near(f.game.volume,.28);assert.equal(f.frames.size,0);
console.log('PASS pause/reverse');
f=fixture();f.music.open('Test game','games');await flush();await f.advance(140);f.music.stop();await f.advance(100);f.music.open('Second game','games');await flush();await f.advance(650);assert(f.normal.paused&&!f.game.paused&&f.game.hasAttribute('src'));assert.equal(f.frames.size,0);
console.log('PASS close/reopen, no stale cleanup');
f=fixture();f.music.open('Test game','games');await flush();await f.advance(200);f.music.suspend();f.normal.pause();await f.advance(700);assert(f.normal.paused&&f.game.paused);assert.equal(f.frames.size,0);
f.music.resume();await flush();await f.advance(650);assert(!f.game.paused&&f.normal.paused);
f.toggle.checked=false;f.music.settingsChanged();await f.advance(700);assert(f.normal.paused&&f.game.paused);assert.equal(f.frames.size,0);
console.log('PASS suspension, resume, disable');
f=fixture({holdGame:true});f.music.open('Test game','games');await flush();await f.advance(100);
assert(!f.normal.paused);near(f.normal.volume,.35);assert(!f.music.isActive());
f.music.stop();f.resolveGame();await flush();await f.advance(650);assert(f.game.paused&&!f.normal.paused&&!f.game.hasAttribute('src'));
console.log('PASS closing while play promise pending');
f=fixture({found:false});f.music.open('No theme','games');await flush();await f.advance(650);assert(!f.normal.paused&&f.game.paused);near(f.normal.volume,.35);assert.equal(f.frames.size,0);
console.log('PASS missing theme preserves bg');
f=fixture({christmas:true});f.season.begin(false);let x=f.document.getElementById('background_music');assert(x!==f.normal);await x.play();x.duration=100;x.currentTime=99.1;x.emit('timeupdate');await flush();await f.advance(325);assert(!x.paused&&!f.normal.paused);near(x.volume,.175);near(f.normal.volume,.175);assert.equal(f.document.getElementById('background_music'),f.normal);
await f.advance(325);assert(x.paused&&!f.normal.paused);near(f.normal.volume,.35);assert(!x.hasAttribute('src'));assert.equal(f.frames.size,0);
console.log('PASS Xmas crossfade and normal handoff');
f=fixture({christmas:true});f.season.begin(false);x=f.document.getElementById('background_music');await x.play();x.duration=100;x.currentTime=99.1;x.emit('timeupdate');await flush();await f.advance(180);
f.music.open('Test game','games');await flush();await f.advance(650);assert(x.paused&&f.normal.paused&&!f.game.paused);near(f.game.volume,.28);assert.equal(f.frames.size,0);
console.log('PASS Xmas transition interrupted by game theme');
f=fixture({christmas:true});f.season.begin(false);x=f.document.getElementById('background_music');await x.play();x.duration=100;x.currentTime=99.1;x.emit('timeupdate');await flush();await f.advance(180);
f.normal.pause();await f.advance(700);assert(x.paused&&f.normal.paused);assert.equal(f.frames.size,0);
console.log('PASS Christmas interruption by trailer/disable');
f=fixture({christmas:true});f.season.begin(false);x=f.document.getElementById('background_music');await x.play();x.ended=true;x.emit('ended');await flush();assert(x.paused&&!f.normal.paused);near(f.normal.volume,.35);
console.log('PASS natural ended fallback');
f=fixture({christmas:true});f.season.begin(false);x=f.document.getElementById('background_music');await x.play();x.duration=100;x.currentTime=99.1;x.emit('timeupdate');await flush();await f.advance(180);
f.document.hidden=true;f.vis();assert(x.paused&&!f.normal.paused);near(f.normal.volume,.35);assert.equal(f.frames.size,0);
console.log('PASS hidden tab settles seasonal overlap');
})().catch(e=>{console.error(e);process.exitCode=1});
