const assert=require('node:assert/strict'),vm=require('node:vm'),fs=require('node:fs');
const path=require('node:path');
const html=fs.readFileSync(process.argv[2]||path.resolve(__dirname,'../../files/website/modern.html'),'utf8');
const scripts=[...html.matchAll(/<script\b[^>]*>([\s\S]*?)<\/script>/gi)].map(m=>m[1]);
const season=scripts.find(s=>s.includes('const psnMusicFade ='));
const game=scripts.find(s=>s.includes('window.psnGameTheme = {'));
assert(season&&game,'Modern music scripts not found');
const src=season+'\n'+game;
const flush=async()=>{for(let i=0;i<12;i++)await Promise.resolve();};
function fixture({christmas=false,found=true,holdGame=false,codecSupport=()=>true,fetchResult=null,onThemePlay=null}={}){
let now=0,serial=0,frames=new Map(),timers=new Map(),nodes=[],winEvents={},docEvents={},gameResolve;
const requests=[],themePlays=[];
const handlers=(obj,name,fn)=>{(obj[name]??=[]).push(fn);};
class Element {
constructor(tag){this.tag=tag;this.id='';this.paused=true;this.volume=1;this.readyState=4;this.currentTime=0;this.duration=99;this.loop=false;this.attrs={};this.style={};this.events={};this.ended=false;this.error=null;this.classList={contains:()=>false,toggle:()=>{}};}
set src(v){this.attrs.src=v;this.currentTime=0;this.error=null;} get src(){return this.attrs.src;}
setAttribute(k,v){this.attrs[k]=v;} getAttribute(k){return this.attrs[k]??null;} hasAttribute(k){return k in this.attrs;} removeAttribute(k){delete this.attrs[k];}
addEventListener(n,f){handlers(this.events,n,f);}
emit(n){for(const f of this.events[n]??[])f();}
canPlayType(type){return codecSupport(type)?'probably':'';}
play(){this.paused=false;if(this.id.startsWith('psn-game-theme-')){themePlays.push(this.src);if(onThemePlay){const result=onThemePlay(this,themePlays);if(result)return result;}if(holdGame&&this.id==='psn-game-theme-audio')return new Promise(r=>{gameResolve=r;});}return Promise.resolve();}
pause(){const notify=!this.paused;this.paused=true;if(notify) this.emit('pause');}
load(){this.paused=true;this.currentTime=0;this.ended=false;this.error=null;}querySelector(sel){if(sel==='source')return {src:'https://example.com/modern.mp3'};return null;}
}
const make=(id,tag='audio')=>{const e=new Element(tag);e.id=id;nodes.push(e);return e;};
const normal=make('background_music');normal.volume=.35;normal.paused=false;
const toggle=make('audio-toggle','input');toggle.checked=true;
const modal=make('game-modal','div');modal.style.display='flex';
const button=make('modal-title-game-theme-btn','button');
const boot=make('ps5-boot-container','div');boot.style.display='none';
const trailer=make('trailer-modal','div');trailer.style.display='none';
const document={hidden:false,getElementById:id=>nodes.find(n=>n.id===id)||null,createElement:tag=>new Element(tag),
body:{appendChild:e=>nodes.push(e)},documentElement:{classList:{contains:()=>christmas}},addEventListener:(n,f)=>handlers(docEvents,n,f)};
const window={__allowBackgroundMusicPlayback:true,isProfileLoaded:true,addEventListener:(n,f)=>handlers(winEvents,n,f),psnUpdateMediaGame:i=>i,runPsnAfterHomeInteractive:()=>{},isPsnMouseHoverBlocked:()=>false,isPsnScrollHoverLocked:()=>false};
const result={ok:true,found,availability:'verified',url:found?'https://api.audius.co/v1/tracks/abc/stream':'',title:'Test',provider:'Audius'};
const ctx=vm.createContext({document,window,URL,navigator:{},performance:{now:()=>now},Date:{now:()=>now},requestAnimationFrame:f=>{frames.set(++serial,f);return serial;},cancelAnimationFrame:id=>frames.delete(id),setTimeout:(f,d)=>{timers.set(++serial,{f,at:now+d});return serial;},clearTimeout:id=>timers.delete(id),getMetadataServerBaseCompat:()=>'',fetch:async url=>{requests.push(url);return {ok:true,json:async()=>fetchResult?fetchResult(new URL(url,'https://example.test'),requests):result};}});
vm.runInContext(src+'\nwindow.season=psnSeasonalBackgroundMusic;',ctx);
async function advance(ms){let target=now+ms;while(now<target){now=Math.min(target,now+10);for(const [id,t] of [...timers])if(t.at<=now){timers.delete(id);t.f();}const todo=[...frames];frames.clear();for(const [,f] of todo)f(now);await flush();}}
return {normal,toggle,modal,trailer,button,requests,themePlays,document,window,music:window.psnGameTheme,season:window.season,game:document.getElementById('psn-game-theme-audio'),advance,frames,resolveGame:()=>gameResolve?.(),vis:()=>{for(const f of docEvents.visibilitychange??[])f();}};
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
const archive=(url,alternatives=[])=>({ok:true,found:true,availability:'verified',provider:'Internet Archive',title:'Theme',url,alternatives});
const audioUrl=name=>'https://archive.org/download/test-album/'+name;
const flac=audioUrl('main.flac'),mp3=audioUrl('main.mp3'),newMp3=audioUrl('backup.mp3');
const audius={ok:true,found:true,availability:'verified',provider:'Audius',title:'Fallback',url:'https://api.audius.co/v1/tracks/abc/stream'};
const noTheme={ok:true,found:false};
const fails=e=>{e.paused=true;return Promise.reject(Object.assign(new Error('media error'),{name:'NotSupportedError'}));};

f=fixture({fetchResult:()=>archive(flac)});
f.music.open('FLAC game','games');await flush();await f.advance(750);
assert.equal(f.game.src,flac);assert.deepEqual(f.themePlays,[flac]);assert(f.normal.paused);assert.equal(f.requests.length,1);
console.log('PASS FLAC accepted when browser supports codec');

f=fixture({codecSupport:type=>!type.includes('flac'),fetchResult:()=>archive(flac,[{title:'Alternative',url:mp3}])});
f.music.open('FLAC fallback','games');await flush();await f.advance(750);
assert.deepEqual(f.themePlays,[mp3]);assert.equal(f.requests.length,1);assert(!f.game.paused);
console.log('PASS unsupported FLAC chooses MP3 locally without falsely reporting server failure');

f=fixture({codecSupport:type=>!type.includes('flac'),fetchResult:u=>u.searchParams.has('skip')?audius:archive(flac,[{url:'https://evil.example/test.mp3'}])});
f.music.open('Unsupported format','games');await flush();await f.advance(750);
assert.deepEqual(f.themePlays,[audius.url]);assert.equal(f.requests.length,2);assert(!f.requests.some(u=>u.includes('failedUrl=')));
assert(f.requests[1].includes('skip=internetarchive'));assert(f.normal.paused);
console.log('PASS entirely unsupported or invalid candidates advance to another provider');

f=fixture({fetchResult:()=>archive(mp3,[{url:newMp3,title:'Backup'}]),onThemePlay:e=>e.src===mp3?fails(e):null});
f.music.open('Failed decode','games');await flush();await f.advance(750);
assert.deepEqual(f.themePlays,[mp3,newMp3]);assert.equal(f.game.src,newMp3);assert(f.normal.paused);
assert.equal(f.requests.filter(u=>u.includes('failedUrl=')).length,1);
console.log('PASS playback failure promotes alternative and reports the primary once');

f=fixture({fetchResult:u=>u.searchParams.has('failedUrl')?archive(mp3,[{url:newMp3,title:'Repair alternative'}]):archive(mp3),onThemePlay:e=>e.src===mp3?fails(e):null});
f.music.open('Repair alternatives','games');await flush();await f.advance(750);
assert.deepEqual(f.themePlays,[mp3,newMp3]);assert.equal(f.game.src,newMp3);
assert(!f.requests.some(u=>u.includes('skip=')));
console.log('PASS repaired payload can supply an untried alternative while retaining its original primary');

f=fixture({holdGame:true,fetchResult:()=>archive(mp3)});f.music.open('Pending game','games');await flush();
f.music.resume();f.music.resume();await flush();assert.equal(f.themePlays.length,1);
f.resolveGame();await flush();await f.advance(750);assert(f.normal.paused);
f.game.emit('error');await flush();assert.equal(f.themePlays.length,1);assert.equal(f.requests.length,1);
console.log('PASS duplicate play calls and stale error events ignored');

f=fixture({fetchResult:u=>u.searchParams.has('skip')?noTheme:archive(mp3),onThemePlay:(e,attempts)=>attempts.length===1?fails(e):null});
f.music.open('Retry game','games');await flush();await f.advance(750);
assert.equal(f.button.hidden,false);assert(!f.button.disabled);assert(!f.normal.paused);
f.music.toggle();await flush();await f.advance(750);assert.deepEqual(f.themePlays,[mp3,mp3]);assert(f.normal.paused&&!f.game.paused);
console.log('PASS exhausted source retains interactive retry and restores background');


f=fixture();f.music.open('Hidden game','games');await flush();await f.advance(230);
f.document.hidden=true;f.vis();assert(!f.game.paused&&f.normal.paused);near(f.game.volume,.28);assert.equal(f.frames.size,0);
f.document.hidden=false;f.vis();await f.advance(650);assert.equal(f.themePlays.length,1);assert(!f.game.paused);console.log('PASS hidden tab keeps game theme playing and settles volume ramp');

f=fixture();f.music.open('Trailer game','games');await flush();await f.advance(650);
f.music.suspend();f.trailer.style.display='flex';await f.advance(325);assert(!f.game.paused);near(f.game.volume,.14);
await f.advance(325);assert(f.game.paused&&f.normal.paused);assert.equal(f.frames.size,0);
f.trailer.style.display='none';f.music.resume();await flush();await f.advance(325);near(f.game.volume,.14);
await f.advance(325);near(f.game.volume,.28);assert(!f.game.paused&&f.normal.paused);assert.equal(f.frames.size,0);
console.log('PASS trailer fades game theme down and resumes with fade');

f=fixture();f.music.suspend();f.trailer.style.display='flex';await f.advance(325);near(f.normal.volume,.175);
f.trailer.style.display='none';f.music.resume();await flush();await f.advance(650);near(f.normal.volume,.35);
assert(!f.normal.paused&&f.game.paused);assert.equal(f.frames.size,0);console.log('PASS quick trailer close reverses background fade');

f=fixture();f.music.open('Quick trailer','games');await flush();await f.advance(650);
f.music.suspend();f.trailer.style.display='flex';await f.advance(150);f.trailer.style.display='none';f.music.resume();await flush();await f.advance(650);
assert(!f.game.paused&&f.normal.paused);near(f.game.volume,.28);assert.equal(f.frames.size,0);console.log('PASS quick trailer close reverses theme fade');

})().catch(e=>{console.error(e);process.exitCode=1});
