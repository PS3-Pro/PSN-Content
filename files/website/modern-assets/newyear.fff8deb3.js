// New Year: countdown on 31 December and fireworks at the visitor's local midnight.
// From 31 December to 7 January the background flakes become small fireworks.
// The year on screen always comes from the visitor's clock.
// Outside the event this is one sleeping timer. Preview any day: ?newyear=preview
(() => {
'use strict';
const COUNTDOWN_MS=60000,BIG_SECONDS=10,SHOW_MS=8000,FADE_MS=750,MAX_DELAY=2147483647;
const COLORS=['#ffd16b','#ff5a66','#57d69a','#62b5ff','#c78bff','#ffffff'];
const wantsPreview=/[?&]newyear=preview\b/.test(location.search);
let layer=null,timer=0,endTimer=0,frame=0,previewTarget=0,running=false;
let sparkLayer=null,previewed=false;

// The old browser-wide flag has no owner and must never suppress another account.
const shown=new Map();
let request=null,previewDone=false;
function accountSocket(){
if(typeof socketChat==='undefined'||!socketChat?.connected||window.isProfileLoaded!==true)return null;
const name=socketChat.__psnGlobalAuthenticatedName;
try{return name&&name===localStorage.getItem('psn_username')?socketChat:null;}catch(e){return null;}
}
function confirmShow(name,year,token,attempt=0){
const socket=accountSocket();
const retry=()=>{if(attempt<3)setTimeout(()=>confirmShow(name,year,token,attempt+1),1000*(attempt+1));};
if(!socket||socket.__psnGlobalAuthenticatedName!==name){retry();return;}
socket.timeout(3500).emit('new_year_shown',{name,year,token},(err,state)=>{
if(err||!state?.success||state.name!==name||state.year!==year)retry();
});
}
function requestShow(socket,name,year){
if(request)return;
const ticket={socket,id:socket.id,generation:window.__psnAccountSessionGeneration};
request=ticket;
socket.timeout(6000).emit('new_year_request',{name,year},(err,state)=>{
if(request!==ticket)return;
request=null;
const now=new Date();
if(previewTarget||previewDone||running||document.hidden)return;
if(socket!==accountSocket()||socket.id!==ticket.id||socket.__psnGlobalAuthenticatedName!==name||
ticket.generation!==window.__psnAccountSessionGeneration||entryPending()||
now.getFullYear()!==year||now.getMonth()!==0||now.getDate()!==1){schedule();return;}
if(err||!state?.success||state.name!==name||state.year!==year){later(30000);return;}
if(state.seen){shown.set(name,year);schedule();return;}
if(!state.token){later(21000);return;}
celebrate(year,SHOW_MS);
shown.set(name,year);
confirmShow(name,year,state.token);
});
}
const calm=()=>matchMedia('(prefers-reduced-motion: reduce)').matches||window.psnLabOff?.('particles')===true;
const onPad=()=>document.body.classList.contains('ps3-pad-page-active');

function addStyle(){
if(document.getElementById('psn-newyear-style'))return;
const style=document.createElement('style');
style.id='psn-newyear-style';
style.textContent=`
#psn-newyear{position:fixed;inset:0;z-index:2147483000;pointer-events:none;font-family:inherit;color:#fff;overflow:hidden}
#psn-newyear .ny-dim{position:absolute;inset:0;background:radial-gradient(ellipse at 50% 40%,rgba(3,8,24,.35),rgba(3,8,24,.72));opacity:0;transition:opacity .8s}
#psn-newyear.is-show .ny-dim{opacity:1}
#psn-newyear canvas{position:absolute;inset:0;width:100%;height:100%}
#psn-newyear .ny-pill,#psn-newyear .ny-center{position:absolute;left:50%;text-align:center}
#psn-newyear .ny-pill{top:calc(env(safe-area-inset-top,0px) + 76px);transform:translateX(-50%);padding:9px 18px;border-radius:999px;background:rgba(10,16,34,.92);border:1px solid rgba(255,209,107,.45);box-shadow:0 8px 28px rgba(0,0,0,.4);font-size:14px;font-weight:600;white-space:nowrap;font-variant-numeric:tabular-nums}
#psn-newyear .ny-center{top:42%;width:100%;transform:translate(-50%,-50%);text-shadow:0 4px 30px rgba(0,0,0,.85),0 0 24px rgba(255,209,107,.35)}
#psn-newyear .ny-number{font-size:clamp(120px,28vmin,260px);font-weight:200;line-height:1;font-variant-numeric:tabular-nums;animation:psnNyTick 1s ease-out both}
#psn-newyear .ny-title{font-size:clamp(22px,5vmin,44px);font-weight:300;letter-spacing:.22em;text-transform:uppercase;animation:psnNyRise .9s ease-out both}
#psn-newyear .ny-year{font-size:clamp(96px,24vmin,220px);font-weight:700;line-height:1.05;background:linear-gradient(180deg,#fff6d8,#ffd16b 55%,#c98b1d);-webkit-background-clip:text;background-clip:text;color:transparent;text-shadow:none;filter:drop-shadow(0 6px 24px rgba(0,0,0,.75));animation:psnNyRise .9s .25s ease-out both}
#psn-newyear .ny-close{position:absolute;right:calc(env(safe-area-inset-right,0px) + 16px);bottom:calc(env(safe-area-inset-bottom,0px) + 96px);pointer-events:auto;cursor:pointer;border:1px solid rgba(255,255,255,.3);border-radius:999px;background:rgba(10,16,34,.9);color:#fff;font:600 13px/1 inherit;padding:11px 18px}
#psn-newyear .ny-close:hover,#psn-newyear .ny-close:focus-visible{background:#fff;color:#0a1022}
#psn-newyear.is-leaving{opacity:0;transition:opacity .7s}
#psn-newyear.is-leaving .ny-close{pointer-events:none}
@keyframes psnNyTick{0%{opacity:0;transform:scale(1.35)}20%{opacity:1;transform:scale(1)}80%{opacity:1}100%{opacity:.15;transform:scale(.92)}}
@keyframes psnNyRise{from{opacity:0;transform:translateY(24px)}to{opacity:1;transform:none}}
html.psn-new-year #object-particles>canvas{visibility:hidden!important;animation:none!important}
html.psn-new-year #object-particles>.psn-seasonal-snow{display:none!important}
#object-particles>.psn-newyear-sparks{position:absolute;inset:0;overflow:hidden;pointer-events:none}
.psn-newyear-spark{position:absolute;transform:translate(-50%,-50%);}
.psn-newyear-classic{position:absolute;background:var(--burst) center/contain no-repeat;opacity:0;animation:psnNySpark var(--cycle) ease-out var(--offset) infinite}
@keyframes psnNySpark{0%{opacity:0;transform:scale(.1)}10%{opacity:.95}45%{opacity:.85;transform:scale(1)}75%,100%{opacity:0;transform:translateY(9px) scale(1.15)}}
.psn-newyear-spark::before,.psn-newyear-spark::after{content:"";position:absolute;opacity:0;animation:psnNyRocket var(--cycle) ease-out var(--offset) infinite}
.psn-newyear-spark::before{top:50%;left:50%;width:2px;height:38%;background:linear-gradient(#fff 0 5%,currentColor 12%,transparent);border-radius:50%}
.psn-newyear-spark::after{inset:0;background:var(--burst) center/contain no-repeat;animation-name:psnNyBloom}
body:not(.psn-home-interactive):not(.ps3-pad-page-active) .psn-newyear-classic,
body:not(.psn-home-interactive):not(.ps3-pad-page-active) .psn-newyear-spark::before,
body:not(.psn-home-interactive):not(.ps3-pad-page-active) .psn-newyear-spark::after{animation-play-state:paused}
@keyframes psnNyRocket{0%{transform:translate(-7px,260%) rotate(4deg)}5%{opacity:.75}15%{opacity:.9;transform:translate(0,0) scaleY(.5)}16%,100%{opacity:0}}
@keyframes psnNyBloom{
0%,14%{opacity:0;transform:scale(.025)}
17%{opacity:1;transform:scale(.22)}
29%{opacity:.84;transform:translateY(1%) scale(.78)}
43%{opacity:.57;transform:translateY(6%) scale(.98)}
60%,100%{opacity:0;transform:translateY(18%) scale(1.07)}
}
@media (prefers-reduced-motion:reduce){#psn-newyear .ny-number,#psn-newyear .ny-title,#psn-newyear .ny-year{animation:none}}`;
document.head.appendChild(style);
}

function make(tag,className,text){
const node=document.createElement(tag);
if(className)node.className=className;
if(text!==undefined)node.textContent=text;
return node;
}
function ensureLayer(){
if(layer?.isConnected)return layer;
addStyle();
layer=make('div');layer.id='psn-newyear';
document.body.appendChild(layer);
return layer;
}
function destroy(){
document.removeEventListener('change',muteShow);
stopBursts();
clearTimeout(endTimer);endTimer=0;
cancelAnimationFrame(frame);frame=0;
layer?.remove();layer=null;running=false;
}
function dismiss(year){
if(previewTarget)previewDone=true;
previewTarget=0;
destroy();schedule();
}

// Cache one sprite per palette. Only the trail and the bloom move.
let burstImages,classicImages;
function classicBurstImage(color){
let shapes='';
for(let i=0;i<12;i++){
const a=i*Math.PI/6,c=Math.cos(a),s=Math.sin(a),at=r=>`${(c*r).toFixed(1)} ${(s*r).toFixed(1)}`;
shapes+=`<path d="M${at(7)}L${at(16)}" opacity=".6"/><circle cx="${(c*20.5).toFixed(1)}" cy="${(s*20.5).toFixed(1)}" r="${i%2?1.5:2.3}" stroke="none"/>`;
}
const svg=`<svg xmlns="http://www.w3.org/2000/svg" viewBox="-24 -24 48 48" stroke="${color}" fill="${color}" stroke-width="1.7" stroke-linecap="round">${shapes}</svg>`;
return `url("data:image/svg+xml,${encodeURIComponent(svg)}")`;
}

function burstImage(color,index){
const kind=index%3,count=[26,20,32][kind],accent=['#fff5ca','#ffcb75','#c5faff'][kind];
const n=v=>v.toFixed(1);
let shapes='';
for(let i=0;i<count;i++){
const a=(i+Math.random()*.45)*Math.PI*2/count;
const r=kind===2?41+Math.random()*3:32+Math.random()*11;
const x=Math.cos(a)*r,y=Math.sin(a)*r*(kind===1?.69:1);
const drop=kind===1?12:3;
const tone=i%4===0?accent:color;
const start=kind===2?.76:.15+Math.random()*.31;
const trail=`M${n(x*start)} ${n(y*start)} Q${n(x*.72)} ${n(y*.72-drop*.33)} ${n(x)} ${n(y+drop)}`;
shapes+=`<path d="${trail}" stroke="${tone}" opacity=".62" stroke-width="1.2" fill="none"/><circle cx="${n(x)}" cy="${n(y+drop)}" r="1.55" fill="${tone}"/>`;
if(i%2===0)shapes+=`<circle cx="${n(x*.54)}" cy="${n(y*.54)}" r="1.2" fill="${accent}"/>`;
}
const svg=`<svg xmlns="http://www.w3.org/2000/svg" viewBox="-50 -50 100 100"><defs><radialGradient id="g"><stop stop-color="white"/><stop offset=".18" stop-color="${color}" stop-opacity=".58"/><stop offset="1" stop-color="${color}" stop-opacity="0"/></radialGradient></defs><circle r="18" fill="url(#g)"/>${shapes}</svg>`;
return `url("data:image/svg+xml,${encodeURIComponent(svg)}")`;
}
function placeSpark(spark){
spark.style.left=(6+Math.random()*88).toFixed(1)+'%';
spark.style.top=(7+Math.random()*80).toFixed(1)+'%';
}
function fillSparks(){
const count=Math.max(5,Math.min(18,Math.round(window.innerWidth*window.innerHeight/105000)));
const images=burstImages||(burstImages=COLORS.map(burstImage));
const classics=classicImages||(classicImages=COLORS.map(classicBurstImage));
while(sparkLayer.children.length>count)sparkLayer.lastElementChild.remove();
for(let i=sparkLayer.children.length;i<count;i++){
// Keep the 70/30 mix when resizing, without rebuilding existing sparks.
const prior=Math.round(i*.3),rocket=Math.round((i+1)*.3)>prior;
const spark=make('span',rocket?'psn-newyear-spark':'psn-newyear-classic');
const size=rocket?(68+Math.random()*60)*(window.innerWidth<600?.78:1):18+Math.random()*24;
const time=rocket?3.6+Math.random()*1.9:2.6+Math.random()*3;
const color=(rocket?prior:i-prior)%COLORS.length;
const image=rocket?images[color]:classics[color];
spark.style.cssText=`width:${Math.round(size)}px;height:${Math.round(size)}px;color:${COLORS[color]};--burst:${image};--cycle:${time.toFixed(2)}s;--offset:-${((i+.25)*time/count).toFixed(2)}s`;
placeSpark(spark);
sparkLayer.appendChild(spark);
}
}
function syncDecor(){
const root=document.documentElement,date=new Date(),month=date.getMonth(),day=date.getDate();
const host=document.getElementById('object-particles');
const on=!!host&&!calm()&&(previewed||(month===11&&day===31)||(month===0&&day<=7));
root.classList.toggle('psn-new-year',on);
if(!on){sparkLayer?.remove();sparkLayer=null;return;}
addStyle();
if(sparkLayer?.isConnected)return;
sparkLayer=make('div','psn-newyear-sparks');
sparkLayer.setAttribute('aria-hidden','true');
sparkLayer.setAttribute('data-psn-transient-visual','1');
sparkLayer.addEventListener('animationiteration',e=>{if(e.animationName==='psnNyBloom'||e.animationName==='psnNySpark')placeSpark(e.target);});
host.appendChild(sparkLayer);
fillSparks();
}

function renderCountdown(seconds,year){
const host=ensureLayer(),big=seconds<=BIG_SECONDS,mode=big?'big':'pill';
if(host.dataset.mode!==mode){host.dataset.mode=mode;host.textContent='';}
if(big){
if(host.dataset.second===String(seconds))return;
host.dataset.second=String(seconds);
const center=make('div','ny-center'),number=make('div','ny-number',String(seconds));
number.setAttribute('translate','no');number.setAttribute('aria-hidden','true');
center.appendChild(number);host.replaceChildren(center);
}else{
let pill=host.querySelector('.ny-pill');
if(!pill){pill=make('div','ny-pill');pill.setAttribute('translate','no');host.appendChild(pill);}
pill.textContent=`🎆 ${year} in 0:${String(Math.min(59,seconds)).padStart(2,'0')}`;
}
}

// A single compressed file, fetched only when an audible show actually starts.
const effectsUrl=new URL('./fireworks.26ab4fe0.mp3',document.currentScript?.src||document.baseURI).href;
let effects=null,lastBlast=-Infinity,lastWhistle=-Infinity,blastIndex=0,launchIndex=0;
const voices=new Set();
function stopBursts(){
for(const source of voices){try{source.stop();}catch(e){}}
voices.clear();lastBlast=lastWhistle=-Infinity;
}
function muteShow(event){
if(event.target?.id==='ux-sounds-toggle'&&!event.target.checked)stopBursts();
}
function canSound(){
return running&&!document.hidden&&layer?.isConnected&&!layer.classList.contains('is-leaving')&&
typeof isPsnUiSoundEnabled==='function'&&isPsnUiSoundEnabled()&&psnSoundEffectsVolume.gain()>0;
}
function playEffect(position,flight=0){
try{
if(!canSound())return;
const ctx=getPsnUiAudioContext();
if(!ctx||ctx.state!=='running')return;
const now=ctx.currentTime,host=layer;
if(flight){
if(now-lastWhistle<1.18)return;
lastWhistle=now;
}else{
if(now-lastBlast<.28)return;
lastBlast=now;
}
if(!effects){
effects=fetch(effectsUrl).then(response=>{
if(!response.ok)throw new Error('Fireworks sound unavailable');
return response.arrayBuffer();
}).then(bytes=>ctx.decodeAudioData(bytes)).catch(()=>null);
}
effects.then(buffer=>{
const t=ctx.currentTime,delay=t-now;
if(!buffer||host!==layer||!canSound()||ctx.state!=='running'||delay>.28||voices.size>=7)return;
const source=ctx.createBufferSource(),gain=ctx.createGain();
const offset=flight?launchIndex++%2:[2,3.85,5.7][blastIndex++%3];
const rate=flight?Math.min(1.23,Math.max(.92,.81/flight)):.89+Math.random()*.2;
const length=flight?Math.min(flight-delay,.85/rate):1.65/rate;
if(length<.08)return;
source.buffer=buffer;
source.playbackRate.value=rate;
const level=psnSoundEffectsVolume.gain()*(flight ? .21:.44+Math.random()*.12);
gain.gain.setValueAtTime(level,t);
gain.gain.setValueAtTime(level,t+length-(flight ? .075:.12));
gain.gain.linearRampToValueAtTime(0,t+length);
source.connect(gain);
if(ctx.createStereoPanner){
const pan=ctx.createStereoPanner();
pan.pan.value=(position-.5)*1.2;
gain.connect(pan);pan.connect(ctx.destination);
}else gain.connect(ctx.destination);
source.onended=()=>voices.delete(source);
source.start(t,offset);
source.stop(t+length);
voices.add(source);
}).catch(()=>{});
}catch(e){/* Visuals remain available without Web Audio. */}
}
function fireworks(host,duration){
const canvas=make('canvas');canvas.setAttribute('aria-hidden','true');
host.appendChild(canvas);
const ctx=canvas.getContext('2d');
if(!ctx)return;
const rockets=[],sparks=[];
let width=0,height=0,ratio=1,start=0,last=0,nextLaunch=0;
const resize=()=>{
ratio=Math.min(1,window.devicePixelRatio||1); // soft glows need no retina canvas
width=window.innerWidth;height=window.innerHeight;
canvas.width=Math.round(width*ratio);canvas.height=Math.round(height*ratio);
ctx.setTransform(ratio,0,0,ratio,0,0);
};
const pick=()=>COLORS[Math.floor(Math.random()*COLORS.length)];
const burst=(x,y,color)=>{
const small=Math.min(width,height)<600,count=small?44:72;
if(sparks.length>700)return;
playEffect(x/width);
const power=(small?170:250)*(.8+Math.random()*.45),second=Math.random()<.35?pick():color;
for(let i=0;i<count;i++){
const angle=i/count*Math.PI*2+Math.random()*.12,speed=power*(i%3===0?.55:1)*(.85+Math.random()*.3);
sparks.push({x,y,vx:Math.cos(angle)*speed,vy:Math.sin(angle)*speed,color:i%3===0?second:color,life:0,span:1.1+Math.random()*.8});
}
};
const launch=()=>{
const x=width*(.1+Math.random()*.8),targetY=height*(.12+Math.random()*.34);
const rocket={x,y:height+8,targetY,vy:-Math.max(420,height*.95),color:pick()};
rockets.push(rocket);playEffect(x/width,(rocket.y-rocket.targetY)/-rocket.vy);
};
const draw=now=>{
if(!layer||!canvas.isConnected){window.removeEventListener('resize',resize);return;}
if(!start){
start=last=now;
for(let i=0;i<4;i++)burst(width*(.17+i*.22),height*(.18+(i%2)*.14),COLORS[i]);
}
const elapsed=now-start,dt=Math.min(.05,(now-last)/1000);last=now;
const finale=elapsed>duration-6000,launching=elapsed<duration-2800;
if(launching&&elapsed>=nextLaunch){
launch();if(finale||Math.random()<.3)launch();
nextLaunch=elapsed+(finale?220:380+Math.random()*320);
}
ctx.globalCompositeOperation='destination-out';
ctx.fillStyle=`rgba(0,0,0,${Math.min(.5,dt*11)})`;
ctx.fillRect(0,0,width,height);
ctx.globalCompositeOperation='lighter';
ctx.lineCap='round';
for(let i=rockets.length-1;i>=0;i--){
const r=rockets[i],py=r.y;r.y+=r.vy*dt;
ctx.strokeStyle=r.color;ctx.lineWidth=2;
ctx.beginPath();ctx.moveTo(r.x,py);ctx.lineTo(r.x,r.y);ctx.stroke();
if(r.y<=r.targetY){rockets.splice(i,1);burst(r.x,r.y,r.color);}
}
const drag=Math.pow(.2,dt);
for(let i=sparks.length-1;i>=0;i--){
const p=sparks[i];p.life+=dt;
if(p.life>=p.span){sparks[i]=sparks[sparks.length-1];sparks.pop();continue;}
const px=p.x,py=p.y;
p.vx*=drag;p.vy=p.vy*drag+110*dt;p.x+=p.vx*dt;p.y+=p.vy*dt;
ctx.globalAlpha=Math.min(1,(1-p.life/p.span)*1.8);
ctx.strokeStyle=p.color;ctx.lineWidth=2.4;
ctx.beginPath();ctx.moveTo(px,py);ctx.lineTo(p.x,p.y);ctx.stroke();
}
ctx.globalAlpha=1;
if(launching||rockets.length||sparks.length)frame=requestAnimationFrame(draw);
else window.removeEventListener('resize',resize);
};
resize();
window.addEventListener('resize',resize,{passive:true});
frame=requestAnimationFrame(draw);
}

function celebrate(year,duration){
if(running)return;
destroy();running=true;
const host=ensureLayer();
host.className='is-show';
host.appendChild(make('div','ny-dim'));
if(calm())duration=Math.min(duration,8000);
else{
document.addEventListener('change',muteShow);
fireworks(host,duration);
}
const center=make('div','ny-center');center.setAttribute('role','status');
const number=make('div','ny-year',String(year));number.setAttribute('translate','no');
center.append(make('div','ny-title','Happy New Year'),number);
const close=make('button','ny-close','Close');close.type='button';
close.addEventListener('click',()=>dismiss(year));
host.append(center,close);
endTimer=setTimeout(()=>{
stopBursts();
host.classList.add('is-leaving');
endTimer=setTimeout(()=>dismiss(year),FADE_MS);
},duration-FADE_MS);
}

function later(ms){
clearTimeout(timer);
const now=new Date(),midnight=new Date(now.getFullYear(),now.getMonth(),now.getDate()+1);
timer=setTimeout(schedule,Math.max(20,Math.min(MAX_DELAY,ms,midnight-now+50)));
}
function entryPending(){
const body=document.body,modal=document.getElementById('site-disclaimer-modal');
if(onPad()||!body.classList.contains('psn-home-interactive')||window.__siteDisclaimerOpening||
body.classList.contains('ps3-pad-disclaimer-pending')||body.classList.contains('site-disclaimer-input-lock'))return true;
if(!modal)return false;
if(modal.matches('.show,.closing,.is-visible,[aria-hidden="false"]')||modal.style.display==='flex')return true;
try{return !!window.shouldShowSiteDisclaimerForUser?.();}catch(e){return false;}
}
function waitForEntry(){
if(!entryPending())return false;
if(layer)destroy();
later(document.body.classList.contains('psn-home-interactive')&&!onPad()?300:1500);
return true;
}
function schedule(){
clearTimeout(timer);timer=0;
if(!document.body||document.hidden)return;
syncDecor();
if(running)return;
const now=Date.now(),date=new Date(now);
let target,year;
if(previewTarget){
target=previewTarget;year=date.getMonth()===0?date.getFullYear():date.getFullYear()+1;
if(now>=target){if(!waitForEntry())celebrate(year,SHOW_MS);return;}
}else{
year=date.getFullYear();
if(date.getMonth()===0&&date.getDate()===1&&!previewDone){
if(layer)destroy();
if(!document.body.classList.contains('psn-home-interactive')){later(15000);return;}
if(waitForEntry())return;
const socket=accountSocket();
if(!socket){later(5000);return;}
const name=socket.__psnGlobalAuthenticatedName;
if(shown.get(name)!==year){requestShow(socket,name,year);return;}
}
year+=1;target=new Date(year,0,1).getTime();
}
const remaining=target-now;
if(remaining<=COUNTDOWN_MS&&!onPad()){
if(waitForEntry())return;
renderCountdown(Math.ceil(remaining/1000),year);
later(remaining%1000||1000);
}else{
if(layer){destroy();}
later(remaining>COUNTDOWN_MS?remaining-COUNTDOWN_MS:remaining);
}
}

window.psnNewYearPreview=()=>{
request=null;destroy();previewDone=false;previewed=true;
previewTarget=Date.now()+BIG_SECONDS*1000;
schedule();
};
window.addEventListener('psn-main-interactivity-change',()=>{
if(!document.body?.classList.contains('psn-home-interactive')){
request=null;previewDone=false;previewTarget=0;destroy();
}
setTimeout(schedule,0);
});
window.addEventListener('psn-entry-visual-settled',schedule);
document.addEventListener('visibilitychange',()=>{if(document.hidden)stopBursts();schedule();});
window.addEventListener('pageshow',schedule);
window.addEventListener('psn-lab-change',schedule);
window.addEventListener('resize',()=>{if(sparkLayer)fillSparks();},{passive:true});
if(wantsPreview)window.psnNewYearPreview();else schedule();
})();
