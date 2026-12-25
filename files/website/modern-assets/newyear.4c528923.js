// New Year: countdown on 31 December and fireworks at the visitor's local midnight.
// From 31 December to 7 January the background flakes become small fireworks.
// The year on screen always comes from the visitor's clock.
// Outside the event this is one sleeping timer. Preview any day: ?newyear=preview
(() => {
'use strict';
const COUNTDOWN_MS=60000,BIG_SECONDS=10,SHOW_MS=30000,MAX_DELAY=2147483647;
const COLORS=['#ffd16b','#ff5a66','#57d69a','#62b5ff','#c78bff','#ffffff'];
const wantsPreview=/[?&]newyear=preview\b/.test(location.search);
let layer=null,timer=0,endTimer=0,frame=0,previewTarget=0,running=false,dismissedYear=0;
let sparkLayer=null,previewed=false;

const key=year=>'psn_newyear_seen_'+year;
const seen=year=>{try{return localStorage.getItem(key(year))==='1';}catch(e){return false;}};
const markSeen=year=>{try{localStorage.setItem(key(year),'1');}catch(e){}};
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
.psn-newyear-spark{position:absolute;background:center/contain no-repeat;opacity:0;animation:psnNySpark 4s ease-out infinite}
body:not(.psn-home-interactive):not(.ps3-pad-page-active) .psn-newyear-spark{animation-play-state:paused}
@keyframes psnNySpark{0%{opacity:0;transform:scale(.1)}10%{opacity:.95}45%{opacity:.85;transform:scale(1)}75%,100%{opacity:0;transform:translateY(9px) scale(1.15)}}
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
clearTimeout(endTimer);endTimer=0;
cancelAnimationFrame(frame);frame=0;
layer?.remove();layer=null;running=false;
}
function dismiss(year){
dismissedYear=year;
if(!previewTarget)markSeen(year);
previewTarget=0;
destroy();schedule();
}

// One burst drawn once per colour; CSS only scales and fades it.
function burstImage(color){
let shapes='';
for(let i=0;i<12;i++){
const a=i*Math.PI/6,c=Math.cos(a),s=Math.sin(a),at=r=>`${(c*r).toFixed(1)} ${(s*r).toFixed(1)}`;
shapes+=`<path d="M${at(7)}L${at(16)}" opacity=".6"/><circle cx="${(c*20.5).toFixed(1)}" cy="${(s*20.5).toFixed(1)}" r="${i%2?1.5:2.3}" stroke="none"/>`;
}
const svg=`<svg xmlns="http://www.w3.org/2000/svg" viewBox="-24 -24 48 48" stroke="${color}" fill="${color}" stroke-width="1.7" stroke-linecap="round">${shapes}</svg>`;
return `url("data:image/svg+xml,${encodeURIComponent(svg)}")`;
}
function placeSpark(spark){
spark.style.left=(Math.random()*97).toFixed(1)+'%';
spark.style.top=(Math.random()*95).toFixed(1)+'%';
}
function fillSparks(){
const count=Math.max(14,Math.min(40,Math.round(window.innerWidth*window.innerHeight/30000)));
const images=COLORS.map(burstImage);
while(sparkLayer.children.length>count)sparkLayer.lastElementChild.remove();
for(let i=sparkLayer.children.length;i<count;i++){
const spark=make('span','psn-newyear-spark'),size=18+Math.random()*24,time=2.6+Math.random()*3;
spark.style.cssText=`width:${size.toFixed(0)}px;height:${size.toFixed(0)}px;background-image:${images[i%images.length]};animation-duration:${time.toFixed(2)}s;animation-delay:${(-Math.random()*time).toFixed(2)}s`;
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
sparkLayer.addEventListener('animationiteration',e=>placeSpark(e.target));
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
const power=(small?170:250)*(.8+Math.random()*.45),second=Math.random()<.35?pick():color;
for(let i=0;i<count;i++){
const angle=i/count*Math.PI*2+Math.random()*.12,speed=power*(i%3===0?.55:1)*(.85+Math.random()*.3);
sparks.push({x,y,vx:Math.cos(angle)*speed,vy:Math.sin(angle)*speed,color:i%3===0?second:color,life:0,span:1.1+Math.random()*.8});
}
};
const launch=()=>{
const x=width*(.1+Math.random()*.8),targetY=height*(.12+Math.random()*.34);
rockets.push({x,y:height+8,targetY,vy:-Math.max(420,height*.95),color:pick()});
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
if(!previewTarget)markSeen(year);
const host=ensureLayer();
host.className='is-show';
host.appendChild(make('div','ny-dim'));
if(calm())duration=Math.min(duration,8000);
else fireworks(host,duration);
const center=make('div','ny-center');center.setAttribute('role','status');
const number=make('div','ny-year',String(year));number.setAttribute('translate','no');
center.append(make('div','ny-title','Happy New Year'),number);
const close=make('button','ny-close','Close');close.type='button';
close.addEventListener('click',()=>dismiss(year));
host.append(center,close);
endTimer=setTimeout(()=>{
host.classList.add('is-leaving');
endTimer=setTimeout(()=>dismiss(year),750);
},duration);
}

function later(ms){
clearTimeout(timer);
const now=new Date(),midnight=new Date(now.getFullYear(),now.getMonth(),now.getDate()+1);
timer=setTimeout(schedule,Math.max(20,Math.min(MAX_DELAY,ms,midnight-now+50)));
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
if(now>=target){celebrate(year,SHOW_MS);return;}
}else{
year=date.getFullYear();
if(date.getMonth()===0&&date.getDate()===1&&!seen(year)&&dismissedYear!==year){
const late=now-new Date(year,0,1).getTime()>60000;
// First visit on 1 January: the full show, once the site itself is on screen.
if(onPad()||(late&&!document.body.classList.contains('psn-home-interactive'))){later(1500);return;}
celebrate(year,SHOW_MS);return;
}
year+=1;target=new Date(year,0,1).getTime();
}
const remaining=target-now;
if(remaining<=COUNTDOWN_MS&&dismissedYear!==year&&!onPad()){
renderCountdown(Math.ceil(remaining/1000),year);
later(remaining%1000||1000);
}else{
if(layer){destroy();}
later(remaining>COUNTDOWN_MS?remaining-COUNTDOWN_MS:remaining);
}
}

window.psnNewYearPreview=()=>{
destroy();dismissedYear=0;previewed=true;
previewTarget=Date.now()+BIG_SECONDS*1000;
schedule();
};
document.addEventListener('visibilitychange',schedule);
window.addEventListener('pageshow',schedule);
window.addEventListener('psn-lab-change',schedule);
window.addEventListener('resize',()=>{if(sparkLayer)fillSparks();},{passive:true});
if(wantsPreview)window.psnNewYearPreview();else schedule();
})();
