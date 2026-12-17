/* Universal Modern hover light. One active card; local per-profile preference. */
(()=>{
  'use strict';
  if(document.getElementById('psn-hover-light-fx'))return;
  // Semantic card surfaces, not arbitrary buttons or containers. The nearest
  // eligible surface owns the effect even when it is nested in another card.
  const gameSelector='.game-card,.psn-franchise-tile';
  const controlSelector='button,[role=button],input[type=button],input[type=submit],.switch,.admin-mini-toggle,.ps5-remember-toggle,.ps5-avatar-arrow,.btn-mini,.btn-mini-round,.action-btn,.admin-action-btn,.classic-site-switch,.reaction-pill,.letter-btn,.scroll-arrow,.carousel-side';
  const cardSelector=[
    gameSelector,'.setting-item','.promo-card,.promo-card-dark,.promo-card-blue,.promo-card-purple,.promo-card-red,.promo-card-green,.promo-card-orange,.promo-card-magenta',
    '.recently-visited-discover-card,.recently-visited-guides-card,.recently-visited-videos-card,#license-pack-card',
    '.download-item,.trophy-card,.game-trophy-card,.game-trophy-summary,.reward-card,.player-stat-box',
    '.online-user-item,.friend-activity-item,.user-notification-item,.play-together-social-item,.revived-network-row,.gallery-tile,.yt-video-card',
    '.console-system-info-stat,.console-dash-card,.console-system-information-card,.ps3-queue-item,.artemis-cheat-row',
    '.admin-hero-card,.admin-card,.admin-subpanel,.admin-control-box,.admin-country-row,.admin-stat,.admin-user-row,.admin-report-item,.admin-content-report-item,.admin-content-block-item,.admin-metadata-item,.admin-metadata-suggestion,.admin-session-inspector-item',
    '.psn-social-card,.psn-social-preview-card,.link-preview-card,.psn-shared-content-card,.poll-container,.profile-card-style-option'
  ].join(',');
  const disabled='.haptic-not-supported,.setting-unavailable,.companion-pro-detected,[aria-disabled="true"],.store-item-unavailable,.store-download-unavailable,.profile-list-item-unavailable,.category-remove-effect,.category-new-highlight,.explore-card-new-since-update,.psn-sort-flip-incoming,.is-removing,.psn-social-composer,.psn-social-skeleton,.psn-social-preview-skeleton,.skeleton-card,.psn-scroll-hover-lock,.psn-scroll-hover-lock *,.is-swiping *,.is-open.download-swipe-row *,.is-open.notification-swipe-row *,.is-open.friend-activity-swipe-row *,[inert] *';
  const preferenceKey='psn_enhanced_card_hover_v1';
  const toggle=document.getElementById('enhanced-card-hover-toggle');
  let enabled=true;
  const root=document.createElement('div');
  root.id='psn-hover-light-fx';root.setAttribute('aria-hidden','true');
  root.innerHTML='<div id="psn-hover-light-sweep"><div id="psn-hover-light-reflection"></div><div id="psn-hover-light-reflection-end"></div><div id="psn-hover-light-wave"></div><div id="psn-hover-light-arrival"></div></div><div id="psn-hover-light-ring"><div id="psn-hover-light-ring-mask"></div></div>';
  document.body.append(root);
  const ring=root.querySelector('#psn-hover-light-ring'), sweep=root.querySelector('#psn-hover-light-sweep'), wave=root.querySelector('#psn-hover-light-wave');
  const lineMask=root.querySelector('#psn-hover-light-ring-mask');
  const reflection=root.querySelector('#psn-hover-light-reflection'),reflectionEnd=root.querySelector('#psn-hover-light-reflection-end'),arrival=root.querySelector('#psn-hover-light-arrival');
  const reduce=matchMedia('(prefers-reduced-motion: reduce)');
  const contrast=matchMedia('(forced-colors: active)');
  let current=null,anim=null,motion=null,glint=null,glintEnd=null,tail=null,mode='pointer',lastPoint=null,observer=null,phase=0;
  let lineTimer=0,linePoints=[],lineSize='',lineStart=0;
  let game=false,control=false,tint=null,followId=0,followUntil=0,radius=8,lastBox='';
  const on=(target,event,fn,opts={})=>target.addEventListener(event,fn,opts);
  const isControl=card=>card.matches(controlSelector)&&!card.matches(cardSelector);
  const cardOf=node=>node instanceof Element?node.closest(cardSelector+','+controlSelector):null;
  function eligible(card,knownControl){
    if(!card?.isConnected||card.matches(disabled)||card.matches(':disabled,[aria-disabled="true"]'))return false;
    if(card.matches('.psn-franchise-tile')&&card.classList.contains('is-new'))return false;
    if(knownControl??isControl(card)){
      if(card.closest('.setting-unavailable,.haptic-not-supported,.companion-pro-detected,[aria-disabled="true"],[inert],.is-removing'))return false;
      if(card.matches('.switch,.admin-mini-toggle')&&!card.querySelector('input:not(:disabled)'))return false;
    }
    return true;
  }
  const valid=card=>eligible(card)&&card.getClientRects().length>0;
  function readRadius(card,r){
    if(card.matches('.switch,.admin-mini-toggle'))return Math.min(r.width,r.height)/2;
    const value=getComputedStyle(card).borderTopLeftRadius;
    const n=parseFloat(value);
    if(!Number.isFinite(n))return 8;
    return Math.min(Math.min(r.width,r.height)/2,value.endsWith('%')?n*Math.min(r.width,r.height)/100:n);
  }
  function chooseLayer(card){
    // Native top-layer dialogs must contain the shared overlay themselves.
    const host=card.closest('dialog[open]')||document.body;
    if(root.parentElement!==host)host.append(root);
    // Find the highest ancestor stacking level (boot, dialogs, menus, PWA).
    // This is read only when the target changes.
    let z=145;
    for(let a=card;a&&a!==host;a=a.parentElement){
      const n=Number(getComputedStyle(a).zIndex);
      if(Number.isFinite(n))z=Math.max(z,n+1);
    }
    root.style.zIndex=String(z);
  }
  function applyPreference(value){
    clear();enabled=value;
    document.documentElement.classList.toggle('psn-hover-light',enabled);
    if(toggle)toggle.checked=enabled;
  }
  function syncPreference(){
    let value=true;
    try{value=loadState(preferenceKey)!=='0';}catch(e){}
    applyPreference(value);
  }
  function clear(){
    stopLine();
    document.removeEventListener('pointermove',trackPointer,true);
    if(followId){cancelAnimationFrame(followId);followId=0;}
    if(current){current.classList.remove('psn-hover-light-game-line','psn-hover-light-surface','psn-hover-light-control');current.style.removeProperty('--psn-hover-light-game-line');}
    game=false;control=false;tint=null;lastBox='';
    if(anim){anim.cancel();anim=null;}
    if(motion){motion.cancel();motion=null;}
    if(glint){glint.cancel();glint=null;}
    if(glintEnd){glintEnd.cancel();glintEnd=null;}
    if(tail){tail.cancel();tail=null;}
    reflection.style.display='none';reflectionEnd.style.display='none';arrival.style.display='none';
    if(observer){observer.disconnect();observer=null;}
    wave.style.display='none';root.removeAttribute('data-active');root.removeAttribute('data-control');current=null;
  }
  function position(card,following=false){
    const shape=control&&card.matches(".ps5-remember-toggle")?(card.querySelector(".ps5-remember-check")||card):card;
    const r=shape.getBoundingClientRect();
    if(r.width<8||r.height<8||r.bottom<=0||r.top>=innerHeight||r.right<=0||r.left>=innerWidth)return null;
    if(game){
      // Sample untransformed dimensions. The pseudo-element itself rides the
      // native 3D transform, so no bounding-rectangle animation tracker.
      prepareLine(card.offsetWidth||r.width,card.offsetHeight||r.height,radius);
      return r;
    }
    if(!following)radius=control?readRadius(shape,r):(parseFloat(getComputedStyle(card).borderTopLeftRadius)||8);
    // A circular control keeps fixed proportions; other pills share the
    // same finer scale without arbitrarily widening the gap on long labels.
    const round=control&&card.matches('.manage-btn-round');
    const short=Math.min(r.width,r.height);
    const gap=control?(round?short*.061:Math.min(3,short*.061)):1.75;
    const line=control?Math.max(1.5,Math.min(2.5,short*.041)):2.5,g=gap+line;
    lineMask.style.padding=line+'px';
    const key=[r.left,r.top,r.width,r.height,radius].map(v=>v.toFixed(2)).join('/');
    if(key!==lastBox){
      lastBox=key;
      const box=(el,x,y,w,h,rad)=>Object.assign(el.style,{left:x+'px',top:y+'px',width:w+'px',height:h+'px',borderRadius:rad+'px'});
      box(ring,r.left-g,r.top-g,r.width+g*2,r.height+g*2,radius+g);
      // The reflection reaches the outer focus rectangle, not just the
      // original control fill. Cards keep the already approved inner sweep.
      if(control)box(sweep,r.left-g,r.top-g,r.width+g*2,r.height+g*2,radius+g);
      else box(sweep,r.left,r.top,r.width,r.height,radius);
      prepareLine(r.width+g*2,r.height+g*2,radius+g);
    }
    if(following)return r;
    // The clipping boundaries are stationary while a card lifts.
    let l=0,t=0,b=innerHeight,q=innerWidth;
    for(let p=card.parentElement;p&&p!==document.body;p=p.parentElement){
      const s=getComputedStyle(p);const ox=/auto|scroll|hidden|clip/.test(s.overflowX),oy=/auto|scroll|hidden|clip/.test(s.overflowY);
      if(!ox&&!oy)continue;
      const v=p.getBoundingClientRect();
      if(ox){l=Math.max(l,v.left);q=Math.min(q,v.right);}
      if(oy){t=Math.max(t,v.top);b=Math.min(b,v.bottom);}
    }
    root.style.clipPath='inset('+Math.max(0,t)+'px '+Math.max(0,innerWidth-q)+'px '+Math.max(0,innerHeight-b)+'px '+Math.max(0,l)+'px)';
    return r;
  }
  function followLift(card){
    if(game||reduce.matches)return;
    followUntil=performance.now()+480;
    if(followId)return;
    function frame(now){
      followId=0;
      if(current!==card||!card.isConnected)return;
      if(!position(card,true)){clear();return;}
      if(now<followUntil)followId=requestAnimationFrame(frame);
    }
    followId=requestAnimationFrame(frame);
  }
  // Blend the existing card's accent with the pearlescent base. This is a
  // small tint, not a replacement of the multi-colour lighting.
  function cardTint(card){
    const has=c=>card.classList.contains(c);
    if(card.id==='support-project-setting'||has('support-project-donate')||card.id==='btn-support-donate')return [245,195,91];
    if(card.id==='delete-account-setting'||has('settings-danger-item')||has('ps5-pill-danger')||has('btn-danger'))return [255,78,92];
    if(has('is-playing'))return [0,200,255];
    if(has('is-favorited')||has('rank-gold-glow'))return [255,204,0];
    if(has('is-wishlisted'))return [255,75,162];
    if(has('is-installed-on-ps3'))return [76,175,80];
    if(has('rank-silver-glow'))return [215,221,232];
    if(has('rank-bronze-glow'))return [205,127,50];
    // Reuse the existing trophy/reaction RGB accents rather than replacing their status.
    const cs=getComputedStyle(card);
    const raw=cs.getPropertyValue('--trophy-rgb').trim()||cs.getPropertyValue('--psn-social-reaction-rgb').trim();
    if(raw){
      const rgb=raw.split(/[\s,]+/).map(Number);
      if(rgb.length===3&&rgb.every(v=>Number.isFinite(v)&&v>=0&&v<=255))return rgb;
    }
    if(has('promo-card-blue')||has('promo-card-dark'))return [44,159,255];
    if(has('promo-card-red'))return [255,77,77];
    if(has('promo-card-green'))return [74,211,115];
    if(has('promo-card-purple'))return [172,110,244];
    if(has('promo-card-magenta'))return [243,106,201];
    if(has('promo-card-orange'))return [255,171,75];
    return null;
  }
  // Build perimetral sample locations once per card geometry. Unlike a
  // rotating highlight, each sample has its own changing colour and alpha.
  // Project equal-distance rectangular perimeter points to angular stops so
  // the light does not bunch up on the ends of a wide Settings row.
  const palette=[[175,239,247],[183,216,254],[220,216,251],[237,190,225],[250,216,200]];
  function prepareLine(w,h,rad){
    const key=w.toFixed(1)+'x'+h.toFixed(1)+'/'+rad.toFixed(1);
    if(lineSize===key)return;
    lineSize=key;
    const a=w/2,b=h/2;
    const nx=Math.max(12,Math.min(36,Math.round(w/32))),ny=Math.max(5,Math.min(18,Math.round(h/24)));
    const points=[];
    function add(x,y){
      let angle=Math.atan2(x,-y)*180/Math.PI;
      if(angle<0)angle+=360;
      points.push({x:x/a,y:y/b,angle});
    }
    function edge(x0,y0,x1,y1,n){
      for(let j=0;j<n;j++){const q=j/n;add(x0+(x1-x0)*q,y0+(y1-y0)*q);}
    }
    edge(0,-b,a,-b,Math.ceil(nx/2));edge(a,-b,a,b,ny);
    edge(a,b,-a,b,nx);edge(-a,b,-a,-b,ny);
    edge(-a,-b,0,-b,Math.ceil(nx/2));
    linePoints=points;
  }
  // Independent deterministic value-noise field (no firmware texture).
  // Fine-scale variation means the bright patches evolve rather than rotate.
  function gridValue(i,j,n,seed){
    i=((i%n)+n)%n;j=((j%n)+n)%n;
    let h=Math.imul(i+seed,0x45d9f3b)^Math.imul(j+seed*3,0x27d4eb2d);
    h=Math.imul(h^(h>>>16),0x7feb352d);h=Math.imul(h^(h>>>15),0x846ca68b);
    return ((h^(h>>>16))>>>0)/4294967295;
  }
  const smoothStep=x=>x*x*(3-2*x);
  function field(x,y,n,seed){
    const xx=x*n,yy=y*n,i=Math.floor(xx),j=Math.floor(yy),u=smoothStep(xx-i),v=smoothStep(yy-j);
    const a=gridValue(i,j,n,seed),b=gridValue(i+1,j,n,seed),c=gridValue(i,j+1,n,seed),d=gridValue(i+1,j+1,n,seed);
    return (a+(b-a)*u)*(1-v)+(c+(d-c)*u)*v;
  }
  function lamp(p,t){
    const x=.5+.11*p.x+.5*Math.sin(t*.25);
    const y=.5+.11*p.y+.5*Math.cos(t*.25);
    const n=Math.max(0,Math.min(1,.5+(field(x,y,7,19)-.5)*1.38+(field(x,y,13,43)-.5)*.43));
    const intensity=Math.pow(n,1.35);
    const shade=Math.min(palette.length-1,Math.max(0,intensity*(palette.length-1)));
    const j=Math.floor(shade),k=Math.min(palette.length-1,j+1),f=shade-j;
    const rgb=palette[j].map((c,i)=>{const pearl=c+(palette[k][i]-c)*f;return Math.round(tint?pearl*.72+tint[i]*.28:pearl);});
    return 'rgba('+rgb.join(',')+','+(.085+.915*Math.pow(intensity,.89)).toFixed(3)+')';
  }
  function paintLine(seconds){
    if(!linePoints.length)return;
    const stops=linePoints.map(p=>lamp(p,seconds)+' '+p.angle.toFixed(3)+'deg');
    stops.push(lamp(linePoints[0],seconds)+' 360deg');
    const gradient='conic-gradient(from 0deg,'+stops.join(',')+')';
    if(game&&current)current.style.setProperty('--psn-hover-light-game-line',gradient);
    else lineMask.style.setProperty('--psn-hover-light-line',gradient);
  }
  function stopLine(){
    if(lineTimer){clearInterval(lineTimer);lineTimer=0;}
  }
  function startLine(){
    stopLine();
    if(reduce.matches){paintLine(0);return;}
    lineStart=performance.now();
    paintLine(lineStart/1000);
    // Only one 20 FPS timer while a supported card is hovered. No layout
    // measurements on ticks, no canvas/firmware shaders, no work at idle.
    lineTimer=setInterval(()=>{
      if(!eligible(current,control)||document.hidden){clear();return;}
      paintLine(performance.now()/1000);
    },50);
  }
  function entry(r,point,previous){
    if(point){
      const edges=[['left',Math.abs(point.x-r.left)],['right',Math.abs(point.x-r.right)],['top',Math.abs(point.y-r.top)],['bottom',Math.abs(point.y-r.bottom)]];
      return edges.reduce((a,b)=>a[1]<b[1]?a:b)[0];
    }
    if(previous){
      const dx=r.left+r.width/2-(previous.left+previous.width/2),dy=r.top+r.height/2-(previous.top+previous.height/2);
      if(Math.abs(dx)>Math.abs(dy))return dx>0?'left':'right';
      return dy>0?'top':'bottom';
    }
    return 'left';
  }
  // A broad reflection passes across the card every five seconds.
  // WAAPI runs it only while active; no JS intervals or animation loop.
  function repeatReflection(){
    if(reduce.matches)return;
    if(glint)glint.cancel();
    if(glintEnd)glintEnd.cancel();
    reflection.style.display='block';
    reflectionEnd.style.display='block';
    function pulse(el,peak){
      const frames=[{opacity:0,offset:0}];
      for(let i=0;i<=12;i++){
        const delta=(i-6)/12;
        const strength=Math.max(0,Math.cos(Math.PI*delta));
        frames.push({opacity:strength,offset:(peak+delta)/5});
      }
      frames.push({opacity:0,offset:1});
      return el.animate(frames,{duration:5000,iterations:Infinity,easing:'linear',fill:'both'});
    }
    glint=pulse(reflection,3.5);
    glintEnd=pulse(reflectionEnd,4.0);
  }
  function play(r,side){
    if(reduce.matches)return;
    if(anim)anim.cancel();
    if(motion)motion.cancel();
    if(tail)tail.cancel();
    const horiz=side==='left'||side==='right';
    const dir=side==='left'||side==='top'?-1:1;
    const x=horiz?dir*r.width:0,y=horiz?0:dir*r.height;
    const angle=side==='left'?90:side==='right'?270:side==='top'?180:0;
    const bow=Math.min(innerHeight*.026,horiz?r.width*.5:r.height*.5);
    const radii=k=>{
      const deep=(bow*k).toFixed(2)+'px',half=(50*k).toFixed(2)+'%';
      return ({left:'0 '+deep+' '+deep+' 0 / 0 '+half+' '+half+' 0',right:deep+' 0 0 '+deep+' / '+half+' 0 0 '+half,top:'0 0 '+half+' '+half+' / 0 0 '+deep+' '+deep,bottom:half+' '+half+' 0 0 / '+deep+' '+deep+' 0 0'})[side];
    };
    Object.assign(wave.style,{display:'block',left:'0',top:'0',width:'100%',height:'100%',
      background:'linear-gradient('+angle+'deg,transparent 30%,rgba(225,236,255,.07) 56%,rgba(245,246,255,.21) 81%,rgba(242,245,255,.19) 100%)'});
    const tr=k=>'translate3d('+x*k+'px,'+y*k+'px,0)';
    // Same 280 ms interval as the reference, fast start and gradual landing.
    // Geometry flattens as the front reaches the opposite edge.
    motion=wave.animate([{transform:tr(1)},{transform:tr(0)}],{duration:280,easing:'cubic-bezier(.25,.7,.3,1)',fill:'both'});
    anim=wave.animate([
      {borderRadius:radii(1),opacity:1,offset:0},
      {borderRadius:radii(.76),opacity:.94,offset:.25},
      {borderRadius:radii(.40),opacity:.78,offset:.45},
      {borderRadius:radii(.13),opacity:.44,offset:.70},
      {borderRadius:radii(0),opacity:0,offset:1}
    ],{duration:280,easing:'linear',fill:'both'});
    const a=anim;a.onfinish=()=>{if(anim===a){wave.style.display='none';anim=null;a.cancel();if(motion){motion.cancel();motion=null;}}};
    // Circular buttons and pills do not use the extra list-row arrival flash.
    if(control)return;
    // Short, decaying comet of soft light towards the far edge.
    Object.assign(arrival.style,{display:'block',left:horiz?'20%':'5%',top:horiz?'5%':'20%',
      width:horiz?'60%':'90%',height:horiz?'90%':'60%',borderRadius:'48%',
      background:'linear-gradient('+angle+'deg,transparent 14%,rgba(223,234,255,.045) 45%,rgba(244,245,255,.18) 83%,transparent 100%)'});
    const fc=k=>'translate3d('+x*k+'px,'+y*k+'px,0)';
    tail=arrival.animate([
      {transform:fc(.36),opacity:.82,offset:0},
      {transform:fc(-.08),opacity:.50,offset:.15},
      {transform:fc(-.21),opacity:.25,offset:.42},
      {transform:fc(-.30),opacity:0,offset:1}
    ],{duration:300,easing:'linear',fill:'both'});
    const t=tail;t.onfinish=()=>{if(tail===t){arrival.style.display='none';tail=null;t.cancel();}};
  }
  function activate(card,point=null,source='pointer'){
    if(!enabled||contrast.matches||!valid(card)){clear();return;}
    if(current===card)return;
    const prior=current?.getBoundingClientRect();
    clear();current=card;mode=source;game=card.matches(gameSelector);control=isControl(card);
    radius=parseFloat(getComputedStyle(card).borderTopLeftRadius)||8;
    tint=cardTint(card);
    chooseLayer(card);
    if(tint)root.style.setProperty('--psn-hover-light-surface-tone','rgba('+tint.join(',')+',.25)');
    else root.style.removeProperty('--psn-hover-light-surface-tone');
    // Apply the temporary class before measuring: the login gear intentionally
    // does not grow on focus, and the native border is now suppressed.
    card.classList.add(game?'psn-hover-light-game-line':control?'psn-hover-light-control':'psn-hover-light-surface');
    const r=position(card);if(!r){clear();return;}
    if(!game){
      // Keep the game-card border on its native transformed surface.

      if(control)root.setAttribute('data-control','');
      root.setAttribute('data-phase',String(phase^=1));
      root.setAttribute('data-active','');
      play(r,entry(r,point,prior));
      repeatReflection();
      followLift(card);
    }
    startLine();
    if(mode==='pointer')on(document,'pointermove',trackPointer,{capture:true,passive:true});
    if(typeof ResizeObserver!=='undefined'){observer=new ResizeObserver(()=>{if(current===card&&(!valid(card)||!position(card)))clear();});observer.observe(card);}
  }
  function pointer(e){
    if(!enabled||e.pointerType!=='mouse')return;
    lastPoint={x:e.clientX,y:e.clientY};
    const card=cardOf(e.target);
    if(!card&&current?.classList.contains('psn-hover-stable'))return;
    if(card!==current||mode!=='pointer'){if(card===current)clear();activate(card,lastPoint);}
  }
  on(document,'pointerover',pointer,{capture:true,passive:true});
  on(document,'pointerout',e=>{if(mode==='pointer'&&current&&current.contains(e.target)&&!current.contains(e.relatedTarget)&&!current.classList.contains('psn-hover-stable'))clear();},{capture:true,passive:true});
  function trackPointer(e){if(current&&mode==='pointer'&&!current.contains(e.target)&&!current.classList.contains('psn-hover-stable'))clear();}
  on(document,'focusin',e=>{if(enabled&&e.target.matches(':focus-visible,.psn-keyboard-focused'))activate(cardOf(e.target),null,'keyboard');},{capture:true});
  on(document,'focusout',e=>{if(mode==='keyboard'&&current&&!current.contains(e.relatedTarget))clear();},{capture:true});
  on(document,'scroll',clear,{capture:true,passive:true});
  on(window,'resize',clear,{passive:true});on(window,'blur',clear);on(window,'pagehide',clear);
  on(window,'psn-scroll-hover-start',clear);
  on(document,'visibilitychange',()=>{if(document.hidden)clear();});
  on(document,'pointerdown',clear,{capture:true,passive:true});
  on(document,'pointerup',e=>{
    if(enabled&&e.pointerType==='mouse'){
      const point={x:e.clientX,y:e.clientY};
      const card=cardOf(e.target);
      if(card&&card.matches(':hover'))activate(card,point);
    }
  },{capture:true,passive:true});
  on(document,'keydown',e=>{if(e.key==='Escape')clear();},{capture:true});
  on(reduce,'change',clear);on(contrast,'change',clear);
  on(document,'close',clear,{capture:true});
  on(document,'pointercancel',clear,{capture:true,passive:true});
  on(window,'psn-main-interactivity-change',syncPreference);
  on(window,'storage',e=>{
    if(e.key===null||e.key==='psn_username'||e.key===getUserKey(preferenceKey))syncPreference();
  });
  if(toggle)on(toggle,'change',()=>{
    const next=toggle.checked;
    try{saveState(preferenceKey,next?'1':'0');}catch(e){}
    applyPreference(next);
    if(next) {if(typeof playUiSwitchOn==='function')playUiSwitchOn();}
    else if(typeof playUiSwitchOff==='function')playUiSwitchOff();
  });
  syncPreference();
})();
