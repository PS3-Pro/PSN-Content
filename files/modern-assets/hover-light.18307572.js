/* Universal Modern hover light. One active card; local per-profile preference. */
(()=>{
  'use strict';
  if(document.getElementById('psn-hover-light-fx'))return;
  // Semantic card surfaces, not arbitrary buttons or containers. The nearest
  // eligible surface owns the effect even when it is nested in another card.
  const gameSelector='.game-card,.psn-franchise-tile';
  // Explicit opt-in only. Navigation, avatar controls, badges, icon actions,
  // sidebar, search, reactions and Messages/Trophies keep their own CSS.
  const controlSelector=[
    '#manage-profiles-btn','#ps5-user-grid .user-profile-card','#ps5-boot-container .classic-site-switch','#name-input-overlay .ps5-avatar-arrow','.ps5-pill-btn','.site-disclaimer-btn',
    '.settings-account-action-btn','.action-btn.confirm','.action-btn.cancel',
    '.btn-confirm-crop','.game-report-footer-btn','.console-custom-apply'
  ].join(',');
  const cardSelector=[
    gameSelector,'#view-settings .setting-item',
    '.promo-card,.promo-card-dark,.promo-card-blue,.promo-card-purple,.promo-card-red,.promo-card-green,.promo-card-orange,.promo-card-magenta',
    '.recently-visited-discover-card,.recently-visited-guides-card,.recently-visited-videos-card,#license-pack-card',
    // Actual content cards and list rows, never standalone avatar/icon controls.
    // Full rectangular choices inside dialogs; not individual avatar images,
    // colour swatches, tabs, or the tiny controls embedded in these cards.
    '.psn-frame-option,.profile-card-style-option,.custom-avatar-upload-btn,.direct-new-message-person,.license-pack-catalog-row',
    '.download-item,.trophy-card,.game-trophy-card,.game-trophy-summary,.reward-card,.player-stat-box',
    '.online-user-item,.friend-activity-item,.user-notification-item,.play-together-social-item,.gallery-tile,.yt-video-card',
    '.console-system-info-stat,.console-dash-card,.console-system-information-card,.ps3-queue-item,.artemis-cheat-row',
    '.admin-hero-card,.admin-card,.admin-subpanel,.admin-control-box,.admin-country-row,.admin-stat,.admin-user-row,.admin-report-item,.admin-content-report-item,.admin-content-block-item,.admin-metadata-item,.admin-metadata-suggestion,.admin-session-inspector-item',
    '.psn-social-card,.psn-social-preview-card,.link-preview-card,.psn-shared-content-card,.poll-container,.social-list-item[onclick]'
  ].join(',');
  const disabled='.haptic-not-supported,.setting-unavailable,.companion-pro-detected,[aria-disabled="true"],.store-item-unavailable,.store-download-unavailable,.profile-list-item-unavailable,.category-remove-effect,.category-new-highlight,.explore-section.show-update-highlights .game-card.explore-card-new-since-update,.psn-sort-flip-incoming,.is-removing,.psn-social-composer,.psn-social-skeleton,.psn-social-preview-skeleton,.skeleton-card,.is-swiping *,.is-open.download-swipe-row *,.is-open.notification-swipe-row *,.is-open.friend-activity-swipe-row *,[inert] *';
  const preferenceKey='psn_enhanced_card_hover_v1';
  const devicePreferenceKey='psn_enhanced_ux_device_v1';
  const loginProfile=card=>!!card?.matches('#ps5-user-grid .user-profile-card');
  let loginIndicator=null, loginLast=null, loginIndicatorTarget=null, idleFrame=0;
  const toggle=document.getElementById('enhanced-card-hover-toggle');
  let enabled=true;
  const root=document.createElement('div');
  root.id='psn-hover-light-fx';root.setAttribute('aria-hidden','true');root.setAttribute('data-psn-transient-visual','1');
  root.innerHTML='<div id="psn-hover-light-sweep"><div id="psn-hover-light-reflection"></div><div id="psn-hover-light-reflection-end"></div><div id="psn-hover-light-wave"></div><div id="psn-hover-light-arrival"></div></div><div id="psn-hover-light-ring"><div id="psn-hover-light-ring-mask"></div></div>';
  document.body.append(root);
  const ring=root.querySelector('#psn-hover-light-ring'), sweep=root.querySelector('#psn-hover-light-sweep'), wave=root.querySelector('#psn-hover-light-wave');
  const lineMask=root.querySelector('#psn-hover-light-ring-mask');
  const reflection=root.querySelector('#psn-hover-light-reflection'),reflectionEnd=root.querySelector('#psn-hover-light-reflection-end'),arrival=root.querySelector('#psn-hover-light-arrival');
  const reduce=matchMedia('(prefers-reduced-motion: reduce)');
  const contrast=matchMedia('(forced-colors: active)');
  let current=null,anim=null,motion=null,glint=null,glintEnd=null,tail=null,mode='pointer',lastPoint=null,observer=null,phase=0;
  let lifeObserver=null,lifetime=null,resumeFrame=0,pendingResume=null;
  const managedOpenScopes=new WeakMap();
  let lineTimer=0,linePoints=[],lineSize='',lastGradient='',glintIntensity=null;
  let localGameWidth=0,localGameHeight=0,localLoginWidth=0,localLoginHeight=0;
  const lineCache=new Map();
  const reflectionSamples=Array.from({length:13},(_,i)=>{const q=i/12,shift=(-6+12*q).toFixed(2)+'%';return {q,strength:Math.sin(Math.PI*q)**2,transform:'translate3d('+shift+','+shift+',0)'};});
  let traveler=null,travelMask=null,travelAnimation=null,travelStart=null,travelEnd=null,travelTarget=null;
  let promo=false,game=false,control=false,tint=null,followId=0,followUntil=0,radius=8,lastBox='',keyboardInset=0;
  const on=(target,event,fn,opts={})=>target.addEventListener(event,fn,opts);
  const isControl=(card,source=mode)=>!card.matches(cardSelector)&&(card.matches(controlSelector)||source==='keyboard');
  // Header chrome and DNS controls retain their original native hover/focus.
  // Match descendants too, so nested action buttons cannot opt them back in.
  const classicChrome='.global-main-header,.top-nav,.pwa-controls-wrapper,.revived-network-row,.revived-dns-actions';
  const usesClassicChrome=node=>node instanceof Element&&!!node.closest(classicChrome);
  const hoverSelector=cardSelector+','+controlSelector;
  const cardOf=node=>{
    if(!(node instanceof Element)||usesClassicChrome(node))return null;
    const card=node.closest(hoverSelector);
    return card&&node.closest(scopeSelector)===card.closest(scopeSelector)?card:null;
  };
  // The pointer remains opt-in; real keyboard targets may be any navigable
  // control, including sidebar items and fields that don't get mouse effects.
  const keyboardCard=node=>node instanceof Element?(node.matches('#background-music-volume,#sound-effects-volume')?(node.closest('.setting-item')||node):node):null;
  const focusShape=card=>card.matches('.ps5-remember-toggle')?(card.querySelector('.ps5-remember-check')||card):card;
  const scopeSelector='.sys-modal-overlay,.modal-overlay,.ps5-overlay-screen,.site-disclaimer-overlay,dialog,[role="dialog"],.view-section,.direct-group-member-picker,.reaction-picker,.seen-by-popover,.ps3-console-popover,.profile-dropdown-menu,.fm-context-menu,.direct-picker,.admin-broadcast-popover,#psn-image-modal';
  const exitSelector='[hidden],[inert],[aria-hidden="true"],.closing,.is-closing,.psn-profile-avatar-motion-closing,.psn-image-closing,.psn-card-morph-closing,.psn-logout-circle-closing';
  const openMarkers=['show','is-visible','is-open','open'];
  // Only track presentation attributes on the active element and its ancestor
  // chain. Never observe the entire catalog subtree or sample layout on ticks.
  function inlinePresentation(node){
    const s=node.style;
    return [s.display,s.visibility,s.opacity,s.pointerEvents,s.contentVisibility].join('|');
  }
  function captureLifetime(card){
    const chain=[];
    for(let node=card;node&&node!==document.documentElement;node=node.parentElement){
      if(node.matches(scopeSelector)){
        const marker=openMarkers.find(c=>node.classList.contains(c));
        if(marker)managedOpenScopes.set(node,marker);
      }
      chain.push({node,parent:node.parentElement,inline:inlinePresentation(node),opacity:node.style.opacity});
      if(node===document.body)break;
    }
    return chain;
  }
  const inlineFaded=node=>node.style.opacity!==''&&Number(node.style.opacity)===0;
  const newlyFaded=entry=>inlineFaded(entry.node)&&!(entry.opacity!==''&&Number(entry.opacity)===0);
  function openChain(card){
    for(let node=card;node&&node!==document.body;node=node.parentElement){
      const marker=managedOpenScopes.get(node),style=node.style;
      if(marker&&!node.classList.contains(marker))return false;
      // Inline exit states take effect logically at once, even while the
      // computed opacity is still interpolating down from one.
      if(style.display==='none'||style.visibility==='hidden')return false;
      if(node.matches(scopeSelector)&&(style.pointerEvents==='none'||inlineFaded(node)))return false;
    }
    return true;
  }
  function visibleSurface(card,source=mode){
    if(!card||!openChain(card))return false;
    // The idle login ring is mounted INSIDE the avatar. Its opacity already
    // follows both the screen crossfade and the staggered slideUp animation.
    // At the first frame opacity can be zero; unlike a detached modal ring
    // it is safe to arm it before that fade starts.
    const ignoreOpacity=source==='idle'&&loginProfile(card);
    const entering=ignoreOpacity&&card.closest('.boot-intro-transitioning,.auth-returning');
    if(card.checkVisibility&&!card.checkVisibility({checkOpacity:!ignoreOpacity,checkVisibilityCSS:true,opacityProperty:!ignoreOpacity,visibilityProperty:true}))return false;
    const style=getComputedStyle(card);
    if(style.visibility==='hidden'||style.visibility==='collapse'||(style.pointerEvents==='none'&&!entering))return false;
    // Older engines do not expose checkVisibility; opacity is inherited as
    // a compositing effect, so a visible rect alone is not sufficient.
    if(!card.checkVisibility){
      for(let node=card;node&&node!==document.body;node=node.parentElement){
        const s=getComputedStyle(node);
        if(s.display==='none'||(!ignoreOpacity&&Number(s.opacity||1)===0))return false;
      }
    }
    return card.getClientRects().length>0;
  }
  function cancelResume(){
    if(resumeFrame)cancelAnimationFrame(resumeFrame);
    resumeFrame=0;pendingResume=null;
  }
  let gameHandoff=0;
  function discardTarget(){
    const target=current;
    clear();
    if(target?.classList.contains('psn-hover-stable')){
      if(typeof window.clearPsnStableHover==='function')window.clearPsnStableHover(target);
      else target.classList.remove('psn-hover-stable');
    }
  }
  function watchLifetime(card){
    if(typeof MutationObserver==='undefined')return;
    lifetime=captureLifetime(card);
    lifeObserver ||= new MutationObserver(records=>{
      const target=current,chain=lifetime;
      if(!target||!chain)return;
      if(!target.isConnected||chain.some(e=>e.node.parentElement!==e.parent)){discardTarget();return;}
      let changed=false;
      for(const m of records){
        if(m.type==='childList'){
          // Sibling updates (including the shared overlay) don't invalidate
          // the active card. Moving/removing any tracked ancestor does.
          if(!m.removedNodes.length)continue;
          for(const n of m.removedNodes){if(chain.some(e=>n===e.node)){changed=true;break;}}
          if(changed)break;
          continue;
        }
        if(m.attributeName==='class'&&!managedOpenScopes.has(m.target)&&m.target.matches(scopeSelector)){
          const marker=openMarkers.find(c=>m.target.classList.contains(c));
          if(marker)managedOpenScopes.set(m.target,marker);
        }
        if(m.attributeName==='style'){
          const entry=chain.find(e=>e.node===m.target);
          const value=inlinePresentation(m.target);
          if(!entry||entry.inline===value)continue;
          if(newlyFaded(entry)){discardTarget();return;}
          entry.inline=value;entry.opacity=m.target.style.opacity;
        }
        changed=true;
      }
      if(!changed)return;
      // 'show' disappears at the START of a close animation, while the
      // element still has dimensions. Discard before the next paint.
      if(!valid(target,mode)){discardTarget();return;}
    });
    for(const {node} of lifetime){
      const attributes=['class','hidden','inert','aria-hidden','aria-disabled','disabled','open'];
      // The game ring is local and already follows native opacity/transform;
      // its per-tick gradient property must not feed the lifecycle observer.
      if(!(node===card&&(game||loginProfile(card))))attributes.push('style');
      lifeObserver.observe(node,{attributes:true,attributeFilter:attributes,childList:true});
    }
  }
  // Shared system modal close path, also cancels a pending post-release hover.
  window.psnClearEnhancedHoverWithin=scope=>{
    if(!scope)return;
    if(current&&scope.contains(current))discardTarget();
    else if(pendingResume&&scope.contains(pendingResume.card))cancelResume();
  };
  function eligible(card,knownControl,source=mode){
    if(!card?.isConnected||usesClassicChrome(card)||card.closest(exitSelector))return false;
    if(source==='pointer'&&(window.isPsnKeyboardInputActive?.()||card?.closest('.psn-scroll-hover-lock')))return false;
    if(loginProfile(card)&&(document.body.classList.contains('psn-home-interactive')||card.matches('.logging-in,.fade-out,.psn-login-user-removing,.edit-mode *')||card.closest('.boot-intro-pending,.user-icons-prepare,.auth-hidden,.auth-return-prep,.psn-boot-released,.psn-login-revealing,.psn-login-reveal-open')))return false;
    if(card.matches(disabled)||card.matches(':disabled,[aria-disabled="true"]'))return false;
    if(card.matches('.psn-franchise-tile')&&card.classList.contains('is-new'))return false;
    if(knownControl??isControl(card,source)){
      if(card.closest('.setting-unavailable,.haptic-not-supported,.companion-pro-detected,[aria-disabled="true"],[inert],.is-removing'))return false;
      if(card.matches('.switch,.admin-mini-toggle')&&!card.querySelector('input:not(:disabled)'))return false;
    }
    return true;
  }
  const valid=(card,source=mode)=>eligible(card,undefined,source)&&visibleSurface(card,source);
  function readRadius(card,r){
    if(card.matches('.switch,.admin-mini-toggle'))return Math.min(r.width,r.height)/2;
    const value=getComputedStyle(card).borderTopLeftRadius;
    const n=parseFloat(value);
    if(!Number.isFinite(n))return 8;
    return Math.min(Math.min(r.width,r.height)/2,value.endsWith('%')?n*Math.min(r.width,r.height)/100:n);
  }
  function includeLayer(layer,style){
    const n=Number(style.zIndex);
    if(Number.isFinite(n))layer.z=Math.max(layer.z,n+1);
  }
  function readLayer(card,style,withClip){
    // Native dialogs host their own overlay. Clip ancestors can extend
    // beyond that host, whereas the stacking calculation stops there.
    const host=card.closest('dialog[open]')||document.body;
    const layer={host,z:145};
    if(card!==host)includeLayer(layer,style);
    if(withClip)layer.clip=readClip(card,layer);
    else if(card!==host)for(let a=card.parentElement;a&&a!==host;a=a.parentElement){
      includeLayer(layer,getComputedStyle(a));
    }
    return layer;
  }
  function mountLayer({host,z}){
    if(root.parentElement!==host)host.append(root);
    root.style.zIndex=String(z);
  }
  function applyPreference(value){
    clear();enabled=value&&!window.psnLabOff?.("enhanced");
    document.documentElement.classList.toggle('psn-hover-light',enabled&&!contrast.matches);
    if(toggle)toggle.checked=value;
  }
  function syncPreference(){
    let value=true;
    try{
      const user=localStorage.getItem('psn_username')||localStorage.getItem('psn_last_login_user');
      const stored=user?localStorage.getItem(user+'_'+preferenceKey):null;
      value=(stored??localStorage.getItem(devicePreferenceKey)??localStorage.getItem(preferenceKey))!=='0';
    }catch(e){}
    applyPreference(value);
    refreshLoginIndicator();
  }
  function setLoginIndicator(card){
    if(!loginIndicator?.isConnected)return;
    if(card===loginIndicatorTarget)return;
    loginIndicatorTarget=card;
    const raw=card?.dataset.loginTheme||'#0070cc';
    const hex=/^#[0-9a-f]{6}$/i.test(raw)?raw:'#0070cc';
    loginIndicator.style.setProperty('--psn-login-pad-color',hex);
    loginIndicator.classList.toggle('psn-login-pad-rgb',raw==='rgb');

  }
  function refreshLoginIndicator(){
    loginIndicator=document.getElementById('ps5-controller-indicator');
    loginLast=document.querySelector('#ps5-user-grid .psn-login-last-user');
    loginIndicatorTarget=undefined;
    if(enabled){setLoginIndicator(loginLast);scheduleIdle();}
  }
  function scheduleIdle(){
    if(current||idleFrame||window.isPsnKeyboardInputActive?.()||!enabled||contrast.matches||document.hidden||!loginLast||!eligible(loginLast,undefined,'idle'))return;
    idleFrame=requestAnimationFrame(()=>{
      idleFrame=0;
      if(current||window.isPsnKeyboardInputActive?.()||!enabled||contrast.matches||document.hidden||!loginLast?.isConnected)return;
      const screen=loginLast.closest('#user-select-screen');
      if(!screen||getComputedStyle(screen).visibility==='hidden'||!screen.getClientRects().length)return;
      activate(loginLast,null,'idle');
    });
  }
  function travelHost(card){return card.closest('dialog[open]')||document.body;}
  function travelScope(card){return card.closest('.sys-modal-overlay,.modal-overlay,[role="dialog"]')||travelHost(card);}
  function travelBox(card,r){
    if(!r||!card)return null;
    let x,y,w,h,rad,line;
    if(game||promo){
      // position() has just sampled the untransformed game box. Promo
      // surfaces use client sizes there, so still read their border box here.
      const scale=game?Math.min(r.width/localGameWidth,r.height/localGameHeight):
        Math.min(r.width/(card.offsetWidth||r.width),r.height/(card.offsetHeight||r.height));
      x=r.left;y=r.top;w=r.width;h=r.height;rad=radius*scale;line=(promo?1.75:1.5)*scale;
      if(promo&&card.matches('.psn-social-card')){const gap=3*scale;x-=gap;y-=gap;w+=2*gap;h+=2*gap;rad+=gap;}
    }else if(loginProfile(card)&&root.hasAttribute('data-login-local')){
      const sx=r.width/localLoginWidth,sy=r.height/localLoginHeight;
      x=r.left+parseFloat(ring.style.left)*sx;y=r.top+parseFloat(ring.style.top)*sy;
      w=parseFloat(ring.style.width)*sx;h=parseFloat(ring.style.height)*sy;
      rad=Math.min(w,h)/2;line=parseFloat(lineMask.style.padding)*Math.min(sx,sy);
    }else{
      x=fixedBox?.x??parseFloat(ring.style.left);y=fixedBox?.y??parseFloat(ring.style.top);w=parseFloat(ring.style.width);h=parseFloat(ring.style.height);
      rad=parseFloat(ring.style.borderRadius);line=parseFloat(lineMask.style.padding);
    }
    if(![x,y,w,h,rad,line].every(Number.isFinite)||w<4||h<4)return null;
    return {x,y,w,h,rad:Math.min(rad,w/2,h/2),line,host:travelHost(card),scope:travelScope(card),clip:root.style.clipPath||'none'};
  }
  function travelVisible(box){
    if(!box||box.x<0||box.y<0||box.x+box.w>innerWidth||box.y+box.h>innerHeight)return false;
    const inset=box.clip.match(/^inset\(([-.\d]+(?:px)?(?: [-.\d]+(?:px)?){0,3})\)$/);
    if(!inset)return true;
    const v=inset[1].split(' ').map(parseFloat);
    const [top,right,bottom,left]=[v[0],v[1]??v[0],v[2]??v[0],v[3]??v[1]??v[0]];
    return box.x>=left-.5&&box.y>=top-.5&&box.x+box.w<=innerWidth-right+.5&&box.y+box.h<=innerHeight-bottom+.5;
  }
  function readTravelOrigin(card){
    if(!enabled||reduce.matches||mode!=='keyboard'||current!==card||!root.hasAttribute('data-active'))return null;
    if(travelAnimation&&travelTarget===card){
      // A rapid new direction begins at the actual interpolated position.
      const r=travelMask.getBoundingClientRect(),style=getComputedStyle(travelMask);
      return {...travelEnd,x:r.left,y:r.top,w:r.width,h:r.height,rad:parseFloat(style.borderTopLeftRadius)||0,line:parseFloat(style.paddingTop)||1.5,clip:traveler.style.clipPath||'none'};
    }
    return travelBox(card,position(card,true));
  }
  window.psnReadEnhancedFocusOrigin=readTravelOrigin;
  function setLineGradient(gradient){
    if(game&&current)current.style.setProperty('--psn-hover-light-game-line',gradient);
    else lineMask.style.setProperty('--psn-hover-light-line',gradient);
  }
  function endTravel(arrived=false){
    if(!travelAnimation)return;
    const a=travelAnimation;travelAnimation=null;a.onfinish=null;a.oncancel=null;a.cancel();
    traveler.removeAttribute('data-active');
    if(travelTarget)travelTarget.classList.remove('psn-hover-light-travel-arriving');
    root.removeAttribute('data-travel-arriving');
    if(arrived&&travelTarget===current){setLineGradient(lastGradient);root.setAttribute('data-travel-settled','');}
    travelStart=travelEnd=travelTarget=null;
  }
  function travelKeyframe(b){
    return {transform:'translate3d('+b.x+'px,'+b.y+'px,0)',width:b.w+'px',height:b.h+'px',borderRadius:b.rad+'px',padding:b.line+'px'};
  }
  function beginTravel(card,from,to,repeat){
    if(reduce.matches||!from||!to||from.host!==to.host||from.scope!==to.scope||!travelVisible(from)||!travelVisible(to))return;
    if(Math.abs(from.x-to.x)+Math.abs(from.y-to.y)+Math.abs(from.w-to.w)+Math.abs(from.h-to.h)<1)return;
    if(!traveler){
      traveler=document.createElement('div');traveler.id='psn-hover-light-traveler';
      traveler.setAttribute('aria-hidden','true');traveler.setAttribute('data-psn-transient-visual','1');
      travelMask=document.createElement('div');travelMask.className='psn-hover-light-traveler-mask';traveler.append(travelMask);
    }
    if(typeof travelMask.animate!=='function')return;
    let z=145;
    for(let a=card;a&&a!==to.host;a=a.parentElement){const n=Number(getComputedStyle(a).zIndex);if(Number.isFinite(n))z=Math.max(z,n+1);}
    if(traveler.parentElement!==to.host)to.host.append(traveler);
    traveler.style.zIndex=String(z);
    traveler.style.clipPath=from.clip===to.clip||to.clip.startsWith('path')?to.clip:from.clip.startsWith('path')?from.clip:'none';
    travelStart=from;travelEnd=to;travelTarget=card;
    // One contour on screen: suppress the destination until the same
    // travelling line has reached it; the sweep remains on the real card.
    travelMask.style.setProperty('--psn-hover-light-line',lastGradient);
    traveler.setAttribute('data-active','');
    root.setAttribute('data-travel-arriving','');
    card.classList.add('psn-hover-light-travel-arriving');
    const a=travelMask.animate([travelKeyframe(from),travelKeyframe(to)],{duration:repeat?125:220,easing:'cubic-bezier(.25,.7,.3,1)',fill:'both'});
    travelAnimation=a;
    a.onfinish=()=>{if(travelAnimation===a)endTravel(true);};
  }
  function retargetTravel(card,r){
    if(!travelAnimation)return;
    const next=travelBox(card,r);
    if(!travelVisible(next)){endTravel(true);return;}
    const b=travelEnd;
    if(['x','y','w','h','rad','line'].some(k=>Math.abs(b[k]-next[k])>.1)){
      travelEnd=next;
      travelAnimation.effect.setKeyframes([travelKeyframe(travelStart),travelKeyframe(next)]);
    }
  }
  function clear(reuse=false,nextTarget=null){
    // Only a synchronous replacement of a valid target owns the reuse flag.
    reuse=reuse===true;
    if(gameHandoff){cancelAnimationFrame(gameHandoff);gameHandoff=0;}
    cancelResume();
    if(lifeObserver)lifeObserver.disconnect();
    lifetime=null;
    endTravel(false);
    root.removeAttribute('data-travel-settled');
    if(idleFrame){cancelAnimationFrame(idleFrame);idleFrame=0;}
    if(!reuse){
      stopLine();
      showStroke(false);
    }
    lastGradient='';
    document.removeEventListener('pointermove',trackPointer,true);
    if(followId){cancelAnimationFrame(followId);followId=0;}
    if(loginProfile(current)&&(!reuse||!loginProfile(nextTarget)))setLoginIndicator(loginLast);
    if(current){current.classList.remove('psn-hover-light-game-line','psn-hover-light-surface','psn-hover-light-control','psn-login-idle-focus');current.style.removeProperty('--psn-hover-light-game-line');}
    if(fixedBox){
      ring.style.transform=sweep.style.transform='';
      fixedBox=null;
    }
    game=false;control=false;tint=null;lastBox='';lineSize='';keyboardInset=0;
    if(anim){anim.cancel();anim=null;}
    if(motion){motion.cancel();motion=null;}
    if(!reuse){
      if(glint){glint.cancel();glint=null;}
      if(glintEnd){glintEnd.cancel();glintEnd=null;}
      glintIntensity=null;
    }
    if(tail){tail.cancel();tail=null;}
    if(!reuse){reflection.style.display='none';reflectionEnd.style.display='none';}
    arrival.style.display='none';
    if(observer)observer.disconnect();
    wave.style.display='none';root.removeAttribute('data-active');root.removeAttribute('data-control');
    if(promo||root.hasAttribute('data-login-local')||root.hasAttribute('data-game-local')){
      promo=false;root.removeAttribute('data-promo-local');
      root.removeAttribute('data-login-local');root.removeAttribute('data-game-local');
      if(!reuse)document.body.append(root);
    }else if(!reuse&&root.parentElement!==document.body&&!root.parentElement?.matches('dialog[open]'))document.body.append(root);
    current=null;
  }
  // Compact list surfaces share their native edge. Standalone surfaces get
  // a small optical gap only: this never changes layout or hit geometry.
  const edgeFocusSelector='.psn-frame-option,.profile-card-style-option,.custom-avatar-upload-btn,.direct-new-message-person,.license-pack-catalog-row,#view-settings .setting-item,.download-item,.online-user-item,.friend-activity-item,.user-notification-item,.play-together-social-item,.ps3-queue-item,.artemis-cheat-row,.admin-country-row,.admin-user-row,.social-list-item[onclick]';
  function focusGap(card,w,h){
    const short=Math.min(w,h);
    if(loginProfile(card))return Math.min(2,Math.max(1,short*.018));
    if(card.matches(edgeFocusSelector))return 0;
    if(control)return Math.min(1.25,Math.max(.75,short*.022));
    return Math.min(1.25,Math.max(.75,short*.015));
  }
  let fixedBox=null;
  // A rounded hole in the light's clip, clamped to the visible area.
  function cutOut(el,l,t,q,b){
    const box=el.getBoundingClientRect();
    const half=Math.max(box.width,el.offsetWidth*1.1)/2+1;
    const cx=box.left+box.width/2,cy=box.top+box.height/2,points=[];
    for(let i=0;i<24;i++){
      const angle=i*Math.PI/12;
      points.push(Math.min(q,Math.max(l,cx+half*Math.cos(angle))).toFixed(1)+' '+Math.min(b,Math.max(t,cy+half*Math.sin(angle))).toFixed(1));
    }
    return 'M'+points.join('L')+'Z';
  }
  // #scroll-area is its own stacking context, so no z-index can put a sticky
  // toolbar, carousel arrow or chat jump button above this body-level light.
  function readClip(card,layer=null){
      // Sample clipping and stacking together when both are needed.
      let stacking=!!layer&&layer.host!==card;
      let l=0,t=0,b=innerHeight,q=innerWidth;
      for(let p=card.parentElement;p&&p!==document.body;p=p.parentElement){
        const s=getComputedStyle(p);
        if(stacking&&p===layer.host)stacking=false;
        if(stacking)includeLayer(layer,s);
        const ox=/auto|scroll|hidden|clip/.test(s.overflowX),oy=/auto|scroll|hidden|clip/.test(s.overflowY);
        if(!ox&&!oy)continue;
        const v=p.getBoundingClientRect();
        if(ox){l=Math.max(l,v.left);q=Math.min(q,v.right);}
        if(oy){t=Math.max(t,v.top);b=Math.min(b,v.bottom);}
      }
      const view=card.closest('.view-section');
      if(view)for(const bar of view.getElementsByClassName('browse-toolbar')){
        if(bar.contains(card)||!(bar.compareDocumentPosition(card)&Node.DOCUMENT_POSITION_FOLLOWING))continue;
        t=Math.max(t,bar.getBoundingClientRect().bottom);
      }
      const floating=[...(card.closest('.carousel-wrapper')?.getElementsByClassName('carousel-arrow-visible')||[])];
      if(card.closest('#subview-chat'))floating.push(...document.querySelectorAll('#btn-jump-bottom.chat-float-nav-visible,#btn-mention-jump.chat-float-nav-visible'));
      if(!floating.length)return 'inset('+Math.max(0,t)+'px '+Math.max(0,innerWidth-q)+'px '+Math.max(0,innerHeight-b)+'px '+Math.max(0,l)+'px)';
      l=Math.max(0,l);t=Math.max(0,t);q=Math.min(innerWidth,q);b=Math.min(innerHeight,b);
      return 'path(evenodd,"M'+l+' '+t+'L'+q+' '+t+'L'+q+' '+b+'L'+l+' '+b+'Z'+floating.map(el=>cutOut(el,l,t,q,b)).join('')+'")';
  }
  function position(card,following=false,sample=null){
    if(loginProfile(card)&&root.hasAttribute('data-login-local')){
      const host=root.parentElement;
      if(!host?.isConnected)return null;
      const w=sample?.w??host.offsetWidth,h=sample?.h??host.offsetHeight;
      if(w<8||h<8)return null;
      localLoginWidth=w;localLoginHeight=h;
      const r=sample?.r??host.getBoundingClientRect();
      const line=1.75, gap=focusGap(card,w,h), outset=gap+line;
      const key=[w,h,line,gap].join('/');
      if(key!==lastBox){
        lastBox=key;
        lineMask.style.padding=line+'px';
        Object.assign(ring.style,{left:-outset+'px',top:-outset+'px',width:w+outset*2+'px',height:h+outset*2+'px',borderRadius:'50%'});
        Object.assign(sweep.style,{left:'0px',top:'0px',width:w+'px',height:h+'px',borderRadius:'50%'});
        prepareLine(w+outset*2,h+outset*2,Math.min(w,h)/2+outset);
      }
      return r;
    }

    const shape=loginProfile(card)?(card.querySelector('.user-avatar-ps5')||card):focusShape(card);
    const r=sample?.r??shape.getBoundingClientRect();
    if(r.width<8||r.height<8||(mode!=='keyboard'&&(r.bottom<=0||r.top>=innerHeight||r.right<=0||r.left>=innerWidth)))return null;
    if(promo){
      const w=sample?.w??card.clientWidth,h=sample?.h??card.clientHeight;
      if(w<8||h<8)return null;
      if(lastBox!==w+'x'+h){
        lastBox=w+'x'+h;
        lineMask.style.padding='1.75px';
        // Posts retain their existing 3px external contour, but share the card's
        // transform tree instead of sampling its moving position every frame.
        if(card.matches('.psn-social-card')){
          Object.assign(ring.style,{left:'0px',top:'0px',width:'100%',height:'100%',borderRadius:(radius+3)+'px'});
          Object.assign(sweep.style,{left:'4px',top:'4px',width:'calc(100% - 8px)',height:'calc(100% - 8px)',borderRadius:radius+'px'});
          prepareLine(w+8,h+8,radius+3);
        }else{
          for(const el of [ring,sweep])Object.assign(el.style,{left:'0px',top:'0px',width:'100%',height:'100%',borderRadius:'inherit'});
          prepareLine(w,h,radius);
        }
      }
      return r;
    }
    if(game){
      // Sample untransformed dimensions. The pseudo-element itself rides the
      // native 3D transform, so no bounding-rectangle animation tracker.
      const w=(sample?.w??card.offsetWidth)||r.width,h=(sample?.h??card.offsetHeight)||r.height;
      localGameWidth=w;localGameHeight=h;
      prepareLine(w,h,radius);
      if(!following)Object.assign(sweep.style,{left:'0px',top:'0px',width:'100%',height:'100%',borderRadius:'inherit'});
      return r;
    }
    if(!following){
      radius=sample?sample.radius:control?readRadius(shape,r):(parseFloat(getComputedStyle(card).borderTopLeftRadius)||8);
      // Respect native inset focus on padded small controls and screenshots.
      // Measure the original focus offset, not padding added to the hit target.
      keyboardInset=mode==='keyboard'?(card.matches('#banner-indicators .indicator')?-3:Math.min(0,parseFloat(getComputedStyle(shape).outlineOffset)||0)):0;
    }
    // Compact rows keep an in-edge line. Other cards and controls have
    // a subtle external ring, with the reflection confined to the surface.
    const short=Math.min(r.width,r.height);
    const line=control?Math.max(1.5,Math.min(1.75,short*.041)):1.75;
    const gap=focusGap(card,r.width,r.height), outset=keyboardInset<0?Math.max(-short/2+line,keyboardInset+line):gap>0?gap+line:0;
    let clip;
    if(!following){
      clip=sample?.clip??readClip(card);
    }else if(mode==='keyboard'){
      clip=readClip(card);
    }
    // During lift/scroll, only the compositor offset changes. Preserve exact
    // viewport coordinates for keyboard travel and resample if size changes.
    if(fixedBox && fixedBox.w===r.width && fixedBox.h===r.height && fixedBox.rad===radius && fixedBox.pad===outset){
      const x=r.left-outset,y=r.top-outset;
      if(x!==fixedBox.x||y!==fixedBox.y){
        fixedBox.x=x;fixedBox.y=y;
        ring.style.transform=sweep.style.transform='translate3d('+(x-fixedBox.left)+'px,'+(y-fixedBox.top)+'px,0)';
      }
      if(clip)root.style.clipPath=clip;
      return r;
    }
    const key=[r.left,r.top,r.width,r.height,radius,outset].map(v=>v.toFixed(2)).join('/');
    if(key!==lastBox){
      lastBox=key;
      lineMask.style.padding=line+'px';
      const x=r.left-outset,y=r.top-outset;
      fixedBox={x,y,left:x,top:y,w:r.width,h:r.height,rad:radius,pad:outset};
      ring.style.transform=sweep.style.transform='';
      const box=(el,x,y,w,h,rad)=>Object.assign(el.style,{left:x+'px',top:y+'px',width:w+'px',height:h+'px',borderRadius:rad+'px'});
      box(ring,r.left-outset,r.top-outset,r.width+2*outset,r.height+2*outset,Math.max(0,radius+outset));
      if(keyboardInset<0)box(sweep,r.left-outset,r.top-outset,r.width+2*outset,r.height+2*outset,Math.max(0,radius+outset));
      else box(sweep,r.left,r.top,r.width,r.height,radius);
      prepareLine(r.width+2*outset,r.height+2*outset,Math.max(0,radius+outset));
    }
    if(clip)root.style.clipPath=clip;
    return r;
  }
  function followLift(card){
    if(reduce.matches||((game||promo||loginProfile(card))&&!travelAnimation))return;
    followUntil=performance.now()+480;
    if(followId)return;
    const started=performance.now();let prior=null,stable=0,nextAnimationCheck=0;
    function frame(now){
      followId=0;
      if(current!==card||!card.isConnected)return;
      const local=game||promo||loginProfile(card);
      if(local&&!travelAnimation)return;
      const r=position(card,true);
      if(!r){clear();return;}
      retargetTravel(card,r);
      if(!local&&!travelAnimation){
        if(prior&&Math.abs(prior.left-r.left)<.005&&Math.abs(prior.top-r.top)<.005&&Math.abs(prior.width-r.width)<.005&&Math.abs(prior.height-r.height)<.005)stable++;
        else stable=0;
        prior=r;
        if(stable>=4&&now-started>=80&&now>=nextAnimationCheck&&!window.psnVisualScrollBusy?.()){
          const shape=focusShape(card);
          if(typeof shape.getAnimations==='function'){
            // Do not stop on delayed or running geometry transitions. Paint-only
            // glow/colour animations don't require a position follower.
            nextAnimationCheck=now+80;
            const moves=a=>{
              if(a.playState!=='running'&&!a.pending)return false;
              const prop=a.transitionProperty;
              return !prop||/^(all|transform|translate|scale|rotate|width|height|top|left|right|bottom|margin|padding|inset|gap|flex|grid)/.test(prop);
            };
            let moving=false;
            for(let node=shape;node&&node!==document.body;node=node.parentElement){
              if(node.getAnimations?.().some(moves)){moving=true;break;}
            }
            if(!moving)return;
          }
        }
      }
      if(now<followUntil&&(!local||travelAnimation))followId=requestAnimationFrame(frame);
    }
    followId=requestAnimationFrame(frame);
  }
  // Blend the existing card's accent with the pearlescent base. This is a
  // small tint, not a replacement of the multi-colour lighting.
  function cardTint(card,style){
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
    const cs=style||getComputedStyle(card);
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
    const circular=control&&(current?.matches('#manage-profiles-btn')||loginProfile(current));
    const cacheKey=w+'x'+h+'/'+(circular?1:0);
    const cached=lineCache.get(cacheKey);
    if(cached){lineCache.delete(cacheKey);lineCache.set(cacheKey,cached);linePoints=cached;return;}
    function remember(points){
      linePoints=points;
      lineCache.set(cacheKey,points);
      if(lineCache.size>24)lineCache.delete(lineCache.keys().next().value);
    }
    const a=w/2,b=h/2;
    const nx=Math.max(12,Math.min(36,Math.round(w/32))),ny=Math.max(5,Math.min(18,Math.round(h/24)));
    const points=[];
    function add(x,y){
      let angle=Math.atan2(x,-y)*180/Math.PI;
      if(angle<0)angle+=360;
      const angleText=angle.toFixed(3);
      points.push({x:.11*(x/a),y:.11*(y/b),angle:angleText+'deg',stop:Number(angleText)/360});
    }
    function edge(x0,y0,x1,y1,n){
      for(let j=0;j<n;j++){const q=j/n;add(x0+(x1-x0)*q,y0+(y1-y0)*q);}
    }
    if(circular){
      for(let i=0;i<48;i++){const theta=i*Math.PI/24;add(a*Math.sin(theta),-b*Math.cos(theta));}
      remember(points);return;
    }
    edge(0,-b,a,-b,Math.ceil(nx/2));edge(a,-b,a,b,ny);
    edge(a,b,-a,b,nx);edge(-a,b,-a,-b,ny);
    edge(-a,-b,0,-b,Math.ceil(nx/2));
    remember(points);
  }
  // Independent deterministic value-noise field (no firmware texture).
  // Fine-scale variation means the bright patches evolve rather than rotate.
  function gridValue(i,j,n,seed){
    i=((i%n)+n)%n;j=((j%n)+n)%n;
    let h=Math.imul(i+seed,0x45d9f3b)^Math.imul(j+seed*3,0x27d4eb2d);
    h=Math.imul(h^(h>>>16),0x7feb352d);h=Math.imul(h^(h>>>15),0x846ca68b);
    return ((h^(h>>>16))>>>0)/4294967295;
  }
  // The hash is deterministic: calculate its two tiny wrapped grids once.
  function noiseGrid(n,seed){
    const grid=new Float64Array((n+1)*(n+1));
    for(let j=0;j<=n;j++)for(let i=0;i<=n;i++)grid[j*(n+1)+i]=gridValue(i,j,n,seed);
    return grid;
  }
  const grid7=noiseGrid(7,19),grid13=noiseGrid(13,43);
  const smoothStep=x=>x*x*(3-2*x);
  function field(x,y,n,grid){
    const xx=x*n,yy=y*n,i=Math.floor(xx),j=Math.floor(yy),u=smoothStep(xx-i),v=smoothStep(yy-j);
    // x/y are in [-.11,1.11]; one wrap handles the entire field.
    const ix=i<0?i+n:i>=n?i-n:i,jy=j<0?j+n:j>=n?j-n:j;
    const stride=n+1,ind=jy*stride+ix;
    const a=grid[ind],b=grid[ind+1],c=grid[ind+stride],d=grid[ind+stride+1];
    return (a+(b-a)*u)*(1-v)+(c+(d-c)*u)*v;
  }
  // Cache the exact CSS colors already emitted by the gradient. One slot
  // per displayed opacity, validated by RGB even when two tints alternate.
  const lineRgb=new Uint32Array(1001),lineColors=new Array(1001);
  function lamp(p,tx,ty){
    const x=.5+p.x+tx;
    const y=.5+p.y+ty;
    const n=Math.max(0,Math.min(1,.5+(field(x,y,7,grid7)-.5)*1.38+(field(x,y,13,grid13)-.5)*.43));
    const intensity=Math.pow(n,1.35);
    const shade=Math.min(palette.length-1,Math.max(0,intensity*(palette.length-1)));
    const j=Math.floor(shade),k=Math.min(palette.length-1,j+1),f=shade-j;
    const a=palette[j],b=palette[k];
    let r=a[0]+(b[0]-a[0])*f,g=a[1]+(b[1]-a[1])*f,bl=a[2]+(b[2]-a[2])*f;
    if(tint){r=r*.72+tint[0]*.28;g=g*.72+tint[1]*.28;bl=bl*.72+tint[2]*.28;}
    const red=Math.round(r),green=Math.round(g),blue=Math.round(bl);
    const rgb=(red<<16)|(green<<8)|blue;
    const alpha=.085+.915*Math.pow(intensity,.89),scaled=alpha*1000;
    const slot=Math.round(scaled);
    // Rounding near a half-thousandth can differ from toFixed on doubles.
    // Always use the original formatting there, without caching it.
    if(Math.abs(scaled-slot)>.499999999)
      return 'rgba('+red+','+green+','+blue+','+alpha.toFixed(3)+')';
    if(lineRgb[slot]===rgb&&lineColors[slot])return lineColors[slot];
    lineRgb[slot]=rgb;
    return lineColors[slot]='rgba('+red+','+green+','+blue+','+alpha.toFixed(3)+')';
  }
  // Reuse one transparent stroke for rectangular pointer surfaces. Leave
  // traveling focus, local avatars, game art and controls on their CSS path.
  let stroke=null,ctx=null,strokeFailed=false,strokeVisible=false;
  let strokeOutline=null,strokeOutlineKey='';
  function showStroke(on){
    if(strokeVisible===on)return;
    strokeVisible=on;
    stroke.style.display=on?'block':'none';
    lineMask.style.display=on?'none':'';
  }
  function drawStroke(tx,ty){
    if(!stroke){
      stroke=document.createElement('canvas');
      stroke.style.cssText='position:absolute;inset:0;width:100%;height:100%;pointer-events:none;display:none';
      ctx=stroke.getContext('2d');
      if(!ctx?.createConicGradient||!ctx.roundRect){strokeFailed=true;return false;}
      ring.append(stroke);
    }
    const w=parseFloat(ring.style.width),h=parseFloat(ring.style.height);
    const dpr=window.devicePixelRatio||1;
    const W=Math.round(w*dpr),H=Math.round(h*dpr);
    if(ctx.isContextLost?.()||!W||!H||W>4096||H>4096||W*H>2000000)return false;
    if(stroke.width!==W)stroke.width=W;
    if(stroke.height!==H)stroke.height=H;
    ctx.setTransform(W/w,0,0,H/h,0,0);
    const gradient=ctx.createConicGradient(-Math.PI/2,w/2,h/2);
    const first=lamp(linePoints[0],tx,ty);
    gradient.addColorStop(0,first);
    for(let i=1;i<linePoints.length;i++){
      const pt=linePoints[i];
      gradient.addColorStop(pt.stop,lamp(pt,tx,ty));
    }
    gradient.addColorStop(1,first);
    const r=Math.min(parseFloat(ring.style.borderRadius)||0,w/2,h/2);
    const l=parseFloat(lineMask.style.padding)||1.75;
    ctx.clearRect(0,0,w,h);
    ctx.fillStyle=gradient;
    // The outline only depends on the current CSS box and corner radius,
    // not on the evolving noise field. Path2D remains valid across ticks.
    if(typeof Path2D==='function'&&typeof Path2D.prototype.roundRect==='function'){
      const key=w+'x'+h+'/'+r+'/'+l;
      if(!strokeOutline||strokeOutlineKey!==key){
        const path=new Path2D();
        path.roundRect(0,0,w,h,r);
        path.roundRect(l,l,w-l*2,h-l*2,Math.max(0,r-l));
        strokeOutline=path;strokeOutlineKey=key;
      }
      ctx.fill(strokeOutline,'evenodd');
    }else{
      ctx.beginPath();
      ctx.roundRect(0,0,w,h,r);
      ctx.roundRect(l,l,w-l*2,h-l*2,Math.max(0,r-l));
      ctx.fill('evenodd');
    }
    showStroke(true);
    return true;
  }
  function paintLine(seconds){
    if(!linePoints.length)return;
    const tx=.5*Math.sin(seconds*.25),ty=.5*Math.cos(seconds*.25);
    if(!strokeFailed&&mode==='pointer'&&fixedBox&&!control&&!game&&!travelAnimation&&!reduce.matches&&!window.psnLabOff?.('line')){
      try{if(drawStroke(tx,ty))return;}catch{strokeFailed=true;}
    }
    showStroke(false);
    const first=lamp(linePoints[0],tx,ty);
    let gradient='conic-gradient(from 0deg,'+first+' '+linePoints[0].angle;
    for(let i=1;i<linePoints.length;i++){
      const p=linePoints[i];gradient+=','+lamp(p,tx,ty)+' '+p.angle;
    }
    gradient+=','+first+' 360deg)';
    if(gradient===lastGradient)return;
    lastGradient=gradient;
    if(travelAnimation)travelMask.style.setProperty('--psn-hover-light-line',gradient);
    else setLineGradient(gradient);
  }
  function stopLine(){
    if(lineTimer){clearInterval(lineTimer);lineTimer=0;}
  }
  function startLine(){
    if(reduce.matches||window.psnLabOff?.("line")){stopLine();paintLine(0);return;}
    paintLine(performance.now()/1000);
    // Reuse the only 20 FPS clock across direct target handoffs.
    // No layout work on ticks; stop whenever the engine truly clears.
    if(lineTimer)return;
    lineTimer=setInterval(()=>{
      if(!current?.isConnected||document.hidden||(!lifeObserver&&(!eligible(current,control)||!openChain(current)))||((game||promo||root.hasAttribute('data-login-local'))&&!root.isConnected)){discardTarget();return;}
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
  // Short, diagonal reflection every five seconds. The two soft corner
  // lights overlap for half a second instead of fading in for the whole
  // idle interval. WAAPI handles the motion without a JS frame loop.
  function repeatReflection(r){
    if(reduce.matches||window.psnLabOff?.("sweep"))return;
    reflection.style.display='block';
    reflectionEnd.style.display='block';
    const area=r.width*r.height/Math.max(1,innerWidth*innerHeight);
    const intensity=Math.max(.68,1-Math.min(.32,area*.9));
    function pulse(el,start,existing){
      if(existing&&(existing.playState==='idle'||existing.playState==='finished')){existing.cancel();existing=null;}
      if(existing&&glintIntensity===intensity)return existing;
      const frames=[{opacity:0,transform:'translate3d(-6%,-6%,0)',offset:0}];
      for(const sample of reflectionSamples)frames.push({opacity:sample.strength*intensity,transform:sample.transform,offset:(start+sample.q)/5});
      if(start+1<5)frames.push({opacity:0,transform:'translate3d(6%,6%,0)',offset:1});
      if(existing&&typeof existing.effect?.setKeyframes==='function'){existing.effect.setKeyframes(frames);return existing;}
      if(existing)existing.cancel();
      return el.animate(frames,{duration:5000,iterations:Infinity,easing:'linear',fill:'both'});
    }
    glint=pulse(reflection,3.5,glint);
    glintEnd=pulse(reflectionEnd,4,glintEnd);
    glintIntensity=intensity;
    // Both ends share one clock; when focus moves, the periodic glint
    // doesn't restart its five-second wait on every new target.
    const phaseTime=performance.now()%5000;
    glint.currentTime=phaseTime;glintEnd.currentTime=phaseTime;
  }
  function play(r,side,origin=null){
    if(reduce.matches||window.psnLabOff?.('sweep')||current?.matches('input,textarea,select,img,[contenteditable="true"]'))return;
    if(anim)anim.cancel();
    if(motion)motion.cancel();
    if(tail)tail.cancel();
    const horiz=side==='left'||side==='right';
    const dir=side==='left'||side==='top'?-1:1;
    let vx=horiz?-dir:0,vy=horiz?0:-dir;
    // When an arrow move crosses between rows and the header, give the
    // sweep a gentle diagonal bias toward the actual target. Wraparound
    // still follows the pressed key rather than travelling backwards.
    if(origin){
      const dx=r.left+r.width/2-(origin.left+origin.width/2);
      const dy=r.top+r.height/2-(origin.top+origin.height/2);
      const n=Math.hypot(dx,dy);
      if(n>2&&(dx*vx+dy*vy)>0){
        vx=vx*.75+dx/n*.25;vy=vy*.75+dy/n*.25;
        const v=Math.hypot(vx,vy);vx/=v;vy/=v;
      }
    }
    const w=game?localGameWidth:r.width,h=game?localGameHeight:r.height;
    const x=-vx*w,y=-vy*h;
    const angle=(Math.atan2(vx,-vy)*180/Math.PI+360)%360;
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
    if(control||game)return;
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
  function activate(card,point=null,source='pointer',focusOrigin=null,navDirection=null,travelOrigin=null,repeat=false){
    if(!enabled||contrast.matches||!valid(card,source)){clear();if(source!=='idle')scheduleIdle();return;}
    if(current===card){
      if(mode==='idle'&&source!=='idle'){card.classList.remove('psn-login-idle-focus');mode=source;if(source==='pointer')on(document,'pointermove',trackPointer,{capture:true,passive:true});}
      if(source==='keyboard'){mode=source;document.removeEventListener('pointermove',trackPointer,true);if(strokeVisible)startLine();}
      if(source==='keyboard'&&navDirection){
        const r=position(card);if(r)play(r,navDirection,focusOrigin);
      }
      return;
    }
    const prior=source==='keyboard'?focusOrigin:null;
    const nextGame=card.matches(gameSelector);
    const loginHost=loginProfile(card)?card.querySelector('.psn-login-avatar-motion'):null;
    let sample=null;
    const nextPromo=card.matches('#view-explore .explore-right-col > :is(.promo-card,.promo-card-dark,.promo-card-blue,.promo-card-green,.promo-card-orange,.promo-card-red,.promo-card-magenta,.promo-card-purple,.recently-visited-discover-card)')||(source==='pointer'&&card.matches('#view-social .psn-social-card:not(.psn-social-composer,.psn-social-skeleton)'));
    if(loginHost){
      // The avatar and the ring move in one transform tree. Read the box
      // before reparenting the effect or toggling the two focus classes.
      sample={r:loginHost.getBoundingClientRect(),w:loginHost.offsetWidth,h:loginHost.offsetHeight};
      const style=getComputedStyle(card),nextTint=cardTint(card,style),nextRadius=parseFloat(style.borderTopLeftRadius)||8;
      clear(true,card);current=card;mode=source;game=false;promo=false;control=true;
      radius=nextRadius;tint=nextTint;
    }else if(source==='pointer'&&(nextGame||nextPromo)){
      // Read local geometry before removing the previous class or moving the
      // shared overlay. ResizeObserver still handles later size changes.
      sample={r:card.getBoundingClientRect(),w:nextGame?card.offsetWidth:card.clientWidth,h:nextGame?card.offsetHeight:card.clientHeight};
      const style=getComputedStyle(card),nextRadius=parseFloat(style.borderTopLeftRadius)||8,nextTint=cardTint(card,style);
      clear(true,card);current=card;mode=source;game=nextGame;promo=nextPromo;control=false;
      radius=nextRadius;tint=nextTint;
    }else if(nextGame||nextPromo||loginProfile(card)){
      clear(true,card);current=card;mode=source;game=nextGame;promo=nextPromo;control=isControl(card);
      const style=getComputedStyle(card);
      radius=parseFloat(style.borderTopLeftRadius)||8;
      tint=cardTint(card,style);
    }else{
      // Measure incoming style and stacking before invalidating the old target.
      const gear=card.id==='manage-profiles-btn';
      const withClip=source==='pointer'&&(gear||card.matches(cardSelector));
      const style=getComputedStyle(card),nextTint=cardTint(card,style),layer=readLayer(card,style,withClip);
      // Card surfaces keep the same box when the native stroke is suppressed.
      // Controls, modal focus and local game/profile transforms need live reads.
      if(withClip){
        const r=card.getBoundingClientRect();
        sample={r,radius:gear?readRadius(card,r):(parseFloat(style.borderTopLeftRadius)||8),clip:layer.clip};
      }
      clear(true,card);current=card;mode=source;game=false;control=isControl(card);
      tint=nextTint;mountLayer(layer);
    }
    if(loginProfile(card)){
      const host=loginHost;
      if(!host){clear();return;}
      host.append(root);
      root.setAttribute('data-login-local','');
      root.style.clipPath='none';root.style.zIndex='3';
      setLoginIndicator(card);
    }else if(game||promo){
      card.append(root);
      root.setAttribute(promo?'data-promo-local':'data-game-local','');
      root.style.clipPath='none';root.style.zIndex='11';
    }
    if(tint)root.style.setProperty('--psn-hover-light-surface-tone','rgba('+tint.join(',')+',.25)');
    else root.style.removeProperty('--psn-hover-light-surface-tone');
    // Suppress the native border before drawing the shared highlight.
    card.classList.add(game?'psn-hover-light-game-line':control?'psn-hover-light-control':'psn-hover-light-surface');
    if(source==='idle')card.classList.add('psn-login-idle-focus');
    const r=position(card,false,sample);if(!r){clear();return;}
    // Game and franchise cards keep their native transformed border; the
    // shared reflection lives inside that same card and follows its tilt.
    if(control)root.setAttribute('data-control','');
    root.setAttribute('data-phase',String(phase^=1));
    root.setAttribute('data-active','');
    if(source==='keyboard'&&navDirection)play(r,navDirection,prior);
    repeatReflection(r);
    startLine();
    if(source==='keyboard'&&travelOrigin)beginTravel(card,travelOrigin,travelBox(card,r),repeat);
    followLift(card);
    watchLifetime(card);
    if(mode==='pointer')on(document,'pointermove',trackPointer,{capture:true,passive:true});
    if(!loginProfile(card)&&typeof ResizeObserver!=='undefined'){
      observer ||= new ResizeObserver(entries=>{
        const target=current;
        if(!target)return;
        const entry=entries.find(e=>e.target===target);if(!entry)return;
        const box=entry.borderBoxSize?.[0]||entry.borderBoxSize;
        // The local game effect moves with the card. Initial delivery and
        // transform-only animation don't change the untransformed box.
        if(game&&mode==='pointer'&&box&&Math.round(box.inlineSize)===localGameWidth&&Math.round(box.blockSize)===localGameHeight)return;
        if(!valid(target)||!position(target))discardTarget();
      });
      try{observer.observe(card,{box:'border-box'});}catch(_){observer.observe(card);}
    }
  }
  function pointer(e){
    if(!enabled||e.pointerType!=='mouse'||window.isPsnKeyboardInputActive?.())return;
    lastPoint={x:e.clientX,y:e.clientY};
    if(usesClassicChrome(e.target)){if(current&&mode!=='idle')discardTarget();cancelResume();return;}
    if(current&&mode==='pointer'&&!pendingResume&&e.target===current)return;
    const card=cardOf(e.target);
    if(card&&current===card&&mode==='pointer'&&!pendingResume)return;
    // Hover can arrive before mouseenter finishes the Explore reveal.
    if(card?.matches('#view-explore .game-card.anim-reveal[data-explore-index]')&&typeof settleExploreRevealCardForInteraction==='function')settleExploreRevealCardForInteraction(card);
    if(pendingResume&&card!==pendingResume.card)cancelResume();
    if(!card&&(mode==='idle'||stableWithinScope(e.target)))return;
    if(!card&&current){discardTarget();scheduleIdle();return;}
    if(card!==current||mode!=='pointer'){if(card===current&&mode!=='idle')clear();activate(card,lastPoint);}
  }
  // Sample list geometry before the document's stability handler edits classes.
  on(window,'pointerover',pointer,{capture:true,passive:true});
  function stableWithinScope(node){
    if(!current?.classList.contains('psn-hover-stable'))return false;
    if(!(node instanceof Element))return false;
    // A stability guard may bridge a few pixels of native lift, never a
    // modal/view boundary or a newly revealed overlay.
    return node.closest(scopeSelector)===current.closest(scopeSelector);
  }
  on(document,'pointerout',e=>{
    if(pendingResume&&pendingResume.card.contains(e.target)&&!pendingResume.card.contains(e.relatedTarget))cancelResume();
    if(mode==='pointer'&&current&&current.contains(e.target)&&!current.contains(e.relatedTarget)&&!stableWithinScope(e.relatedTarget)){
      // A direct card-to-card transfer moves the overlay once. Keep a one-frame
      // guard for removed destinations or a missing pointerover.
      if(game&&e.relatedTarget instanceof Element&&e.relatedTarget.closest(gameSelector)){
        if(!gameHandoff)gameHandoff=requestAnimationFrame(()=>{
          gameHandoff=0;
          if(game&&mode==='pointer'&&current&&!current.matches(':hover')){discardTarget();scheduleIdle();}
        });
        return;
      }
      discardTarget();scheduleIdle();
    }
  },{capture:true,passive:true});
  function trackPointer(e){if(current&&mode==='pointer'&&!current.contains(e.target)&&!stableWithinScope(e.target)){discardTarget();scheduleIdle();}}
  let tabIntent=false,tabOrigin=null,tabAt=0;
  on(window,'keydown',e=>{
    tabIntent=e.key==='Tab';
    tabOrigin=tabIntent&&current?readTravelOrigin(current):null;
    tabAt=tabIntent?performance.now():0;
  },{capture:true});
  on(document,'pointerdown',()=>{tabIntent=false;tabOrigin=null;},{capture:true,passive:true});
  on(document,'focusin',e=>{
    if(!enabled||!window.isPsnKeyboardInputActive?.()||document.body.classList.contains('psn-keyboard-nav-active')||!tabIntent||!e.target.matches(':focus-visible'))return;
    const target=keyboardCard(e.target);
    const prev=e.relatedTarget instanceof Element?e.relatedTarget:null;
    const origin=prev&&prev!==target?focusShape(prev).getBoundingClientRect():null;
    const targetRect=target?focusShape(target).getBoundingClientRect():null;
    const travel=performance.now()-tabAt<300?tabOrigin:null;
    tabOrigin=null;
    activate(target,null,'keyboard',origin,origin&&targetRect?entry(targetRect,null,origin):null,travel);
  },{capture:true});
  on(document,'focusout',e=>{
    if(mode!=='keyboard'||!current||current.contains(e.relatedTarget))return;
    const next=window.__psnKeyboardNavTarget;
    // setKeyboardTarget publishes its destination before focusing it and
    // delivers psn-enhanced-navigation-focus synchronously thereafter.
    // Avoid stopping/restarting two compositor animations and the line clock.
    if(next&&next!==current&&next.isConnected&&document.body.classList.contains('psn-keyboard-nav-active'))return;
    clear();scheduleIdle();
  },{capture:true});
  on(window,'psn-enhanced-navigation-focus',e=>{
    if(!enabled)return;
    const d=e.detail||{},target=keyboardCard(d.element);
    const side=({up:'bottom',down:'top',left:'right',right:'left'})[d.direction]||null;
    const from=d.origin;
    const origin=from?{left:from.x,top:from.y,width:from.w,height:from.h}:null;
    activate(target,null,'keyboard',origin,side,d.travelOrigin,d.repeat);
    if(current===target&&root.hasAttribute('data-active'))e.preventDefault();
  });
  on(window,'psn-enhanced-navigation-clear',()=>{if(mode==='keyboard'){clear();scheduleIdle();}});
  
  on(window,'psn-login-grid-change',syncPreference);
  on(window,'psn-login-edit-start',()=>{
    // Never clone or carry the idle avatar overlay into a profile-edit ghost.
    if(loginProfile(current)||idleFrame)clear();
  });
  on(window,'psn-login-edit-end',()=>{if(!current)scheduleIdle();});
  // Grid creation precedes the welcome reveal. Re-arm on presentation
  // gates changing (boot AND screen) or an actual CSS reveal completing.
  // No retry loop, permanent polling, or second animated border.
  const loginScreen=document.getElementById('user-select-screen');
  const loginBoot=document.getElementById('ps5-boot-container');
  function syncIdlePresentation(){
    if(loginProfile(current)&&!valid(current,mode))discardTarget();
    if(!current)scheduleIdle();
  }
  if(loginScreen&&typeof MutationObserver!=='undefined'){
    const loginPresentationObserver=new MutationObserver(syncIdlePresentation);
    const options={attributes:true,attributeFilter:['class','style','hidden','inert','aria-hidden']};
    loginPresentationObserver.observe(loginScreen,options);
    if(loginBoot)loginPresentationObserver.observe(loginBoot,options);
  }
  if(loginScreen)on(loginScreen,'animationend',e=>{
    if(e.target===loginScreen||e.target===loginLast)syncIdlePresentation();
  });
  if(loginBoot)on(loginBoot,'transitionend',e=>{
    if((e.target===loginBoot||e.target===loginScreen)&&e.propertyName==='opacity')syncIdlePresentation();
  });
  function scrollChanged(){
    if(mode==='keyboard'&&current){if(travelAnimation)endTravel(true);if(loginProfile(current))return;if(reduce.matches){if(!position(current))clear();}else followLift(current);return;}
    // The idle avatar owns a local overlay; scrolling elsewhere cannot
    // displace it. Preserve its timer instead of abandoning the welcome ring.
    if(mode==='idle'&&loginProfile(current))return;
    clear();scheduleIdle();
  }
  on(document,'scroll',scrollChanged,{capture:true,passive:true});
  on(window,'resize',()=>{clear();if(!document.body.classList.contains('psn-home-interactive'))refreshLoginIndicator();},{passive:true});on(window,'blur',clear);on(window,'focus',scheduleIdle);on(window,'pageshow',scheduleIdle);on(window,'pagehide',clear);
  on(window,'psn-scroll-hover-start',scrollChanged);
  on(document,'visibilitychange',()=>{if(document.hidden)clear();else scheduleIdle();});
  on(document,'pointerdown',clear,{capture:true,passive:true});
  on(document,'pointerup',e=>{
    if(!enabled||window.isPsnKeyboardInputActive?.())return;
    if(e.pointerType!=='mouse'){scheduleIdle();return;}
    if(current&&mode==='pointer')clear();
    else cancelResume();
    const point={x:e.clientX,y:e.clientY},card=cardOf(e.target);
    if(!card){scheduleIdle();return;}
    // pointerup comes BEFORE click. Restore only after the handler has run,
    // and only if the same live surface is still under the pointer.
    pendingResume={card,point,chain:captureLifetime(card)};
    resumeFrame=requestAnimationFrame(()=>{
      const pending=pendingResume;resumeFrame=0;pendingResume=null;
      if(!pending||!enabled||window.isPsnKeyboardInputActive?.()||pending.chain.some(e=>e.node.parentElement!==e.parent||newlyFaded(e))||!valid(card,'pointer')){scheduleIdle();return;}
      const hit=document.elementFromPoint(point.x,point.y);
      if(cardOf(hit)===card)activate(card,point);else scheduleIdle();
    });
  },{capture:true,passive:true});
  on(document,'keydown',e=>{if(e.key==='Escape'){clear();scheduleIdle();}},{capture:true});
  on(reduce,'change',()=>{clear();scheduleIdle();});on(contrast,'change',syncPreference);
  on(document,'close',()=>{clear();scheduleIdle();},{capture:true});
  on(document,'pointercancel',()=>{clear();scheduleIdle();},{capture:true,passive:true});
  on(window,'psn-main-interactivity-change',syncPreference);
  on(window,'psn-lab-change',e=>{if(e.detail.changed.some(k=>k==='enhanced'||k==='line'||k==='sweep'))syncPreference();});
  on(window,'storage',e=>{
    if(e.key===null||e.key==='psn_username'||e.key==='psn_last_login_user'||e.key===devicePreferenceKey||e.key===getUserKey(preferenceKey))syncPreference();
  });
  if(toggle)on(toggle,'change',()=>{
    const next=toggle.checked;
    try{saveState(preferenceKey,next?'1':'0');localStorage.setItem(devicePreferenceKey,next?'1':'0');}catch(e){}
    applyPreference(next);
    refreshLoginIndicator();
    if(next) {if(typeof playUiSwitchOn==='function')playUiSwitchOn();}
    else if(typeof playUiSwitchOff==='function')playUiSwitchOff();
  });
  syncPreference();
})();
