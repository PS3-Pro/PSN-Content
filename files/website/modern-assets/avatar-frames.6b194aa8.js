/* PSN-Content: avatar cosmetics. No polling, animation loop, or per-avatar observers. */
(() => {
'use strict';
const frames = Object.freeze([
 {id:'none',name:'No Frame',description:'Original avatar',req:'',level:0},
 {id:'bronze',name:'Bronze Frame',description:'Warm copper and brushed metal',req:'level_3',level:3},
 {id:'silver',name:'Silver Frame',description:'Cool polished silver',req:'level_5',level:5},
 {id:'neon',name:'Neon Frame',description:'Electric cyan accents',req:'level_8',level:8},
 {id:'gold',name:'Gold Frame',description:'Champagne gold and amber',req:'level_12',level:12},
 {id:'cosmic',name:'Cosmic Frame',description:'Violet and starlight blue',req:'level_15',level:15},
 {id:'diamond',name:'Diamond Frame',description:'Crystal-white and ice blue',req:'level_18',level:18},
 {id:'platinum',name:'Platinum Frame',description:'Iridescent platinum finish',req:'platinum',level:0},
 {"id": "christmas", "name": "Christmas Frame", "description": "Evergreen, berries and golden ornaments", "seasonal": true, "when": "Dec 1 – 31"},
 {"id": "newyear", "name": "New Year Frame", "description": "Silver ribbons and golden stars", "seasonal": true, "when": "Dec 26 – Jan 7"},
 {"id": "spring", "name": "Spring Frame", "description": "Blossoms, emerald leaves and warm gold", "seasonal": true, "when": "Sep 22 – 30"},
 {"id": "halloween", "name": "Halloween Frame", "description": "Midnight filigree and pumpkin jewels", "seasonal": true, "when": "Oct 1 – 31"},
 {"id": "easter", "name": "Easter Frame", "description": "Pastel gems and spring flowers", "seasonal": true, "when": "Easter ± 7 days"},
 {"id": "anniversary", "name": "Anniversary Frame", "description": "Sapphire and platinum celebration", "seasonal": true, "when": "Mar 30 – Apr 5"}
]);
const byId = new Map(frames.map(f=>[f.id,f]));
// Same canonical URL for CSS, mask and image warm-up; seasonal artwork loads on demand.
const frameArtBase='https://raw.githubusercontent.com/PS3-Pro/PSN-Content/main/files/website/modern-assets/avatar-frame-art/';
const frameArt=Object.freeze({'bronze':'bronze.1a7af7c0.webp','cosmic':'cosmic.3eb0211c.webp','diamond':'diamond.75ed08ad.webp','gold':'gold.13d4dff3.webp','neon':'neon.7ff7061a.webp','platinum':'platinum.a8404585.webp','silver':'silver.cbee9a98.webp','christmas':'christmas.311c5ace.webp','newyear':'newyear.08199006.webp','spring':'spring.c880412c.webp','halloween':'halloween.43e02ddd.webp','easter':'easter.7cf1f2dd.webp','anniversary':'anniversary.335d13fe.webp'});
// Prefer the versioned copy beside this script, including local HTTP previews.
const artDirectory=document.currentScript?.src||(
 document.baseURI ? new URL('modern-assets/',document.baseURI).href : ''
);
const warmedFrameArt=new Map();
const frameArtRetryAfter=new Map();
function artworkUrl(id){
 const file=frameArt[id];if(!file)return '';
 return warmedFrameArt.get(id)?.src || (artDirectory ? new URL('avatar-frame-art/'+file,artDirectory).href : frameArtBase+file);
}
function warmFrameArt(id){
 const file=frameArt[id];if(!file||warmedFrameArt.has(id)||(frameArtRetryAfter.get(id)||0)>Date.now())return;
 frameArtRetryAfter.delete(id);
 const url=artworkUrl(id),fallback=frameArtBase+file,property='--psn-frame-art-'+id;
 const image=new Image();warmedFrameArt.set(id,image);
 image.decoding='async';
 image.onload=()=>{image.decode?.().catch(()=>{});};
 image.onerror=()=>{
  if(image.src!==fallback){
   image.crossOrigin='anonymous';
   image.src=fallback;
   document.documentElement.style.setProperty(property,'url("'+fallback+'")');
   return;
  }
  image.onerror=null;
  warmedFrameArt.delete(id);
  frameArtRetryAfter.set(id,Date.now()+60000);
  document.documentElement.style.removeProperty(property);
 };
 image.src=url;
}
function warmFrameCatalog(includeSeasonal=false){for(const id of Object.keys(frameArt))if(includeSeasonal||!byId.get(id)?.seasonal)warmFrameArt(id);}
const remote = new Map(), changedNames = new Set();
let ownName='', ownRecord=null, updateQueued=false, pending='none', tab='avatars';
const userName =()=>localStorage.getItem('psn_username')||'';
const validName=n=>typeof n==='string' && n!=='' && n!=='null' && n!=='Guest';
const normalize=id=>byId.has(id)?id:'none';
const nameKey=name=>String(name||'').trim().toLowerCase();
function own(name=userName()){
 if(!validName(name))return {id:'none',stamp:0};
 if(ownName!==name || !ownRecord){
  ownName=name;
  let saved={};
  try{saved=JSON.parse(localStorage.getItem(name+'_psn_avatar_frame')||'{}')||{};}catch(_){}
  ownRecord={id:normalize(saved.id),stamp:Math.max(0,Number(saved.stamp)||0)};
 }
 return ownRecord;
}
function writeOwn(name,id,stamp){
 ownName=name;ownRecord={id,stamp};
 try{localStorage.setItem(name+'_psn_avatar_frame',JSON.stringify(ownRecord));}catch(_){}
 if(nameKey(name)===nameKey(userName())){
  scan(document,new Set([nameKey(name)]));
  window.syncPsnRewardApplyButtons?.('frame');
 }
}
function selected(name,my=userName(),myKey=nameKey(my),key=nameKey(name)){
 if(!validName(name))return 'none';
 if(key===myKey)return own(my).id;
 return remote.get(key)?.id||'none';
}
function apply(element,id,warm=true){
 if(!element)return;
 id=normalize(id);
 if(warm)warmFrameArt(id);
 if(element.id==='card-avatar'&&element.parentElement){
  const host=element.parentElement;
  if(id==='none'){if(host.hasAttribute('data-psn-frame-design'))host.removeAttribute('data-psn-frame-design');}else if(host.getAttribute('data-psn-frame-design')!==id)host.setAttribute('data-psn-frame-design',id);
 }
 if(id==='none'){
  if(element.hasAttribute('data-psn-avatar-frame'))element.removeAttribute('data-psn-avatar-frame');
 }else if(element.getAttribute('data-psn-avatar-frame')!==id)element.setAttribute('data-psn-avatar-frame',id);
}
function repaintProfile(name){
 const modal=document.getElementById('modal-sys-profile');
 if(!modal||nameKey(modal.dataset.profileUsername)!==nameKey(name))return;
 const avatar=document.getElementById('card-avatar');
 if(!avatar)return;
 if(avatar.dataset.user!==name)avatar.dataset.user=name;
 apply(avatar,selected(name));
}
function scan(root=document,filter=null,collectNames=false){
 const names=collectNames?new Set():null;
 if(!root?.querySelectorAll)return names;
 const my=userName(),myKey=nameKey(my);
 const byRaw=new Map(),warmed=new Set();
 const applyOnce=(img,id)=>{
  if(!img)return;
  if(!warmed.has(id)){warmed.add(id);warmFrameArt(id);}
  apply(img,id,false);
 };
 if(root===document){
  if(!filter || filter.has(myKey))applyOnce(document.querySelector('.user-profile .user-avatar'),selected(my,my,myKey,myKey));
  const profileName=document.getElementById('modal-sys-profile')?.dataset.profileUsername;
  if(profileName&&(!filter||filter.has(nameKey(profileName))))repaintProfile(profileName);
 }
 for(const img of root.querySelectorAll('img[data-user]')){
  const raw=img.getAttribute('data-user')||'';
  let entry=byRaw.get(raw);
  if(!entry){
   let name=raw;try{name=decodeURIComponent(name);}catch(_){}
   const key=nameKey(name);
   entry={matches:!filter||filter.has(key),id:'none'};
   if(entry.matches)entry.id=selected(name,my,myKey,key);
   byRaw.set(raw,entry);
   if(names){
    let trimmed=raw.trim();try{trimmed=decodeURIComponent(trimmed);}catch(_){}
    if(trimmed&&trimmed!=='Guest')names.add(trimmed);
   }
  }
  if(entry.matches)applyOnce(img,entry.id);
 }
 return names;
}
function refresh(name){
 if(!validName(name))return;
 changedNames.add(nameKey(name));
 if(updateQueued)return;
 updateQueued=true;
 queueMicrotask(()=>{
  updateQueued=false;
  const names=new Set(changedNames);changedNames.clear();
  scan(document,names);
 });
}
// These snapshots are scoped to one synchronous list render. Never retain
// the active account globally or cache frame ids across incoming updates.
function renderOwner(batch){
 if(!batch)return userName();
 return batch.frameOwner??=userName();
}
function ingest(name,settings,batch=null){
 if(!validName(name)||!settings||!Object.prototype.hasOwnProperty.call(settings,'profileAvatarFrame'))return false;
 const id=normalize(settings.profileAvatarFrame),stamp=Math.max(0,Number(settings.profileAvatarFrameUpdatedAt)||0);
 const my=renderOwner(batch),key=nameKey(name);
 if(key===nameKey(my)){
  const record=own(my);
  if(stamp<record.stamp)return false;
  if(stamp===record.stamp){repaintProfile(name);return false;}
  writeOwn(my,id,stamp);
  return true;
 }else{
  const previous=remote.get(key);
  if(previous&&stamp<previous.stamp)return false;
  if(previous&&stamp===previous.stamp){repaintProfile(name);return false;}
  remote.delete(key);remote.set(key,{id,stamp});
  while(remote.size>2048)remote.delete(remote.keys().next().value);
 }
 repaintProfile(name);refresh(name);return true;
}
function payload(name){
 const record=own(name);
 return record.stamp?{profileAvatarFrame:record.id,profileAvatarFrameUpdatedAt:record.stamp}:{};
}
const seasonalFrames=frames.filter(f=>f.seasonal), seasonalIds=new Set(seasonalFrames.map(f=>f.id));
let seasonalOwner='', seasonalState=null, seasonalSyncedAt=0, seasonalRequest=null, seasonalDateFormatter=null;
// Server reports outstanding popup IDs on every authenticated sync, not just first insert.
const seasonalDeliveries=new Map(),localPopupHistory=new Map(),popupAcks=new Map();
let seasonalPopup=null;
function popupHistory(name){
 if(!localPopupHistory.has(name)){
  let saved=[];try{saved=JSON.parse(localStorage.getItem(name+'_psn_seasonal_popup_shown_v1')||'[]');}catch(_){}
  localPopupHistory.set(name,new Set(Array.isArray(saved)?saved.filter(id=>seasonalIds.has(id)):[]));
 }
 return localPopupHistory.get(name);
}
function seasonalSocket(name){
 return typeof socketChat!=='undefined'&&socketChat?.connected&&socketChat.__psnGlobalAuthenticatedName===name?socketChat:null;
}
function acknowledgePopup(name,ids,retry=true){
 const socket=seasonalSocket(name);
 if(!socket||!ids.length||popupAcks.has(name))return;
 const ack={socket,ids};popupAcks.set(name,ack);
 const finish=(err,response)=>{
  if(popupAcks.get(name)!==ack)return;
  popupAcks.delete(name);
  if(!err&&response?.success&&response.name===name){
   const delivery=seasonalDeliveries.get(name);
   if(delivery)for(const id of ids)delivery.pending.delete(id);
  }else if(retry&&userName()===name&&seasonalSocket(name)){
   // One bounded retry for a lost acknowledgement; subsequent auth/visibility also recovers.
   setTimeout(()=>{if(userName()===name&&seasonalSocket(name))acknowledgePopup(name,ids,false);},1000);
  }
 };
 if(typeof socket.timeout==='function')socket.timeout(8000).emit('seasonal_frames_popup_seen',{ids},finish);
 else socket.emit('seasonal_frames_popup_seen',{ids},response=>finish(null,response));
}
function canShowSeasonalPopup(name){
 if(userName()!==name||!seasonalSocket(name)||window.isProfileLoaded!==true||document.hidden||
  !document.body?.classList.contains('psn-home-interactive')||window.psnEntryVisualBusy?.()||
  window.__siteDisclaimerOpening||document.body.classList.contains('ps3-pad-disclaimer-pending'))return false;
 const boot=document.getElementById('ps5-boot-container'),disclaimer=document.getElementById('site-disclaimer-modal');
 if(boot&&boot.style.display!=='none')return false;
 if(disclaimer&&(window.shouldShowSiteDisclaimerForUser?.(name)||disclaimer.classList.contains('show')||
  disclaimer.classList.contains('closing')||disclaimer.classList.contains('is-visible')||disclaimer.style.display==='flex'))return false;
 return true;
}
function flushSeasonalPopup(){
 const name=userName();
 if(seasonalPopup&&(seasonalPopup.name!==name||!seasonalSocket(seasonalPopup.name))){
  seasonalPopup.node?.remove();seasonalPopup=null;
 }
 if(!validName(name)||!seasonalSocket(name)||window.isProfileLoaded!==true)return;
 const delivery=seasonalDeliveries.get(name);
 if(!delivery){syncSeasonal();return;}
 if(!delivery.noticesApplied&&typeof window.ingestPsnSeasonalRewardNotices==='function'){
  delivery.noticesApplied=window.ingestPsnSeasonalRewardNotices(name,delivery.notices);
 }
 const shown=popupHistory(name);
 acknowledgePopup(name,[...delivery.pending].filter(id=>shown.has(id)));
 const ids=[...delivery.pending].filter(id=>!shown.has(id));
 if(!ids.length||seasonalPopup?.node?.isConnected||!canShowSeasonalPopup(name)||typeof window.showPsnTopPopup!=='function')return;
 const popup={name,node:null};seasonalPopup=popup;
 popup.node=window.showPsnTopPopup({
  iconClass:'fas fa-gift',title:'Reward Unlocked!',text:ids.map(id=>byId.get(id).name).join(' & '),
  canShow:()=>seasonalPopup===popup&&canShowSeasonalPopup(name),
  onCancelled:()=>{if(seasonalPopup===popup)seasonalPopup=null;},
  onClosed:()=>{if(seasonalPopup===popup){seasonalPopup=null;flushSeasonalPopup();}},
  onShown:()=>{
   for(const id of ids)shown.add(id);
   try{localStorage.setItem(name+'_psn_seasonal_popup_shown_v1',JSON.stringify([...shown]));}catch(_){}
   acknowledgePopup(name,ids);
   if(typeof playSystemSound==='function')playSystemSound('sound-trophy-standard',1);
   if(typeof playNotificationHaptic==='function')playNotificationHaptic('success');
  },
  onClick:()=>{if(userName()===name&&seasonalSocket(name))window.openPsnRewardFromNotification?.('rew_frame_'+ids[0]);}
 });
 if(!popup.node)seasonalPopup=null;
}
function resetSeasonalPopup(){
 if(seasonalPopup){seasonalPopup.node?.remove();seasonalPopup=null;}
}
window.addEventListener('psn-entry-visual-start',resetSeasonalPopup);
window.addEventListener('psn-entry-visual-settled',flushSeasonalPopup);
window.addEventListener('psn-main-interactivity-change',flushSeasonalPopup);
document.addEventListener('visibilitychange',()=>{if(!document.hidden)flushSeasonalPopup();});
function seasonalFor(name=userName()){
 if(seasonalOwner!==name||!seasonalState){
  seasonalOwner=name;seasonalSyncedAt=0;
  let saved={};try{saved=JSON.parse(localStorage.getItem(name+'_psn_seasonal_frames')||'{}')||{};}catch(_){}
  seasonalState={owned:Array.isArray(saved.owned)?saved.owned.filter(id=>seasonalIds.has(id)):[],events:Array.isArray(saved.events)?saved.events:[],serverDay:String(saved.serverDay||'')};
 }
 return seasonalState;
}
function seasonalLabel(id){
 const frame=byId.get(id);if(!frame?.seasonal)return '';
 const state=seasonalFor(),event=state.events.find(entry=>entry?.id===id);
 if(state.owned.includes(id))return 'Unlocked';
 if(event?.active&&state.serverDay===new Date().toISOString().slice(0,10))return 'Available now';
 // Only use date text derived from validated ISO dates. Never insert server text as markup.
 if(/^\d{4}-\d{2}-\d{2}$/.test(event?.start||'')&&/^\d{4}-\d{2}-\d{2}$/.test(event?.end||'')){
  const format=seasonalDateFormatter||(seasonalDateFormatter=new Intl.DateTimeFormat('en-US',{month:'short',day:'numeric',timeZone:'UTC'}));
  const first=new Date(event.start+'T00:00:00Z'),last=new Date(event.end+'T00:00:00Z');
  if(Number.isFinite(+first)&&Number.isFinite(+last))return format.format(first)+' – '+(first.getUTCFullYear()===last.getUTCFullYear()&&first.getUTCMonth()===last.getUTCMonth()?last.getUTCDate():format.format(last));
 }
 return frame.when;
}
function seasonalSignature(){const state=seasonalFor();return state.owned.join(',')+'|'+state.serverDay+'|'+JSON.stringify(state.events);}
function ingestSeasonal(data){
 if(!data?.success||!validName(data.name)||!Array.isArray(data.owned)||!Array.isArray(data.events))return false;
 const name=data.name;
 const value={owned:seasonalFrames.filter(f=>data.owned.includes(f.id)).map(f=>f.id),events:data.events.filter(event=>seasonalIds.has(event?.id)).map(event=>({id:event.id,start:String(event.start||''),end:String(event.end||''),active:event.active===true})),serverDay:String(data.serverDay||'')};
 const active=name===userName();
 const previous=active?seasonalSignature():'';
 try{localStorage.setItem(name+'_psn_seasonal_frames',JSON.stringify(value));}catch(_){}
 const previousDelivery=seasonalDeliveries.get(name);
 const notices=Array.isArray(data.notices)?data.notices:[];
 const pending=new Set((Array.isArray(data.pendingPopupIds)?data.pendingPopupIds:data.newlyNotified||[]).filter(id=>seasonalIds.has(id)&&value.owned.includes(id)));
 // Repeated cached state must not resurrect an already-consumed notification.
 const noticeKey=notices.map(item=>item.id).sort().join('|');
 seasonalDeliveries.set(name,{pending,notices,noticeKey,noticesApplied:previousDelivery?.noticeKey===noticeKey&&previousDelivery.noticesApplied===true});
 if(!active)return true;
 seasonalOwner=name;seasonalState=value;seasonalSyncedAt=Date.now();
 flushSeasonalPopup();
 if(previous!==seasonalSignature()){
  if(document.getElementById('modal-sys-avatar')?.classList.contains('show')&&tab==='frames')render();
  window.__rewardsViewDirty=true;
  window.refreshTrophyRewardSidebarCounts?.();
  if(typeof psnIsViewVisible==='function'&&psnIsViewVisible('view-rewards'))window.renderRewardsView?.({replayEntry:false});
 }
 return true;
}
function syncSeasonal(){
 const name=userName();if(!validName(name)||typeof socketChat==='undefined'||!socketChat?.connected||typeof socketChat.timeout!=='function')return;
 const state=seasonalFor(name);
 if(seasonalSyncedAt&&Date.now()-seasonalSyncedAt<60000&&state.serverDay===new Date().toISOString().slice(0,10))return;
 const socket=socketChat;
 if(socket.__psnGlobalAuthenticatedName!==name)return;
 if(seasonalRequest?.name===name&&seasonalRequest.socket===socket)return;
 const request={name,socket};seasonalRequest=request;
 socket.timeout(5000).emit('seasonal_frames_request',{},(err,data)=>{
  if(seasonalRequest!==request)return;seasonalRequest=null;
  if(!err&&userName()===name&&data?.name===name)ingestSeasonal(data);
 });
}
function unlocked(id){
 const f=byId.get(id);
 return !!f&&(f.seasonal?seasonalFor().owned.includes(id):(!f.req||(window.__trophiesHydrated===true&&window.userTrophies?.[f.req]?.unlocked===true)));
}
function checkEquippedTrophy(){
 if(window.__trophiesHydrated!==true||window.userTrophies?.frame_first?.unlocked===true||typeof window.checkTrophyProgress!=='function')return false;
 const name=userName(),id=selected(name);
 if(!validName(name)||id==='none'||!unlocked(id))return false;
 window.checkTrophyProgress('frame_first',1);
 return window.userTrophies?.frame_first?.unlocked===true;
}
function save(id){
 if(!byId.has(id)||!unlocked(id)){if(typeof playUiError==='function')playUiError();return false;}
 const name=userName();if(!validName(name))return false;
 const record=own(name);
 if(record.id!==id){
  const stamp=Math.max(Date.now(),record.stamp+1);
  writeOwn(name,id,stamp);
  if(typeof markProfileSettingsChanged==='function')markProfileSettingsChanged(stamp);
  // The achievement uses the same hydrated trophy pipeline; award after saving a valid frame.
  const earnedFrameTrophy=checkEquippedTrophy();
  if(!earnedFrameTrophy&&typeof broadcastProfileUpdate==='function')broadcastProfileUpdate();
 }else{scan(document,new Set([nameKey(name)]));checkEquippedTrophy();}
 if(typeof playUiSuccess==='function')playUiSuccess();
 return true;
}
function attribute(name,batch=null){const id=selected(name,renderOwner(batch));warmFrameArt(id);return id==='none'?'':' data-psn-avatar-frame="'+id+'"';}
function previewMarkup(id){
 id=normalize(id);warmFrameArt(id);
 const url=artworkUrl(id),fallback=frameArtBase+frameArt[id];
 const art=url?`<img class="psn-reward-frame-art" src="${url}" alt="" decoding="async" draggable="false" onerror="this.onerror=null;this.src='${fallback}'">`:'';
 return `<div class="psn-frame-reward-preview reward-avatar" aria-hidden="true"><span class="psn-frame-preview-ring" data-psn-frame-design="${id}">${art}<span class="psn-frame-preview-avatar" data-psn-avatar-frame="${id}"><i class="fas fa-user"></i></span></span></div>`;
}
let pickerFrameObserver=null,pickerObservedGrid=null;
function stopPickerFrameObserver(){
 if(!pickerFrameObserver)return;
 pickerFrameObserver.disconnect();
 pickerFrameObserver=null;
 pickerObservedGrid?.removeAttribute('data-psn-frame-observed');
 pickerObservedGrid=null;
}
function observePickerFrames(grid){
 if(typeof IntersectionObserver!=='function'||!grid||pickerObservedGrid===grid)return;
 // IntersectionObserver includes clipping by the picker scroll container.
 const observer=new IntersectionObserver(entries=>{
  if(pickerFrameObserver!==observer)return;
  for(const entry of entries)entry.target.toggleAttribute('data-psn-frame-in-view',entry.isIntersecting);
 });
 pickerFrameObserver=observer;pickerObservedGrid=grid;
 for(const ring of grid.querySelectorAll('.psn-frame-preview-ring[data-psn-frame-design]:not([data-psn-frame-design="none"])')){
  ring.removeAttribute('data-psn-frame-in-view');
  if(!byId.get(ring.dataset.psnFrameDesign)?.seasonal)observer.observe(ring);
 }
 grid.setAttribute('data-psn-frame-observed','');
}
function setTab(next){
 const previous=tab;
 tab=next==='frames'?'frames':'avatars';
 const isFrame=tab==='frames',modal=document.getElementById('modal-sys-avatar');
 if(!modal)return;
 modal.dataset.avatarPickerTab=tab;
 const tabs=modal.querySelectorAll('[data-avatar-picker-tab]');
 tabs.forEach(button=>button.setAttribute('aria-pressed',String(button.dataset.avatarPickerTab===tab)));
 for(const id of ['avatar-picker-hint','custom-avatar-upload-btn','avatar-selection-grid']){
  const el=document.getElementById(id);if(el)el.hidden=isFrame;
 }
 const grid=document.getElementById('avatar-frame-selection');
 if(grid){
  grid.hidden=!isFrame;
  if(isFrame){
   warmFrameCatalog(true);
   syncSeasonal();
   render();
   if(previous!==tab){
    modal.querySelector('.avatar-picker-scroll')?.scrollTo({top:0,behavior:'instant'});
    for(const [index,button] of Array.from(grid.querySelectorAll('.psn-frame-option')).entries()){
     button.style.setProperty('--profile-picker-delay',`${(0.04+index*.05).toFixed(2)}s`);
     button.classList.add('avatar-picker-reveal');
    }
   }
  }else{
   stopPickerFrameObserver();
   for(const button of grid.querySelectorAll('.avatar-picker-reveal'))button.classList.remove('avatar-picker-reveal');
  }
 }
}
function render(){
 const grid=document.getElementById('avatar-frame-grid');if(!grid)return;
 const current=selected(userName());
 const avatar=window.tempAvatarSelection||localStorage.getItem(userName()+'_psn_avatar')||(typeof AVAILABLE_AVATARS!=='undefined'?AVAILABLE_AVATARS[0]:'');
 const seasonalGrid=document.getElementById('avatar-seasonal-frame-grid');if(!seasonalGrid)return;
 const unlockedFrames=new Set(frames.filter(f=>unlocked(f.id)).map(f=>f.id));
 const signature=frames.map(f=>unlockedFrames.has(f.id)?'1':'0').join('')+'|'+avatar+'|'+seasonalSignature();
 if(grid.dataset.frameSignature!==signature){
  stopPickerFrameObserver();
  const fragment=document.createDocumentFragment(),seasonalFragment=document.createDocumentFragment();
  for(const f of frames){
   const button=document.createElement('button');button.type='button';button.className='psn-frame-option'+(!unlockedFrames.has(f.id)?' locked':'');
   button.dataset.frameId=f.id;button.title=f.description;
   const image=document.createElement('img');image.alt='';image.className='psn-frame-preview-avatar';image.loading='eager';image.decoding='async';image.src=avatar;apply(image,f.id);
   const ring=document.createElement('span');ring.className='psn-frame-preview-ring';ring.dataset.psnFrameDesign=f.id;ring.append(image);
   const label=document.createElement('strong');label.textContent=f.name;
   const sub=document.createElement('span');sub.className='psn-frame-requirement';sub.textContent=f.seasonal?seasonalLabel(f.id):f.level?'Level '+f.level:f.req?'Platinum trophy':'Default';
   const lock=document.createElement('i');lock.className='fas '+(!unlockedFrames.has(f.id)?'fa-lock':'fa-check');lock.setAttribute('aria-hidden','true');
   button.append(ring,label,sub,lock);
   button.onmouseenter=()=>{if(typeof playUiHover==='function')playUiHover();};
   button.onclick=()=>{
    if(!unlocked(f.id)){if(typeof playUiError==='function')playUiError();if(f.seasonal){if(typeof showToastNotification==='function')showToastNotification(f.name,'Sign in during the event to unlock this frame.');syncSeasonal();}else if(typeof showLockedRewardToast==='function')showLockedRewardToast('Frame Locked','rew_frame_'+f.id,'modal-sys-avatar');return;}
    pending=f.id;syncSelection(grid,current);syncSelection(seasonalGrid,current);if(typeof playUiClick==='function')playUiClick();
   };
   (f.seasonal?seasonalFragment:fragment).append(button);
  }
  grid.replaceChildren(fragment);seasonalGrid.replaceChildren(seasonalFragment);grid.dataset.frameSignature=signature;
 }
 syncSelection(grid,current);syncSelection(seasonalGrid,current);
 if(tab==='frames')observePickerFrames(document.getElementById('avatar-frame-selection'));
}
function syncSelection(grid,current){
 for(const button of grid.children){
  const isSelected=button.dataset.frameId===pending;
  button.classList.toggle('selected',isSelected);
  const pressed=String(isSelected);if(button.getAttribute('aria-pressed')!==pressed)button.setAttribute('aria-pressed',pressed);
  button.classList.toggle('equipped',button.dataset.frameId===current);
 }
}
function begin(){warmFrameCatalog();checkEquippedTrophy();pending=selected(userName());setTab('avatars');scan(document,new Set([nameKey(userName())]));}
function confirm(){
 // Avatar and frame selection share the same existing Confirm button.
 if(pending===selected(userName())){scan(document,new Set([nameKey(userName())]));return true;}
 return save(pending);
}
function cancel(){stopPickerFrameObserver();pending=selected(userName());tab='avatars';}
function reject(name,sent,response){
 if(!validName(name)||name!==userName()||!sent||!response?.frameRejected)return;
 const record=own(name);if(record.stamp!==Number(sent.profileAvatarFrameUpdatedAt))return;
 writeOwn(name,normalize(response.profileAvatarFrame),Math.max(0,Number(response.profileAvatarFrameUpdatedAt)||0));
 refresh(name);if(typeof showToastNotification==='function')showToastNotification('Avatar Frame','The frame is not available yet. Please try again after syncing your rewards.');
}
function crop(active){
 const tabs=document.getElementById('avatar-picker-tabs');if(tabs)tabs.hidden=active;
 const panel=document.getElementById('avatar-frame-selection');if(panel)panel.hidden=active||tab!=='frames';
 if(!active)setTab(tab);
}
window.addEventListener('storage',event=>{
 const name=userName();
 if(!validName(name))return;
 if(event.key===name+'_psn_seasonal_frames'){seasonalOwner='';seasonalState=null;window.__rewardsViewDirty=true;if(tab==='frames'&&document.getElementById('modal-sys-avatar')?.classList.contains('show'))render();window.refreshTrophyRewardSidebarCounts?.();if(typeof psnIsViewVisible==='function'&&psnIsViewVisible('view-rewards'))window.renderRewardsView?.({replayEntry:false});return;}
 if(event.key!==name+'_psn_avatar_frame')return;
 ownName='';ownRecord=null;
 scan(document,new Set([nameKey(name)]));
 window.syncPsnRewardApplyButtons?.('frame');
});
window.PSNAvatarFrames={frames,normalize,selected,attribute,apply,ingest,payload,scan,refresh,unlocked,save,checkEquippedTrophy,previewMarkup,artworkUrl,begin,confirm,cancel,reject,crop,setTab,render,seasonalLabel,seasonalSignature,ingestSeasonal,syncSeasonal,flushSeasonalPopup,resetSeasonalPopup};
window.openAvatarFrameTab=()=>{if(typeof playUiClick==='function')playUiClick();setTab('frames');};
window.openAvatarImageTab=()=>{if(typeof playUiClick==='function')playUiClick();setTab('avatars');};
})();
