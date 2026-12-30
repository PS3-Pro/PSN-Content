function psnEscapeHtmlEntity(ch){
switch(ch){case '&':return '&amp;';case '<':return '&lt;';case '>':return '&gt;';case '"':return '&quot;';case "'":return '&#39;';default:return ch;}
}
function psnEscapeHtmlEntityPadded(ch){
return ch === "'" ? '&#039;':psnEscapeHtmlEntity(ch);
}

window.toggleUxSounds = function(){
let toggle = document.getElementById('ux-sounds-toggle');
let isChecked = toggle.checked;
saveState(STORAGE_KEY_UX,isChecked ? "1":"0");
psnSoundEffectsVolume.toggleChanged();
if(typeof markProfileSettingsChanged === 'function')markProfileSettingsChanged();
if(isChecked){
playUiSwitchOn();
}else{
const soundNode = document.getElementById('sound-ui-switch-off');
if(soundNode&&!window.psnLabOff('sounds')){
soundNode.currentTime = 0;
soundNode.volume = 0.6*psnSoundEffectsVolume.gain();
soundNode.play();
}
}
if(typeof broadcastProfileUpdate === 'function')broadcastProfileUpdate();
}
window.toggleAudio = function(){
let isChecked = document.getElementById('audio-toggle').checked;
saveState(STORAGE_KEY_AUDIO,isChecked ? "1":"0");
psnBackgroundMusicVolume.toggleChanged();
if(typeof markProfileSettingsChanged === 'function')markProfileSettingsChanged();
if(isChecked){
playUiSwitchOn();
}else{
playUiSwitchOff();
}
let audioEl = document.getElementById('background_music');
if(audioEl){
if(isChecked && window.psnGameTheme?.isMixing()){
// Preserve any active crossfade; the theme runtime will settle it.
}else if(isChecked && window.psnGameTheme?.isActive()){
audioEl.pause();
}else if(isChecked){
if(!psnSeasonalBackgroundMusic.deferStartup()){
psnMusicFade.volume(audioEl,psnBackgroundMusicVolume.gain());
audioEl.play().catch(e => console.log("Waiting user interaction..."));
}
}else{
audioEl.pause();
}
}
window.psnGameTheme?.settingsChanged();
if(typeof broadcastProfileUpdate === 'function')broadcastProfileUpdate();
}
window.toggleChatSound = function(){
let isChecked = document.getElementById('chat-sound-toggle').checked;
saveState(STORAGE_KEY_CHAT_SOUND,isChecked ? "1":"0");
if(typeof markProfileSettingsChanged === 'function')markProfileSettingsChanged();
if(isChecked){
playUiSwitchOn();
}else{
playUiSwitchOff();
}
if(typeof broadcastProfileUpdate === 'function')broadcastProfileUpdate();
}
window.toggleDirectChatSound = function(){
let isChecked = document.getElementById('direct-chat-sound-toggle').checked;
saveState(STORAGE_KEY_DIRECT_CHAT_SOUND,isChecked ? "1":"0");
if(typeof markProfileSettingsChanged === 'function')markProfileSettingsChanged();
if(isChecked){
playUiSwitchOn();
}else{
playUiSwitchOff();
}
if(typeof broadcastProfileUpdate === 'function')broadcastProfileUpdate();
}
window.toggleAutoFollowPosts = function(){
let isChecked = document.getElementById('auto-follow-posts-toggle').checked;
saveState(STORAGE_KEY_AUTO_FOLLOW_POSTS,isChecked ? "1":"0");
if(typeof markProfileSettingsChanged === 'function')markProfileSettingsChanged();
if(isChecked){
playUiSwitchOn();
}else{
playUiSwitchOff();
}
if(typeof broadcastProfileUpdate === 'function')broadcastProfileUpdate();
}
function isRecentlyVisitedVisible(){
return loadState(STORAGE_KEY_RECENTLY_VISITED_VISIBLE)!== "0";
}
window.isRecentlyVisitedVisible = isRecentlyVisitedVisible;
function applyRecentlyVisitedVisibilitySetting(){
const enabled = isRecentlyVisitedVisible();
const toggle = document.getElementById('recently-visited-visibility-toggle');
if(toggle)toggle.checked = enabled;
if(typeof window.renderRecentlyVisited === 'function')window.renderRecentlyVisited();
return enabled;
}
window.applyRecentlyVisitedVisibilitySetting = applyRecentlyVisitedVisibilitySetting;
window.toggleRecentlyVisitedVisibility = function(){
const toggle = document.getElementById('recently-visited-visibility-toggle');
const enabled = !!(toggle && toggle.checked);
saveState(STORAGE_KEY_RECENTLY_VISITED_VISIBLE,enabled ? "1":"0");
applyRecentlyVisitedVisibilitySetting();
if(typeof markProfileSettingsChanged === 'function')markProfileSettingsChanged();
if(enabled)playUiSwitchOn();
else playUiSwitchOff();
if(typeof broadcastProfileUpdate === 'function')broadcastProfileUpdate();
};
const PSN_LIQUID_GLASS_KEY = 'psn_liquid_glass_nav_v1';
let psnLiquidGlassMedia = null;
function psnLiquidGlassViewportChanged(){applyCardBlurSetting();}
function applyLiquidGlassSetting(active,mode){
const enabled = loadState(PSN_LIQUID_GLASS_KEY)=== '1';
const toggle = document.getElementById('liquid-glass-toggle');
const eligible = !!active && enabled && mode !== '0';
if(active && !psnLiquidGlassMedia && typeof window.matchMedia === 'function'){
psnLiquidGlassMedia = window.matchMedia('(max-width:768px)');
if(typeof psnLiquidGlassMedia.addEventListener === 'function')psnLiquidGlassMedia.addEventListener('change',psnLiquidGlassViewportChanged);
else psnLiquidGlassMedia.addListener?.(psnLiquidGlassViewportChanged);
}else if(!active && psnLiquidGlassMedia){
if(typeof psnLiquidGlassMedia.removeEventListener === 'function')psnLiquidGlassMedia.removeEventListener('change',psnLiquidGlassViewportChanged);
else psnLiquidGlassMedia.removeListener?.(psnLiquidGlassViewportChanged);
psnLiquidGlassMedia = null;
}
const mobile = psnLiquidGlassMedia?.matches === true;
const available = mobile && mode !== '0';
if(toggle){
if(toggle.disabled === available)toggle.disabled = !available;
const checked = available && enabled;
if(toggle.checked !== checked)toggle.checked = checked;
psnSetSettingUnavailable(toggle.closest('.setting-item'),!available);
}
const status = document.getElementById('liquid-glass-status');
if(status){
if(status.hidden !== available)status.hidden = available;
if(!available){
const message = mobile ? 'Requires Blur Effect.':'Supported only on mobile devices.';
const label = status.querySelector('span');
if(label && label.textContent !== message)label.textContent = message;
}
}
const useGlass = eligible && mobile;
const root = document.documentElement;
const refracts = useGlass && !!window.CSS?.supports('backdrop-filter','blur(2px) url("#psn-nav-liquid-refraction")');
const defs = document.getElementById('psn-nav-liquid-glass-defs');
if(refracts && !defs){
const template = document.getElementById('psn-nav-liquid-glass-template');
if(template)document.body.append(template.content.cloneNode(true));
}else if(!refracts && defs)defs.remove();
root.classList.toggle('psn-liquid-glass',useGlass);
}
window.toggleLiquidGlass = function(){
const toggle = document.getElementById('liquid-glass-toggle');
if(!toggle || toggle.disabled)return;
const enabled = toggle.checked;
saveState(PSN_LIQUID_GLASS_KEY,enabled ? '1':'0');
applyCardBlurSetting();
if(enabled)playUiSwitchOn();else playUiSwitchOff();
};
const PSN_MEDIUM_BLUR_KEY = 'psn_interface_blur_medium_v1';
function getPsnBlurMode(){
let medium = loadState(PSN_MEDIUM_BLUR_KEY);
if(medium === null){
const legacyKey = 'psn_interface_blur_auto_v1';
const legacy = loadState(legacyKey);
if(legacy !== null){
medium = legacy === '1' ? '1':'0';
if(saveState(PSN_MEDIUM_BLUR_KEY,medium)!== false)localStorage.removeItem(getUserKey(legacyKey));
}
}
return medium === '1' ? 'medium':(loadState(STORAGE_KEY_INTERFACE_BLUR)=== '0' ? '0':'1');
}
function isCardBlurEnabled(){
return getPsnBlurMode()=== '1';
}
window.isCardBlurEnabled = isCardBlurEnabled;
function applyCardBlurSetting(){
cleanupPsnLegacyBlurStorage();
const mode = getPsnBlurMode();
const root = document.documentElement;
const body = document.body;
const user = localStorage.getItem('psn_username');
const active = !!user && user !== 'null' && body?.classList.contains('psn-home-interactive')&& !body.classList.contains('ps3-pad-session-exiting');
root.classList.toggle('cards-blur-on',!active || mode === '1');
root.classList.toggle('psn-blur-medium',!!active && mode === 'medium');
root.classList.toggle('psn-blur-off',!!active && mode === '0');
applyLiquidGlassSetting(active,mode);
const control = document.getElementById('psn-blur-mode');
if(control){
if(control.dataset.mode !== mode)control.dataset.mode = mode;
const radio = control.querySelector(mode === 'medium' ? '#psn-blur-mode-medium':mode === '0' ? '#psn-blur-mode-off':'#psn-blur-mode-on');
if(radio && !radio.checked)radio.checked = true;
const tooltip = mode === 'medium' ? 'Medium':mode === '0' ? 'Off':'On';
if(control.title !== tooltip)control.title = tooltip;
}
return mode !== '0';
}
window.applyCardBlurSetting = applyCardBlurSetting;
window.toggleCardBlur = function(mode){
if(!['medium','0','1'].includes(mode))return;
const previous = getPsnBlurMode();
if(mode === previous)return;
const previousManual = loadState(STORAGE_KEY_INTERFACE_BLUR);
const mediumValue = mode === 'medium' ? '1':'0';
if(loadState(PSN_MEDIUM_BLUR_KEY)!== mediumValue)saveState(PSN_MEDIUM_BLUR_KEY,mediumValue);
const manualChanged = mode !== 'medium' && previousManual !== mode;
if(manualChanged)saveState(STORAGE_KEY_INTERFACE_BLUR,mode);
applyCardBlurSetting();
if(manualChanged){
if(typeof markProfileSettingsChanged === 'function')markProfileSettingsChanged();
if(typeof broadcastProfileUpdate === 'function')broadcastProfileUpdate();
}
if(mode === '0')playUiSwitchOff();else playUiSwitchOn();
};
function isCollectionMemoryOptimizationEnabled(){
return loadState(STORAGE_KEY_COLLECTION_MEMORY_OPTIMIZATION)!== "0";
}
window.isCollectionMemoryOptimizationEnabled = isCollectionMemoryOptimizationEnabled;
function applyCollectionMemoryOptimizationSetting(){
const enabled = isCollectionMemoryOptimizationEnabled();
const toggle = document.getElementById('collection-memory-optimization-toggle');
if(toggle)toggle.checked = enabled;
document.documentElement.classList.toggle('collection-memory-optimization-on',enabled);
window.__collectionMemoryOptimizationEnabled = enabled;
if(typeof window.setCollectionMemoryOptimizationEnabled === 'function'){
window.setCollectionMemoryOptimizationEnabled(enabled);
}
return enabled;
}
window.applyCollectionMemoryOptimizationSetting = applyCollectionMemoryOptimizationSetting;
window.toggleCollectionMemoryOptimization = function(){
const toggle = document.getElementById('collection-memory-optimization-toggle');
const enabled = !!(toggle && toggle.checked);
saveState(STORAGE_KEY_COLLECTION_MEMORY_OPTIMIZATION,enabled ? "1":"0");
applyCollectionMemoryOptimizationSetting();
if(typeof markProfileSettingsChanged === 'function')markProfileSettingsChanged();
if(enabled)playUiSwitchOn();
else playUiSwitchOff();
if(typeof broadcastProfileUpdate === 'function')broadcastProfileUpdate();
};
function isAutomaticLibraryScanEnabled(){
return loadState(STORAGE_KEY_AUTO_LIBRARY_SCAN)!== "0";
}
window.isAutomaticLibraryScanEnabled = isAutomaticLibraryScanEnabled;
function updateAutomaticLibraryScanStatus(connectedOverride = null,stateOverride = ''){
const status = document.getElementById('library-auto-scan-status');
if(!status)return;
const globalIcon = document.getElementById('global-status-icon');
const connected = connectedOverride == null
? !!((typeof isPs3CurrentlyConnected === 'function' && isPs3CurrentlyConnected())||(globalIcon && globalIcon.classList.contains('status-dot-connected')))
:!!connectedOverride;
const enabled = connected && isAutomaticLibraryScanEnabled();
const mode = !connected ? '':stateOverride === 'error' ? 'is-error':
stateOverride === 'scanning' ? 'is-scanning':enabled ? 'is-enabled':'is-disabled';
for(const name of['is-visible','is-enabled','is-disabled','is-scanning','is-error']){
const wanted = name === 'is-visible' ? connected:name === mode;
if(status.classList.contains(name)!== wanted)status.classList.toggle(name,wanted);
}
if(!connected){
if(status.hasAttribute('aria-label'))status.removeAttribute('aria-label');
return;
}
const fullLabel = status.querySelector('.library-auto-scan-label-full');
const stateLabel = status.querySelector('.library-auto-scan-state');
const icon = status.querySelector('.library-auto-scan-icon');
const fullText = mode === 'is-scanning' ? 'Scanning…':'Auto Scan';
const stateText = mode === 'is-error' ? 'Error':mode === 'is-disabled' ? 'Off':'';
const iconClass = mode === 'is-scanning' ? 'fas fa-arrows-rotate fa-spin library-auto-scan-icon':'fas fa-circle library-auto-scan-icon';
const aria = 'Automatic Scan: ' +(mode === 'is-error' ? 'Error':mode === 'is-scanning' ? 'Scanning':enabled ? 'On':'Off');
if(fullLabel && fullLabel.textContent !== fullText)fullLabel.textContent = fullText;
if(stateLabel && stateLabel.textContent !== stateText)stateLabel.textContent = stateText;
if(icon && icon.className !== iconClass)icon.className = iconClass;
if(status.getAttribute('aria-label')!== aria)status.setAttribute('aria-label',aria);
}
window.updateAutomaticLibraryScanStatus = updateAutomaticLibraryScanStatus;
window.toggleAutomaticLibraryScan = function(){
const toggle = document.getElementById('automatic-library-scan-toggle');
const enabled = !!(toggle && toggle.checked);
saveState(STORAGE_KEY_AUTO_LIBRARY_SCAN,enabled ? "1":"0");
updateAutomaticLibraryScanStatus();
if(!enabled && typeof cancelScheduledAutomaticPs3Scan === 'function')cancelScheduledAutomaticPs3Scan();
if(typeof markProfileSettingsChanged === 'function')markProfileSettingsChanged();
if(enabled)playUiSwitchOn();
else playUiSwitchOff();
if(typeof broadcastProfileUpdate === 'function')broadcastProfileUpdate();
if(enabled && typeof isPs3CurrentlyConnected === 'function' && isPs3CurrentlyConnected()&& typeof shouldRunAutomaticPs3Scan === 'function' && shouldRunAutomaticPs3Scan()){
setTimeout(()=> scanConsoleAndReload(true),0);
}
};
const psnDonation ={session:null,popup:null,busy:false,waiting:false,checking:false,refreshRequested:false,lastCheckAt:-Infinity,lastCheckedSocket:null,url:''};
let psnItemFocusCleanup = null;
window.clearPsnItemFocus = function(){
psnItemFocusCleanup?.();
};
window.lockPsnItemFocus = function(row,duration,onEnd){
window.clearPsnItemFocus();
if(document.body?.classList.contains('site-disclaimer-input-lock')|| !row?.isConnected || !row.getClientRects().length || row.closest('[inert],[hidden]')){onEnd?.();return false;}
const locked = new Set(),temporaryTab = new Set();
const controller = new AbortController();
const opts ={capture:true,passive:false,signal:controller.signal};
let timer,observer;
const cleanup =()=>{
if(psnItemFocusCleanup !== cleanup)return;
psnItemFocusCleanup = null;
clearTimeout(timer);
observer?.disconnect();
controller.abort();
for(const sibling of locked)sibling.removeAttribute('inert');
for(const element of temporaryTab)if(element.getAttribute('tabindex')=== '-1')element.removeAttribute('tabindex');
onEnd?.();
};
psnItemFocusCleanup = cleanup;
const sync =()=>{
if(!row.isConnected || !row.getClientRects().length || row.closest('[hidden]')|| getComputedStyle(row).visibility === 'hidden'){cleanup();return;}
const next = new Set();
for(let node = row;node && node !== document.body;node = node.parentElement){
const parent = node.parentElement;
if(!parent)break;
for(const sibling of parent.children){
if(sibling === node || sibling.matches('script,style,link,template'))continue;
if(locked.has(sibling)|| !sibling.hasAttribute('inert')){
next.add(sibling);
if(!sibling.hasAttribute('inert'))sibling.setAttribute('inert','');
}
}
}
for(const sibling of locked)if(!next.has(sibling))sibling.removeAttribute('inert');
locked.clear();for(const sibling of next)locked.add(sibling);
};
sync();
if(psnItemFocusCleanup !== cleanup)return false;
if(typeof clearPsnStableHover === 'function')clearPsnStableHover();
observer = new MutationObserver(sync);
for(let node = row;node && node !== document.documentElement;node = node.parentElement){
observer.observe(node,{childList:true,attributes:true,attributeFilter:['hidden','style','class']});
}
const actionSelector = 'button,a[href],input,select,textarea,[contenteditable="true"],[role="button"],[onclick],[tabindex]:not([tabindex="-1"])';
const controls =()=>[row,...row.querySelectorAll(actionSelector)].filter(element => element.matches(actionSelector)&& !element.matches(':disabled,[aria-disabled="true"],input[type="hidden"]')&& !element.closest('[inert],[hidden]')&& element.getClientRects().length && getComputedStyle(element).visibility !== 'hidden');
const focus = element =>{
if(!element.hasAttribute('tabindex')&& element.tabIndex < 0){element.setAttribute('tabindex','-1');temporaryTab.add(element);}
element.focus({preventScroll:true});
};
const block = event =>{
if(event.target instanceof Node && row.contains(event.target))return;
if(event.cancelable)event.preventDefault();
event.stopImmediatePropagation();
};
for(const type of['pointerdown','pointerup','pointerover','mouseover','click','contextmenu','wheel','touchstart','touchmove'])window.addEventListener(type,block,opts);
window.addEventListener('click',event =>{
const action = event.target?.closest?.(actionSelector);
if(action && row.contains(action)&& !action.matches('input,textarea,select,[contenteditable="true"],:disabled,[aria-disabled="true"]'))cleanup();
},opts);
window.addEventListener('keydown',event =>{
const key = event.key;
const stop =()=>{event.preventDefault();event.stopImmediatePropagation();};
if(key === 'Escape'){stop();cleanup();return;}
if(event.ctrlKey || event.metaKey || event.altKey)return;
const active = document.activeElement;
const inside = row.contains(active);
const editable = inside && active.matches('input,textarea,select,[contenteditable="true"]');
if(editable && key !== 'Tab')return;
if(key === 'Tab' || /^Arrow/.test(key)){
stop();
const items = controls();if(!items.length)return;
const index = items.indexOf(active),back = event.shiftKey || key === 'ArrowLeft' || key === 'ArrowUp';
focus(items[index < 0 ?(back ? items.length-1:0):(index +(back ? -1:1)+ items.length)% items.length]);
return;
}
if(key === 'Enter' || key === ' '){
stop();if(event.repeat)return;
const items = controls(),target = items.includes(active)? active:items[0];
if(target){focus(target);target.click();}
return;
}
if(!inside)stop();
},opts);
timer = setTimeout(cleanup,duration);
return true;
};
window.highlightPsnItem = function(row,className,duration){
if(!row?.isConnected || !row.getClientRects().length)return false;
window.clearPsnItemFocus();
row.classList.remove(className);
void row.offsetWidth;
row.classList.add(className);
return window.lockPsnItemFocus(row,duration,()=> row.classList.remove(className));
};
window.openSupportDonationSetting = function(event){
if(event){event.preventDefault();event.stopPropagation();}
if(typeof playUiClick === 'function')playUiClick();
const reveal =()=>{
const epoch = window.getPsnNavigationEpoch();
const reduced = window.matchMedia('(prefers-reduced-motion: reduce)').matches;
const isCurrent =()=> window.isPsnNavigationEpochCurrent(epoch)&& psnIsViewVisible('view-settings');
const scrollToDonation =()=>{
if(!isCurrent())return;
const row = document.getElementById('support-project-setting');
const scroller = document.getElementById('scroll-area');
if(!row)return;
if(row.classList.contains('anim-reveal'))resetRevealTargetToStatic(row,'anim-reveal');
const behavior = reduced ? 'instant':'smooth';
if(scroller && scroller.contains(row)){
const area = scroller.getBoundingClientRect();
const item = row.getBoundingClientRect();
const top = scroller.scrollTop + item.top - area.top - scroller.clientTop -(scroller.clientHeight - item.height)/ 2;
scroller.scrollTo({top:Math.max(0,Math.min(top,scroller.scrollHeight - scroller.clientHeight)),behavior});
}else row.scrollIntoView({behavior,block:'center'});
window.focusPsnNotificationDestination(row,{duration:5000,scroll:false});
};
requestAnimationFrame(()=>{
if(!isCurrent())return;
const view = document.getElementById('view-settings');
const entry = !reduced && view?.getAnimations?.().find(animation => animation.animationName === 'view-enter' && animation.playState === 'running');
if(entry)entry.finished.then(()=> requestAnimationFrame(scrollToDonation),()=> requestAnimationFrame(scrollToDonation));
else requestAnimationFrame(scrollToDonation);
});
};
if(psnIsViewVisible('view-settings'))reveal();
else window.switchView('view-settings',false,false,reveal);
};
function supportDonationModal(){return document.getElementById('modal-support-donation');}
function supportDonationCurrent(session=psnDonation.session){return !!session && session===psnDonation.session && isPsnAccountSessionCurrent(session)&& supportDonationModal()?.style.display==='flex';}
function supportDonationText(text){document.getElementById('support-donation-status').textContent=text;}
function supportDonationButton(text,disabled=false){const b=document.getElementById('support-donation-continue');b.textContent=text;b.disabled=disabled;}
function closeSupportDonationPopup(){try{if(psnDonation.popup && !psnDonation.popup.closed)psnDonation.popup.close();}catch(_){}psnDonation.popup=null;}
function closeSupportDonationModal(success=false){
if(success===true || psnDonation.busy)closeSupportDonationPopup();
else psnDonation.popup=null;
psnDonation.session=null;psnDonation.busy=false;psnDonation.waiting=false;psnDonation.checking=false;psnDonation.refreshRequested=false;psnDonation.lastCheckAt=-Infinity;psnDonation.lastCheckedSocket=null;psnDonation.url='';
document.removeEventListener('visibilitychange',resumeSupportDonation);window.removeEventListener('focus',resumeSupportDonation);
const modal=supportDonationModal();if(!modal)return;
modal.classList.remove('show');setTimeout(()=>{if(!psnDonation.session)modal.style.display='none';},300);
}
function finishSupportDonation(){
if(!supportDonationCurrent()|| !psnDonation.waiting || !isRgbThemeUnlocked())return false;
closeSupportDonationModal(true);
return true;
}
function supportDonationConfirmed(session=psnDonation.session){
if(!supportDonationCurrent(session)|| !psnDonation.waiting || finishSupportDonation())return;
supportDonationText('Payment confirmed. Unlocking your rewards…');
supportDonationButton('CONFIRMED',true);
if(document.hidden || psnDonation.refreshRequested || typeof socketChat==='undefined' || !socketChat?.connected)return;
psnDonation.refreshRequested=true;
const socket=socketChat;
socket.timeout(20000).emit('request_profile_sync',{forceRefresh:true,sections:['trophiesData'],includeCore:true,reason:'patreon-payment',at:Date.now()},(err,result)=>{
if(!supportDonationCurrent(session))return;
psnDonation.refreshRequested=false;
if(!finishSupportDonation()){
supportDonationText('Payment confirmed. Reconnect or check again to restore your rewards.');
supportDonationButton('RECHECK / REOPEN PATREON');
}
});
}
function checkSupportDonation(session=psnDonation.session){
if(!supportDonationCurrent(session)|| !psnDonation.waiting || finishSupportDonation()|| document.hidden || psnDonation.checking || psnDonation.refreshRequested)return;
if(typeof socketChat==='undefined' || !socketChat?.connected)return;
const socket=socketChat,now=performance.now();
if(psnDonation.lastCheckedSocket===socket.id && now-psnDonation.lastCheckAt<2100)return;
psnDonation.lastCheckAt=now;psnDonation.lastCheckedSocket=socket.id;
psnDonation.checking=true;
socket.timeout(8000).emit('patreon_status',{},(err,result)=>{
if(!supportDonationCurrent(session))return;
psnDonation.checking=false;
if(socket!==socketChat || !socket.connected || !psnDonation.waiting || finishSupportDonation())return;
if(!err && result?.success){
if(result.paid)supportDonationConfirmed(session);
else if(result.linked && !psnDonation.url)supportDonationText('Patreon connected. Complete your membership payment, then return here.');
}
});
}
function resumeSupportDonation(){if(!document.hidden && psnDonation.waiting)checkSupportDonation();}
function openSupportDonationModal(){
window.clearPsnItemFocus();
if(typeof socketChat==='undefined' || !socketChat?.connected || window.isProfileLoaded!==true){if(typeof showToastNotification==='function')showToastNotification('Support the Project','Connect to the server first.');return;}
const modal=supportDonationModal();if(!modal || psnDonation.session)return;
psnDonation.session=capturePsnAccountSession();
modal.style.display='flex';requestAnimationFrame(()=>requestAnimationFrame(()=>{if(psnDonation.session)modal.classList.add('show');}));
if(isRgbThemeUnlocked()){supportDonationText('Thank you! Your supporter rewards are already unlocked.');supportDonationButton('CONFIRMED',true);}
else{supportDonationText('Sign in to Patreon and complete your membership payment to unlock your rewards.');supportDonationButton('CONTINUE WITH PATREON');}
document.addEventListener('visibilitychange',resumeSupportDonation);window.addEventListener('focus',resumeSupportDonation);
if(!isRgbThemeUnlocked())startSupportDonation();
}
function startSupportDonation(){
const session=psnDonation.session;
if(!supportDonationCurrent(session)|| psnDonation.busy)return;
if(psnDonation.url){window.open(psnDonation.url,'_blank','noopener,noreferrer');psnDonation.url='';supportDonationButton('RECHECK / REOPEN PATREON');supportDonationText('Complete your payment in Patreon, then return here.');return;}
if(typeof socketChat==='undefined' || !socketChat?.connected){supportDonationText('Reconnect to the server and try again.');return;}
psnDonation.busy=true;supportDonationButton('CONNECTING…',true);
closeSupportDonationPopup();
try{psnDonation.popup=window.open('about:blank','_blank','popup,width=540,height=760');if(psnDonation.popup)psnDonation.popup.opener=null;}catch(_){psnDonation.popup=null;}
socketChat.timeout(10000).emit('patreon_begin',{},(err,result)=>{
if(!supportDonationCurrent(session))return;
psnDonation.busy=false;
let url;try{url=new URL(result?.url);if(url.origin!=='https://www.patreon.com' || url.pathname!=='/oauth2/authorize')url=null;}catch(_){url=null;}
if(err || !result?.success || !url){closeSupportDonationPopup();supportDonationText(result?.message || 'Could not open Patreon. Try again.');supportDonationButton('TRY AGAIN');return;}
psnDonation.waiting=true;
if(finishSupportDonation())return;
try{if(!psnDonation.popup || psnDonation.popup.closed)throw new Error();psnDonation.popup.location.replace(url.href);supportDonationButton('RECHECK / REOPEN PATREON');supportDonationText('Complete your payment in Patreon, then return here.');}
catch(_){psnDonation.url=url.href;supportDonationButton('OPEN PATREON');supportDonationText('Tap to open the secure Patreon page.');}
});
}
function getSelfDeleteAccountModal(){
return document.getElementById('modal-self-delete-account');
}
function setSelfDeleteAccountStatus(message = '',state = ''){
const status = document.getElementById('self-delete-account-status');
if(!status)return;
status.textContent = String(message || '');
status.classList.toggle('is-error',state === 'error');
status.classList.toggle('is-working',state === 'working');
}
function updateSelfDeleteAccountConfirmation(){
const modal = getSelfDeleteAccountModal();
const confirmButton = document.getElementById('self-delete-account-confirm');
if(!modal || !confirmButton)return false;
const userName = String(modal.dataset.userName || '');
const typedName = String(document.getElementById('self-delete-account-name')?.value || '');
const typedWord = String(document.getElementById('self-delete-account-word')?.value || '');
const password = String(document.getElementById('self-delete-account-password')?.value || '');
const ready = !modal.classList.contains('is-busy')&& !!userName && typedName === userName && typedWord === 'DELETE' && password.length > 0;
confirmButton.disabled = !ready;
return ready;
}
window.updateSelfDeleteAccountConfirmation = updateSelfDeleteAccountConfirmation;
function bindSelfDeleteAccountModal(){
const modal = getSelfDeleteAccountModal();
if(!modal)return;
if(modal.parentNode !== document.body)document.body.appendChild(modal);
if(modal.dataset.bound === '1')return;
modal.dataset.bound = '1';
['self-delete-account-password','self-delete-account-name','self-delete-account-word'].forEach(id =>{
const input = document.getElementById(id);
if(input)input.addEventListener('input',updateSelfDeleteAccountConfirmation,{passive:true});
});
modal.addEventListener('pointerdown',event =>{
if(event.target === modal)window.closeSelfDeleteAccountModal(event);
});
}
window.openSelfDeleteAccountModal = function(event){
if(event){
event.preventDefault();
event.stopPropagation();
}
const userName = String(localStorage.getItem('psn_username')|| '').trim();
if(!userName || window.isProfileLoaded !== true){
if(typeof playUiError === 'function')playUiError();
if(typeof showToastNotification === 'function')showToastNotification('Delete Account','Sign in before deleting your account.');
return false;
}
if(!(typeof socketChat !== 'undefined' && socketChat && socketChat.connected)){
if(typeof playUiError === 'function')playUiError();
if(typeof showToastNotification === 'function')showToastNotification('Delete Account','Reconnect to the server before deleting your account.');
return false;
}
const modal = getSelfDeleteAccountModal();
if(!modal)return false;
bindSelfDeleteAccountModal();
modal.dataset.userName = userName;
modal.classList.remove('is-busy');
const user = document.getElementById('self-delete-account-user');
const password = document.getElementById('self-delete-account-password');
const name = document.getElementById('self-delete-account-name');
const word = document.getElementById('self-delete-account-word');
const confirmButton = document.getElementById('self-delete-account-confirm');
const cancelButton = modal.querySelector('.self-delete-account-cancel');
const closeButton = modal.querySelector('.sys-modal-close');
if(user)user.textContent = userName;
const usernameField = document.getElementById('self-delete-account-username');
if(usernameField)usernameField.value = userName;
if(password)password.value = '';
if(name){name.value = '';name.placeholder = userName;}
if(word)word.value = '';
if(confirmButton)confirmButton.innerHTML = '<i class="fas fa-trash-alt"></i> DELETE ACCOUNT';
if(cancelButton)cancelButton.disabled = false;
if(closeButton)closeButton.disabled = false;
setSelfDeleteAccountStatus('Enter your current password and both confirmation values.');
updateSelfDeleteAccountConfirmation();
modal.style.display = 'flex';
requestAnimationFrame(()=> requestAnimationFrame(()=> modal.classList.add('show')));
if(typeof playUiClick === 'function')playUiClick();
if(typeof window.scheduleInterfaceTranslationAfterUiChange === 'function')window.scheduleInterfaceTranslationAfterUiChange(modal);
return true;
};
window.closeSelfDeleteAccountModal = function(event){
if(event){
event.preventDefault();
event.stopPropagation();
}
const modal = getSelfDeleteAccountModal();
if(!modal || modal.classList.contains('is-busy'))return false;
modal.classList.remove('show');
if(typeof playUiBack === 'function')playUiBack();
setTimeout(()=>{
if(!modal.classList.contains('show')){
modal.style.display = 'none';
delete modal.dataset.userName;
['self-delete-account-password','self-delete-account-name','self-delete-account-word'].forEach(id =>{
const input = document.getElementById(id);
if(input)input.value = '';
});
setSelfDeleteAccountStatus('');
updateSelfDeleteAccountConfirmation();
}
},300);
return true;
};
window.confirmSelfDeleteAccount = function(event){
if(event){
event.preventDefault();
event.stopPropagation();
}
const modal = getSelfDeleteAccountModal();
if(!modal || modal.classList.contains('is-busy')|| !updateSelfDeleteAccountConfirmation())return false;
if(!(typeof socketChat !== 'undefined' && socketChat && socketChat.connected)){
setSelfDeleteAccountStatus('Server connection was lost. Reconnect and try again.','error');
if(typeof playUiError === 'function')playUiError();
return false;
}
const userName = String(modal.dataset.userName || '');
const password = String(document.getElementById('self-delete-account-password')?.value || '');
const confirmName = String(document.getElementById('self-delete-account-name')?.value || '');
const confirmWord = String(document.getElementById('self-delete-account-word')?.value || '');
if(!userName || confirmName !== userName || confirmWord !== 'DELETE' || !password)return false;
modal.classList.add('is-busy');
const confirmButton = document.getElementById('self-delete-account-confirm');
const cancelButton = modal.querySelector('.self-delete-account-cancel');
const closeButton = modal.querySelector('.sys-modal-close');
if(confirmButton){
confirmButton.disabled = true;
confirmButton.innerHTML = '<i class="fas fa-circle-notch fa-spin"></i> DELETING…';
}
if(cancelButton)cancelButton.disabled = true;
if(closeButton)closeButton.disabled = true;
setSelfDeleteAccountStatus('Verifying password and deleting your account…','working');
let settled = false;
const finish = response =>{
if(settled)return;
settled = true;
if(!modal.isConnected)return;
if(!response || response.success !== true){
modal.classList.remove('is-busy');
if(confirmButton)confirmButton.innerHTML = '<i class="fas fa-trash-alt"></i> DELETE ACCOUNT';
if(cancelButton)cancelButton.disabled = false;
if(closeButton)closeButton.disabled = false;
setSelfDeleteAccountStatus((response && response.message)|| 'Could not delete this account.','error');
updateSelfDeleteAccountConfirmation();
if(typeof playUiError === 'function')playUiError();
return;
}
setSelfDeleteAccountStatus('Account deleted. Signing out…','working');
};
const payload ={password,confirmName,confirmWord};
try{
if(typeof socketChat.timeout === 'function'){
socketChat.timeout(12000).emit('delete_own_account',payload,(err,response)=> finish(err ?{success:false,message:'The server did not confirm the deletion. Please try again.'}:response));
}else{
socketChat.emit('delete_own_account',payload,response => finish(response));
setTimeout(()=> finish({success:false,message:'The server did not confirm the deletion. Please try again.'}),12000);
}
}catch(error){
finish({success:false,message:'Could not send the deletion request.'});
}
return true;
};
const psnUiAudioBuffers = new Map();
const psnUiAudioLoads = new Map();
const psnUiAudioRetryAt = new Map();
let psnUiAudioContext = null;
function getPsnUiSoundBufferId(id){
return id === 'sound-ui-remove' ? 'sound-ui-error':id;
}
function enablePsnUiNativePreload(id){
const node = document.getElementById(id);
if(node && node.preload === 'none')node.preload = 'auto';
}
function enablePsnUiNativeBufferFallback(id){
enablePsnUiNativePreload(id);
if(id === 'sound-ui-error')enablePsnUiNativePreload('sound-ui-remove');
}
function getPsnUiAudioContext(){
if(psnUiAudioContext)return psnUiAudioContext;
const AudioContextClass = window.AudioContext || window.webkitAudioContext;
if(!AudioContextClass)return null;
try{
psnUiAudioContext = new AudioContextClass({latencyHint:'interactive'});
}catch(e){
try{psnUiAudioContext = new AudioContextClass();}catch(err){return null;}
}
return psnUiAudioContext;
}
function getPsnUiSoundUrl(soundNode){
if(!soundNode)return '';
const source = soundNode.querySelector('source');
return soundNode.currentSrc || soundNode.src ||(source && source.src)|| '';
}
function decodePsnUiAudioData(context,arrayBuffer){
return new Promise((resolve,reject)=>{
let settled = false;
const ok = buffer =>{if(!settled){settled = true;resolve(buffer);}};
const fail = error =>{if(!settled){settled = true;reject(error);}};
try{
const result = context.decodeAudioData(arrayBuffer,ok,fail);
if(result && typeof result.then === 'function')result.then(ok,fail);
}catch(error){
fail(error);
}
});
}
function preloadPsnUiSound(id){
id = getPsnUiSoundBufferId(id);
if(psnUiAudioBuffers.has(id))return Promise.resolve(psnUiAudioBuffers.get(id));
if(psnUiAudioLoads.has(id))return psnUiAudioLoads.get(id);
if((psnUiAudioRetryAt.get(id)|| 0)> Date.now())return Promise.resolve(null);
const context = getPsnUiAudioContext();
const soundNode = document.getElementById(id);
const url = getPsnUiSoundUrl(soundNode);
if(!context || !url || typeof fetch !== 'function'){
enablePsnUiNativeBufferFallback(id);
return Promise.resolve(null);
}
const load = fetch(url,{cache:'force-cache',mode:'cors',priority:'low'})
.then(response =>{
if(!response.ok)throw new Error(`Audio HTTP ${response.status}`);
return response.arrayBuffer();
})
.then(data => decodePsnUiAudioData(context,data))
.then(buffer =>{
if(buffer){psnUiAudioBuffers.set(id,buffer);psnUiAudioRetryAt.delete(id);}
else{psnUiAudioRetryAt.set(id,Date.now()+15000);enablePsnUiNativeBufferFallback(id);}
return buffer || null;
})
.catch(()=>{psnUiAudioRetryAt.set(id,Date.now()+15000);enablePsnUiNativeBufferFallback(id);return null;})
.finally(()=> psnUiAudioLoads.delete(id));
psnUiAudioLoads.set(id,load);
return load;
}
const psnUiPrioritySoundIds =[
'sound-ui-toggle','sound-ui-enter','sound-ui-back','sound-ui-hover',
'sound-ui-modal','sound-ui-arrow','sound-ui-letter',
'sound-ui-dropdown','sound-ui-dropdown-select','sound-ui-switch-on',
'sound-ui-switch-off','sound-ui-switch-user','sound-ui-success',
'sound-ui-error','sound-ui-remove','sound-ui-input',
'sound-ui-backspace','sound-ui-field','sound-ui-login','sound-ui-logout'
];
let psnUiPrioritySoundsReady = false,psnUiWarmPromise = null;
function preloadPsnUiSounds(){
if(psnUiPrioritySoundsReady || psnUiWarmPromise)return psnUiWarmPromise;
const ids =[...new Set(psnUiPrioritySoundIds.map(getPsnUiSoundBufferId))];
psnUiWarmPromise =(async()=>{
for(let i=0;i<ids.length;i+=3){
if(document.hidden)break;
await Promise.allSettled(ids.slice(i,i+3).map(preloadPsnUiSound));
if(i+3<ids.length)await new Promise(resolve=>setTimeout(resolve,0));
}
psnUiPrioritySoundsReady = ids.every(id=>psnUiAudioBuffers.has(id));
})().finally(()=>{psnUiWarmPromise=null;});
return psnUiWarmPromise;
}
let psnUiLastWarmRequest=0;
function unlockPsnUiAudio(event){
// A running context needs no unlock or bulk warm-up for every typed key.
if(event?.type==='keydown'&&psnUiAudioContext?.state==='running'&&isPsnEditableTextTarget(event.target))return;
const context = getPsnUiAudioContext();
if(!context)return;
if(context.state === 'suspended'){
try{
const resume = context.resume();
if(resume && typeof resume.catch === 'function')resume.catch(()=>{});
}catch(e){}
}
const now=Date.now();
if(!psnUiPrioritySoundsReady&&now-psnUiLastWarmRequest>=15000){
psnUiLastWarmRequest=now;
preloadPsnUiSounds();
}
}
function playPsnUiBuffer(id,volumeParam){
const context = getPsnUiAudioContext();
const buffer = psnUiAudioBuffers.get(getPsnUiSoundBufferId(id));
if(!context || !buffer || context.state !== 'running')return false;
try{
const source = context.createBufferSource();
const gain = context.createGain();
source.buffer = buffer;
// Only these two UI effects get extra Web Audio headroom.
const boost = id === 'sound-ui-hover' ? 1.4:id === 'sound-ui-enter' ? 1.5:1;
gain.gain.value = Math.max(0,Math.min(1,Number(volumeParam))) * boost;
source.connect(gain);
gain.connect(context.destination);
source.start(0);
return true;
}catch(e){
return false;
}
}
function playPsnUiHtmlFallback(soundNode,volumeParam){
if(!soundNode)return;
try{
soundNode.currentTime = 0;
soundNode.volume = Math.max(0,Math.min(1,Number(volumeParam)));
const attempt = soundNode.play();
if(attempt && typeof attempt.catch === 'function')attempt.catch(()=>{});
}catch(e){}
}
let psnUiSoundToggle = null;
function isPsnUiSoundEnabled(){
if(window.psnLabOff('sounds'))return false;
if(!psnUiSoundToggle || !psnUiSoundToggle.isConnected || psnUiSoundToggle.id !== 'ux-sounds-toggle'){
psnUiSoundToggle = document.getElementById('ux-sounds-toggle');
}
return !psnUiSoundToggle || !!psnUiSoundToggle.checked;
}
function playSystemSound(id,volumeParam){
if(!isPsnUiSoundEnabled())return;
volumeParam*=psnSoundEffectsVolume.gain();
window.__uiSoundLastPlayedAt = window.__uiSoundLastPlayedAt ||{};
const now = Date.now();
const last = window.__uiSoundLastPlayedAt[id]|| 0;
if((now - last)< 85)return;
window.__uiSoundLastPlayedAt[id]= now;
if(playPsnUiBuffer(id,volumeParam))return;
const soundNode = document.getElementById(id);
preloadPsnUiSound(id);
playPsnUiHtmlFallback(soundNode,volumeParam);
}
// Load the original Kame/iBox physical synthesizer on demand with the case viewer.
const psnCasePhysicalUrl=document.currentScript?.src?new URL('../../../resources/interface/modern/sounds/interface/physical/kame-physical.1c7b53fa.js',document.currentScript.src).href:'';
const psnCasePhysicalCues=new Set(['case_pull','case_open','case_close','media_out','media_in','book_open','book_close','page_turn','tray_open','tray_close']);
const psnCasePhysicalLast=new Map();
let psnCasePhysicalRequest=null,psnCasePhysicalRetryAt=0;
function ensurePsnCasePhysicalModule(){
if(window.__psnKamePhysicalSounds)return Promise.resolve(window.__psnKamePhysicalSounds);
if(psnCasePhysicalRequest)return psnCasePhysicalRequest;
if(!psnCasePhysicalUrl||Date.now()<psnCasePhysicalRetryAt)return Promise.resolve(null);
psnCasePhysicalRequest=new Promise(resolve=>{
const script=document.createElement('script');script.src=psnCasePhysicalUrl;script.async=true;script.fetchPriority='low';
const finish=()=>{script.onload=script.onerror=null;const engine=window.__psnKamePhysicalSounds||null;if(!engine){script.remove();psnCasePhysicalRetryAt=Date.now()+15000;}resolve(engine);};
script.onload=finish;script.onerror=finish;document.head.appendChild(script);
}).finally(()=>{psnCasePhysicalRequest=null;});
return psnCasePhysicalRequest;
}
function canPlayPsnCasePhysicalSound(){
return !document.hidden&&isPsnUiSoundEnabled()&&psnSoundEffectsVolume.gain()>0;
}
function warmPsnCasePhysicalSounds(){
if(!canPlayPsnCasePhysicalSound())return;
return ensurePsnCasePhysicalModule().then(engine=>{
if(!engine||!canPlayPsnCasePhysicalSound())return;
try{engine.prepare(getPsnUiAudioContext());}catch(_){}
});
}
function playPsnCasePhysicalSound(cue,haptic){
if(haptic&&typeof mobileHaptic==='function')mobileHaptic(haptic);
if(!psnCasePhysicalCues.has(cue)||!canPlayPsnCasePhysicalSound())return;
const now=Date.now();
if(now-(psnCasePhysicalLast.get(cue)||0)<85)return;
psnCasePhysicalLast.set(cue,now);
const context=getPsnUiAudioContext();
if(!context)return;
const attempt=engine=>{
// Never queue a late effect after the associated action has already finished.
if(!engine||!canPlayPsnCasePhysicalSound()||Date.now()-now>100)return;
try{engine.play(context,cue,psnSoundEffectsVolume.gain());}catch(_){}
};
const ready=window.__psnKamePhysicalSounds;
if(context.state==='running'&&ready){attempt(ready);return;}
const engine=ready?Promise.resolve(ready):ensurePsnCasePhysicalModule();
let resume;
try{resume=context.state==='suspended'?context.resume():Promise.resolve();}catch(_){return;}
Promise.all([engine,resume]).then(([module])=>attempt(module)).catch(()=>{});
}
const schedulePsnInitialSoundWarm =()=>{
if(document.hidden)return;
if(typeof requestAnimationFrame === 'function')requestAnimationFrame(()=>setTimeout(preloadPsnUiSounds,0));
else setTimeout(preloadPsnUiSounds,0);
};
if(document.readyState==='loading')document.addEventListener('DOMContentLoaded',schedulePsnInitialSoundWarm,{once:true});
else schedulePsnInitialSoundWarm();
document.addEventListener('visibilitychange',()=>{if(!document.hidden&&!psnUiPrioritySoundsReady)schedulePsnInitialSoundWarm();},{passive:true});
if(!window.__psnUiAudioUnlockBound){
window.__psnUiAudioUnlockBound = true;
['pointerdown','touchstart','keydown'].forEach(eventName =>{
document.addEventListener(eventName,unlockPsnUiAudio,{capture:true,passive:true});
});
}
function isChatNotificationElementVisible(el){
if(!el)return false;
try{
const style = window.getComputedStyle ? window.getComputedStyle(el):null;
if(style &&(style.display === 'none' || style.visibility === 'hidden' || Number(style.opacity || '1')<= 0))return false;
if(el.offsetParent === null && !(el.getClientRects && el.getClientRects().length))return false;
return true;
}catch(e){
return !!(el.offsetWidth || el.offsetHeight ||(el.getClientRects && el.getClientRects().length));
}
}
function isChatNotificationSessionReady(){
const user = localStorage.getItem('psn_username');
if(!user || user === 'null' || user === 'undefined' || user === 'Guest')return false;
if(window.__psnAutoReauthInProgress === true)return false;
const boot = document.getElementById('ps5-boot-container');
if(isChatNotificationElementVisible(boot)&& !boot.classList.contains('psn-boot-released'))return false;
const userSelect = document.getElementById('user-select-screen');
if(isChatNotificationElementVisible(userSelect)&& !userSelect.classList.contains('auth-hidden'))return false;
const loginOverlay = document.getElementById('login-input-overlay');
if(isChatNotificationElementVisible(loginOverlay)||(loginOverlay && loginOverlay.classList.contains('is-visible')))return false;
const nameOverlay = document.getElementById('name-input-overlay');
if(isChatNotificationElementVisible(nameOverlay)||(nameOverlay && nameOverlay.classList.contains('is-visible')))return false;
return true;
}
window.isChatNotificationSessionReady = isChatNotificationSessionReady;
function playChatNotificationSound(toggleId,storageKey,fallbackStorageKey){
if(window.psnLabOff('sounds'))return;
if(!isChatNotificationSessionReady())return;
const sound = document.getElementById('sound-ui-message');
const toggle = document.getElementById(toggleId);
let canPlay = true;
try{
canPlay = toggle ? toggle.checked:(typeof loadState === 'function' ? loadState(storageKey)!== "0":localStorage.getItem(fallbackStorageKey)!== "0");
}catch(e){
canPlay = true;
}
if(!canPlay)return;
if(typeof playNotificationHaptic === 'function')playNotificationHaptic('nudge');
if(sound){
sound.muted = false;
sound.currentTime = 0;
sound.volume = 0.8*psnSoundEffectsVolume.gain();
try{
const attempt = sound.play();
if(attempt && typeof attempt.then === 'function')attempt.catch(e =>{});
}catch(e){}
}
}
function playMessageSound(){
playChatNotificationSound('chat-sound-toggle',STORAGE_KEY_CHAT_SOUND,'psn_chat_sound_state');
}
window.playMessageSound = playMessageSound;
function playDirectMessageSound(){
playChatNotificationSound('direct-chat-sound-toggle',STORAGE_KEY_DIRECT_CHAT_SOUND,'psn_direct_chat_sound_state');
}
window.playDirectMessageSound = playDirectMessageSound;
const SERVER_BACKED_LARGE_STORAGE_PATTERNS =[
/(^|_)psn_user_trophies$/,
/(^|_)psn_wishlist_db$/,
/(^|_)psn_dl_history$/,
/(^|_)ps3_library_favs$/,
/(^|_)psn_local_library$/,
/(^|_)psn_friends_list$/,
/^psn_admin_server_log$/,
/^psn_admin_moderation_log$/
];
function isServerBackedLargeStorageKey(key){
const cleanKey = String(key || '');
return SERVER_BACKED_LARGE_STORAGE_PATTERNS.some(pattern => pattern.test(cleanKey));
}
function cleanupServerBackedLocalStorage(exceptKey = ''){
try{
const keysToRemove =[];
for(let i = 0;i < localStorage.length;i++){
const key = localStorage.key(i);
if(key && key !== exceptKey && isServerBackedLargeStorageKey(key))keysToRemove.push(key);
}
keysToRemove.forEach(key =>{try{localStorage.removeItem(key);}catch(e){}});
return keysToRemove.length;
}catch(err){
return 0;
}
}
function safeLocalStorageSet(key,value,knownPreviousValue){
const cleanKey = String(key || '');
if(!cleanKey)return false;
const nextValue = String(value);
try{
const previousValue = arguments.length >= 3
? knownPreviousValue
:Storage.prototype.getItem.call(window.localStorage,cleanKey);
if(previousValue === nextValue)return true;
}catch(err){}
const rawSet =()=> Storage.prototype.setItem.call(window.localStorage,cleanKey,nextValue);
try{
rawSet();
return true;
}catch(err){
const quotaError = !!(err &&(err.name === 'QuotaExceededError' || err.code === 22 || err.code === 1014));
if(!quotaError)throw err;
cleanupServerBackedLocalStorage(cleanKey);
try{localStorage.removeItem(cleanKey);}catch(e){}
try{
rawSet();
return true;
}catch(retryErr){
if(!window.__psnStorageQuotaWarned){
window.__psnStorageQuotaWarned = true;
console.warn('[STORAGE] Browser storage is full. The active session remains in memory and server-backed data remains on the server.');
}
return false;
}
}
}
window.safeLocalStorageSet = safeLocalStorageSet;
const PSN_TEXT_SELECTION_ALLOWED_SELECTOR = 'input, textarea, [contenteditable="true"], .psn-text-selectable, [id^="msg-text-"]';
function getPsnInteractionElement(target){
if(!target)return null;
if(target.nodeType === 1)return target;
return target.parentElement || null;
}
function isPsnEditableTextTarget(target){
const element = getPsnInteractionElement(target);
return !!(element && element.closest && element.closest(PSN_TEXT_SELECTION_ALLOWED_SELECTOR));
}
const PSN_IMAGE_CONTEXT_TARGET_SELECTOR =[
'#full-modal-img',
'.screenshot-item',
'.chat-gallery img',
'.msg-bubble img:not(.chat-avatar-clickable)',
'.direct-message-media-item img',
'.direct-message-bubble .link-preview-card img',
'.metadata-screenshot-preview img',
'.admin-metadata-suggestion-screenshot-strip img'
].join(',');
function getPsnImageContextTarget(target){
const element = getPsnInteractionElement(target);
if(!element || !element.closest)return null;
const image = element.closest(PSN_IMAGE_CONTEXT_TARGET_SELECTOR);
if(image && image.tagName === 'IMG')return image;
const thumb = element.closest('#psn-image-modal .psn-image-thumb');
if(thumb)return thumb.querySelector('img');
const galleryTile = element.closest('.chat-gallery .gallery-tile');
if(galleryTile)return galleryTile.querySelector('img');
const directMedia = element.closest('.direct-message-media-item');
if(directMedia)return directMedia.querySelector('img');
return null;
}
function isPsnFileManagerInteractionTarget(target){
const element = getPsnInteractionElement(target);
return !!(element && element.closest && element.closest('#fm-online-container, #direct-conversations-list .direct-conversation-item, #direct-conversation-context-menu'));
}
function blockSecondaryMouseInteraction(event){
if(!event || event.button !== 2 || isPsnEditableTextTarget(event.target)|| isPsnFileManagerInteractionTarget(event.target)|| getPsnImageContextTarget(event.target))return;
event.preventDefault();
event.stopImmediatePropagation();
}
document.addEventListener('pointerdown',blockSecondaryMouseInteraction,{capture:true});
document.addEventListener('pointerup',blockSecondaryMouseInteraction,{capture:true});
document.addEventListener('mousedown',blockSecondaryMouseInteraction,{capture:true});
document.addEventListener('mouseup',blockSecondaryMouseInteraction,{capture:true});
document.addEventListener('auxclick',blockSecondaryMouseInteraction,{capture:true});
document.addEventListener('contextmenu',event =>{
if(isPsnEditableTextTarget(event.target)|| isPsnFileManagerInteractionTarget(event.target)|| getPsnImageContextTarget(event.target))return;
event.preventDefault();
event.stopImmediatePropagation();
},{capture:true});
(function installPsnImageContextMenu(){
if(window.__psnImageContextMenuInstalled)return;
window.__psnImageContextMenuInstalled = true;
let activeImage = null;
let menuTransientListenersBound = false;
function imageSource(image){
return String((image &&(image.currentSrc || image.src))|| '').trim();
}
function imageFileName(image,source){
let name = '';
try{
const url = new URL(source,location.href);
name = decodeURIComponent(url.pathname.split('/').filter(Boolean).pop()|| '');
}catch(e){}
name = String(name || image?.getAttribute?.('alt')|| 'image').replace(/[\\/:*?"<>|]+/g,'_').trim();
if(!name || !/\.[a-z0-9]{2,5}$/i.test(name))name =(name || 'image')+ '.png';
return name.slice(0,160);
}
function getMenu(){
let menu = document.getElementById('image-context-menu');
if(menu)return menu;
menu = document.createElement('div');
menu.id = 'image-context-menu';
menu.className = 'fm-context-menu';
menu.setAttribute('role','menu');
menu.innerHTML = '<button type="button" class="fm-context-menu-item" role="menuitem" data-image-context-action="copy"><i class="fas fa-copy"></i><span>Copy image</span></button><button type="button" class="fm-context-menu-item" role="menuitem" data-image-context-action="download"><i class="fas fa-download"></i><span>Download image</span></button>';
document.body.appendChild(menu);
menu.addEventListener('click',event =>{
const action = event.target?.closest?.('[data-image-context-action]')?.dataset?.imageContextAction || '';
if(!action || !activeImage)return;
event.preventDefault();
event.stopPropagation();
const image = activeImage;
closeMenu();
if(action === 'copy')copyImage(image);
else if(action === 'download')downloadImage(image);
});
menu.querySelectorAll('.fm-context-menu-item').forEach(button => button.addEventListener('mouseenter',()=>{if(typeof playUiHover === 'function')playUiHover();}));
return menu;
}
function handleMenuPointerDown(event){
const menu = document.getElementById('image-context-menu');
if(menu?.classList.contains('is-open')&& !menu.contains(event.target))closeMenu();
}
function handleMenuKeydown(event){
if(event.key !== 'Escape')return;
event.preventDefault();
event.stopImmediatePropagation();
closeMenu();
}
function handleMenuViewportChange(){
closeMenu();
}
function bindMenuTransientListeners(){
if(menuTransientListenersBound)return;
menuTransientListenersBound = true;
document.addEventListener('pointerdown',handleMenuPointerDown,{capture:true});
document.addEventListener('keydown',handleMenuKeydown,{capture:true});
window.addEventListener('scroll',handleMenuViewportChange,{passive:true,capture:true});
window.addEventListener('resize',handleMenuViewportChange,{passive:true});
}
function unbindMenuTransientListeners(){
if(!menuTransientListenersBound)return;
menuTransientListenersBound = false;
document.removeEventListener('pointerdown',handleMenuPointerDown,{capture:true});
document.removeEventListener('keydown',handleMenuKeydown,{capture:true});
window.removeEventListener('scroll',handleMenuViewportChange,{capture:true});
window.removeEventListener('resize',handleMenuViewportChange);
}
function closeMenu(){
const menu = document.getElementById('image-context-menu');
activeImage = null;
unbindMenuTransientListeners();
if(!menu)return;
menu.classList.remove('is-open','is-closing');
menu.style.display = 'none';
}
function openMenu(event,image){
const source = imageSource(image);
if(!source)return false;
const menu = getMenu();
activeImage = image;
menu.style.display = 'block';
menu.classList.remove('is-closing');
menu.classList.add('is-open');
const gap = 8;
const width = menu.offsetWidth;
const height = menu.offsetHeight;
menu.style.left = `${Math.round(Math.max(gap,Math.min(event.clientX,window.innerWidth - width - gap)))}px`;
menu.style.top = `${Math.round(Math.max(gap,Math.min(event.clientY,window.innerHeight - height - gap)))}px`;
bindMenuTransientListeners();
if(typeof playUiClick === 'function')playUiClick();
return true;
}
async function fetchImageBlob(source){
const response = await fetch(source,{mode:'cors',credentials:'omit',cache:'force-cache'});
if(!response.ok)throw new Error('image-fetch-failed');
const blob = await response.blob();
if(!blob || !String(blob.type || '').startsWith('image/'))throw new Error('not-image');
return blob;
}
async function asPng(blob){
if(blob.type === 'image/png')return blob;
const bitmap = await createImageBitmap(blob);
try{
const canvas = document.createElement('canvas');
canvas.width = bitmap.width;
canvas.height = bitmap.height;
canvas.getContext('2d',{alpha:true}).drawImage(bitmap,0,0);
return await new Promise((resolve,reject)=> canvas.toBlob(result => result ? resolve(result):reject(new Error('png-convert-failed')),'image/png'));
}finally{
if(bitmap && typeof bitmap.close === 'function')bitmap.close();
}
}
async function copyImage(image){
const source = imageSource(image);
if(!source)return;
try{
if(!navigator.clipboard || typeof navigator.clipboard.write !== 'function' || typeof ClipboardItem === 'undefined')throw new Error('clipboard-image-unavailable');
const png = await asPng(await fetchImageBlob(source));
await navigator.clipboard.write([new ClipboardItem({'image/png':png})]);
if(typeof playUiSuccess === 'function')playUiSuccess();
if(typeof showToastNotification === 'function')showToastNotification('Image','Image copied to clipboard.');
}catch(error){
try{
if(!navigator.clipboard || typeof navigator.clipboard.writeText !== 'function')throw error;
await navigator.clipboard.writeText(source);
if(typeof playUiSuccess === 'function')playUiSuccess();
if(typeof showToastNotification === 'function')showToastNotification('Image','Image link copied.');
}catch(fallbackError){
if(typeof playUiError === 'function')playUiError();
if(typeof showToastNotification === 'function')showToastNotification('Image','Could not copy this image.');
}
}
}
async function downloadImage(image){
const source = imageSource(image);
if(!source)return;
const fileName = imageFileName(image,source);
let objectUrl = '';
try{
objectUrl = URL.createObjectURL(await fetchImageBlob(source));
const link = document.createElement('a');
link.href = objectUrl;
link.download = fileName;
link.style.display = 'none';
document.body.appendChild(link);
link.click();
link.remove();
if(typeof playUiSuccess === 'function')playUiSuccess();
}catch(error){
const link = document.createElement('a');
link.href = source;
link.download = fileName;
link.target = '_blank';
link.rel = 'noopener';
link.style.display = 'none';
document.body.appendChild(link);
link.click();
link.remove();
}finally{
if(objectUrl)setTimeout(()=> URL.revokeObjectURL(objectUrl),1200);
}
}
document.addEventListener('contextmenu',event =>{
const image = getPsnImageContextTarget(event.target);
if(!image || !imageSource(image))return;
event.preventDefault();
event.stopImmediatePropagation();
openMenu(event,image);
},{capture:true});
})();
if(!window.__psnBrowserInteractionGuardsBound){
window.__psnBrowserInteractionGuardsBound = true;
document.addEventListener('wheel',function(event){
if(!event.ctrlKey && !event.metaKey)return;
event.preventDefault();
},{capture:true,passive:false});
document.addEventListener('keydown',function(event){
if(!event)return;
const key = String(event.key || '');
const code = String(event.code || '');
const zoomShortcut =(event.ctrlKey || event.metaKey)&&(
key === '+' || key === '=' || key === '-' || key === '_' || key === '0' ||
code === 'NumpadAdd' || code === 'NumpadSubtract' || code === 'Numpad0'
);
if(zoomShortcut){
event.preventDefault();
event.stopImmediatePropagation();
return;
}
const keyboardContextMenu = key === 'ContextMenu' ||(event.shiftKey && key === 'F10');
if(keyboardContextMenu && !isPsnEditableTextTarget(event.target)&& !isPsnFileManagerInteractionTarget(event.target)&& !getPsnImageContextTarget(event.target)){
event.preventDefault();
event.stopImmediatePropagation();
}
},{capture:true});
document.addEventListener('selectstart',function(event){
if(isPsnEditableTextTarget(event.target))return;
event.preventDefault();
},true);
document.addEventListener('dragstart',function(event){
const target = event.target;
if(!target || !target.closest || isPsnEditableTextTarget(target))return;
if(target.closest('[draggable="true"]'))return;
event.preventDefault();
},true);
['gesturestart','gesturechange','gestureend'].forEach(function(type){
document.addEventListener(type,function(event){
event.preventDefault();
},{capture:true,passive:false});
});
}
const psnHapticPatterns ={
success:[{duration:34,intensity:0.75},{delay:55,duration:44,intensity:1}],
warning:[{duration:48,intensity:1},{delay:90,duration:48,intensity:0.75}],
error:[{duration:44,intensity:0.9},{delay:38,duration:44,intensity:0.9},{delay:38,duration:46,intensity:1},{delay:38,duration:54,intensity:0.75}],
light:[{duration:22,intensity:0.9}],
medium:[{duration:34,intensity:1}],
heavy:[{duration:52,intensity:1}],
soft:[{duration:44,intensity:0.7}],
rigid:[{duration:16,intensity:1}],
selection:[{duration:14,intensity:0.75}],
nudge:[{duration:90,intensity:1},{delay:70,duration:58,intensity:0.65}],
buzz:[{duration:1000,intensity:1}]
};
function isMobileHapticsReady(){
try{
return !!(
(navigator &&(navigator.maxTouchPoints || 0)> 0)||
('ontouchstart' in window)||
(window.matchMedia &&(
window.matchMedia('(pointer: coarse)').matches ||
window.matchMedia('(any-pointer: coarse)').matches ||
window.matchMedia('(hover: none)').matches
))
);
}catch(e){}
return false;
}
function isPsnHapticFallbackAvailable(){
try{
return !!(isMobileHapticsReady()&& document && document.createElement && document.body);
}catch(e){}
return false;
}
function isPsnHapticSupported(){
try{
const nativeVibrate = !!(navigator && typeof navigator.vibrate === 'function');
return !!(isMobileHapticsReady()&&(nativeVibrate || isPsnHapticFallbackAvailable()));
}catch(e){}
return false;
}
function getPsnHapticFeedbackStorageValue(){
const key =(typeof STORAGE_KEY_HAPTIC_FEEDBACK !== 'undefined')? STORAGE_KEY_HAPTIC_FEEDBACK:'psn_haptic_feedback_state';
let value = null;
try{
if(typeof loadState === 'function')value = loadState(key);
}catch(e){}
if(value === null || value === undefined){
try{value = localStorage.getItem('psn_haptic_feedback_state');}catch(e){}
}
return value;
}
function savePsnHapticFeedbackStorageValue(value){
const key =(typeof STORAGE_KEY_HAPTIC_FEEDBACK !== 'undefined')? STORAGE_KEY_HAPTIC_FEEDBACK:'psn_haptic_feedback_state';
const clean = value === "0" ? "0":"1";
try{
if(typeof saveState === 'function')saveState(key,clean);
else safeLocalStorageSet(key,clean);
}catch(e){}
try{safeLocalStorageSet('psn_haptic_feedback_state',clean);}catch(e){}
}
function isPsnHapticFeedbackEnabled(){
try{
if(!isPsnHapticSupported())return false;
return getPsnHapticFeedbackStorageValue()!== "0";
}catch(e){}
return false;
}
function isPsnAuthHapticAreaActive(){
try{
const boot = document.getElementById('ps5-boot-container');
if(!boot)return false;
if(boot.classList && boot.classList.contains('psn-boot-released'))return false;
const style = window.getComputedStyle ? window.getComputedStyle(boot):null;
if(style &&(style.display === 'none' || style.visibility === 'hidden' || Number(style.opacity)=== 0))return false;
return true;
}catch(e){}
return false;
}
function updateHapticFeedbackUi(){
const setting = document.getElementById('haptic-feedback-setting');
const toggle = document.getElementById('haptic-feedback-toggle');
const status = document.getElementById('haptic-feedback-status');
if(!setting && !toggle && !status)return;
const supported = isPsnHapticSupported();
const enabled = supported &&(getPsnHapticFeedbackStorageValue()!== "0");
psnSetSettingUnavailable(setting,!supported);
if(toggle){
if(toggle.disabled !== !supported)toggle.disabled = !supported;
if(toggle.checked !== enabled)toggle.checked = enabled;
}
if(status&&status.hidden!==supported)status.hidden=supported;
}
window.updateHapticFeedbackUi = updateHapticFeedbackUi;
window.toggleHapticFeedback = function(){
const toggle = document.getElementById('haptic-feedback-toggle');
if(!toggle || toggle.disabled || !isPsnHapticSupported()){
updateHapticFeedbackUi();
return;
}
const enabled = !!toggle.checked;
savePsnHapticFeedbackStorageValue(enabled ? "1":"0");
if(typeof markProfileSettingsChanged === 'function')markProfileSettingsChanged();
if(enabled)mobileHaptic('success',{cooldown:0});
else{
try{if(navigator && typeof navigator.vibrate === 'function')navigator.vibrate(0);}catch(e){}
playSystemSound('sound-ui-switch-off',0.6);
}
updateHapticFeedbackUi();
if(typeof broadcastProfileUpdate === 'function')broadcastProfileUpdate();
};
function normalizePsnHapticInput(input){
if(input === undefined || input === null)input = 'medium';
if(typeof input === 'number')return[{duration:input}];
if(typeof input === 'string')return(psnHapticPatterns[input]|| psnHapticPatterns.medium).map(v =>({...v}));
if(Array.isArray(input)){
if(!input.length)return[];
if(typeof input[0]=== 'number'){
const list =[];
for(let i = 0;i < input.length;i += 2){
const delay = i > 0 ? Number(input[i - 1]|| 0):0;
const duration = Number(input[i]|| 0);
if(duration > 0)list.push({...(delay > 0 ?{delay}:{}),duration});
}
return list;
}
return input.map(v =>({...v}));
}
if(input && Array.isArray(input.pattern))return input.pattern.map(v =>({...v}));
return psnHapticPatterns.medium.map(v =>({...v}));
}
function modulatePsnHaptic(duration,intensity){
const PWM_CYCLE = 20;
if(intensity >= 1)return[duration];
if(intensity <= 0)return[];
const onTime = Math.max(1,Math.round(PWM_CYCLE * intensity));
const offTime = PWM_CYCLE - onTime;
const result =[];
let remaining = duration;
while(remaining >= PWM_CYCLE){
result.push(onTime);
if(offTime > 0)result.push(offTime);
remaining -= PWM_CYCLE;
}
if(remaining > 0){
const remOn = Math.max(1,Math.round(remaining * intensity));
result.push(remOn);
const remOff = remaining - remOn;
if(remOff > 0)result.push(remOff);
}
return result;
}
function buildPsnVibratePattern(vibrations,defaultIntensity = 0.5){
const MAX_PHASE_MS = 1000;
const result =[];
vibrations.forEach(vib =>{
const duration = Math.max(0,Math.min(MAX_PHASE_MS,Number(vib.duration || 0)));
const delay = Math.max(0,Number(vib.delay || 0));
const intensity = Math.max(0,Math.min(1,Number(vib.intensity ?? defaultIntensity)));
if(delay > 0){
if(result.length > 0 && result.length % 2 === 0)result[result.length - 1]+= delay;
else{
if(result.length === 0)result.push(0);
result.push(delay);
}
}
modulatePsnHaptic(duration,intensity).forEach(seg => result.push(seg));
});
return result;
}
function getPsnHapticLabel(){
if(window.__psnHapticLabel && document.body.contains(window.__psnHapticLabel))return window.__psnHapticLabel;
const id = 'psn-web-haptics-toggle';
const label = document.createElement('label');
label.setAttribute('for',id);
label.setAttribute('aria-hidden','true');
label.style.position = 'fixed';
label.style.left = '-9999px';
label.style.bottom = '0';
label.style.width = '1px';
label.style.height = '1px';
label.style.overflow = 'hidden';
label.style.opacity = '0';
label.style.pointerEvents = 'none';
const input = document.createElement('input');
input.type = 'checkbox';
input.id = id;
input.setAttribute('switch','');
input.style.all = 'initial';
input.style.appearance = 'auto';
input.style.webkitAppearance = 'checkbox';
input.style.width = '1px';
input.style.height = '1px';
input.style.opacity = '0';
label.appendChild(input);
document.body.appendChild(label);
window.__psnHapticLabel = label;
return label;
}
function clickPsnHapticFallback(pattern,defaultIntensity = 0.5){
try{
const label = getPsnHapticLabel();
const phases =[];
let total = 0;
pattern.forEach(vib =>{
const delay = Math.max(0,Number(vib.delay || 0));
if(delay > 0)total += delay;
const duration = Math.max(0,Math.min(1000,Number(vib.duration || 0)));
const intensity = Math.max(0,Math.min(1,Number(vib.intensity ?? defaultIntensity)));
total += duration;
phases.push({at:total - duration,until:total,intensity});
});
if(!phases.length)return;
label.click();
let start = 0;
let lastToggle = 0;
const loop =(time)=>{
if(!start)start = time;
const elapsed = time - start;
if(elapsed >= total)return;
const phase = phases.find(p => elapsed >= p.at && elapsed < p.until);
if(phase){
const interval = 16 +(1 - phase.intensity)* 184;
if(!lastToggle || time - lastToggle >= interval){
label.click();
lastToggle = time;
}
}
requestAnimationFrame(loop);
};
requestAnimationFrame(loop);
}catch(e){}
}
function mobileHaptic(input = 'medium',options ={}){
if(!isPsnHapticSupported())return false;
const forceAuth = options.forceAuth === true || isPsnAuthHapticAreaActive();
if(!forceAuth && getPsnHapticFeedbackStorageValue()=== "0")return false;
const now =(window.performance && performance.now)? performance.now():Date.now();
const last = window.__psnHapticLastAt || 0;
const cooldownMs =(options.cooldown === 0 || options.cooldown)? options.cooldown:70;
if((now - last)< cooldownMs)return false;
window.__psnHapticLastAt = now;
const defaultIntensity = Math.max(0,Math.min(1,Number(options.intensity ?? 0.5)));
const vibrations = normalizePsnHapticInput(input);
if(!vibrations.length)return false;
let nativeVibrateUsed = false;
try{
if(navigator && typeof navigator.vibrate === 'function'){
navigator.vibrate(buildPsnVibratePattern(vibrations,defaultIntensity));
nativeVibrateUsed = true;
}
}catch(e){}
if(!nativeVibrateUsed && options.nativeOnly !== true)clickPsnHapticFallback(vibrations,defaultIntensity);
return nativeVibrateUsed || options.nativeOnly !== true;
}
function playNotificationHaptic(type = 'nudge'){
return mobileHaptic(type,{cooldown:520,intensity:1});
}
function getMobileHapticType(target){
if(!target || !target.closest)return '';
if(target.closest('.seen-by-popover'))return '';
if(target.closest('textarea, select, [contenteditable="true"], #chat-input, .admin-broadcast-editor, .admin-message-edit-input'))return '';
if(target.closest('.delete-btn, .remove-btn, .clear-btn, .danger, .danger-btn, .logout-btn, .admin-danger-btn, [data-haptic="error"]'))return 'warning';
if(target.closest('.sys-modal-close, .modal-close, .console-webman-modal-close, [data-haptic="close"]'))return '';
if(target.closest('.search-bar, .search-filter-item, #search-input, #ps3-ip, [data-haptic="field"]'))return 'light';
const chatBubble = target.closest('.msg-bubble');
if(chatBubble && !target.closest('button, a[href], [role="button"], .chat-translate-btn, .link-preview-card, .chat-gallery img, .chat-gallery .gallery-tile, .chat-gallery .gallery-more-overlay, .msg-bubble img[onclick], [data-haptic]'))return '';
const input = target.closest('input');
if(input && !input.matches('[type="radio"], [type="checkbox"], [type="button"], [type="submit"]'))return '';
if(target.closest('.filter-checkboxes label, .filter-checkboxes input[type="checkbox"], .filter-checkboxes input[type="radio"], #missing-rap-filter label, #missing-rap-filter input, .admin-mini-toggle input, .admin-maintenance-days label, .admin-pill-toggle, [data-haptic="filter"]'))return 'medium';
if(target.closest('.nps-liquid-switcher__option, #mobile-menu-btn, .sidebar-menu li, #user-profile-trigger, .top-nav a, .profile-item, .letter-btn, .scroll-arrow, .carousel-side, #ps5-boot-container input[type="checkbox"], #ps5-boot-container label[for], #ps5-boot-container .ps5-remember-toggle, .site-disclaimer-skip-today, .site-disclaimer-skip-today input, .reaction-pill, .reaction-option, .emoji-option, [data-haptic="selection"]'))return 'selection';
if(target.closest('.game-card, .promo-card, .user-profile-card, #user-select-screen .user-profile-card, .avatar-edit-wrapper.can-edit, .wish-btn, .fav-btn, .chat-avatar-clickable, .suggestion-item, .modal-cover-wrapper, #ps5-boot-container .password-toggle-icon, [data-haptic="light"], [data-haptic="soft"]'))return 'light';
if(target.closest('button, a[href], [role="button"], [onclick], .action-btn, .btn-mini, .btn-mini-round, .admin-action-btn, #ps5-boot-container .manage-btn-round, #ps5-boot-container .ps5-pill-btn, #ps5-boot-container .ps5-avatar-arrow, .site-disclaimer-btn, [data-haptic="medium"]'))return 'medium';
return '';
}
const PSN_PRESS_TARGET_SELECTOR =[
'.profile-dropdown-menu li a','.filter-checkboxes label','#missing-rap-filter label','.switch','.chat-auto-translate-toggle',
'.file-name','.preview-item','.ps3-pad-guide-handle','.ps3-pad-round','.ps3-pad-analog','.ps3-pad-key-settings-btn','.trophy-reward-link','.reward-status-link','.reward-locked-btn','.reward-apply-btn','.btn-hero-buy',
'#user-select-screen .user-profile-card:not(.new-user-card) .user-avatar-ps5','.avatar-edit-wrapper.can-edit','.avatar-option:not(.locked)','.reaction-option','.reaction-pill','.seen-user-avatar','.seen-user-item','#online-users-list-container .online-user-avatar','#friends-list-grid .friend-avatar-level-wrap','#modal-sys-list .game-player-list .friend-avatar-level-wrap','#admin-online-list .admin-user-avatar-wrap','.friend-activity-avatar','.user-notification-item:not(.is-message-deleted) .user-notification-avatar[data-notification-profile]',
'#online-users-list-container .online-user-item>div:first-child','#friends-list-grid .online-user-item>div:first-child','#admin-online-list .admin-user-main',
'.nps-liquid-switcher__option','.sidebar-menu li','.game-card','.promo-card','.recently-visited-discover-card','.user-profile-card','.download-item','.friend-activity-item.is-actionable','.user-notification-item:not(.is-message-deleted)','.social-list-item[onclick]','.player-stat-box','.profile-item',
'button','a[href]','[role="button"]','[onclick]'
].join(',');
let mobilePressedElement = null;
let mobilePressReleaseTimer = 0;
let primaryPressedElement = null;
// A profile opens in a different compositing layer; a normal pointerup
// otherwise erases all press feedback before that layer starts its flight.
let psnAvatarPressTimer=0,psnAvatarPressTarget=null;
window.psnOpenProfileWithAvatarPress=function(target,open){
 if(!target?.isConnected||typeof open!=='function')return;
 if(psnAvatarPressTimer){
  clearTimeout(psnAvatarPressTimer);
  psnAvatarPressTarget?.classList.remove('psn-avatar-open-press');
 }
 if(window.matchMedia('(prefers-reduced-motion: reduce)').matches){psnAvatarPressTimer=0;psnAvatarPressTarget=null;open();return;}
 psnAvatarPressTarget=target;
 target.classList.add('psn-avatar-open-press');
 psnAvatarPressTimer=setTimeout(()=>{
  psnAvatarPressTimer=0;psnAvatarPressTarget=null;
  target.classList.remove('psn-avatar-open-press');
  if(target.isConnected&&!target.closest('[hidden],[inert],[aria-hidden="true"]'))open();
 },95);
};
const psnPressHitboxOriginal = new WeakMap();
function lockPsnPressHitbox(element){
if(!element || !element.style || element.id==='profile-avatar-container' || psnPressHitboxOriginal.has(element)|| element.matches('.top-nav a')|| !element.matches('button, a[href], [role="button"], [onclick]'))return;
if(element.matches('#manage-profiles-btn, #user-select-screen .new-user-card')&& window.matchMedia('(min-width: 1025px)').matches)return;
// Standard poster cards have a fixed-height 178px cover as their first
// child. Their geometry can never qualify for the <=70px button lock.
// Leave the original press effect and all nested/compact controls alone.
if(element.classList.contains('game-card')&&element.firstElementChild?.classList.contains('game-img-container'))return;
const rect = element.getBoundingClientRect();
if(!rect.width || !rect.height || rect.height > 70)return;
const style = element.style;
psnPressHitboxOriginal.set(element,{
value:style.getPropertyValue('transform'),
priority:style.getPropertyPriority('transform')
});
style.setProperty('transform',getComputedStyle(element).transform,'important');
element.classList.add('psn-press-hitbox-stable');
}
function unlockPsnPressHitbox(element){
if(!element || !psnPressHitboxOriginal.has(element))return;
if(element.classList.contains('psn-primary-pressed')|| element.classList.contains('mobile-pressed'))return;
const original = psnPressHitboxOriginal.get(element);
psnPressHitboxOriginal.delete(element);
element.classList.remove('psn-press-hitbox-stable');
if(original.value)element.style.setProperty('transform',original.value,original.priority);
else element.style.removeProperty('transform');
}
function clearPrimaryPressed(){
const pressed = primaryPressedElement;
primaryPressedElement = null;
if(pressed && pressed.classList){
pressed.classList.remove('psn-primary-pressed');
unlockPsnPressHitbox(pressed);
}
}
function markPrimaryPressed(target){
if(isPsnEditableTextTarget(target))return;
const pressed = target && target.closest ? target.closest(PSN_PRESS_TARGET_SELECTOR):null;
if(!pressed || pressed.matches(':disabled,[aria-disabled="true"]'))return;
clearPrimaryPressed();
primaryPressedElement = pressed;
lockPsnPressHitbox(pressed);
pressed.classList.add('psn-primary-pressed');
}
if(!window.__psnPrimaryPressBound){
window.__psnPrimaryPressBound = true;
if(window.PointerEvent){
document.addEventListener('pointerdown',function(event){
if(event.button !== 0 ||(event.pointerType && event.pointerType !== 'mouse'))return;
markPrimaryPressed(event.target);
},{capture:true,passive:true});
document.addEventListener('pointerup',clearPrimaryPressed,{capture:true,passive:true});
document.addEventListener('pointercancel',clearPrimaryPressed,{capture:true,passive:true});
}else{
document.addEventListener('mousedown',function(event){
if(event.button !== 0)return;
markPrimaryPressed(event.target);
},true);
document.addEventListener('mouseup',clearPrimaryPressed,true);
}
window.addEventListener('blur',clearPrimaryPressed);
}
function clearMobilePressed(immediate){
clearTimeout(mobilePressReleaseTimer);
const pressed = mobilePressedElement;
if(!pressed)return;
const release =()=>{
try{pressed.classList.remove('mobile-pressed');}catch(e){}
unlockPsnPressHitbox(pressed);
if(mobilePressedElement === pressed)mobilePressedElement = null;
};
if(immediate)release();
else mobilePressReleaseTimer = setTimeout(release,90);
}
function markMobilePressed(target){
try{
const pressed = target && target.closest ? target.closest(PSN_PRESS_TARGET_SELECTOR):null;
if(!pressed || pressed.matches(':disabled,[aria-disabled="true"]'))return;
clearTimeout(mobilePressReleaseTimer);
if(mobilePressedElement && mobilePressedElement !== pressed){
mobilePressedElement.classList.remove('mobile-pressed');
unlockPsnPressHitbox(mobilePressedElement);
}
mobilePressedElement = pressed;
lockPsnPressHitbox(pressed);
pressed.classList.add('mobile-pressed');
}catch(e){}
}
function fireMobileHapticFromTap(target){
markMobilePressed(target);
const type = getMobileHapticType(target);
if(!type)return;
const now =(window.performance && performance.now)? performance.now():Date.now();
window.__psnHapticPointerAt = now;
if(target && target.closest && target.closest('.game-card, .promo-card, .user-profile-card, #user-select-screen .user-profile-card')){
window.__psnSuppressNextUiClickHapticUntil = now + 650;
}
mobileHaptic(type);
}
if(!window.__psnWebHapticsBound){
window.__psnWebHapticsBound = true;
document.addEventListener('pointerdown',function(e){
if(e.pointerType && e.pointerType !== 'touch' && e.pointerType !== 'pen')return;
fireMobileHapticFromTap(e.target);
},{capture:true,passive:true});
document.addEventListener('touchstart',function(e){
fireMobileHapticFromTap(e.target);
},{capture:true,passive:true});
document.addEventListener('pointerup',function(){clearMobilePressed(false);},{capture:true,passive:true});
document.addEventListener('pointercancel',function(){clearMobilePressed(true);},{capture:true,passive:true});
document.addEventListener('touchend',function(){clearMobilePressed(false);},{capture:true,passive:true});
document.addEventListener('touchcancel',function(){clearMobilePressed(true);},{capture:true,passive:true});
document.addEventListener('touchmove',function(){clearMobilePressed(true);},{capture:true,passive:true});
document.addEventListener('click',function(e){
if(!isPsnHapticSupported())return;
const now =(window.performance && performance.now)? performance.now():Date.now();
if((now -(window.__psnHapticPointerAt || 0))< 520)return;
const type = getMobileHapticType(e.target);
if(type)mobileHaptic(type);
},{capture:true,passive:true});
}
function playUiHover(){playSystemSound('sound-ui-hover',1);}
function playUiClick(){
const now =(window.performance && performance.now)? performance.now():Date.now();
if(now >(window.__psnSuppressNextUiClickHapticUntil || 0))mobileHaptic('medium');
playSystemSound('sound-ui-enter',1);
}
function playUiToggle(){mobileHaptic('selection');playSystemSound('sound-ui-toggle',0.4);}
function playUiBack(){
mobileHaptic('light');
playSystemSound('sound-ui-back',0.6);
}
function playUiModal(){mobileHaptic('soft');playSystemSound('sound-ui-modal',0.6);}
function playUiRemove(){mobileHaptic('warning');playSystemSound('sound-ui-remove',1);}
function playUiSuccess(){mobileHaptic('success');playSystemSound('sound-ui-success',0.6);}
function playUiError(){mobileHaptic('error');playSystemSound('sound-ui-error',0.6);}
function playUiLetterFilter(){mobileHaptic('selection');playSystemSound('sound-ui-letter',1);}
function getNativeDropdownTarget(event){
try{
const target = event && event.target ? event.target:(window.event && window.event.target ? window.event.target:null);
return target && target.closest ? target.closest('select, option, optgroup'):null;
}catch(e){}
return null;
}
function playUiDropdown(event){
const nativeDropdown = getNativeDropdownTarget(event);
if(nativeDropdown)mobileHaptic('selection',{cooldown:0,nativeOnly:true});
else mobileHaptic('selection');
playSystemSound('sound-ui-dropdown',0.6);
}
function playUiDropdownSelect(){mobileHaptic('selection');playSystemSound('sound-ui-dropdown-select',0.6);}
function playUiInput(){playSystemSound('sound-ui-input',1);}
function playUiBackspace(){playSystemSound('sound-ui-backspace',1);}
// Native edits, including mobile keyboards and dynamically inserted editors.
// Synthetic input notifications from the controller keyboard and pickers
// already have their own cues. Never read or retain the field's contents.
function psnTextEditSound(event){
if(!event.isTrusted||document.hidden)return;
const field=event.target;
if(!field||field.disabled||field.readOnly)return;
if(!field.isContentEditable&&field.tagName!=='TEXTAREA'&&
 !(field.tagName==='INPUT'&&/^(text|search|password|email|tel|url|number)$/.test(field.type)))return;
const type=event.inputType||'';
const deleting=type.startsWith('delete');
if(!deleting&&!type.startsWith('insert'))return;
if(field.closest('[inert],[aria-disabled="true"],[aria-readonly="true"]'))return;
if(field.dataset.soundsReady==='true'&&typeof queuePsnAuthKeySound==='function'){
queuePsnAuthKeySound(field,deleting?'Backspace':'text');return;
}
if(deleting)playUiBackspace();else playUiInput();
}
document.addEventListener('input',psnTextEditSound,true);
function playUiTextField(){playSystemSound('sound-ui-field',1);}
function playUiSwitchUser(){mobileHaptic('medium');playSystemSound('sound-ui-switch-user',1);}
function playUiSwitchOn(){mobileHaptic('success');playSystemSound('sound-ui-switch-on',0.6);}
function playUiSwitchOff(){mobileHaptic('selection');playSystemSound('sound-ui-switch-off',0.6);}
function playUiArrow(){playSystemSound('sound-ui-arrow',1);}
const COUNT_PILL_HOVER_SELECTOR = '.sidebar-count-pill, .license-pack-count-pill, #view-browse .content-download-card-count, #view-downloads .dl-download-count:not(.dl-remote-status), #modal-sys-online .profile-list-modal-count, #modal-sys-list .profile-list-modal-count, #modal-sys-list .profile-list-group-divider-pill, #modal-sys-list .dl-download-count:not(.dl-remote-status), #modal-sys-list .game-player-section-count, #game-modal .game-player-owners, #game-modal .game-play-together-btn, .play-together-social-pill, .friend-activity-repeat-count, .revived-online-badge, .featured-revived-player-badge, .direct-thread-message-count';
document.addEventListener('mouseover',function(event){
if(!isPsnUiSoundEnabled())return;
const pill = event.target && event.target.closest ? event.target.closest(COUNT_PILL_HOVER_SELECTOR):null;
if(!pill)return;
const from = event.relatedTarget;
if(from && pill.contains(from))return;
if(typeof playUiArrow === 'function')playUiArrow();
});
function playUiChatDatePill(){
const now =(window.performance && performance.now)? performance.now():Date.now();
if((now -(window.__psnChatDatePillHapticAt || 0))>= 420){
window.__psnChatDatePillHapticAt = now;
try{
if(typeof mobileHaptic === 'function')mobileHaptic('selection',{cooldown:0});
}catch(e){}
}
playSystemSound('sound-ui-arrow',1);
}
function playPsnChristmasLoginSound(){
if(!document.documentElement.classList.contains('psn-christmas'))return false;
if(!isPsnUiSoundEnabled())return true;
const id = 'sound-ui-christmas-login';
let sound = document.getElementById(id);
if(!sound){
sound = document.createElement('audio');
sound.id = id;
sound.preload = 'none';
sound.src = 'data:audio/mpeg;base64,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';
document.body.appendChild(sound);
window.addEventListener('psn:seasonchange',()=>{
try{sound.pause();sound.removeAttribute('src');sound.load();}catch(e){}
sound.remove();
psnUiAudioBuffers.delete(id);
psnUiAudioLoads.get(id)?.then(()=> psnUiAudioBuffers.delete(id));
if(window.__uiSoundLastPlayedAt)delete window.__uiSoundLastPlayedAt[id];
},{once:true});
}
if(getPsnUiAudioContext()?.state === 'running' && !psnUiAudioBuffers.has(id)){
preloadPsnUiSound(id).then(()=>{
if(sound.isConnected && document.documentElement.classList.contains('psn-christmas'))playSystemSound(id,0.78);
});
}else{
playSystemSound(id,0.78);
}
return true;
}
function playUiLogin(){
mobileHaptic('success');
if(!playPsnChristmasLoginSound())playSystemSound('sound-ui-login',1);
}
function playUiLogout(){mobileHaptic('warning');playSystemSound('sound-ui-logout',1);}
function playUiCheckbox(input){(input && input.checked)? playUiSwitchOn():playUiSwitchOff();}
function initUiSoundDelegates(){
if(window.__uiSoundDelegatesInstalled)return;
window.__uiSoundDelegatesInstalled = true;
const hoverArrowSelectors =[
'.filter-checkboxes label:not([onmouseenter])',
'.game-card .btn-mini',
'.game-card .btn-mini-round',
'.game-card .action-btn',
'.game-card button',
'.game-card a.btn-mini',
'.game-card .wish-btn',
'.game-card .fav-btn',
'.library-actions .btn-mini-round',
'.fps-counter-control',
'.monitor-action-btn',
'.console-performance-btn',
'.console-custom-apply',
'.console-clock-stepper button',
'.console-plugin-toolbar-btn',
'.admin-template-btn',
'.admin-time-arrows button',
'.admin-user-actions .btn-mini-round',
'.admin-report-actions .btn-mini-round',
'.admin-content-report-actions .btn-mini-round',
'.admin-content-block-item .btn-mini-round',
'.file-row .btn-mini',
'.file-row .btn-mini-round',
'.explorer-actions .btn-mini-round',
'#browse-sort-btn','#franchise-sort-btn','#franchise-count-sort-btn','#franchise-surprise-btn','#wishlist-sort-btn','#library-sort-btn','#library-recent-sort-btn','#fav-sort-btn','#friends-sort-btn','#play-together-sort-btn','#trophy-sort-btn'
].join(',');
const hoverMoveSelectors =[
'.admin-card',
'.admin-control-box',
'.admin-subpanel',
'.admin-stat',
'.console-temp-box',
'.console-clock-box',
'.console-clock-stepper',
'.console-plugin-row',
'.console-storage-device-row',
'.file-row',
'.path-breadcrumbs span',
'.admin-user-row',
'.admin-report-item',
'.admin-content-report-item',
'.admin-content-block-item',
'.admin-mini-toggle',
'.admin-maintenance-days label',
'.admin-schedule-field',
'.admin-pill-toggle',
'#view-admin .admin-pill'
].join(',');
document.addEventListener('mouseover',function(event){
if(!isPsnUiSoundEnabled())return;
const target = event.target;
const arrowItem = target.closest(hoverArrowSelectors);
if(arrowItem &&(!event.relatedTarget || !arrowItem.contains(event.relatedTarget))){
playUiArrow();
return;
}
const moveItem = target.closest(hoverMoveSelectors);
if(moveItem &&(!event.relatedTarget || !moveItem.contains(event.relatedTarget))){
playUiHover();
}
},true);
document.addEventListener('change',function(event){
const input = event.target;
if(!(input instanceof HTMLInputElement))return;
if(input.matches('.admin-mini-toggle input'))playUiCheckbox(input);
if(input.closest('.filter-checkboxes')|| input.closest('#missing-rap-filter')|| input.closest('.admin-mini-toggle')|| input.closest('.admin-maintenance-days')|| input.closest('.admin-pill-toggle')){
const now =(window.performance && performance.now)? performance.now():Date.now();
if((now -(window.__psnHapticPointerAt || 0))>= 520)mobileHaptic('medium');
}else if(input.closest('#ps5-boot-container')|| input.closest('.site-disclaimer-overlay')){
const now =(window.performance && performance.now)? performance.now():Date.now();
if((now -(window.__psnHapticPointerAt || 0))>= 520)mobileHaptic('selection');
}
},true);
}
if(document.readyState === 'loading')document.addEventListener('DOMContentLoaded',initUiSoundDelegates,{once:true});
else initUiSoundDelegates();
function initSettings(){
const trace = window.psnEntryTraceActive?.()?[]:null;
const started = trace ? performance.now():0;
let checkpoint = started;
const mark = trace ? name =>{
const now = performance.now();
trace.push(name+' '+(now-checkpoint).toFixed(1)+'ms');
checkpoint = now;
}:null;
initAudioSettings();
let uxState = loadState(STORAGE_KEY_UX);
let uxToggle = document.getElementById('ux-sounds-toggle');
if(uxToggle)uxToggle.checked =(uxState !== "0");
psnSoundEffectsVolume.reload();
if(typeof updateHapticFeedbackUi === 'function')updateHapticFeedbackUi();
let chatState = loadState(STORAGE_KEY_CHAT_SOUND);
let chatToggle = document.getElementById('chat-sound-toggle');
if(chatToggle)chatToggle.checked =(chatState !== "0");
let directChatSoundState = loadState(STORAGE_KEY_DIRECT_CHAT_SOUND);
let directChatSoundToggle = document.getElementById('direct-chat-sound-toggle');
if(directChatSoundToggle)directChatSoundToggle.checked =(directChatSoundState !== "0");
const followToggle=document.getElementById('auto-follow-posts-toggle');
if(followToggle)followToggle.checked=loadState(STORAGE_KEY_AUTO_FOLLOW_POSTS)!=='0';
mark?.('audio and input');
if(typeof updateChatAutoTranslateUi === 'function')updateChatAutoTranslateUi();
if(typeof updateDirectChatAutoTranslateUi === 'function')updateDirectChatAutoTranslateUi();
mark?.('chat translations');
if(typeof updateInterfaceAutoTranslateUi === 'function')updateInterfaceAutoTranslateUi();
mark?.('interface translation');
if(typeof applyRecentlyVisitedVisibilitySetting === 'function')applyRecentlyVisitedVisibilitySetting();
mark?.('recently visited');
if(typeof applyCardBlurSetting === 'function')applyCardBlurSetting();
if(typeof applyCollectionMemoryOptimizationSetting === 'function')applyCollectionMemoryOptimizationSetting();
mark?.('blur and memory');
let companionToggle = document.getElementById('companion-plugin-toggle');
if(companionToggle)companionToggle.checked =(loadState(STORAGE_KEY_COMPANION_PLUGIN)!== "0");
let automaticLibraryScanToggle = document.getElementById('automatic-library-scan-toggle');
if(automaticLibraryScanToggle)automaticLibraryScanToggle.checked =(loadState(STORAGE_KEY_AUTO_LIBRARY_SCAN)!== "0");
if(typeof updateAutomaticLibraryScanStatus === 'function')updateAutomaticLibraryScanStatus();
if(typeof ensureFpsCounterDefaultOff === 'function')ensureFpsCounterDefaultOff();
if(typeof updateCompanionPluginStatus === 'function')updateCompanionPluginStatus();
if(typeof updateFpsCounterStatus === 'function')updateFpsCounterStatus();
if(typeof updateConsoleDashboardUI === 'function')updateConsoleDashboardUI();
if(trace){
mark('console preferences');
if(performance.now()-started >= 40)console.log('[PSN PERF] Settings stages: '+trace.join(' | '));
}
}
function initAudioSettings(options ={}){
let audioState = loadState(STORAGE_KEY_AUDIO);
let audioToggle = document.getElementById('audio-toggle');
let audioEl = document.getElementById('background_music');
if(audioToggle){
audioToggle.checked =(audioState !== "0");
psnBackgroundMusicVolume.reload();
const bootContainer = document.getElementById('ps5-boot-container');
const bootVisible = !!(bootContainer && bootContainer.style.display !== 'none');
const canAutoPlayMusic = !!(
window.__allowBackgroundMusicPlayback === true &&
window.isProfileLoaded === true &&
!bootVisible &&
localStorage.getItem('psn_username')
);
if(audioToggle.checked && audioEl && canAutoPlayMusic && window.psnGameTheme?.isMixing())return;
if(audioToggle.checked && audioEl && canAutoPlayMusic && !window.psnGameTheme?.isActive()){
if(psnSeasonalBackgroundMusic.deferStartup())return;
if(audioEl.volume !== psnBackgroundMusicVolume.gain())psnMusicFade.volume(audioEl,psnBackgroundMusicVolume.gain());
if(audioEl.paused || audioEl.ended)audioEl.play().catch(e =>{});
}else if(audioEl && (!canAutoPlayMusic||!audioToggle.checked)){
audioEl.pause();
}
}
}

/* Optional visual effects. No work while idle. */
(() => {
  const host=document.getElementById('psn-trailer-ambient');
  if(!host)return;
  const layers=[...host.children];
  let current=-1,serial=0,videoId='';
  function hide(){
    ++serial;videoId='';
    host.classList.remove('is-active');
    for(const img of layers){img.onload=null;img.onerror=null;}
  }
  function reset(){
    hide();current=-1;
    for(const img of layers){img.classList.remove('is-current');img.removeAttribute('src');}
  }
  function set(id){
    if(!/^[A-Za-z0-9_-]{11}$/.test(id)||document.documentElement.classList.contains('psn-blur-off')){reset();return;}
    if(id===videoId)return;
    videoId=id;
    const token=++serial,next=current===0?1:0,img=layers[next];
    host.classList.add('is-active');
    img.classList.remove('is-current');
    const ready=()=>{
      if(token!==serial)return;
      if(current>=0)layers[current].classList.remove('is-current');
      img.classList.add('is-current');current=next;
      img.onload=img.onerror=null;
    };
    img.onload=ready;
    img.onerror=()=>{
      if(token!==serial)return;
      img.onload=img.onerror=null;
      if(current>=0)layers[current].classList.remove('is-current');
      current=-1;
    };
    img.src='https://i.ytimg.com/vi/'+id+'/mqdefault.jpg';
    if(img.complete&&img.naturalWidth>0)ready();
  }
  window.psnTrailerAmbient={set,hide,reset};
})();


/* PWA titlebar screenshot: one local PNG from the browser's selected app surface. */
;(()=>{
'use strict';
const button=document.getElementById('pwa-screenshot-button');
const media=navigator.mediaDevices;
if(!button||typeof media?.getDisplayMedia!=='function')return;
button.hidden=false;
let capturing=false;
const notice=message=>{if(typeof showToastNotification==='function')showToastNotification('Screenshot',message);};
window.capturePsnScreenshot=async()=>{
  if(capturing)return;
  capturing=true;button.disabled=true;
  let stream=null,video=null,timeout=0,handle='';
  const stop=()=>{if(stream)for(const track of stream.getTracks())track.stop();stream=null;};
  try{
    // Identify this tab where Capture Handle is available; window capture still
    // uses the user's explicit choice in the native picker (never a full monitor).
    if(typeof media.setCaptureHandleConfig==='function'&&typeof crypto.randomUUID==='function'){
      try{handle=crypto.randomUUID();media.setCaptureHandleConfig({handle,exposeOrigin:false,permittedOrigins:[location.origin]});}catch(_){handle='';}
    }
    stream=await media.getDisplayMedia({video:{displaySurface:'browser',frameRate:{ideal:5}},audio:false,preferCurrentTab:true,selfBrowserSurface:'include',monitorTypeSurfaces:'exclude',surfaceSwitching:'exclude',systemAudio:'exclude'});
    const track=stream.getVideoTracks()[0],surface=track?.getSettings().displaySurface;
    if(!track||!['browser','window'].includes(surface)){notice('Select the NoPayStation tab or window.');return;}
    if(surface==='browser'&&handle&&typeof track.getCaptureHandle==='function'&&track.getCaptureHandle()?.handle!==handle){
      notice('Select the current NoPayStation tab.');return;
    }
    video=document.createElement('video');video.muted=true;video.playsInline=true;video.srcObject=stream;
    await Promise.race([video.play(),new Promise((_,reject)=>{timeout=setTimeout(()=>reject(Error('Capture timed out')),10000);})]);
    clearTimeout(timeout);
    if(!video.videoWidth||!video.videoHeight||track.readyState!=='live')throw Error('No frame available');
    const canvas=document.createElement('canvas');canvas.width=video.videoWidth;canvas.height=video.videoHeight;
    const ctx=canvas.getContext('2d');if(!ctx)throw Error('Canvas unavailable');
    ctx.drawImage(video,0,0);
    stop();video.pause();video.srcObject=null;
    const blob=await new Promise(resolve=>canvas.toBlob(resolve,'image/png'));
    canvas.width=canvas.height=0;
    if(!blob)throw Error('Could not encode PNG');
    const url=URL.createObjectURL(blob),a=document.createElement('a'),now=new Date();
    a.href=url;a.download='NoPayStation-'+now.toISOString().replace(/[:.]/g,'-')+'.png';
    document.body.appendChild(a);
    try{a.click();}finally{a.remove();setTimeout(()=>URL.revokeObjectURL(url),30000);}
    notice('Screenshot captured.');
    if(typeof playUiSuccess==='function')playUiSuccess();
  }catch(error){
    if(error?.name!=='NotAllowedError'&&error?.name!=='AbortError')notice('Could not capture a screenshot. Try again.');
  }finally{
    clearTimeout(timeout);stop();
    if(video){video.pause();video.srcObject=null;}
    if(handle)try{media.setCaptureHandleConfig({handle:'',exposeOrigin:false,permittedOrigins:[]});}catch(_){}
    capturing=false;button.disabled=false;
  }
};
})();


/* Installed desktop PWA: a download shortcut substitutes for a native-sized
   change in right-side titlebar geometry. The browser exposes no button identity. */
;(()=>{
'use strict';
const overlay=navigator.windowControlsOverlay,mode=matchMedia('(display-mode: window-controls-overlay)');
const wrapper=document.getElementById('pwa-controls-wrapper'),group=document.getElementById('pwa-controls-main'),button=document.getElementById('pwa-downloads-button');
if(!wrapper||!group||!button||typeof overlay?.getTitlebarAreaRect!=='function'||!overlay.addEventListener)return;
const reduced=matchMedia('(prefers-reduced-motion: reduce)');
let baseline=null,geometryKey='',learnedWidth=36,substituting=false,previous=null,animation=null,animationOffset=0,commitFrame=0;
function cancelMotion(){
  if(animation)animation.cancel();
  animation=null;animationOffset=0;
}
function clear(){
  cancelMotion();baseline=null;geometryKey='';previous=null;substituting=false;learnedWidth=36;
  if(commitFrame)cancelAnimationFrame(commitFrame);commitFrame=0;
  button.hidden=true;wrapper.classList.remove('psn-pwa-geometry-managed');
}
function sync(){
  if(!mode.matches||!overlay.visible){clear();return;}
  const rect=overlay.getTitlebarAreaRect(),viewport=window.innerWidth;
  if(!rect||!Number.isFinite(rect.x+rect.width)||rect.width<=0||rect.height<=0||viewport<=0){clear();return;}
  const inset=Math.max(0,viewport-rect.x-rect.width);
  const key=[window.devicePixelRatio,Math.round(rect.height),Math.round(rect.x)].join(':');
  if(key!==geometryKey){
    cancelMotion();geometryKey=key;baseline=inset;previous=null;substituting=false;learnedWidth=36;
  }
  // A resize changes viewport width, not the right chrome inset. Learn the
  // smallest observed inset for this caption geometry; never assume native width.
  baseline=Math.min(baseline,inset);
  const extra=inset-baseline;
  const nativeSized=extra>=(substituting?12:22)&&extra<=64;
  if(nativeSized&&extra>=22)learnedWidth=Math.max(26,Math.min(64,Math.round(Math.max(substituting?learnedWidth:0,extra))));
  substituting=nativeSized;
  const show=!substituting&&rect.width>=180;
  const slot=show?learnedWidth:0;
  const target=inset+slot;
  // Only animate the main controls, never slide the replacement itself over
  // the native button. An exact exchange needs no animation at all.
  let carry=0;
  if(animation){
    const progress=animation.effect?.getComputedTiming().progress;
    if(typeof progress==='number')carry=animationOffset*(1-progress);
    cancelMotion();
  }
  const delta=previous&&previous.viewport===viewport?target-previous.target+carry:0;
  // Suppress the CSS right transition only for the synchronized commit.
  // Restore it after paint so env() changes without a geometry event still
  // receive the CSS fallback, rather than a hard jump.
  wrapper.classList.add('psn-pwa-geometry-managed');
  if(commitFrame)cancelAnimationFrame(commitFrame);
  commitFrame=requestAnimationFrame(()=>{commitFrame=requestAnimationFrame(()=>{
    wrapper.classList.remove('psn-pwa-geometry-managed');commitFrame=0;
  });});
  const width=learnedWidth+'px';
  if(wrapper.style.getPropertyValue('--psn-pwa-download-width')!==width)wrapper.style.setProperty('--psn-pwa-download-width',width);
  if(button.hidden===show)button.hidden=!show;
  previous={viewport,target};
  if(!reduced.matches&&Math.abs(delta)>1&&typeof group.animate==='function'){
    animationOffset=delta;
    animation=group.animate([{transform:'translateX('+delta+'px)'},{transform:'translateX(0px)'}],{duration:240,easing:'cubic-bezier(.22,.75,.25,1)'});
    const current=animation;
    current.onfinish=()=>{if(animation===current){animation=null;animationOffset=0;}};
  }
}
overlay.addEventListener('geometrychange',sync);
mode.addEventListener?.('change',sync);
sync();
})();
