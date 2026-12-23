
const PSN_MY_XP_BY_GRADE ={bronze:15,silver:30,gold:90,platinum:300};
function closeDropdownMenu(){
const menu = document.getElementById('profile-dropdown');
const trigger = document.getElementById('user-profile-trigger');
if(menu)menu.classList.remove('show');
if(trigger)trigger.classList.remove('menu-active');
}
const PROFILE_CARD_STYLE_OPTIONS =[
{id:'default',label:'Default',desc:'Original profile card without banner effects.'},
{id:'neon',label:'Neon Blue',desc:'Original bright blue profile banner.'},
{id:'galaxy',label:'Galaxy',desc:'Purple space banner from the first style set.'},
{id:'sunset',label:'Sunset',desc:'Warm pink and amber profile banner.'},
{id:'ghost',label:'Frost Wraith',desc:'Animated icy mist drifting across a cold premium-style banner.'},
{id:'royal',label:'Royal',desc:'Deep blue with gold detail.'},
{id:'matrix',label:'Matrix',desc:'Animated green code rain with continuous falling streams.',rewardReq:'night_owl'},
{id:'lovely',label:'Lovely Hearts',desc:'Animated pink gradient with floating heart particles.',rewardReq:'sync_db'},
{id:'wave',label:'Aqua Bubbles',desc:'Animated water currents with rising bubble particles.',rewardReq:'wishlist_10'},
{id:'scan',label:'Holo Scan',desc:'Premium hologram scan with moving light bars.',rewardReq:'chat_media'},
{id:'nightgrid',label:'Night Grid',desc:'Retro-futuristic cyan grid glowing over a midnight horizon.',rewardReq:'download_50gb'},
{id:'glass',label:'Prism Glass',desc:'Animated crystalline prism rays and reflective sweep.',rewardReq:'avatar_premium'},
{id:'nebula',label:'Cosmic Nebula',desc:'Animated space clouds with twinkling star particles.',rewardReq:'dl_homebrew'},
{id:'spotlight',label:'Inferno',desc:'Animated red fire with glowing embers.',rewardReq:'trailer_10'}
];
const PROFILE_CARD_STYLE_BY_ID = new Map(PROFILE_CARD_STYLE_OPTIONS.map(item =>[item.id,item]));
const PROFILE_CARD_STYLE_CLASSES = PROFILE_CARD_STYLE_OPTIONS.map(item => `profile-card-style-${item.id}`);
function getProfileCardStylePreviewMarkup(styleId){
switch(styleId){
case 'wave':
return '<i class="preview-aqua-bubble pb1"></i><i class="preview-aqua-bubble pb2"></i><i class="preview-aqua-bubble pb3"></i><i class="preview-aqua-bubble pb4"></i><i class="preview-aqua-bubble pb5"></i><i class="preview-aqua-bubble pb6"></i><i class="preview-aqua-bubble pb7"></i><i class="preview-aqua-bubble pb8"></i><i class="preview-aqua-bubble pb9"></i><i class="preview-aqua-bubble pb10"></i>';
case 'ghost':
return '<i class="preview-frost-mist fm1"></i><i class="preview-frost-mist fm2"></i><i class="preview-frost-mist fm3"></i><i class="preview-frost-mist fm4"></i><i class="preview-frost-mist fm5"></i><i class="preview-frost-mist fm6"></i>';
case 'matrix':
return '<i class="preview-matrix-col mc1"><b>0<br>1<br>ｱ<br>ｲ<br>0<br>1<br>ネ<br>オ<br>0<br>1<br>ｱ<br>ｲ<br>0<br>1<br>ネ<br>オ</b><b>0<br>1<br>ｱ<br>ｲ<br>0<br>1<br>ネ<br>オ<br>0<br>1<br>ｱ<br>ｲ<br>0<br>1<br>ネ<br>オ</b></i><i class="preview-matrix-col mc2"><b>1<br>0<br>1<br>0<br>π<br>Σ<br>0<br>1<br>1<br>0<br>1<br>0<br>π<br>Σ<br>0<br>1</b><b>1<br>0<br>1<br>0<br>π<br>Σ<br>0<br>1<br>1<br>0<br>1<br>0<br>π<br>Σ<br>0<br>1</b></i><i class="preview-matrix-col mc3"><b>ｱ<br>ｲ<br>0<br>1<br>Z<br>7<br>0<br>1<br>ｱ<br>ｲ<br>0<br>1<br>Z<br>7<br>0<br>1</b><b>ｱ<br>ｲ<br>0<br>1<br>Z<br>7<br>0<br>1<br>ｱ<br>ｲ<br>0<br>1<br>Z<br>7<br>0<br>1</b></i><i class="preview-matrix-col mc4"><b>0<br>1<br>0<br>1<br>Ψ<br>L<br>0<br>X<br>0<br>1<br>0<br>1<br>Ψ<br>L<br>0<br>X</b><b>0<br>1<br>0<br>1<br>Ψ<br>L<br>0<br>X<br>0<br>1<br>0<br>1<br>Ψ<br>L<br>0<br>X</b></i><i class="preview-matrix-col mc5"><b>7<br>B<br>0<br>1<br>Ω<br>1<br>0<br>0<br>7<br>B<br>0<br>1<br>Ω<br>1<br>0<br>0</b><b>7<br>B<br>0<br>1<br>Ω<br>1<br>0<br>0<br>7<br>B<br>0<br>1<br>Ω<br>1<br>0<br>0</b></i><i class="preview-matrix-col mc6"><b>0<br>0<br>1<br>0<br>λ<br>K<br>1<br>0<br>0<br>0<br>1<br>0<br>λ<br>K<br>1<br>0</b><b>0<br>0<br>1<br>0<br>λ<br>K<br>1<br>0<br>0<br>0<br>1<br>0<br>λ<br>K<br>1<br>0</b></i><i class="preview-matrix-col mc7"><b>ア<br>イ<br>1<br>1<br>X<br>0<br>F<br>2<br>ア<br>イ<br>1<br>1<br>X<br>0<br>F<br>2</b><b>ア<br>イ<br>1<br>1<br>X<br>0<br>F<br>2<br>ア<br>イ<br>1<br>1<br>X<br>0<br>F<br>2</b></i><i class="preview-matrix-col mc8"><b>1<br>0<br>0<br>1<br>φ<br>D<br>3<br>1<br>1<br>0<br>0<br>1<br>φ<br>D<br>3<br>1</b><b>1<br>0<br>0<br>1<br>φ<br>D<br>3<br>1<br>1<br>0<br>0<br>1<br>φ<br>D<br>3<br>1</b></i>';
case 'nebula':
return '<i class="preview-nebula-star ns1"></i><i class="preview-nebula-star ns2"></i><i class="preview-nebula-star ns3"></i><i class="preview-nebula-star ns4"></i><i class="preview-nebula-star ns5"></i><i class="preview-nebula-star ns6"></i><i class="preview-nebula-star ns7"></i><i class="preview-nebula-star ns8"></i><i class="preview-nebula-star ns9"></i><i class="preview-nebula-star ns10"></i><i class="preview-nebula-star ns11"></i><i class="preview-nebula-star ns12"></i><i class="preview-nebula-star ns13"></i><i class="preview-nebula-star ns14"></i>';
case 'spotlight':
return '<i class="preview-inferno-flame pf1"></i><i class="preview-inferno-flame pf2"></i><i class="preview-inferno-flame pf3"></i><i class="preview-inferno-flame pf4"></i><i class="preview-inferno-flame pf5"></i><i class="preview-inferno-flame pf6"></i><i class="preview-inferno-spark ps1"></i><i class="preview-inferno-spark ps2"></i><i class="preview-inferno-spark ps3"></i><i class="preview-inferno-spark ps4"></i><i class="preview-inferno-spark ps5"></i><i class="preview-inferno-spark ps6"></i>';
case 'lovely':
return '<i class="preview-lovely-heart h1"></i><i class="preview-lovely-heart h2"></i><i class="preview-lovely-heart h3"></i><i class="preview-lovely-heart h4"></i><i class="preview-lovely-heart h5"></i><i class="preview-lovely-heart h6"></i><i class="preview-lovely-heart h7"></i><i class="preview-lovely-heart h8"></i>';
default:
return '';
}
}
function normalizeProfileCardStyle(style){
const aliases ={none:'default',original:'default',normal:'default',blue:'neon',purple:'galaxy',violet:'galaxy',xmbglow:'lovely',waveglass:'wave',nightgrid:'nightgrid',grid:'nightgrid',glassrays:'glass'};
let value = String(style || 'default').toLowerCase().replace(/[^a-z0-9_-]/g,'');
value = aliases[value]|| value;
return PROFILE_CARD_STYLE_BY_ID.has(value)? value:'default';
}
function readProfileCardStyleLocalValue(username,fallback = 'default'){
const activeUser = localStorage.getItem('psn_username')|| '';
const safeUser = username || activeUser || '';
if(safeUser){
const scoped = localStorage.getItem(`${safeUser}_${STORAGE_KEY_PROFILE_CARD_STYLE}`)|| localStorage.getItem(`${safeUser}_psn_profile_card_theme`)|| localStorage.getItem(`${safeUser}_psn_profile_card_style`);
if(scoped)return normalizeProfileCardStyle(scoped);
if(activeUser && safeUser !== activeUser)return normalizeProfileCardStyle(fallback);
}
const globalValue = localStorage.getItem(STORAGE_KEY_PROFILE_CARD_STYLE)|| loadState(STORAGE_KEY_PROFILE_CARD_STYLE)|| localStorage.getItem('psn_profile_card_theme')|| localStorage.getItem('psn_profile_card_style');
return normalizeProfileCardStyle(globalValue || fallback);
}
function writeProfileCardStyleForUser(username,style,updatedAt = 0){
const safeUser = username || localStorage.getItem('psn_username')|| '';
const safeStyle = normalizeProfileCardStyle(style || 'default');
if(!safeUser)return safeStyle;
const storageKey = `${safeUser}_${STORAGE_KEY_PROFILE_CARD_STYLE}`;
const storedStyle = localStorage.getItem(storageKey);
if(storedStyle === null || normalizeProfileCardStyle(storedStyle)!== safeStyle){
safeLocalStorageSet(storageKey,safeStyle);
if(safeUser === localStorage.getItem('psn_username'))window.syncPsnRewardApplyButtons?.('banner');
}
if(updatedAt && typeof setProfileCardStyleUpdatedAtForUser === 'function')setProfileCardStyleUpdatedAtForUser(safeUser,updatedAt);
return safeStyle;
}
function getStoredProfileCardStyle(username,sourceUser = null){
const safeUser = username || '';
const freshUser = safeUser && typeof window.getFreshPsnUserMeta === 'function' ? window.getFreshPsnUserMeta(safeUser):null;
const candidates = freshUser && freshUser !== sourceUser ?[freshUser,sourceUser]:[sourceUser];
for(const candidate of candidates){
const sourceSettings =(candidate && candidate.settingsData && typeof candidate.settingsData === 'object')? candidate.settingsData:{};
const sourceStyle = sourceSettings.profileCardStyle || sourceSettings.profileCardEffect || sourceSettings.profileCardTheme || candidate?.profileCardStyle || candidate?.profileCardEffect || candidate?.profileCardTheme || '';
if(!sourceStyle)continue;
const sourceUpdatedAt = Number(sourceSettings.profileCardStyleUpdatedAt || sourceSettings.profileCardEffectUpdatedAt || sourceSettings.profileCardThemeUpdatedAt || candidate?.profileCardStyleUpdatedAt || candidate?.profileUpdatedAt || 0);
const storedUpdatedAt = typeof getProfileCardStyleUpdatedAtForUser === 'function' ? getProfileCardStyleUpdatedAtForUser(safeUser):0;
if(candidate === freshUser || !storedUpdatedAt || !sourceUpdatedAt || sourceUpdatedAt >= storedUpdatedAt)return writeProfileCardStyleForUser(safeUser,sourceStyle,sourceUpdatedAt);
}
return readProfileCardStyleLocalValue(safeUser,'default');
}
function getProfileCardStyleMeta(style){
return PROFILE_CARD_STYLE_BY_ID.get(normalizeProfileCardStyle(style))|| PROFILE_CARD_STYLE_OPTIONS[0];
}
function isProfileCardRewardUnlocked(style){
const meta = getProfileCardStyleMeta(style);
if(!meta || !meta.rewardReq)return true;
return !!(window.userTrophies && window.userTrophies[meta.rewardReq]&& window.userTrophies[meta.rewardReq].unlocked);
}
function applyProfileCardStyle(style){
const modalContent = document.querySelector('#modal-sys-profile .sys-modal-content');
if(!modalContent)return;
const targetClass = `profile-card-style-${normalizeProfileCardStyle(style)}`;
const activeStyleClasses = PROFILE_CARD_STYLE_CLASSES.filter(className => modalContent.classList.contains(className));
if(activeStyleClasses.length === 1 && activeStyleClasses[0]=== targetClass)return;
activeStyleClasses.forEach(className => modalContent.classList.remove(className));
modalContent.classList.add(targetClass);
}
function refreshOpenProfileCardStyleForUser(username){
const profileModal = document.getElementById('modal-sys-profile');
if(!profileModal ||(profileModal.style.display !== 'flex' && profileModal.style.display !== 'block'))return;
if(!username || profileModal.dataset.profileUsername !== username)return;
applyProfileCardStyle(getStoredProfileCardStyle(username));
}
function syncProfileCardStyleOptionStates(grid,pendingStyle = ''){
if(!grid)return;
const myName = localStorage.getItem('psn_username')|| '';
const current = readProfileCardStyleLocalValue(myName,'default');
const pending = normalizeProfileCardStyle(pendingStyle || window.pendingProfileCardStyleSelection || current);
grid.querySelectorAll(':scope > .profile-card-style-option').forEach(btn =>{
const styleId = btn.dataset.style || 'default';
const meta = getProfileCardStyleMeta(styleId);
btn.classList.toggle('active',styleId === pending);
btn.classList.toggle('is-locked',!!(meta?.rewardReq && !window.userTrophies?.[meta.rewardReq]?.unlocked));
});
}
function renderProfileCardStyleOptions(){
const grid = document.getElementById('profile-card-style-grid');
if(!grid)return;
const alreadyBuilt = grid.dataset.profileCardStylesBuilt === '1' && grid.children.length === PROFILE_CARD_STYLE_OPTIONS.length;
if(!alreadyBuilt){
grid.innerHTML = PROFILE_CARD_STYLE_OPTIONS.map(item =>{
const unlocked = !item.rewardReq || !!window.userTrophies?.[item.rewardReq]?.unlocked;
const isReward = !!item.rewardReq;
const premiumIcon = isReward ? '<span class="profile-card-style-premium-star" title="Premium reward"><i class="fas fa-star"></i></span><i class="fas fa-lock reward-preview-lock" aria-hidden="true"></i>':'';
const previewVfx = getProfileCardStylePreviewMarkup(item.id);
return `
					<button type="button" class="profile-card-style-option ${(!unlocked && isReward)? 'is-locked':''}" data-style="${item.id}" onmouseenter="playUiArrow()" onclick="selectProfileCardStyle('${item.id}')">
						<div class="profile-card-style-preview style-${item.id}">
							${premiumIcon}
							${previewVfx}
							<i class="preview-fake-bars" aria-hidden="true"></i>
						</div>
						<div>
							<b class="profile-card-style-name">${item.label}</b>
							<p class="profile-card-style-desc">${item.desc}</p>
						</div>
					</button>
				`;
}).join('');
grid.dataset.profileCardStylesBuilt = '1';
}
syncProfileCardStyleOptionStates(grid);
}
let profileCardStylePrewarmScheduled = false;
function prewarmProfileCardStyleOptions(){
const grid = document.getElementById('profile-card-style-grid');
if(!grid || grid.dataset.profileCardStylesBuilt === '1' || profileCardStylePrewarmScheduled)return;
profileCardStylePrewarmScheduled = true;
const run =()=>{
profileCardStylePrewarmScheduled = false;
const picker = document.getElementById('modal-sys-profile-card-style');
if(!picker || picker.style.display === 'flex' || picker.style.display === 'block')return;
renderProfileCardStyleOptions();
};
if(window.requestIdleCallback)window.requestIdleCallback(run,{timeout:900});
else setTimeout(run,250);
}
function openProfileCardStyleModal(event){
if(event){
event.preventDefault();
event.stopPropagation();
}
const myName = localStorage.getItem('psn_username');
const openedName = document.getElementById('modal-sys-profile')?.dataset.profileUsername || document.getElementById('profile-name-val')?.textContent;
if(!myName || openedName !== myName)return;
if(typeof playUiClick === 'function')playUiClick();
const modal = document.getElementById('modal-sys-profile-card-style');
if(!modal)return;
const current = readProfileCardStyleLocalValue(myName,'default');
window.pendingProfileCardStyleSelection = current;
modal.dataset.profileCardOriginal = current;
modal.dataset.profileCardPending = current;
modal.dataset.profileCardConfirmed = 'false';
renderProfileCardStyleOptions();
modal.style.display = 'flex';
requestAnimationFrame(()=> requestAnimationFrame(()=> modal.classList.add('show')));
}
function resolveSelectableProfileCardStyle(style){
const safeStyle = normalizeProfileCardStyle(style);
const styleMeta = getProfileCardStyleMeta(safeStyle);
if(!styleMeta || !styleMeta.rewardReq || isProfileCardRewardUnlocked(safeStyle))return safeStyle;
if(typeof playUiError === 'function')playUiError();
const reward =(window.REWARDS_DATA ||[]).find(item => item.kind === 'banner' && item.styleId === safeStyle);
if(reward)showLockedRewardToast('Banner Locked',reward.id,'modal-sys-profile-card-style');
return '';
}
let profileBannerClickPressTimer = 0;
function pulseProfileCardStyleOption(style){
const grid = document.getElementById('profile-card-style-grid');
if(!grid)return;
const previous = grid.querySelector('.profile-banner-click-press');
if(previous)previous.classList.remove('profile-banner-click-press');
const option = grid.querySelector(`.profile-card-style-option[data-style="${style}"]`);
if(!option || option.classList.contains('is-locked'))return;
clearTimeout(profileBannerClickPressTimer);
option.classList.add('profile-banner-click-press');
profileBannerClickPressTimer = setTimeout(()=> option.classList.remove('profile-banner-click-press'),110);
}
function selectProfileCardStyle(style){
const myName = localStorage.getItem('psn_username');
if(!myName)return;
const safeStyle = resolveSelectableProfileCardStyle(style);
if(!safeStyle)return;
pulseProfileCardStyleOption(safeStyle);
window.pendingProfileCardStyleSelection = safeStyle;
const modal = document.getElementById('modal-sys-profile-card-style');
if(modal)modal.dataset.profileCardPending = safeStyle;
const grid = document.getElementById('profile-card-style-grid');
if(grid)syncProfileCardStyleOptionStates(grid,safeStyle);
if(typeof playUiClick === 'function')playUiClick();
}
function cancelProfileCardStyleSelection(){
const modal = document.getElementById('modal-sys-profile-card-style');
const original = modal ? modal.dataset.profileCardOriginal:'';
window.pendingProfileCardStyleSelection = original || '';
}
function confirmProfileCardStyleSelection(){
const modal = document.getElementById('modal-sys-profile-card-style');
const pending = normalizeProfileCardStyle((modal && modal.dataset.profileCardPending)|| window.pendingProfileCardStyleSelection || readProfileCardStyleLocalValue(localStorage.getItem('psn_username')|| '','default'));
if(modal)modal.dataset.profileCardConfirmed = 'true';
setProfileCardStyle(pending);
closeSysModal(null,'modal-sys-profile-card-style');
}
function setProfileCardStyle(style){
const myName = localStorage.getItem('psn_username');
if(!myName)return;
const previousStyle = readProfileCardStyleLocalValue(myName,'default');
const safeStyle = resolveSelectableProfileCardStyle(style);
if(!safeStyle)return;
const styleUpdatedAt =(typeof markProfileCardStyleChanged === 'function')? markProfileCardStyleChanged():Date.now();
writeProfileCardStyleForUser(myName,safeStyle,styleUpdatedAt);
safeLocalStorageSet(STORAGE_KEY_PROFILE_CARD_STYLE,safeStyle);
safeLocalStorageSet(STORAGE_KEY_PROFILE_CARD_STYLE_UPDATED_AT,String(styleUpdatedAt));
saveState(STORAGE_KEY_PROFILE_CARD_STYLE,safeStyle);
applyProfileCardStyle(safeStyle);
const styleGrid = document.getElementById('profile-card-style-grid');
if(styleGrid && styleGrid.dataset.profileCardStylesBuilt === '1')syncProfileCardStyleOptionStates(styleGrid,safeStyle);
if(typeof playUiSuccess === 'function')playUiSuccess();
if(previousStyle !== safeStyle && typeof checkTrophyProgress === 'function'){
checkTrophyProgress('banner_swap',1);
}
if(typeof socketChat !== 'undefined' && socketChat && socketChat.connected){
const settingsPayload =(typeof getRuntimePluginSettingsPayload === 'function')? getRuntimePluginSettingsPayload():{};
settingsPayload.profileCardStyle = safeStyle;
settingsPayload.profileCardEffect = safeStyle;
settingsPayload.profileCardStyleUpdatedAt = styleUpdatedAt;
socketChat.emit('update_profile',{settingsData:settingsPayload});
}
if(typeof broadcastProfileUpdate === 'function')broadcastProfileUpdate();
}
window.normalizeProfileCardStyle = normalizeProfileCardStyle;
window.applyProfileCardStyle = applyProfileCardStyle;
window.getStoredProfileCardStyle = getStoredProfileCardStyle;
window.writeProfileCardStyleForUser = writeProfileCardStyleForUser;
window.openProfileCardStyleModal = openProfileCardStyleModal;
window.selectProfileCardStyle = selectProfileCardStyle;
window.confirmProfileCardStyleSelection = confirmProfileCardStyleSelection;
window.setProfileCardStyle = setProfileCardStyle;
function closeSysModal(event,modalId,options ={}){
if(modalId==='modal-support-donation'){closeSupportDonationModal();return;}
const modal = document.getElementById(modalId);
if(!modal)return;
const clickedClose = event && event.target && event.target.closest && event.target.closest('.sys-modal-close');
if(event && !clickedClose)return;
if(modalId==='modal-sys-avatar'){if(customAvatarUploading)return;customAvatarRequest++;customAvatarDrag=null;window.tempAvatarSelection=null;window.PSNAvatarFrames.cancel();}
let deferredProfileOrigin = null;
if(modalId === 'modal-sys-profile' && modal.classList.contains('psn-profile-avatar-motion-closing')&& options.skipProfileAvatarMotion !== true)return;
// Stop the detached hover layer before any exit animation starts.
window.psnClearEnhancedHoverWithin?.(modal);
if(
modalId === 'modal-sys-profile' &&
options.skipProfileAvatarMotion !== true &&
typeof window.canRunPsnProfileAvatarMotionClose === 'function' &&
window.canRunPsnProfileAvatarMotionClose(modal)&&
typeof window.runPsnProfileAvatarMotionClose === 'function'
){
if(options.silent !== true && typeof playUiBack === 'function')playUiBack();
window.runPsnProfileAvatarMotionClose(modal).catch(()=> false).then(()=>{
closeSysModal(null,modalId,{...options,silent:true,skipProfileAvatarMotion:true});
});
return;
}
if(modalId === 'modal-sys-profile'){
if(options.skipProfileAvatarMotion === true)modal.style.display = 'none';
if(typeof stopProfilePlayTimeTicker === 'function')stopProfilePlayTimeTicker();
const profileOrigin = modal.__psnProfileAvatarOrigin;
const deferOriginRelease = !!(
options.skipProfileAvatarMotion !== true &&
profileOrigin?.sourceElement?.isConnected
);
if(deferOriginRelease)deferredProfileOrigin = profileOrigin;
if(typeof window.cancelPsnProfileAvatarMotion === 'function'){
window.cancelPsnProfileAvatarMotion({
keepOrigin:deferOriginRelease,
keepSourceHidden:deferOriginRelease
});
}
modal.classList.remove('psn-profile-avatar-motion-opening','psn-profile-avatar-motion-closing','psn-profile-avatar-motion-settled');
if(!deferOriginRelease)modal.__psnProfileAvatarOrigin = null;
}
if(typeof cropperInstance !== 'undefined' && cropperInstance){cropperInstance.destroy();cropperInstance = null;}
if(typeof activeEditorCanvas !== 'undefined' && activeEditorCanvas){activeEditorCanvas.dispose();activeEditorCanvas = null;}
if(modalId === 'modal-sys-crop'){
if(typeof window.releasePsnMediaEditorResources === 'function')window.releasePsnMediaEditorResources();
if(typeof unlockMediaEditorModalSize === 'function')unlockMediaEditorModalSize();
if(typeof unlockMediaEditorCropPreviewSlot === 'function')unlockMediaEditorCropPreviewSlot();
if(!window.__mediaEditorConfirming)window.__mediaEditorReplacePendingIndex = null;
window.__mediaEditorTarget = 'chat';
}
if(modalId === 'modal-sys-theme' && modal.dataset.themeConfirmed !== 'true' && typeof revertThemePreview === 'function'){
revertThemePreview();
}
if(modalId === 'modal-sys-profile-card-style' && modal.dataset.profileCardConfirmed !== 'true' && typeof cancelProfileCardStyleSelection === 'function'){
cancelProfileCardStyleSelection();
}
if(modalId === 'modal-sys-list'){
const listBody = document.getElementById('list-modal-body');
if(typeof window.clearProfileListRequestTimeout === 'function')window.clearProfileListRequestTimeout();
else{
if(window.__activeProfileListRequest?.timeoutId)clearTimeout(window.__activeProfileListRequest.timeoutId);
window.__activeProfileListRequest = null;
}
if(listBody && typeof window.cancelProfileListResize === 'function')window.cancelProfileListResize(listBody);
if(listBody && typeof window.cleanupProfileListBatchPaging === 'function')window.cleanupProfileListBatchPaging(listBody);
else if(listBody && listBody.__profileListBatchScrollHandler){
listBody.removeEventListener('scroll',listBody.__profileListBatchScrollHandler);
listBody.__profileListBatchScrollHandler = null;
}
window.__gamePlayersModalState = null;
delete modal.dataset.gamePlayers;
delete modal.dataset.gamePlayersToken;
}
if(options.silent !== true && typeof playUiBack === 'function')playUiBack();
modal.style.opacity = '';
modal.classList.remove('show');
const modalCloseDelay =
(modalId === 'modal-sys-profile' && options.skipProfileAvatarMotion === true)
? 0
:300;
setTimeout(()=>{
if(modal.classList.contains('show'))return;
modal.style.display = 'none';
if(modalId==='modal-sys-avatar')resetCustomAvatarEditor();
if(modalId==='modal-sys-avatar-report'&&!avatarReportContext)document.getElementById('avatar-report-preview')?.removeAttribute('src');
if(modalId === 'modal-sys-profile' && deferredProfileOrigin){
if(deferredProfileOrigin.sourceElement?.isConnected){
deferredProfileOrigin.sourceElement.style.visibility = deferredProfileOrigin.sourceVisibility || '';
}
if(modal.__psnProfileAvatarOrigin === deferredProfileOrigin)modal.__psnProfileAvatarOrigin = null;
deferredProfileOrigin = null;
}
if(modalId === 'modal-sys-list'){
const listBody = document.getElementById('list-modal-body');
if(listBody)listBody.innerHTML = '';
window.__lastProfileListRender = null;
requestAnimationFrame(()=>{
if(typeof window.reconcilePsnModalMotionOrigins === 'function'){
window.reconcilePsnModalMotionOrigins();
}
});
}
if(modalId === 'modal-sys-theme'){
delete modal.dataset.themeOriginal;
delete modal.dataset.themePending;
delete modal.dataset.themeConfirmed;
}
if(modalId === 'modal-sys-profile-card-style'){
delete modal.dataset.profileCardOriginal;
delete modal.dataset.profileCardPending;
delete modal.dataset.profileCardConfirmed;
}
if(modalId === 'modal-sys-profile' && modal.dataset.returnToOnline === "true"){
modal.dataset.returnToOnline = "false";
const onlineModal = document.getElementById('modal-sys-online');
if(onlineModal){
onlineModal.style.opacity = '';
onlineModal.style.pointerEvents = '';
}
}
if(modalId === 'modal-sys-profile' && modal.dataset.returnToGamePlayers === "true"){
modal.dataset.returnToGamePlayers = "false";
if(typeof window.restoreGamePlayersModalAfterProfile === 'function')window.restoreGamePlayersModalAfterProfile();
}
if(modalId === 'modal-sys-profile' && typeof window.resumeDirectNewMessagePickerAfterProfile === 'function'){
window.resumeDirectNewMessagePickerAfterProfile();
}
if(modalId === 'modal-sys-profile' && typeof window.resumeDirectGroupPickerAfterProfile === 'function')window.resumeDirectGroupPickerAfterProfile();
if(modalId === 'modal-sys-profile')window.psnSocialRestoreReactorsAfterProfile?.();
},modalCloseDelay);
}
function openProfileModal(targetUser = null,seedMeta = null){
ensureProfileListRenderer();
const profileMotionUsername = targetUser ? decodeURIComponent(targetUser):(localStorage.getItem('psn_username')|| "Guest");
const profileModal = document.getElementById('modal-sys-profile');
const profileAlreadyOpenSameUser = !!(
profileModal &&
profileModal.classList.contains('show')&&
profileModal.style.display !== 'none' &&
String(profileModal.dataset.profileUsername || '').trim().toLowerCase()=== String(profileMotionUsername || '').trim().toLowerCase()
);
const preserveOwnedProfileOrigin = !!(profileAlreadyOpenSameUser && profileModal.__psnProfileAvatarOrigin);
const profileAvatarMotion = consumePsnProfileAvatarMotion(profileMotionUsername);
if(typeof window.cancelPsnProfileAvatarMotion === 'function'){
window.cancelPsnProfileAvatarMotion({
keepOrigin:preserveOwnedProfileOrigin,
keepSourceHidden:preserveOwnedProfileOrigin
});
}
closeDropdownMenu();
if(typeof stopProfilePlayTimeTicker === 'function')stopProfilePlayTimeTicker();
if(typeof window.closeMobileSidebarIfOpen === 'function')window.closeMobileSidebarIfOpen();
const onlineModal = document.getElementById('modal-sys-online');
if(profileModal){
profileModal.classList.remove('psn-profile-avatar-motion-opening');
if(!profileAlreadyOpenSameUser)profileModal.classList.remove('psn-profile-avatar-motion-settled');
}
if(onlineModal &&(onlineModal.style.display === 'flex' || onlineModal.style.display === 'block')&& onlineModal.style.opacity !== '0'){
if(profileModal)profileModal.dataset.returnToOnline = "true";
onlineModal.style.opacity = '0';
onlineModal.style.pointerEvents = 'none';
onlineModal.style.transition = 'opacity 0.2s ease';
}
const myName = localStorage.getItem('psn_username')|| "Guest";
const username = profileMotionUsername;
if(profileModal)profileModal.dataset.profileUsername = username;
const isMe =(username === myName);
if(!isMe && targetUser){
if(window.__trophiesHydrated === true && typeof window.checkTrophyProgress === 'function'){
window.checkTrophyProgress('profile_view_first',1);
}else{
window.__pendingOtherProfileVisitTrophy = true;
}
}
const profileCardStyleBtn = document.getElementById('profile-card-style-btn');
if(profileCardStyleBtn)profileCardStyleBtn.classList.toggle('is-visible',isMe);
const networkUser = window.__currentOnlineUserByName instanceof Map
?(window.__currentOnlineUserByName.get(username)|| null)
:(typeof window.getPsnNamedPoolUser === 'function' ? window.getPsnNamedPoolUser('online',typeof currentOnlineList !== 'undefined' ? currentOnlineList:[],username):(typeof currentOnlineList !== 'undefined' ? currentOnlineList.find(u =>(u.name || u)=== username):null));
let adminUser = null;
if(window.__adminAllUsersIndexByName instanceof Map && Array.isArray(window.adminAllUsers)&& window.__adminAllUsersIndexSource === window.adminAllUsers){
const adminIndex = window.__adminAllUsersIndexByName.get(username.toLowerCase());
if(adminIndex !== undefined)adminUser = window.adminAllUsers[adminIndex]|| null;
}else if(typeof window.getPsnNamedPoolUser === 'function')adminUser = window.getPsnNamedPoolUser('admin',window.adminAllUsers,username);
const searchUser = typeof window.getPsnNamedPoolUser === 'function' ? window.getPsnNamedPoolUser('search',window.globalSearchResults,username):(window.globalSearchResults ? window.globalSearchResults.find(u =>(u.name || u)=== username):null);
const friendUser = typeof window.getPsnNamedPoolUser === 'function' ? window.getPsnNamedPoolUser('friends',window.friendsList,username):(Array.isArray(window.friendsList)? window.friendsList.find(u =>(u.name || u)=== username):null);
const sharedFreshMeta = !isMe && seedMeta && typeof seedMeta === 'object' ? seedMeta:(!isMe && typeof window.getFreshPsnUserMeta === 'function' ? window.getFreshPsnUserMeta(username):null);
if(!isMe && typeof socketChat !== 'undefined' && socketChat && socketChat.connected){
const now = Date.now();
const profileLookupKey = String(username || '').toLowerCase();
let lookupEntry = window.__freshPsnUserMetaByName instanceof Map ? window.__freshPsnUserMetaByName.get(profileLookupKey):null;
const profileLookupAt = Number(lookupEntry && lookupEntry.profileLookupAt)|| 0;
if(!profileLookupAt || now - profileLookupAt > 5000){
lookupEntry = lookupEntry && typeof lookupEntry === 'object' ? lookupEntry:{user:null,freshAt:0,syncedSignature:''};
lookupEntry.profileLookupAt = now;
touchPsnUserMetaCacheEntry(profileLookupKey,lookupEntry);
socketChat.emit('search_users',{query:username,targetName:username,purpose:'profile'});
}
}
const profileMeta ={...(friendUser ||{}),...(adminUser ||{}),...(searchUser ||{}),...(networkUser ||{}),...(sharedFreshMeta ||{})};
if(networkUser && Object.prototype.hasOwnProperty.call(networkUser,'ps3Status'))profileMeta.ps3Status = networkUser.ps3Status || null;
const hasFreshProfileMeta = !!(sharedFreshMeta || networkUser || adminUser || searchUser);
if(!isMe && hasFreshProfileMeta && typeof window.syncPsnUserMeta === 'function'){
window.syncPsnUserMeta({name:username,...profileMeta},{skipDomAvatarUpdate:true,deferAdminInvalidation:true});
}
const cachedLastSeen = Number(localStorage.getItem(`${username}_psn_lastSeen`))|| 0;
const sourceLastSeen = Number(profileMeta.lastSeen || profileMeta.last_seen || 0);
if(cachedLastSeen > sourceLastSeen)profileMeta.lastSeen = cachedLastSeen;
const roleSource = profileMeta;
if(typeof applyProfileCardStyle === 'function')applyProfileCardStyle(getStoredProfileCardStyle(username,roleSource));
const profileRole = typeof window.getPsnUserRole === 'function' ? window.getPsnUserRole(username,roleSource):(roleSource.isAdmin ? 'admin':'user');
const isTargetAdmin =(networkUser && networkUser.isAdmin === true)|| profileRole === 'admin' ||(localStorage.getItem(`${username}_psn_isAdmin`)=== 'true');
const isTargetBanned = typeof window.isPsnUserBanned === 'function' ? window.isPsnUserBanned(username,roleSource):((roleSource && roleSource.isBanned === true)|| profileRole === 'banned' ||(localStorage.getItem(`${username}_psn_isBanned`)=== 'true'));
const adminTagHtml = typeof window.buildPsnRoleBadge === 'function' ? window.buildPsnRoleBadge(username,roleSource,'profile'):(isTargetAdmin ? ` <span style="color:#ff4444; font-size:12px; font-weight:bold; font-style: italic; text-shadow: 0 0 8px rgba(255, 68, 68, 0.4); margin-left: 5px;">(Admin)</span>`:'');
const avatarUrl =(typeof getResolvedUserAvatar === 'function')
? getResolvedUserAvatar(username,profileMeta.avatar || '',{preferredAvatarIsFresh:!!sharedFreshMeta})
:(profileMeta.avatar || localStorage.getItem(`${username}_psn_avatar`)||(isMe ? AVAILABLE_AVATARS[0]:"https://raw.githubusercontent.com/PS3-Pro/PSN-Content/main/resources/interface/modern/images/avatars/default.png"));
const joinedDate = profileMeta.joined || localStorage.getItem(`${username}_psn_joined`)||(isMe ?(localStorage.getItem(`${myName}_joined_date`)|| "2026"):"---");
const profileFriendList = Array.isArray(window.friendsList)? window.friendsList:[];
const profileFriendMap = typeof window.getPsnNamedPoolMap === 'function' ? window.getPsnNamedPoolMap('friends',profileFriendList):null;
const isFriend = profileFriendMap instanceof Map ? profileFriendMap.has(username):profileFriendList.some(f => f && f.name === username);
let friendIconHtml = '';
let messageIconHtml = '';
if(!isMe){
messageIconHtml = `<button class="btn-profile-friend btn-profile-message" title="Private Chat" aria-label="Private Chat with ${username}" onclick="event.stopPropagation(); if(typeof playUiClick === 'function') playUiClick(); window.openProfileDirectMessage(decodeURIComponent('${encodeURIComponent(username)}'));"><i class="fas fa-comment-dots"></i></button>`;
const friendMutationPending = window.__friendMutationsInFlight instanceof Set && window.__friendMutationsInFlight.has(getFriendMutationKey(myName,username));
friendIconHtml = `<button class="btn-profile-friend ${isFriend ? 'is-friend':'not-friend'}" ${friendMutationPending ? 'disabled':''} title="${friendMutationPending ? 'Updating friendship...':(isFriend ? 'Remove Friend':'Add Friend')}" aria-label="${friendMutationPending ? 'Updating friendship...':(isFriend ? 'Remove Friend':'Add Friend')}" onclick="event.stopPropagation(); window.toggleFriend('${username}', '${avatarUrl}', null, { desiredFriendState: this.classList.contains('not-friend') });"><i class="fas ${friendMutationPending ? 'fa-spinner fa-spin':(isFriend ? 'fa-user-minus':'fa-user-plus')}"></i></button>`;
}
const profileHeaderActionsHtml =(messageIconHtml || friendIconHtml)? `<span class="profile-header-actions">${messageIconHtml}${friendIconHtml}</span>`:'';
document.getElementById('card-username').innerHTML = `<span id="profile-name-val" data-no-translate="true" translate="no">${username}</span>${adminTagHtml}${profileHeaderActionsHtml}`;
const profileAvatarImg = document.getElementById('card-avatar');
if(profileAvatarImg){profileAvatarImg.src = avatarUrl;profileAvatarImg.dataset.user = username;if(!isMe){
for(const source of [friendUser,adminUser,searchUser,networkUser,sharedFreshMeta])window.PSNAvatarFrames.ingest(username,source?.settingsData);
}window.PSNAvatarFrames.apply(profileAvatarImg,window.PSNAvatarFrames.selected(username));}
updateProfileAvatarAction(username,avatarUrl,isMe);
const cardJoined = document.getElementById('card-joined');
cardJoined.innerText = `Joined: ${joinedDate}`;
renderProfileCountry(username,roleSource,isMe);
let playingElem = document.getElementById('card-playing');
if(!playingElem){
playingElem = document.createElement('p');
playingElem.id = 'card-playing';
playingElem.style.fontSize = '11px';
playingElem.style.marginTop = '2px';
playingElem.style.marginBottom = '2px';
playingElem.style.display = 'none';
cardJoined.parentNode.insertBefore(playingElem,cardJoined);
}
playingElem.style.display = 'none';
const statusText = document.getElementById('card-status-text');
const statusIcon = document.getElementById('card-status-icon');
const statusContainer = document.getElementById('card-status-container');
if(statusContainer && playingElem.parentElement !== statusContainer)statusContainer.appendChild(playingElem);
let isUserOnline = false;
if(statusIcon){statusIcon.className = "fas fa-circle";statusIcon.style.display = "none";}
if(isMe){
const sCont = document.getElementById('sidebar-status-container');
const sText = document.getElementById('sidebar-status-text');
statusText.textContent = sText ? "Status: " + sText.textContent:(typeof socketChat !== 'undefined' && socketChat.connected ? "Status: Online":"Status: Offline");
statusContainer.style.color = sCont ? sCont.style.color:(typeof socketChat !== 'undefined' && socketChat.connected ? "#4caf50":"#8b96a8");
isUserOnline =(statusText.textContent.includes("Online")|| statusText.textContent.includes("Connecting"));
}else if(networkUser){
if(networkUser.online){
statusText.textContent = "Status: Online";
statusContainer.style.color = "#4caf50";
isUserOnline = true;
}else{
const offlineLastSeen = Math.max(Number(networkUser.lastSeen || networkUser.last_seen || 0),Number(profileMeta.lastSeen || profileMeta.last_seen || 0),Number(window.__presenceLastSeenByUser && window.__presenceLastSeenByUser[username]|| 0),Number(localStorage.getItem(`${username}_psn_lastSeen`))|| 0);
const timeAgo = offlineLastSeen && typeof formatLastSeen === 'function' ? formatLastSeen(offlineLastSeen):'';
statusText.textContent = timeAgo ? `Last seen: ${timeAgo}`:"Status: Offline";
statusContainer.style.color = "#8b96a8";
isUserOnline = false;
}
}else{
const offlineLastSeen = Math.max(Number(profileMeta.lastSeen || profileMeta.last_seen || 0),Number(window.__presenceLastSeenByUser && window.__presenceLastSeenByUser[username]|| 0),Number(localStorage.getItem(`${username}_psn_lastSeen`))|| 0);
const timeAgo = offlineLastSeen && typeof formatLastSeen === 'function' ? formatLastSeen(offlineLastSeen):'';
statusText.textContent = timeAgo ? `Last seen: ${timeAgo}`:"Status: Offline";
statusContainer.style.color = "#8b96a8";
isUserOnline = false;
}
if(isTargetBanned){
statusText.textContent = isUserOnline ? "Status: Banned • Online":"Status: Banned";
statusContainer.style.color = "#ff7777";
if(statusIcon){statusIcon.className = "fas fa-ban";statusIcon.style.display = "inline-block";}
}
const profilePresenceDot = document.getElementById('profile-avatar-presence');
if(profilePresenceDot){
const profileConnecting = isMe && /Connecting/i.test(statusText.textContent || '');
profilePresenceDot.classList.toggle('online',isUserOnline && !profileConnecting);
profilePresenceDot.classList.toggle('connecting',profileConnecting);
profilePresenceDot.setAttribute('data-user',username);
}
if(!isTargetBanned && statusIcon)statusIcon.style.display = 'none';
let finalBorderColor = isMe ? "#4caf50":statusContainer.style.color;
const ps3 = isMe ? window.myCurrentPS3Status:((networkUser && networkUser.ps3Status)|| profileMeta.ps3Status || null);
finalBorderColor = renderProfilePs3Status({name:username,online:isUserOnline,ps3Status:ps3},isMe,finalBorderColor)|| finalBorderColor;
let playerLevel = 1;
const trophySummary = isMe ?{}:null;
if(isMe){
const totalXp = calculateMyXp(trophySummary);
playerLevel = Math.floor(totalXp / 100)+ 1;
}else{
const cachedLevel = Number(localStorage.getItem(`${username}_psn_level`))|| 0;
playerLevel = Math.max(Number(profileMeta.level)|| 0,cachedLevel,1);
}
document.getElementById('card-level').innerText = playerLevel;
const readProfileCount =(key,storageKey)=>{
const hasDirect = !!(profileMeta && Object.prototype.hasOwnProperty.call(profileMeta,key));
const direct = hasDirect ? Number(profileMeta[key]):NaN;
if(Number.isFinite(direct)&& direct >= 0)return direct;
const storedRaw = localStorage.getItem(`${username}_psn_${storageKey}`);
const stored = storedRaw === null ? NaN:Number(storedRaw);
return Number.isFinite(stored)&& stored >= 0 ? stored:0;
};
const countDownloads = isMe ?(window.downloadHistory?.length || 0):readProfileCount('downloads','downloads');
const countWishlist = isMe ?(window.wishlist?.length || 0):readProfileCount('wishlist','wishlist');
const countFavs = isMe ?(typeof favoritesLibrary !== 'undefined' ? favoritesLibrary.length:0):readProfileCount('favorites','favs');
const countTrophies = isMe ? trophySummary.count:readProfileCount('trophies','trophies');
const countLibrary = isMe ?(typeof lastScannedGames !== 'undefined' ? lastScannedGames.length:0):readProfileCount('library','library');
const setProfileStatCount =(id,value)=>{
const el = document.getElementById(id);
if(!el)return;
if(typeof window.setLiveCountText === 'function')window.setLiveCountText(el,String(value),value,`profile:${username}`);
else el.innerText = String(value);
};
setProfileStatCount('card-downloads',countDownloads);
setProfileStatCount('card-wishlist',countWishlist);
setProfileStatCount('card-favs',countFavs);
setProfileStatCount('card-trophies',countTrophies);
setProfileStatCount('card-library',countLibrary);
if(profileModal){
const profileAvatarDestination = document.getElementById('card-avatar');
let profileAvatarLandingRect = null;
const canRunAvatarMotion = !!(
profileAvatarMotion?.snapshot &&
profileAvatarDestination &&
typeof window.runPsnProfileAvatarMotion === 'function' &&
!isPsnSharedMotionReduced()
);
if(canRunAvatarMotion){
profileModal.classList.add('psn-profile-avatar-motion-opening');
profileAvatarDestination.__psnProfileMotionOriginalOpacity = profileAvatarDestination.style.opacity || '';
profileAvatarDestination.style.opacity = '0';
}
profileModal.style.display = 'flex';
if(canRunAvatarMotion){
const panel = profileModal.querySelector(':scope > .sys-modal-content');
if(panel){
const originalTransform = panel.style.getPropertyValue('transform');
const originalPriority = panel.style.getPropertyPriority('transform');
panel.style.setProperty('transform','none','important');
const finalRect = profileAvatarDestination.getBoundingClientRect();
profileAvatarLandingRect ={
left:finalRect.left,top:finalRect.top,
width:finalRect.width,height:finalRect.height
};
if(originalTransform)panel.style.setProperty('transform',originalTransform,originalPriority);
else panel.style.removeProperty('transform');
}
}
requestAnimationFrame(()=>{
profileModal.classList.add('show');
if(!profileAlreadyOpenSameUser)window.psnRevealAccentText(profileModal.querySelector('#profile-name-val'));
if(typeof window.updateOpenProfileSpamProtection === 'function')window.updateOpenProfileSpamProtection(username);
if(isMe)prewarmProfileCardStyleOptions();
if(canRunAvatarMotion){
if(profileModal.classList.contains('show')&& profileModal.dataset.profileUsername === username){
const finalAvatar = document.getElementById('card-avatar');
if(finalAvatar)window.runPsnProfileAvatarMotion(profileAvatarMotion,profileModal,finalAvatar,profileAvatarLandingRect);
}
}
setTimeout(()=>{
const modalContent = document.querySelector('#modal-sys-profile .modal-content');
if(modalContent)modalContent.scrollTop = 0;
},50);
});
}
}
window.tempAvatarSelection = null;
const PSN_CUSTOM_AVATAR_CLOUDS=new Set(['dczf0htc9','dzwsajskl']);
let customAvatarEditor=null;
let customAvatarRequest=0;
let customAvatarUploading=false;
let customAvatarDrag=null;
let customAvatarResizeAnimation=null;
function cancelCustomAvatarResize(){
const animation=customAvatarResizeAnimation;
customAvatarResizeAnimation=null;
if(animation){try{animation.cancel();}catch(_){}}
}
function animateCustomAvatarResize(update){
const modal=document.getElementById('modal-sys-avatar');
const scroll=modal?.querySelector?.('.avatar-picker-scroll');
const canAnimate=!!(scroll&&modal.classList.contains('show')&&modal.style.display!=='none'&&typeof scroll.animate==='function'&&!window.matchMedia?.('(prefers-reduced-motion: reduce)').matches);
const startHeight=canAnimate?parseFloat(window.getComputedStyle(scroll).height):0;
cancelCustomAvatarResize();
update();
if(!scroll)return;
scroll.scrollTop=0;
if(!canAnimate||!scroll.isConnected)return;
const endHeight=parseFloat(window.getComputedStyle(scroll).height);
if(!startHeight||!endHeight||Math.abs(endHeight-startHeight)<2)return;
const animation=scroll.animate([{height:`${startHeight}px`},{height:`${endHeight}px`}],{duration:280,easing:'cubic-bezier(.22,.8,.24,1)'});
customAvatarResizeAnimation=animation;
animation.finished.then(()=>{if(customAvatarResizeAnimation===animation)customAvatarResizeAnimation=null;}).catch(()=>{});
}
function isPsnCustomAvatarUrl(value){
if(typeof value!=='string'||value.length>512||/[<>"'\x60\\\x00-\x1f\x7f]/.test(value))return false;
try{
const url=new URL(value);
const parts=url.pathname.split('/');
return url.protocol==='https:'&&url.hostname==='res.cloudinary.com'&&!url.username&&!url.password&&!url.port&&!url.search&&!url.hash&&PSN_CUSTOM_AVATAR_CLOUDS.has(parts[1])&&parts[2]==='image'&&parts[3]==='upload'&&/^(?:[a-zA-Z0-9_-]+\/)*[a-zA-Z0-9_.-]+\.(?:webp|jpe?g|png|gif)$/i.test(parts.slice(4).join('/'));
}catch(_){return false;}
}
let avatarReportContext=null;
let avatarReportSending=false;
function updateProfileAvatarAction(username,avatarUrl,isMe){
const container=document.getElementById('profile-avatar-container');
if(!container)return;
const reportable=!isMe&&isPsnCustomAvatarUrl(avatarUrl);
const signature=JSON.stringify([username,avatarUrl,!!isMe]);
if(container.__profileAvatarAction===signature)return;
container.__profileAvatarAction=signature;
container.classList.toggle('can-edit',!!isMe);
container.classList.toggle('can-report',reportable);
const icon=container.querySelector('.avatar-edit-overlay i');
if(icon)icon.className=reportable?'fas fa-flag':'fas fa-pencil-alt';
const actionable=isMe||reportable;
container.tabIndex=actionable?0:-1;
if(actionable){container.setAttribute('role','button');container.setAttribute('aria-label',isMe?'Edit avatar':'Report avatar');container.title=isMe?'Edit avatar':'Report avatar';}
else{container.removeAttribute('role');container.removeAttribute('aria-label');container.removeAttribute('title');}
container.onmouseenter=actionable?()=>{if(typeof playUiArrow==='function')playUiArrow();}:null;
container.onclick=actionable?()=>{
if(typeof playUiClick==='function')playUiClick();
window.psnOpenProfileWithAvatarPress(container,()=>{
if(container.__profileAvatarAction!==signature||!container.closest('#modal-sys-profile.show'))return;
if(isMe)openAvatarModal();else openAvatarReportModal(username,avatarUrl);
});
}:null;
container.onkeydown=actionable?event=>{if(event.key==='Enter'||event.key===' '){event.preventDefault();if(!event.repeat)container.click();}}:null;
}
window.updateProfileAvatarAction=updateProfileAvatarAction;
window.openAvatarReportModal=function(username,avatarUrl){
const me=localStorage.getItem('psn_username');
if(!me||!username||username===me||!isPsnCustomAvatarUrl(avatarUrl)||avatarReportSending)return;
const modal=document.getElementById('modal-sys-avatar-report');
if(!modal)return;
avatarReportContext={username,avatarUrl,session:capturePsnAccountSession()};
document.getElementById('avatar-report-user').textContent=username;
document.getElementById('avatar-report-preview').src=avatarUrl;
document.getElementById('avatar-report-reason').value='';
document.getElementById('avatar-report-details').value='';
window.updateAvatarReportForm();
modal.style.display='flex';
requestAnimationFrame(()=>{if(avatarReportContext)modal.classList.add('show');});
};
window.updateAvatarReportForm=function(){
const reason=document.getElementById('avatar-report-reason'),details=document.getElementById('avatar-report-details'),submit=document.getElementById('avatar-report-send');
if(!reason||!details||!submit)return;
submit.disabled=avatarReportSending||!reason.value||(reason.value==='other'&&!details.value.trim());
details.required=reason.value==='other';
};
window.closeAvatarReportModal=function(event){
const modal=document.getElementById('modal-sys-avatar-report');
if(!modal||avatarReportSending||event&&event.target!==modal)return;
avatarReportContext=null;
closeSysModal(null,'modal-sys-avatar-report');
};
window.sendAvatarReport=function(){
const context=avatarReportContext;
if(!context||avatarReportSending||!isPsnAccountSessionCurrent(context.session))return;
const reasonId=document.getElementById('avatar-report-reason').value,details=document.getElementById('avatar-report-details').value.trim();
if(!reasonId||(reasonId==='other'&&!details))return;
if(typeof socketChat==='undefined'||!socketChat?.connected||typeof socketChat.timeout!=='function'){
showToastNotification('Report Avatar','Connect to the server before sending a report.');return;
}
avatarReportSending=true;
window.updateAvatarReportForm();
const controls=document.querySelectorAll('#modal-sys-avatar-report select,#modal-sys-avatar-report textarea,#modal-sys-avatar-report button');
controls.forEach(control=>control.disabled=true);
socketChat.timeout(10000).emit('report_avatar',{targetUser:context.username,avatarUrl:context.avatarUrl,reasonId,details},(error,response)=>{
avatarReportSending=false;
controls.forEach(control=>control.disabled=false);
window.updateAvatarReportForm();
if(avatarReportContext!==context||!isPsnAccountSessionCurrent(context.session)){closeAvatarReportModal(null);return;}
if(error||response?.success!==true){
if(typeof playUiError==='function')playUiError();
showToastNotification('Report Avatar',response?.message||'Report service is unavailable. Please try again later.');return;
}
if(typeof playUiSuccess==='function')playUiSuccess();
closeAvatarReportModal(null);
showToastNotification('Report Avatar',response.unchanged?'You already reported this avatar.':'Report sent to the moderation team.');
});
};

function customAvatarUnlocked(){
return window.__trophiesHydrated===true&&window.userTrophies?.public_figure?.unlocked===true;
}
function refreshCustomAvatarUploadOption(){
const button=document.getElementById('custom-avatar-upload-btn');
if(!button)return;
const unlocked=customAvatarUnlocked();
button.classList.toggle('locked',!unlocked);
button.setAttribute('aria-label',unlocked?'Upload Avatar':'Upload Avatar — Requires Public Figure');
button.querySelector('i').className=unlocked?'fas fa-cloud-upload-alt':'fas fa-lock';
const hint=document.getElementById('custom-avatar-upload-hint');
if(hint)hint.textContent=unlocked?'Use your own profile picture.':'Requires Public Figure (Level 10).';
}
function setCustomAvatarCropMode(active){
window.PSNAvatarFrames.crop(active);
for(const id of ['avatar-picker-title','avatar-picker-hint','custom-avatar-upload-btn','avatar-selection-grid']){
const element=document.getElementById(id);
if(element)element.hidden=active;
}
for(const id of ['custom-avatar-title','custom-avatar-editor','custom-avatar-cancel-btn']){
const element=document.getElementById(id);
if(element)element.hidden=!active;
}
}
function resetCustomAvatarEditor(){
cancelCustomAvatarResize();
customAvatarRequest++;
if(customAvatarEditor?.objectUrl)URL.revokeObjectURL(customAvatarEditor.objectUrl);
customAvatarEditor=null;
customAvatarUploading=false;
customAvatarDrag=null;
setCustomAvatarCropMode(false);
const input=document.getElementById('custom-avatar-file');
if(input)input.value='';
const upload=document.getElementById('custom-avatar-upload-btn');
if(upload)upload.disabled=false;
for(const control of document.querySelectorAll('#custom-avatar-editor input,#custom-avatar-cancel-btn'))control.disabled=false;
const confirm=document.querySelector('#modal-sys-avatar .avatar-picker-confirm-btn');
if(confirm){confirm.disabled=false;confirm.innerHTML='<i class="fas fa-check"></i> Confirm';}
const canvas=document.getElementById('custom-avatar-preview');
if(canvas){canvas.hidden=false;canvas.getContext('2d')?.clearRect(0,0,canvas.width,canvas.height);}
const stage=document.getElementById('custom-avatar-preview-stage');
if(stage)stage.classList.remove('is-dragging');
const gif=document.getElementById('custom-avatar-gif-preview');
if(gif){gif.hidden=true;gif.removeAttribute('src');}
}
window.startCustomAvatarUpload=function(){
if(!customAvatarUnlocked()){
if(typeof playUiError==='function')playUiError();
showLockedRewardToast('Avatar Locked','rew_17','modal-sys-avatar');
return;
}
if(customAvatarUploading)return;
const input=document.getElementById('custom-avatar-file');
if(input){input.value='';input.click();}
};
function customAvatarCropRect(width,height,zoom,x,y){
const side=Math.min(width,height)/Math.max(1,Math.min(3,Number(zoom)||1));
return{side,x:(width-side)*Math.max(0,Math.min(1,Number(x)||0)),y:(height-side)*Math.max(0,Math.min(1,Number(y)||0))};
}
function drawCustomAvatarPreview(){
if(!customAvatarEditor)return;
const canvas=document.getElementById('custom-avatar-preview');
if(!canvas)return;
const {image,zoom,x,y}=customAvatarEditor;
const crop=customAvatarCropRect(image.naturalWidth,image.naturalHeight,zoom,x,y);
const gif=document.getElementById('custom-avatar-gif-preview');
if(customAvatarEditor.gifFile&&gif){
canvas.hidden=true;gif.hidden=false;
if(gif.getAttribute('src')!==customAvatarEditor.objectUrl)gif.src=customAvatarEditor.objectUrl;
gif.style.width=`${image.naturalWidth/crop.side*100}%`;
gif.style.height=`${image.naturalHeight/crop.side*100}%`;
gif.style.left=`${-crop.x/crop.side*100}%`;
gif.style.top=`${-crop.y/crop.side*100}%`;
return;
}
canvas.hidden=false;if(gif)gif.hidden=true;
const ctx=canvas.getContext('2d');
ctx.clearRect(0,0,canvas.width,canvas.height);
ctx.fillStyle='#111827';ctx.fillRect(0,0,canvas.width,canvas.height);
ctx.drawImage(image,crop.x,crop.y,crop.side,crop.side,0,0,canvas.width,canvas.height);
}
window.adjustCustomAvatarCrop=function(){
if(!customAvatarEditor||customAvatarUploading)return;
customAvatarEditor.zoom=Number(document.getElementById('custom-avatar-zoom').value);
customAvatarEditor.x=Number(document.getElementById('custom-avatar-x').value);
customAvatarEditor.y=Number(document.getElementById('custom-avatar-y').value);
drawCustomAvatarPreview();
};
window.beginCustomAvatarDrag=function(event){
if(!customAvatarEditor||customAvatarUploading||event.button>0)return;
const canvas=event.currentTarget,rect=canvas.getBoundingClientRect(),editor=customAvatarEditor;
const crop=customAvatarCropRect(editor.image.naturalWidth,editor.image.naturalHeight,editor.zoom,editor.x,editor.y);
customAvatarDrag={id:event.pointerId,x:event.clientX,y:event.clientY,startX:editor.x,startY:editor.y,scaleX:crop.side/Math.max(1,rect.width)/Math.max(1,editor.image.naturalWidth-crop.side),scaleY:crop.side/Math.max(1,rect.height)/Math.max(1,editor.image.naturalHeight-crop.side)};
canvas.classList.add('is-dragging');
canvas.setPointerCapture?.(event.pointerId);
};
window.moveCustomAvatarDrag=function(event){
const drag=customAvatarDrag,editor=customAvatarEditor;
if(!drag||!editor||drag.id!==event.pointerId||customAvatarUploading)return;
editor.x=Math.max(0,Math.min(1,drag.startX-(event.clientX-drag.x)*drag.scaleX));
editor.y=Math.max(0,Math.min(1,drag.startY-(event.clientY-drag.y)*drag.scaleY));
document.getElementById('custom-avatar-x').value=String(editor.x);
document.getElementById('custom-avatar-y').value=String(editor.y);
drawCustomAvatarPreview();
};
window.endCustomAvatarDrag=function(event){
if(customAvatarDrag?.id===event.pointerId){customAvatarDrag=null;event.currentTarget?.classList.remove('is-dragging');}
};
window.cancelCustomAvatarCrop=function(){
if(customAvatarUploading)return;
animateCustomAvatarResize(()=>resetCustomAvatarEditor());
const grid=document.getElementById('avatar-selection-grid');
const me=localStorage.getItem('psn_username');
const current=window.tempAvatarSelection||localStorage.getItem(me+'_psn_avatar')||AVAILABLE_AVATARS[0];
syncAvatarSelectionGrid(grid,current);
};
window.loadCustomAvatarFile=async function(input){
const file=input?.files?.[0];
if(!file||!customAvatarUnlocked()||customAvatarUploading)return;
input.value='';
if(!/^image\/(?:jpeg|png|webp|gif)$/i.test(file.type)||file.size<=0||file.size>15*1024*1024){
showToastNotification('Profile Avatar','Choose a JPG, PNG, WebP or GIF image up to 15 MB.');return;
}
const request=++customAvatarRequest,session=capturePsnAccountSession();
const objectUrl=URL.createObjectURL(file);
try{
const image=new Image();
image.src=objectUrl;
await image.decode();
if(request!==customAvatarRequest||!isPsnAccountSessionCurrent(session)||!customAvatarUnlocked())return;
if(!image.naturalWidth||!image.naturalHeight||image.naturalWidth*image.naturalHeight>30_000_000)throw Error('Image is too large. Choose an image under 30 megapixels.');
if(customAvatarEditor?.objectUrl)URL.revokeObjectURL(customAvatarEditor.objectUrl);
const gifFile=/^image\/gif$/i.test(file.type)?file:null;
customAvatarEditor={image,zoom:1,x:.5,y:.5,session,gifFile,objectUrl:gifFile?objectUrl:null};
document.getElementById('custom-avatar-zoom').value='1';
document.getElementById('custom-avatar-x').value='.5';
document.getElementById('custom-avatar-y').value='.5';
animateCustomAvatarResize(()=>{
setCustomAvatarCropMode(true);
drawCustomAvatarPreview();
});
}catch(error){
if(request===customAvatarRequest&&isPsnAccountSessionCurrent(session))showToastNotification('Profile Avatar',error?.message||'Could not open this image.');
}finally{if(customAvatarEditor?.objectUrl!==objectUrl)URL.revokeObjectURL(objectUrl);}
};
async function compressCustomAvatarCanvas(canvas){
const target=50*1024;
for(const quality of [.88,.76,.64,.52,.4,.28]){
const blob=await new Promise(resolve=>canvas.toBlob(resolve,'image/webp',quality));
if(!blob)throw Error('Could not prepare the image.');
if(blob.type!=='image/webp')break;
if(blob.size<=target)return new File([blob],'avatar.webp',{type:blob.type});
}
for(const quality of [.82,.66,.5,.34]){
const blob=await new Promise(resolve=>canvas.toBlob(resolve,'image/jpeg',quality));
if(blob?.type==='image/jpeg'&&blob.size<=target)return new File([blob],'avatar.jpg',{type:blob.type});
}
throw Error('Could not compress the image to 50 KB.');
}
async function compressAnimatedCustomAvatar(file,crop,sourceWidth,sourceHeight,isCurrent){
const limit=300*1024;
if(typeof ImageDecoder!=='function'||!await ImageDecoder.isTypeSupported('image/gif')){
if(sourceWidth===sourceHeight&&sourceWidth<=128&&crop.side===sourceWidth&&file.size<=limit)return file;
throw Error('This browser cannot crop animated GIFs. Use a current Chromium browser or a square GIF up to 300 KB.');
}
const decoder=new ImageDecoder({data:await file.arrayBuffer(),type:'image/gif',preferAnimation:true});
const size=128,canvas=document.createElement('canvas');
canvas.width=canvas.height=size;
const ctx=canvas.getContext('2d',{willReadFrequently:true});
const frames=[],counts=new Uint32Array(4096),red=new Uint32Array(4096),green=new Uint32Array(4096),blue=new Uint32Array(4096);
try{
await decoder.tracks.ready;
await decoder.completed;
const count=decoder.tracks.selectedTrack?.frameCount||0;
if(!count||count>300||sourceWidth*sourceHeight*count>300_000_000)throw Error('This GIF has too many large frames. Choose a smaller animation.');
for(let i=0;i<count;i++){
if(!isCurrent())throw Error('Avatar editing was cancelled.');
const {image}=await decoder.decode({frameIndex:i});
try{
ctx.fillStyle='#111827';ctx.fillRect(0,0,size,size);
const sx=image.displayWidth/sourceWidth,sy=image.displayHeight/sourceHeight;
ctx.drawImage(image,crop.x*sx,crop.y*sy,crop.side*sx,crop.side*sy,0,0,size,size);
const data=ctx.getImageData(0,0,size,size).data,pixels=new Uint16Array(size*size);
for(let j=0,k=0;j<data.length;j+=4,k++){
const index=(data[j]>>4)<<8|(data[j+1]>>4)<<4|data[j+2]>>4;pixels[k]=index;
counts[index]++;red[index]+=data[j];green[index]+=data[j+1];blue[index]+=data[j+2];
}
frames.push({pixels,delay:Math.max(2,Math.min(65535,Math.round((image.duration||100000)/10000)))});
}finally{image.close();}
}
}finally{decoder.close();}
const {palette,lookup}=buildCustomAvatarGifPalette(counts,red,green,blue);
for(const frame of frames)frame.pixels=Uint8Array.from(frame.pixels,index=>lookup[index]);
for(const [outputSize,step] of [[128,1],[112,1],[96,1],[96,2],[80,2],[64,3],[64,4]]){
if(!isCurrent())throw Error('Avatar editing was cancelled.');
const bytes=encodeCustomAvatarGif(frames,size,outputSize,step,limit,palette);
if(bytes)return new File([bytes],'avatar.gif',{type:'image/gif'});
await new Promise(resolve=>setTimeout(resolve,0));
}
throw Error('Could not compress this animated GIF to 300 KB. Try a shorter animation.');
}
function buildCustomAvatarGifPalette(counts,red,green,blue){
const colors=[];for(let i=0;i<counts.length;i++)if(counts[i])colors.push(i);
const channel=(i,axis)=>(i>>(8-axis*4))&15;
function box(items){
let population=0,lo=[15,15,15],hi=[0,0,0];
for(const i of items){population+=counts[i];for(let axis=0;axis<3;axis++){const v=channel(i,axis);lo[axis]=Math.min(lo[axis],v);hi[axis]=Math.max(hi[axis],v);}}
let axis=0;for(let j=1;j<3;j++)if(hi[j]-lo[j]>hi[axis]-lo[axis])axis=j;
return {items,population,axis,score:items.length>1?population*(hi[axis]-lo[axis]):0};
}
const boxes=[box(colors)];
while(boxes.length<256){
let best=0;for(let i=1;i<boxes.length;i++)if(boxes[i].score>boxes[best].score)best=i;
const b=boxes[best];if(!b.score)break;
b.items.sort((a,c)=>channel(a,b.axis)-channel(c,b.axis));
let mid=1,total=counts[b.items[0]];
while(mid<b.items.length-1&&total<b.population/2){total+=counts[b.items[mid++]];}
boxes.splice(best,1,box(b.items.slice(0,mid)),box(b.items.slice(mid)));
}
const palette=new Uint8Array(768),lookup=new Uint8Array(4096);
boxes.forEach((b,index)=>{let r=0,g=0,bl=0;for(const i of b.items){lookup[i]=index;r+=red[i];g+=green[i];bl+=blue[i];}
palette[index*3]=Math.round(r/b.population);palette[index*3+1]=Math.round(g/b.population);palette[index*3+2]=Math.round(bl/b.population);});
return {palette,lookup};
}
function encodeCustomAvatarGif(frames,sourceSize,size,step,limit,palette){
const out=[],byte=n=>out.push(n&255),word=n=>{byte(n);byte(n>>8);},ascii=s=>{for(let i=0;i<s.length;i++)byte(s.charCodeAt(i));};
ascii('GIF89a');word(size);word(size);byte(0xf7);byte(0);byte(0);
if(palette){for(const value of palette)byte(value);}
else for(let i=0;i<256;i++){byte(Math.round((i>>5)*255/7));byte(Math.round(((i>>2)&7)*255/7));byte((i&3)*85);}
byte(0x21);byte(0xff);byte(11);ascii('NETSCAPE2.0');byte(3);byte(1);word(0);byte(0);
const indices=new Uint8Array(size*size);
for(let i=0;i<frames.length;i+=step){
let delay=0;
for(let j=i;j<Math.min(frames.length,i+step);j++)delay+=frames[j].delay;
const pixels=frames[i].pixels;
for(let y=0;y<size;y++)for(let x=0;x<size;x++)indices[y*size+x]=pixels[Math.min(sourceSize-1,Math.floor((y+.5)*sourceSize/size))*sourceSize+Math.min(sourceSize-1,Math.floor((x+.5)*sourceSize/size))];
byte(0x21);byte(0xf9);byte(4);byte(4);word(Math.min(65535,delay));byte(0);byte(0);
byte(0x2c);word(0);word(0);word(size);word(size);byte(0);byte(8);
const packed=[],dict=new Map();
let width=9,next=258,buffer=0,bits=0;
const emit=code=>{
buffer|=code<<bits;bits+=width;
while(bits>=8){packed.push(buffer&255);buffer>>>=8;bits-=8;}
if(next>=(1<<width)&&width<12)width++;
};
emit(256);
let prefix=indices[0];
for(let k=1;k<indices.length;k++){
const suffix=indices[k],key=(prefix<<8)|suffix,found=dict.get(key);
if(found!==undefined){prefix=found;continue;}
emit(prefix);
if(next<4096)dict.set(key,next++);
else{emit(256);dict.clear();width=9;next=258;}
prefix=suffix;
}
emit(prefix);emit(257);
if(bits)packed.push(buffer&255);
for(let k=0;k<packed.length;k+=255){const len=Math.min(255,packed.length-k);byte(len);for(let j=0;j<len;j++)byte(packed[k+j]);}
byte(0);
if(out.length+1>limit)return null;
}
byte(0x3b);
return new Uint8Array(out);
}

async function confirmCustomAvatar(){
const editor=customAvatarEditor;
if(!editor||customAvatarUploading||!customAvatarUnlocked()||!isPsnAccountSessionCurrent(editor.session))return false;
if(typeof uploadToCloudinary!=='function'||typeof socketChat==='undefined'||!socketChat?.connected){
showToastNotification('Profile Avatar','Connect to the server before uploading.');return false;
}
const request=customAvatarRequest;
customAvatarUploading=true;
const button=document.querySelector('#modal-sys-avatar .avatar-picker-confirm-btn');
const upload=document.getElementById('custom-avatar-upload-btn');
if(button){button.disabled=true;button.innerHTML='<i class="fas fa-spinner fa-spin"></i> Uploading...';}
if(upload)upload.disabled=true;
for(const control of document.querySelectorAll('#custom-avatar-editor input,#custom-avatar-cancel-btn'))control.disabled=true;
try{
const current=()=>request===customAvatarRequest&&isPsnAccountSessionCurrent(editor.session)&&customAvatarUnlocked();
const file=editor.gifFile?await compressAnimatedCustomAvatar(editor.gifFile,customAvatarCropRect(editor.image.naturalWidth,editor.image.naturalHeight,editor.zoom,editor.x,editor.y),editor.image.naturalWidth,editor.image.naturalHeight,current):await compressCustomAvatarCanvas(document.getElementById('custom-avatar-preview'));
if(request!==customAvatarRequest||!isPsnAccountSessionCurrent(editor.session)||!customAvatarUnlocked())return false;
const url=await uploadToCloudinary(file);
if(request!==customAvatarRequest||!isPsnAccountSessionCurrent(editor.session)||!customAvatarUnlocked())return false;
if(!isPsnCustomAvatarUrl(url)||editor.gifFile&&!/\.(?:gif|webp)$/i.test(url))throw Error('Could not upload the avatar. Please try again.');
updateMyAvatar(url);
customAvatarUploading=false;
if(typeof playUiSuccess==='function')playUiSuccess();
closeSysModal(null,'modal-sys-avatar');
showToastNotification('Profile Avatar','Custom avatar updated.');
return true;
}catch(error){
if(request===customAvatarRequest&&isPsnAccountSessionCurrent(editor.session))showToastNotification('Profile Avatar',error?.message||'Could not upload the avatar.');
return false;
}finally{
if(request===customAvatarRequest){
customAvatarUploading=false;
if(button){button.disabled=false;button.innerHTML='<i class="fas fa-check"></i> Confirm';}
if(upload)upload.disabled=false;
for(const control of document.querySelectorAll('#custom-avatar-editor input,#custom-avatar-cancel-btn'))control.disabled=false;
}
}
}
function getAvatarSelectionOptions(){
const displayAvatars = AVAILABLE_AVATARS.map(url =>({url,isReward:false,isLocked:false,rewardId:''}));
const current=localStorage.getItem(localStorage.getItem('psn_username')+'_psn_avatar');
if(isPsnCustomAvatarUrl(current))displayAvatars.unshift({url:current,isReward:false,isLocked:false,rewardId:''});
if(window.REWARDS_DATA){
const seenUrls = new Set(AVAILABLE_AVATARS);
for(const reward of window.REWARDS_DATA){
if(!reward ||(reward.kind || 'avatar')!== 'avatar' || !reward.img || seenUrls.has(reward.img))continue;
seenUrls.add(reward.img);
const isUnlocked = !!(window.userTrophies && window.userTrophies[reward.req]&& window.userTrophies[reward.req].unlocked);
displayAvatars.push({url:reward.img,isReward:true,isLocked:!isUnlocked,rewardId:reward.id});
}
}
return displayAvatars;
}
function syncAvatarSelectionGrid(grid,current,selectionOnly = false){
if(!grid)return;
const options = selectionOnly
? grid.querySelectorAll(':scope > .avatar-option.selected, :scope > .avatar-option[data-avatar-url="' + CSS.escape(current)+ '"]')
:grid.children;
for(const option of options){
if(!option.classList || !option.classList.contains('avatar-option'))continue;
const locked = option.classList.contains('locked');
const selected = option.dataset.avatarUrl === current && !locked;
if(option.classList.contains('selected')!== selected)option.classList.toggle('selected',selected);
if(locked)continue;
const image = option.querySelector('img');
if(image){
const nextOpacity = selected ? '1':'0.6';
if(image.style.opacity !== nextOpacity)image.style.opacity = nextOpacity;
}
}
}
function ensureAvatarSelectionGrid(grid,options){
if(!grid)return;
const signature = options.map(item => `${item.url}|${item.isReward ? 1:0}|${item.isLocked ? 1:0}|${item.rewardId || ''}`).join('\n');
if(grid.dataset.avatarOptionsReady === '1' && grid.__avatarOptionsSignature === signature &&
grid.querySelectorAll(':scope > .avatar-option').length === options.length)return;
grid.innerHTML = '';
const fragment = document.createDocumentFragment();
options.forEach(avatarObj =>{
const div = document.createElement('div');
div.className = `avatar-option${avatarObj.isLocked ? ' locked':''}`;
div.dataset.avatarUrl = avatarObj.url;
div.style.overflow = 'visible';
div.style.position = 'relative';
div.onmouseenter =()=>{if(typeof playUiHover === 'function')playUiArrow();};
const starIcon = avatarObj.isReward ? '<div style="position:absolute;bottom:-2px;left:-2px;color:#ffcc00;font-size:14px;filter:drop-shadow(0 0 3px rgba(0,0,0,0.9));z-index:10;pointer-events:none;"><i class="fas fa-star"></i></div>':'';
if(avatarObj.isLocked){
div.innerHTML = `<img src="${avatarObj.url}" loading="lazy" decoding="async"><i class="fas fa-lock reward-preview-lock" aria-hidden="true"></i>${starIcon}`;
div.onclick =()=>{
if(typeof playUiError === 'function')playUiError();
showLockedRewardToast('Avatar Locked',avatarObj.rewardId,'modal-sys-avatar');
};
}else{
div.innerHTML = `<img src="${avatarObj.url}" loading="lazy" decoding="async" style="width:100%;height:100%;object-fit:cover;opacity:.6;transition:.2s;border-radius:50%;">${starIcon}`;
div.onclick =()=>{
if(typeof playUiClick === 'function')playUiClick();
window.tempAvatarSelection = avatarObj.url;
syncAvatarSelectionGrid(grid,avatarObj.url,true);
};
}
fragment.appendChild(div);
});
grid.appendChild(fragment);
grid.dataset.avatarOptionsReady = '1';
grid.__avatarOptionsSignature = signature;
}
window.openAvatarModal = function(){
resetCustomAvatarEditor();
window.PSNAvatarFrames.begin();
window.tempAvatarSelection=null;
window.checkPublicFigureProgress?.();
refreshCustomAvatarUploadOption();
const grid = document.getElementById('avatar-selection-grid');
const myName = localStorage.getItem('psn_username');
const current = window.tempAvatarSelection || localStorage.getItem(`${myName}_psn_avatar`)|| AVAILABLE_AVATARS[0];
const displayAvatars = getAvatarSelectionOptions();
ensureAvatarSelectionGrid(grid,displayAvatars);
syncAvatarSelectionGrid(grid,current);
const modal = document.getElementById('modal-sys-avatar');
const pickerScroll = modal ? modal.querySelector('.avatar-picker-scroll'):null;
const avatarOptions = grid ? Array.from(grid.querySelectorAll('.avatar-option')):[];
avatarOptions.forEach(option =>{
option.classList.remove('avatar-picker-reveal');
option.style.removeProperty('--profile-picker-delay');
});
modal.style.display = 'flex';
if(pickerScroll){
// Reset only after the scroll container participates in layout, before opening animation.
pickerScroll.scrollTop = 0;
const viewportRect = pickerScroll.getBoundingClientRect();
const visibleOptions = avatarOptions.filter(option =>{
const rect = option.getBoundingClientRect();
return rect.bottom > viewportRect.top && rect.top < viewportRect.bottom && rect.right > viewportRect.left && rect.left < viewportRect.right;
});
visibleOptions.forEach((option,revealIndex)=>{
option.classList.add('avatar-picker-reveal');
option.style.setProperty('--profile-picker-delay',`${(0.13 +(revealIndex * 0.05)).toFixed(2)}s`);
});
}
requestAnimationFrame(()=> modal.classList.add('show'));
};
window.confirmAvatarSelection = function(){
if(customAvatarUploading)return false;
if(customAvatarEditor)return confirmCustomAvatar();
if(!window.PSNAvatarFrames.confirm())return false;
if(window.tempAvatarSelection){
playUiSuccess();
updateMyAvatar(window.tempAvatarSelection);
window.tempAvatarSelection = null;
}
closeSysModal(null,'modal-sys-avatar');
};
window.updateMyAvatar = function(newUrl){
const myName = localStorage.getItem('psn_username');
if(!myName)return;
if(isPsnCustomAvatarUrl(newUrl)&&!customAvatarUnlocked())return;
safeLocalStorageSet(`${myName}_psn_avatar`,newUrl);
saveState('psn_avatar',newUrl);
window.syncPsnRewardApplyButtons?.('avatar');
const sidebarAvatar = document.querySelector('.user-profile .user-avatar');
if(sidebarAvatar)sidebarAvatar.style.backgroundImage = `url('${newUrl}')`;
const cardAvatar = document.getElementById('card-avatar');
if(cardAvatar&&document.getElementById('modal-sys-profile')?.dataset.profileUsername===myName)cardAvatar.src = newUrl;
document.querySelectorAll(`.chat-avatar-status[data-user="${myName}"]`).forEach(img =>{
img.src = newUrl;
});
if(window.REWARDS_DATA && window.REWARDS_DATA.some(r => r &&(r.kind || 'avatar')=== 'avatar' && r.img === newUrl)){
if(typeof checkTrophyProgress === 'function'){
checkTrophyProgress('avatar_premium',1);
}
}
for(const img of document.querySelectorAll('img[data-user="'+CSS.escape(myName)+'"],img[data-user="'+CSS.escape(encodeURIComponent(myName))+'"]'))if(img.src!==newUrl)img.src=newUrl;
if(typeof broadcastProfileUpdate === 'function')broadcastProfileUpdate();
};
function calculateMyXp(summary = null){
let totalXp = 0,count = 0;
const trophies = window.userTrophies;
if(trophies){
for(const id of Object.keys(trophies)){
if(!trophies[id]?.unlocked)continue;
count++;
const definition = TROPHY_DATA[id];
if(definition)totalXp += PSN_MY_XP_BY_GRADE[definition.type]|| 0;
}
}
if(summary)summary.count = count;
return totalXp;
}
window.updateGlobalOnlineStatus = function(state){
window.globalOnlineState = state || 'offline';
if(psnOfflineModeActive){
if(state === 'connecting' && psnOfflineModeReconnectCycleActive)setPsnOfflineModeBadgeState('reconnecting');
else if(state === 'offline' ||(state === 'connecting' && !psnOfflineModeReconnectCycleActive))setPsnOfflineModeBadgeState('offline');
}
const sText = document.getElementById('sidebar-status-text');
const sidebarPresenceDot = document.getElementById('sidebar-avatar-presence');
const sCont = document.getElementById('sidebar-status-container');
const sidebarAvatar = document.querySelector('.user-avatar');
const mText = document.getElementById('card-status-text');
const mIcon = document.getElementById('card-status-icon');
const mCont = document.getElementById('card-status-container');
const mPresenceDot = document.getElementById('profile-avatar-presence');
const gIcon = document.getElementById('global-status-icon');
const myName = localStorage.getItem('psn_username');
const isMyProfileOpen = (document.getElementById('modal-sys-profile')?.dataset.profileUsername || document.getElementById('profile-name-val')?.textContent) === myName;
let config ={
text:"Offline",
color:"#8b96a8",
icon:"fas fa-circle",
borderColor:"#8b96a8"
};
if(state === 'online'){
config.text = "Online";
config.color = "#4caf50";
config.icon = "fas fa-circle";
config.borderColor = "#4caf50";
if(window.myCurrentPS3Status){
if(window.myCurrentPS3Status.status === 'playing'){
config.borderColor = "var(--ps-blue)";
}else if(window.myCurrentPS3Status.status === 'idle'){
config.borderColor = "#ffa500";
}
}
}else if(state === 'connecting'){
config.text = "Connecting...";
config.color = "orange";
config.icon = "fas fa-circle-notch fa-spin";
config.borderColor = "orange";
}
if(sText && sText.textContent !== config.text)sText.textContent = config.text;
if(sCont && sCont.dataset.globalStatusColor !== config.color){sCont.dataset.globalStatusColor = config.color;sCont.style.color = config.color;}
if(sidebarPresenceDot){
const nextPresenceState = state === 'online' ? 'online':(state === 'connecting' ? 'connecting':'offline');
if(sidebarPresenceDot.dataset.presenceState !== nextPresenceState){
sidebarPresenceDot.dataset.presenceState = nextPresenceState;
sidebarPresenceDot.classList.toggle('online',state === 'online');
sidebarPresenceDot.classList.toggle('connecting',state === 'connecting');
}
if(myName && sidebarPresenceDot.getAttribute('data-user')!== myName)sidebarPresenceDot.setAttribute('data-user',myName);
}
if(sidebarAvatar && sidebarAvatar.dataset.globalStatusBorder !== config.borderColor){
sidebarAvatar.dataset.globalStatusBorder = config.borderColor;
sidebarAvatar.style.border = `2px solid ${config.borderColor}`;
if(sidebarAvatar.style.boxSizing !== "border-box")sidebarAvatar.style.boxSizing = "border-box";
}
if(gIcon){
const isPs3Active = !!(window.myCurrentPS3Status &&(window.myCurrentPS3Status.status === 'playing' || window.myCurrentPS3Status.status === 'idle'));
const nextGlobalPresenceState = isPs3Active ? 'active':'inactive';
if(gIcon.dataset.globalPresenceState !== nextGlobalPresenceState){
gIcon.dataset.globalPresenceState = nextGlobalPresenceState;
gIcon.classList.toggle('status-pulsing-soft',isPs3Active);
const nextColor = isPs3Active ? "#4caf50":"#ff4444";
gIcon.dataset.ps3StatusColor = nextColor;
gIcon.style.color = nextColor;
}
}
if(isMyProfileOpen && mText){
// Resolve the actual label once. The PS3-playing path previously wrote Online
// and then Playing/XMB on every presence refresh, even when unchanged.
const playingElem = document.getElementById('card-playing');
const ps3 = window.myCurrentPS3Status;
const ps3Active = !!(playingElem && state === 'online' && ps3 &&(ps3.status === 'playing' || ps3.status === 'idle'));
const activity = ps3Active ? getPsnPresenceActivity({online:true,ps3Status:ps3},true):null;
const nextProfileStatusText = activity ?(activity.kind === 'playing' ? 'Status: 🎮 Playing':'Status: ' + activity.text):`Status: ${config.text}`;
if(mText.textContent !== nextProfileStatusText)mText.textContent = nextProfileStatusText;
if(mCont && mCont.dataset.globalStatusColor !== config.color){mCont.dataset.globalStatusColor = config.color;mCont.style.color = config.color;}
if(mIcon){
if(mIcon.className !== 'fas fa-circle')mIcon.className = 'fas fa-circle';
if(mIcon.style.display !== "none")mIcon.style.display = "none";
}
if(mPresenceDot){
mPresenceDot.classList.toggle('online',state === 'online');
mPresenceDot.classList.toggle('connecting',state === 'connecting');
if(myName && mPresenceDot.getAttribute('data-user')!== myName)mPresenceDot.setAttribute('data-user',myName);
}
const cardAvatar = document.getElementById('card-avatar');
if(cardAvatar && cardAvatar.dataset.globalStatusBorder !== config.borderColor){
cardAvatar.dataset.globalStatusBorder = config.borderColor;
cardAvatar.style.borderColor = config.borderColor;
}
if(playingElem){
if(activity && mCont)mCont.style.color = activity.color;
if(ps3Active){
if(playingElem.style.display !== 'flex')playingElem.style.display = 'flex';
if(ps3.status === 'playing'){
if(playingElem.dataset.profilePlayingColor !== 'blue'){playingElem.dataset.profilePlayingColor = 'blue';playingElem.style.color = "var(--ps-blue)";}
if(playingElem.style.fontWeight !== "bold")playingElem.style.fontWeight = "bold";
const nextPlayingHtml = buildProfilePlayingMarkup(ps3,true);
if(playingElem.innerHTML !== nextPlayingHtml){playingElem.innerHTML = nextPlayingHtml;startProfilePlayTimeTicker();}
}else{
if(playingElem.style.display !== 'none')playingElem.style.display = 'none';
}
}else if(playingElem.style.display !== 'none'){
playingElem.style.display = 'none';
}
}
}
};
function openThemeModal(){
closeDropdownMenu();
const username = localStorage.getItem('psn_username');
const currentColor = getSelectableThemeColor(localStorage.getItem(`${username}_psn_theme_color`)|| localStorage.getItem('psn_theme_color'));
refreshRgbThemeRewardOption();
const modal = document.getElementById('modal-sys-theme');
if(!modal)return;
modal.dataset.themeOriginal = currentColor;
modal.dataset.themePending = currentColor;
modal.dataset.themeConfirmed = 'false';
modal.style.display = 'flex';
document.querySelectorAll('.theme-btn').forEach(btn =>{
const btnColor =(btn.getAttribute('data-color')|| '').toLowerCase();
const shouldBeActive = btnColor === currentColor;
if(btn.classList.contains('active')!== shouldBeActive)btn.classList.toggle('active',shouldBeActive);
});
requestAnimationFrame(()=> requestAnimationFrame(()=> modal.classList.add('show')));
}
window.searchGameFromProfileList = function(realId,targetUser,listType,bgView,returnToOnline,category = '',contentId = ''){
const body = document.getElementById('list-modal-body');
const savedScroll = body ? body.scrollTop:0;
const safeCategory = category || '';
const returnPath = `profilelist|${targetUser}|${listType}|${bgView}|${returnToOnline}|${savedScroll}`;
if(typeof searchGameOnSite === 'function'){
searchGameOnSite(realId,returnPath,safeCategory,null,contentId);
}
};
function profileListHasContent(body){
if(!body)return false;
if(body.firstElementChild)return true;
for(let node = body.firstChild;node;node = node.nextSibling){
if(node.nodeType !== 3 || node.nodeValue)return true;
}
return false;
}
window.restoreExistingProfileListModal = function(targetUser,listType,savedScroll){
const modal = document.getElementById('modal-sys-list');
const body = document.getElementById('list-modal-body');
if(!modal || !body)return false;
if(String(modal.dataset.profileTarget || '')!== String(targetUser || ''))return false;
if(String(modal.dataset.profileListType || '')!== String(listType || ''))return false;
if(!profileListHasContent(body)|| body.querySelector('.profile-ps-list-loader'))return false;
window.cancelProfileListResize(body);
modal.dataset.profileListReady = '1';
const targetScroll = Math.max(0,Number(savedScroll)|| 0);
const previousBehavior = body.style.scrollBehavior;
body.style.scrollBehavior = 'auto';
if(modal.style.display!=='none')body.scrollTop = targetScroll;
modal.classList.remove('show');
modal.classList.add('profile-list-restoring');
modal.style.display = 'flex';
// The two existing RAFs establish the initial opacity and restore scroll.
// Do not force layout before that native rendering opportunity.
requestAnimationFrame(()=>{
body.scrollTop = targetScroll;
requestAnimationFrame(()=>{
modal.classList.add('show');
body.scrollTop = targetScroll;
body.style.scrollBehavior = previousBehavior || 'smooth';
if(typeof body.__profileListBatchKick === 'function')body.__profileListBatchKick();
else if(typeof body.__profileListBatchScrollHandler === 'function')body.__profileListBatchScrollHandler();
});
});
return true;
};
window.getPlayerListMeta = function(listType){
const metas ={
wishlist:{title:'Wishlist',label:'WISHLIST',icon:'fa-heart',desc:'Content this player saved to install or check later.'},
downloads:{title:'Downloads',label:'DOWNLOADS',icon:'fa-download',desc:'Download history saved by this player.'},
favs:{title:'Favorites',label:'FAVORITES',icon:'fa-star',desc:'Favorite items marked by this player.'},
library:{title:'Library',label:'LIBRARY',icon:'fa-gamepad',desc:'Games detected in this player library.'},
trophies:{title:'Trophies',label:'TROPHIES',icon:'fa-trophy',desc:'Trophy progress shared by this player.'}
};
return metas[listType]||{title:'Collection',label:'COLLECTION',icon:'fa-list',desc:'Shared player collection.'};
};
window.escapePlayerListText = function(value){
return String(value == null ? '':value).replace(/[&<>'"]/g,psnEscapeHtmlEntity);
};
window.getPlayerListTitleHtml = function(targetUser,listMeta,itemCount){
const safeUser = window.escapePlayerListText(targetUser || 'Player');
const safeTitle = window.escapePlayerListText((listMeta && listMeta.title)|| 'Collection');
const safeIcon = window.escapePlayerListText((listMeta && listMeta.icon)|| 'fa-list');
const encodedOwner = encodeURIComponent(String(targetUser || 'Player'));
let html = `<i class="fas ${safeIcon}"></i><span class="profile-list-modal-title-text profile-list-possessive-title" data-interface-owner-name="${encodedOwner}">${safeUser}'s ${safeTitle}</span>`;
if(itemCount !== undefined && itemCount !== null){
const count = Number(itemCount || 0);
const itemWord = count === 1 ? 'item':'items';
html += `<span class="profile-list-modal-count">${count} ${itemWord}</span>`;
}
return html;
};
window.getProfilePsListLoaderHtml = function(safeTargetUser,listMeta,layoutClass){
return `
			<div class="profile-ps-list-loader ${layoutClass}" role="status" aria-live="polite" aria-label="Loading ${safeTargetUser}'s ${listMeta.title}">
				${getProfilePsListSymbolsHtml()}
				<div class="profile-ps-list-title">Loading</div>
			</div>`;
};
window.restartProfilePsListLoader = function(){
const loader = document.querySelector('#list-modal-body .profile-ps-list-loader');
if(!loader)return;
// Equivalent alternating CSS keyframes replay without a synchronous layout.
if(loader.__psnLoaderRestartFrame)cancelAnimationFrame(loader.__psnLoaderRestartFrame);
loader.__psnLoaderRestartFrame=requestAnimationFrame(()=>{
loader.__psnLoaderRestartFrame=0;
if(!loader.isConnected||!loader.closest('#list-modal-body'))return;
if(loader.classList.contains('is-running'))loader.toggleAttribute('data-psn-loader-alt');
else loader.classList.add('is-running');
});
};
window.__profileListResizeGeneration = 0;
window.__profileListResizeAnimation = null;
window.cancelProfileListResize = function(body){
const animation = window.__profileListResizeAnimation;
if(animation){
try{animation.cancel();}catch(e){}
window.__profileListResizeAnimation = null;
}
if(!body)return;
if(body.__profileListLiveResizeAnimation){
try{body.__profileListLiveResizeAnimation.cancel();}catch(e){}
body.__profileListLiveResizeAnimation = null;
}
body.classList.remove('profile-list-resizing');
body.style.height = '';
};
window.animateProfileListLiveUpdate = function(body,update){
if(typeof update !== 'function')return false;
const modal = document.getElementById('modal-sys-list');
const visible = !!(body && modal && modal.classList.contains('show')&& modal.style.display !== 'none');
const reduceMotion = !!(window.matchMedia && window.matchMedia('(prefers-reduced-motion: reduce)').matches);
const canAnimate = visible && typeof body.animate === 'function' && !reduceMotion && !body.querySelector('.profile-ps-list-loader');
const wasScrolled = canAnimate &&(body.scrollTop > 1 ||(!body.__profileListLiveResizeAnimation && body.scrollHeight > body.clientHeight + 2));
const startHeight = canAnimate&&!wasScrolled ? body.getBoundingClientRect().height:0;
if(body && body.__profileListLiveResizeAnimation){
try{body.__profileListLiveResizeAnimation.cancel();}catch(e){}
body.__profileListLiveResizeAnimation = null;
}
const result = update();
if(!canAnimate || !body.isConnected || !modal.classList.contains('show')|| wasScrolled || body.scrollTop > 1)return result;
const endHeight = body.getBoundingClientRect().height;
if(!startHeight || !endHeight || Math.abs(endHeight - startHeight)< 2 || body.scrollHeight > body.clientHeight + 2)return result;
const animation = body.animate(
[{height:`${startHeight}px`},{height:`${endHeight}px`}],
{duration:280,easing:'cubic-bezier(.22,.8,.24,1)'}
);
body.__profileListLiveResizeAnimation = animation;
animation.finished.then(()=>{
if(body.__profileListLiveResizeAnimation === animation)body.__profileListLiveResizeAnimation = null;
}).catch(()=>{});
return result;
};
window.measureProfileListVisualHeight = function(body,html,measuredBodyRect=null){
const modalContent = body && body.parentElement;
if(!body || !modalContent)return 0;
const bodyStyle = window.getComputedStyle(body);
const bodyRect = measuredBodyRect || body.getBoundingClientRect();
const maxHeight = parseFloat(bodyStyle.maxHeight);
const probe = document.createElement('div');
probe.className = 'sys-modal-body';
probe.setAttribute('data-psn-transient-visual','1');
probe.setAttribute('aria-hidden','true');
probe.setAttribute('inert','');
probe.style.position = 'fixed';
probe.style.left = '-100000px';
probe.style.top = '0';
probe.style.width = `${bodyRect.width}px`;
probe.style.height = 'auto';
probe.style.maxHeight = 'none';
probe.style.overflow = 'visible';
probe.style.visibility = 'hidden';
probe.style.pointerEvents = 'none';
probe.style.display = 'flex';
probe.style.flexDirection = 'column';
probe.style.gap = bodyStyle.gap;
probe.style.padding = `${bodyStyle.paddingTop} ${bodyStyle.paddingRight} ${bodyStyle.paddingBottom} ${bodyStyle.paddingLeft}`;
probe.style.boxSizing = 'border-box';
// Regular profile rows are non-shrinking flex children with positive spacing.
 // A measured prefix can already exceed the height cap; no need to clone and
 // lay out every remaining row just to return that same cap.
const staging = document.createElement('template');
const cleanImages = fragment => {
fragment.querySelectorAll('img').forEach(img =>{
img.removeAttribute('src');
img.removeAttribute('srcset');
img.removeAttribute('onload');
img.removeAttribute('onerror');
});
};
let remaining = null;
if(typeof html === 'string')staging.innerHTML = html;
else {
const prefixCount=Math.max(8,Math.ceil(maxHeight/48)+2);
let regularRows=Number.isFinite(maxHeight)&&maxHeight>0&&html.childElementCount>prefixCount+4;
if(regularRows){
for(let node=html.firstChild;node;node=node.nextSibling){
if(node.nodeType===3&&!node.textContent.trim())continue;
if(node.nodeType!==1||!node.matches('.download-item.social-list-item,.trophy-card.social-list-item')){
regularRows=false;break;
}
}
}
if(regularRows){
remaining=html.firstElementChild;
for(let i=0;i<prefixCount;i++){
staging.content.appendChild(remaining.cloneNode(true));
remaining=remaining.nextElementSibling;
}
}else staging.content.appendChild(html.cloneNode(true));
}
cleanImages(staging.content);
probe.appendChild(staging.content);
modalContent.appendChild(probe);
let naturalHeight = probe.scrollHeight;
if(remaining && naturalHeight < maxHeight+64){
 // If the prefix does not safely clear the cap, measure the full list.
 for(let row=remaining;row;row=row.nextElementSibling)staging.content.appendChild(row.cloneNode(true));
 cleanImages(staging.content);
 probe.appendChild(staging.content);
 naturalHeight = probe.scrollHeight;
}
probe.remove();
if(!Number.isFinite(maxHeight)|| maxHeight <= 0)return naturalHeight;
return Math.min(naturalHeight,maxHeight);
};
window.swapProfileListLoaderToContent = function(body,html,targetUser,listType,onCommit){
const modal = document.getElementById('modal-sys-list');
if(!body || !modal)return;
const generation = String(modal.dataset.profileListGeneration || '');
const expectedTarget = String(targetUser || '');
const expectedType = String(listType || '');
const hasLoader = !!body.querySelector('.profile-ps-list-loader');
const isCurrent = function(){
return String(modal.dataset.profileListGeneration || '')=== generation
&& String(modal.dataset.profileTarget || '')=== expectedTarget
&& String(modal.dataset.profileListType || '')=== expectedType;
};
const commit = function(){
if(!isCurrent())return;
window.cancelProfileListResize(body);
if(typeof html === 'string')body.innerHTML = html;
else body.replaceChildren(html);
if(typeof onCommit === 'function')onCommit();
};
if(!hasLoader || typeof body.animate !== 'function' || window.matchMedia('(prefers-reduced-motion: reduce)').matches){
commit();
return;
}
const waitForVisibleModal = function(){
if(!isCurrent())return;
if(modal.style.display === 'none')return;
if(modal.dataset.profileListReady !== '1'){
requestAnimationFrame(waitForVisibleModal);
return;
}
const startRect = body.getBoundingClientRect();
const startHeight = startRect.height;
if(!startHeight){commit();return;}
if(typeof html === 'string'){
const prepared = document.createElement('template');prepared.innerHTML = html;html = prepared.content;
}
const targetHeight = window.measureProfileListVisualHeight(body,html,startRect);
if(!targetHeight || Math.abs(targetHeight - startHeight)< 1){
commit();
return;
}
body.classList.add('profile-list-resizing');
body.style.height = `${startHeight}px`;
requestAnimationFrame(()=>{
requestAnimationFrame(()=>{
if(!isCurrent())return;
const animation = body.animate(
[{height:`${startHeight}px`},{height:`${targetHeight}px`}],
{duration:280,easing:'cubic-bezier(.22,.8,.24,1)',fill:'forwards'}
);
window.__profileListResizeAnimation = animation;
animation.finished.then(()=>{
if(!isCurrent()||window.__profileListResizeAnimation!==animation)return;
body.style.height = `${targetHeight}px`;
try{animation.cancel();}catch(e){}
window.__profileListResizeAnimation = null;
if(typeof html === 'string')body.innerHTML = html;
else body.replaceChildren(html);
body.classList.remove('profile-list-resizing');
body.style.height = '';
if(typeof onCommit === 'function')onCommit();
}).catch(()=>{});
});
});
};
requestAnimationFrame(waitForVisibleModal);
};
window.__activeProfileListRequest = null;
window.sendProfileListRequest = function(targetUser,listType,requestId){
if(!socketChat || !socketChat.connected)return false;
const payload ={targetName:targetUser,type:listType,requestId};
if(listType === 'trophies'){
socketChat.emit('request_user_data',payload,response =>{
if(response && typeof window.handlePlayerListResponse === 'function')window.handlePlayerListResponse(response);
});
}else socketChat.emit('request_user_data',payload);
return true;
};
window.armTrophyListRecovery = function(active){
if(!active || active.listType !== 'trophies')return;
active.retryId = setTimeout(()=>{
if(window.__activeProfileListRequest !== active || !socketChat || !socketChat.connected)return;
const modal = document.getElementById('modal-sys-list');
if(!modal || modal.style.display === 'none' || modal.dataset.profileTarget !== active.targetUser || modal.dataset.profileListType !== active.listType)return;
active.requestId = `plist-retry-${Date.now()}-${Math.random().toString(36).slice(2,8)}`;
window.sendProfileListRequest(active.targetUser,active.listType,active.requestId);
},5500);
};
window.revalidateOpenProfileListAfterSocketConnect = function(){
const modal = document.getElementById('modal-sys-list');
if(!modal || modal.style.display === 'none')return;
const name = String(modal.dataset.profileTarget || '');
const type = String(modal.dataset.profileListType || '');
if(!name || !['trophies','wishlist','downloads','library','favs','favorites'].includes(type)||
name === String(localStorage.getItem('psn_username')|| ''))return;
const active = window.__activeProfileListRequest;
if(active && active.targetUser === name && active.listType === type){
if(active.retryId){clearTimeout(active.retryId);active.retryId = null;}
active.requestId = `plist-reconnect-${Date.now()}-${Math.random().toString(36).slice(2,8)}`;
window.sendProfileListRequest(name,type,active.requestId);
}else{
window.requestLiveProfileListRefresh?.(name,type,true);
}
};
window.installProfileListReconnectListener = function(socket){
if(!socket || typeof socket.on !== 'function' || socket.__psnProfileListReconnectInstalled)return;
socket.__psnProfileListReconnectInstalled = true;
socket.on('connect',window.revalidateOpenProfileListAfterSocketConnect);
};
if(typeof socketChat !== 'undefined' && socketChat)window.installProfileListReconnectListener(socketChat);
window.requestLiveProfileListRefresh = function(targetUser,listType,supersede = false){
const modal = document.getElementById('modal-sys-list');
if(!modal || modal.style.display === 'none' ||
modal.dataset.profileTarget !== targetUser || modal.dataset.profileListType !== listType ||
!socketChat || !socketChat.connected)return false;
const active = window.__activeProfileListRequest;
if(!supersede && active && active.targetUser === targetUser && active.listType === listType){
active.refreshAfterResponse = true;
return true;
}
if(active && active.timeoutId)clearTimeout(active.timeoutId);
if(active && active.retryId)clearTimeout(active.retryId);
const requestId = `plist-live-${Date.now()}-${Math.random().toString(36).slice(2,8)}`;
const activeRequest ={
requestId,targetUser,listType,
timeoutId:setTimeout(()=>{
if(window.__activeProfileListRequest === activeRequest)window.__activeProfileListRequest = null;
},listType === 'trophies' ? 17000:12000)
};
window.__activeProfileListRequest = activeRequest;
window.armTrophyListRecovery(activeRequest);
window.sendProfileListRequest(targetUser,listType,requestId);
return true;
};
window.clearProfileListRequestTimeout = function(requestId){
const active = window.__activeProfileListRequest;
if(!active)return;
if(requestId && active.requestId !== requestId)return;
if(active.timeoutId)clearTimeout(active.timeoutId);
if(active.retryId)clearTimeout(active.retryId);
window.__activeProfileListRequest = null;
};
window.showProfileListFetchError = function(targetUser,listType,message){
const body = document.getElementById('list-modal-body');
const titleEl = document.getElementById('list-modal-title');
const listMeta = window.getPlayerListMeta(listType);
if(titleEl)titleEl.innerHTML = window.getPlayerListTitleHtml(targetUser,listMeta);
if(body){
body.innerHTML = `<div style="text-align:center; padding:40px; color:#ffb3b3; font-size:13px;"><i class="fas fa-triangle-exclamation" style="display:block; font-size:24px; margin-bottom:10px; color:#ff4444;"></i>${window.escapePlayerListText(message || 'Could not load this list from the server cache.')}</div>`;
}
};
window.handlePlayerListResponse = function(data ={}){
const active = window.__activeProfileListRequest;
const responseTarget = String(data.targetName || '');
const responseType = String(data.type || '');
const responseRequestId = data.requestId || null;
const modal = document.getElementById('modal-sys-list');
const modalCurrentTarget = modal ? String(modal.dataset.profileTarget || ''):'';
const modalCurrentType = modal ? String(modal.dataset.profileListType || ''):'';
const modalIsOpen = !!(modal && modal.style.display !== 'none' &&(modal.classList.contains('show')|| modal.style.display === 'flex' || modal.style.display === 'block'));
if(responseRequestId &&(!active || active.requestId !== responseRequestId))return;
if(!modalIsOpen || modalCurrentTarget !== responseTarget || modalCurrentType !== responseType)return;
if(active && !responseRequestId &&(active.targetUser !== responseTarget || active.listType !== responseType))return;
if(active?.invalidated)return;
const refreshAfterResponse = !!active?.refreshAfterResponse;
if(active)window.clearProfileListRequestTimeout(active.requestId);
if(data.error){
window.showProfileListFetchError(responseTarget,responseType,data.error);
return;
}
if(responseType === 'downloads' && Array.isArray(data.rawData)&& window.__profileListNormalizedDownloadSources){
window.__profileListNormalizedDownloadSources.add(data.rawData);
}
if(typeof renderFetchedList === 'function')renderFetchedList(responseTarget,responseType,data.rawData);
if(refreshAfterResponse){
setTimeout(()=>{
if(typeof window.requestLiveProfileListRefresh === 'function')window.requestLiveProfileListRefresh(responseTarget,responseType);
},0);
}
};
window.openPlayerList = function(listType){
ensureProfileListRenderer('high');
const freshListModal = document.getElementById('modal-sys-list');
if(freshListModal)freshListModal.classList.remove('profile-list-restoring');
if(typeof playUiClick === 'function')playUiClick();
if(typeof window.closeMobileSidebarIfOpen === 'function')window.closeMobileSidebarIfOpen();
// The profile renderer has already stored the exact username, independent of display styling.
const targetUser = document.getElementById('modal-sys-profile')?.dataset.profileUsername ||
(document.getElementById('profile-name-val')?.textContent ?? document.getElementById('card-username').innerText);
const myName = localStorage.getItem('psn_username')|| "Guest";
const isMe =(targetUser === myName);
const modal = document.getElementById('modal-sys-list');
const body = document.getElementById('list-modal-body');
const titleEl = document.getElementById('list-modal-title');
if(modal){
modal.style.opacity = '';
modal.style.pointerEvents = '';
}
const previousRequest = window.__activeProfileListRequest;
const reusePendingRequest = !isMe && socketChat?.connected && previousRequest &&
previousRequest.targetUser === targetUser && previousRequest.listType === listType;
if(!reusePendingRequest){
if(previousRequest?.timeoutId)clearTimeout(previousRequest.timeoutId);
if(previousRequest?.retryId)clearTimeout(previousRequest.retryId);
window.__activeProfileListRequest = null;
}
const listMeta = window.getPlayerListMeta(listType);
const safeTargetUser = window.escapePlayerListText(targetUser || 'Player');
window.cancelProfileListResize(body);
window.__profileListResizeGeneration += 1;
const profileListGeneration = String(window.__profileListResizeGeneration);
titleEl.innerHTML = window.getPlayerListTitleHtml(targetUser,listMeta);
body.innerHTML = window.getProfilePsListLoaderHtml(safeTargetUser,listMeta,'profile-ps-list-loader--row');
modal.dataset.profileTarget = targetUser;
modal.dataset.profileListType = listType;
modal.dataset.profileListGeneration = profileListGeneration;
modal.dataset.profileListReady = '0';
window.__lastProfileListRender = null;
modal.style.display = 'flex';
if(typeof window.restartProfilePsListLoader === 'function')window.restartProfilePsListLoader();
setTimeout(()=>{
if(modal.dataset.profileListGeneration !== profileListGeneration)return;
modal.classList.add('show');
const modalContent = modal.querySelector('.sys-modal-content');
if(!modalContent){
modal.dataset.profileListReady = '1';
return;
}
let ready = false;
const markReady = function(){
if(ready)return;
ready = true;
modalContent.removeEventListener('transitionend',handleModalReady);
if(modal.dataset.profileListGeneration === profileListGeneration && modal.classList.contains('show')){
modal.dataset.profileListReady = '1';
}
};
const handleModalReady = function(event){
if(event.target === modalContent && event.propertyName === 'transform')markReady();
};
modalContent.addEventListener('transitionend',handleModalReady);
setTimeout(markReady,340);
},10);
if(isMe){
let myData = null;
if(listType === 'wishlist')myData = window.wishlist ||[];
if(listType === 'downloads')myData = window.downloadHistory ||[];
if(listType === 'favs')myData = window.favoritesLibrary ||[];
if(listType === 'library')myData = typeof lastScannedGames !== 'undefined' ? lastScannedGames:[];
if(listType === 'trophies')myData = window.userTrophies ||{};
renderFetchedList(targetUser,listType,myData);
}else{
const cachedDataStr = localStorage.getItem(`${targetUser}_psn_${listType}_data`);
let cachedData = null;
try{cachedData = cachedDataStr ? JSON.parse(cachedDataStr):null;}catch(e){cachedData = null;}
if(cachedData &&(Array.isArray(cachedData)? cachedData.length > 0:Object.keys(cachedData).length > 0)){
renderFetchedList(targetUser,listType,cachedData);
if(socketChat?.connected)window.requestLiveProfileListRefresh?.(targetUser,listType,true);
}
else{
if(socketChat && socketChat.connected){
if(reusePendingRequest)return;
const requestId = `plist-${Date.now()}-${Math.random().toString(36).slice(2,8)}`;
if(window.__activeProfileListRequest && window.__activeProfileListRequest.timeoutId)clearTimeout(window.__activeProfileListRequest.timeoutId);
const activeRequest ={
requestId,
targetUser,
listType,
timeoutId:setTimeout(()=>{
if(window.__activeProfileListRequest !== activeRequest)return;
window.__activeProfileListRequest = null;
window.showProfileListFetchError(targetUser,listType,'This list took too long to load from the server cache. Try opening it again.');
},listType === 'trophies' ? 17000:12000)
};
window.__activeProfileListRequest = activeRequest;
window.armTrophyListRecovery(activeRequest);
console.log(`[Social] Fetching ${listType} data from the server...`);
window.sendProfileListRequest(targetUser,listType,requestId);
}else{
body.innerHTML = `<div style="text-align:center; padding:40px; color: #ff4444;">Offline: Cannot fetch remote data.</div>`;
}
}
}
};
window.normalizeProfileListGroupingType = function(listType){
const normalized = String(listType || '').trim().toLowerCase();
return normalized === 'favorites' ? 'favs':normalized;
};
window.getOwnProfileListDataForComparison = function(listType){
const normalized = window.normalizeProfileListGroupingType(listType);
if(normalized === 'wishlist')return Array.isArray(window.wishlist)? window.wishlist:[];
if(normalized === 'downloads'){
return Array.isArray(window.downloadHistory)? window.downloadHistory:[];
}
if(normalized === 'favs')return Array.isArray(window.favoritesLibrary)? window.favoritesLibrary:[];
if(normalized === 'library'){
if(typeof lastScannedGames !== 'undefined' && Array.isArray(lastScannedGames))return lastScannedGames;
return Array.isArray(window.lastScannedGames)? window.lastScannedGames:[];
}
return[];
};
window.getComparableProfileListItemKey = function(item,listType){
const normalizedType = window.normalizeProfileListGroupingType(listType);
if(!item || typeof item !== 'object')return '';
if(normalizedType === 'library'){
const titleId = typeof getLibraryGameTitleId === 'function' ? String(getLibraryGameTitleId(item)|| '').trim().toUpperCase():String(item.titleId || item.id || '').trim().toUpperCase();
if(titleId)return `lib:${titleId}`;
const path = typeof normalizeLibraryGamePath === 'function' ? normalizeLibraryGamePath(item.path):String(item.path || '').trim().toUpperCase();
if(path)return `path:${path}`;
const title = typeof normalizeLibraryIdentityText === 'function'
? normalizeLibraryIdentityText(item.title || item.name)
:String(item.title || item.name || '').trim().toLowerCase().replace(/[^a-z0-9]/g,'');
return title ? `name:${title}`:'';
}
const rawCategory =(typeof window.getProfileListItemCategory === 'function')
? window.getProfileListItemCategory(item,item.category || item.rawCategory || 'games')
:(item.category || item.rawCategory || 'games');
const category =(typeof window.normalizeContentCategoryKey === 'function')
? window.normalizeContentCategoryKey(rawCategory,'games')
:String(rawCategory || 'games').trim().toLowerCase();
const contentId = String(item.contentId || item.contentID || '').trim().toUpperCase();
if(contentId)return `content:${category}|${contentId}`;
const titleCandidates =[item.titleId,item.titleID,item.titleid,item.id]
.map(value => String(value || '').trim().toUpperCase())
.filter(value => value && /[A-Z]/.test(value)&& value.length >= 4);
if(titleCandidates.length)return `title:${category}|${titleCandidates[0]}`;
const rawName = String(item.cleanName || item.name || item.title || item.rawName || '').trim();
const normalizedName = typeof window.normalizePsnStoreLookupName === 'function'
? window.normalizePsnStoreLookupName(rawName)
:rawName.toLowerCase().replace(/[^a-z0-9]/g,'');
return normalizedName ? `name:${category}|${normalizedName}`:'';
};
window.getProfileSharedGroupOtherLabel = function(listType){
const normalized = window.normalizeProfileListGroupingType(listType);
if(normalized === 'library')return 'Other Games';
if(normalized === 'downloads')return 'Other Downloads';
if(normalized === 'wishlist')return 'Other Wishlist Items';
if(normalized === 'favs')return 'Other Favorites';
return 'Everything Else';
};
window.getProfileListGroupDividerHtml = function(group ={}){
const tone = group.tone === 'shared' ? 'shared':'other';
const icon = tone === 'shared' ? 'fa-link':'fa-layer-group';
const label = window.escapePlayerListText ? window.escapePlayerListText(group.label || ''):String(group.label || '');
const count = Math.max(0,Number(group.count)|| 0).toLocaleString('en-US');
return `<div class="profile-list-group-divider is-${tone}"><span class="profile-list-group-divider-main"><i class="fas ${icon}"></i><span class="profile-list-group-divider-label">${label}</span></span><span class="profile-list-group-divider-pill">${count}</span></div>`;
};
window.decorateRemoteProfileListWithSharedGroups = function(targetUser,listType,dataArray){
const normalized = window.normalizeProfileListGroupingType(listType);
const source = Array.isArray(dataArray)? dataArray:[];
const currentUser = localStorage.getItem('psn_username')|| 'Guest';
if(!source.length || !targetUser || targetUser === currentUser)return{items:source,sharedCount:0,otherCount:source.length};
if(!['library','wishlist','downloads','favs'].includes(normalized))return{items:source,sharedCount:0,otherCount:source.length};
const ownKeys = window.getProfileListOwnComparableKeySet(normalized);
if(!ownKeys.size)return{items:source,sharedCount:0,otherCount:source.length};
const shared =[];
const other =[];
source.forEach(item =>{
const key = window.getCachedComparableProfileListItemKey(item,normalized);
(key && ownKeys.has(key)? shared:other).push(item);
});
if(!shared.length)return{items:source,sharedCount:0,otherCount:other.length};
const grouped =[];
grouped.push({__profileListGroupDivider:true,tone:'shared',label:'In Common',count:shared.length});
grouped.push(...shared);
if(other.length){
grouped.push({__profileListGroupDivider:true,tone:'other',label:window.getProfileSharedGroupOtherLabel(normalized),count:other.length});
grouped.push(...other);
}
return{items:grouped,sharedCount:shared.length,otherCount:other.length};
};
window.__profileListObjectIds = window.__profileListObjectIds || new WeakMap();
window.__profileListObjectIdSeq = Number(window.__profileListObjectIdSeq || 0);
window.__profileListDomSignatureCache = window.__profileListDomSignatureCache || new WeakMap();
window.__profileListComparableKeyCache = window.__profileListComparableKeyCache || new WeakMap();
window.__profileListRowHtmlCaches = window.__profileListRowHtmlCaches || new Map();
window.__profileListSharedOwnKeyCache = window.__profileListSharedOwnKeyCache || new Map();
window.__profileListNormalizedDownloadSources = window.__profileListNormalizedDownloadSources || new WeakSet();
window.__profileListNormalizedDownloadCache = window.__profileListNormalizedDownloadCache || new WeakMap();
window.__profileListVisualRevision = Number(window.__profileListVisualRevision || 0);
window.getProfileListObjectId = function(value){
if(!value ||(typeof value !== 'object' && typeof value !== 'function'))return 'primitive';
let id = window.__profileListObjectIds.get(value);
if(!id){
id = ++window.__profileListObjectIdSeq;
window.__profileListObjectIds.set(value,id);
}
return String(id);
};
window.getProfileListRenderToken = function(targetUser,listType,rawData){
const normalized = window.normalizeProfileListGroupingType(listType);
if(normalized === 'trophies')return{token:'',reliable:false};
const currentUser = localStorage.getItem('psn_username')|| 'Guest';
const length = Array.isArray(rawData)? rawData.length:(rawData && typeof rawData === 'object' ? Object.keys(rawData).length:0);
const refId = window.getProfileListObjectId(rawData);
if(targetUser === currentUser){
const timestampType = normalized === 'favs' ? 'favorites':normalized;
if(['downloads','wishlist','favorites','library'].includes(timestampType)){
const stampKey = `${targetUser}_${getProfileListTimestampStorageKey(timestampType)}`;
const stamp = normalizeProfileListTimestamp(localStorage.getItem(stampKey));
if(stamp){
const structuralRevision = timestampType === 'library'
? Number(window.__libraryDataRevision || 0)
:(timestampType === 'favorites' ? Number(window.__favoritesDataRevision || 0):0);
return{token:`self:${timestampType}:${stamp}:${structuralRevision}:${length}:${refId}`,reliable:true};
}
}
return{token:'',reliable:false};
}
if(rawData && typeof rawData === 'object')return{token:`remote:${normalized}:${length}:${refId}`,reliable:true};
return{token:'',reliable:false};
};
window.getProfileListItemQuickFingerprint = function(item,listType){
if(!item || typeof item !== 'object')return String(item == null ? '':item);
const normalized = window.normalizeProfileListGroupingType(listType);
if(item.__profileListGroupDivider === true)return `group|${item.tone || ''}|${item.label || ''}|${Number(item.count)|| 0}`;
if(normalized === 'trophies'){
return[
item.id,item.title,item.desc,item.type,item.unlocked ? 1:0,item.unlockDate,item.unlockAt,
item.hidden ? 1:0,item.rarity,item.rarityPercent
].join('\x1f');
}
return[
item.titleId,item.titleID,item.titleid,item.id,
item.contentId,item.contentID,item.cleanName,item.name,item.title,item.rawName,
item.category,item.rawCategory,item.cTag,item.console,item.region,
item.path,item.cover,item.noBingCover ? 1:0,
item.date,item.addedAt,item.lastPlayed,item.lastPlayedAt,item.lastDownloadedAt,item.downloadCount,
item.sentToPs3 ? 1:0,item.sizeText,item.size,item.sizeBytes
].join('\x1f');
};
window.getCachedComparableProfileListItemKey = function(item,listType){
if(!item || typeof item !== 'object')return '';
const normalized = window.normalizeProfileListGroupingType(listType);
const fingerprint = window.getProfileListItemQuickFingerprint(item,normalized);
let byType = window.__profileListComparableKeyCache.get(item);
if(!byType){
byType = Object.create(null);
window.__profileListComparableKeyCache.set(item,byType);
}
const cached = byType[normalized];
if(cached && cached.fingerprint === fingerprint)return cached.key;
const key = window.getComparableProfileListItemKey(item,normalized);
byType[normalized]={fingerprint,key};
return key;
};
window.getProfileListRowHtmlCache = function(ownerKey){
const caches = window.__profileListRowHtmlCaches;
let cache = caches.get(ownerKey);
if(!cache){
cache = new Map();
caches.set(ownerKey,cache);
}else{
caches.delete(ownerKey);
caches.set(ownerKey,cache);
}
while(caches.size > 4){
const oldest = caches.keys().next().value;
if(oldest === undefined)break;
caches.delete(oldest);
}
return cache;
};
window.getProfileListOwnComparisonToken = function(listType,data){
const normalized = window.normalizeProfileListGroupingType(listType);
const currentUser = localStorage.getItem('psn_username')|| 'Guest';
const timestampType = normalized === 'favs' ? 'favorites':normalized;
const length = Array.isArray(data)? data.length:0;
let stamp = 0;
if(['downloads','wishlist','favorites','library'].includes(timestampType)){
stamp = normalizeProfileListTimestamp(localStorage.getItem(`${currentUser}_${getProfileListTimestampStorageKey(timestampType)}`));
}
const structuralRevision = timestampType === 'library'
? Number(window.__libraryDataRevision || 0)
:(timestampType === 'favorites' ? Number(window.__favoritesDataRevision || 0):0);
return `${timestampType}:${stamp}:${structuralRevision}:${length}:${window.getProfileListObjectId(data)}`;
};
window.getProfileListOwnComparableKeySet = function(listType){
const normalized = window.normalizeProfileListGroupingType(listType);
const ownData = window.getOwnProfileListDataForComparison(normalized);
const token = window.getProfileListOwnComparisonToken(normalized,ownData);
const cached = window.__profileListSharedOwnKeyCache.get(normalized);
if(cached && cached.token === token)return cached.keys;
const keys = new Set();
for(let i = 0;i < ownData.length;i++){
const key = window.getCachedComparableProfileListItemKey(ownData[i],normalized);
if(key)keys.add(key);
}
window.__profileListSharedOwnKeyCache.set(normalized,{token,keys});
return keys;
};
window.getPreparedProfileDownloadsForRender = function(targetUser,rawData,isMe){
const source = Array.isArray(rawData)? rawData:[];
if(isMe || window.__profileListNormalizedDownloadSources.has(source))return source;
const cached = window.__profileListNormalizedDownloadCache.get(source);
if(cached)return cached;
const normalized =(typeof normalizeDownloadHistoryRecords === 'function')
? normalizeDownloadHistoryRecords(source).history
:source;
if(normalized && typeof normalized === 'object')window.__profileListNormalizedDownloadSources.add(normalized);
window.__profileListNormalizedDownloadCache.set(source,normalized);
return normalized;
};
window.getProfileListDownloadStableSignature = function(item){
const raw =[
item && item.titleId,item && item.titleID,item && item.titleid,item && item.id,
item && item.contentId,item && item.contentID,item && item.cleanName,item && item.name,
item && item.title,item && item.rawName,item && item.category,item && item.rawCategory,
item && item.cTag,item && item.console,item && item.region,item && item.path,
item && item.cover,item && item.noBingCover ? 1:0,
item && item.sentToPs3 ? 1:0,item && item.sizeText,item && item.size,item && item.sizeBytes
].join('\x1f');
let hash = 2166136261;
for(let i = 0;i < raw.length;i++){
hash ^= raw.charCodeAt(i);
hash = Math.imul(hash,16777619);
}
return(hash >>> 0).toString(36);
};
window.getProfileListDomSignature = function(value,quickFingerprint = ''){
const cacheable = !!(value && typeof value === 'object');
const fingerprint = String(quickFingerprint || '');
if(cacheable && fingerprint){
const cached = window.__profileListDomSignatureCache.get(value);
if(cached && cached.fingerprint === fingerprint)return cached.signature;
}
let raw = '';
try{
raw = JSON.stringify(value == null ? null:value);
}catch(e){
raw = String(value == null ? '':value);
}
let hash = 2166136261;
for(let i = 0;i < raw.length;i++){
hash ^= raw.charCodeAt(i);
hash = Math.imul(hash,16777619);
}
const signature =(hash >>> 0).toString(36);
if(cacheable && fingerprint)window.__profileListDomSignatureCache.set(value,{fingerprint,signature});
return signature;
};
window.reconcileProfileListHtml = function(body,html,options ={}){
if(!body || body.querySelector('.profile-ps-list-loader'))return false;
const liveOwner = `${String(options.targetUser || '')}:${String(options.listType || '')}`;
// Keep unchanged candidate rows inert: no image fetch or custom element upgrade.
const staging = document.createElement('template');
staging.innerHTML = String(html || '');
const desiredNodes = Array.from(staging.content.children);
const existingNodes = Array.from(body.children);
if(!desiredNodes.length || desiredNodes.some(node => !node.dataset.profileListKey)|| existingNodes.some(node => !node.dataset.profileListKey))return false;
const existingByKey = new Map();
existingNodes.forEach(node => existingByKey.set(node.dataset.profileListKey,node));
const desiredKeys = new Set(desiredNodes.map(node => node.dataset.profileListKey));
const savedScrollTop = body.scrollTop;
let cursor = body.firstElementChild;
desiredNodes.forEach(desiredNode =>{
const key = desiredNode.dataset.profileListKey;
let node = existingByKey.get(key)|| null;
if(node && node.matches('.profile-list-group-divider')&& desiredNode.matches('.profile-list-group-divider')){
if(node.className!==desiredNode.className)node.className = desiredNode.className;
const currentLabel = node.querySelector('.profile-list-group-divider-label');
const desiredLabel = desiredNode.querySelector('.profile-list-group-divider-label');
if(currentLabel && desiredLabel && currentLabel.textContent!==desiredLabel.textContent)currentLabel.textContent = desiredLabel.textContent;
const currentIcon = node.querySelector('.profile-list-group-divider-main i');
const desiredIcon = desiredNode.querySelector('.profile-list-group-divider-main i');
if(currentIcon && desiredIcon && currentIcon.className!==desiredIcon.className)currentIcon.className = desiredIcon.className;
const currentPill = node.querySelector('.profile-list-group-divider-pill');
const desiredPill = desiredNode.querySelector('.profile-list-group-divider-pill');
if(currentPill && desiredPill){
const previous = Math.max(0,Number(String(currentPill.textContent || '').replace(/[^0-9]/g,''))|| 0);
const next = Math.max(0,Number(String(desiredPill.textContent || '').replace(/[^0-9]/g,''))|| 0);
const context = `profile-group:${liveOwner}:${key}`;
if(currentPill.dataset.liveCountInitialized !== '1'){
currentPill.dataset.liveCountValue = String(previous);
currentPill.dataset.liveCountOwner = context;
currentPill.dataset.liveCountInitialized = '1';
}
if(typeof window.setLiveCountText === 'function')window.setLiveCountText(currentPill,desiredPill.textContent,next,context);
else currentPill.textContent = desiredPill.textContent;
}
node.dataset.profileListSignature = desiredNode.dataset.profileListSignature || '';
}else if(node && node.classList.contains('download-item')&& desiredNode.classList.contains('download-item')
&& node.dataset.profileListStableSignature && node.dataset.profileListStableSignature === desiredNode.dataset.profileListStableSignature
&& node.dataset.profileListSignature !== desiredNode.dataset.profileListSignature){
const currentDate = node.querySelector('.dl-date');
const desiredDate = desiredNode.querySelector('.dl-date');
if(currentDate && desiredDate && currentDate.innerHTML!==desiredDate.innerHTML)currentDate.innerHTML = desiredDate.innerHTML;
const desiredCountPill = desiredNode.querySelector('.dl-download-count:not(.dl-remote-status)');
const desiredCount = desiredCountPill ? Math.max(2,Number(String(desiredCountPill.textContent || '').replace(/[^0-9]/g,''))|| 2):1;
if(typeof window.syncLiveDownloadCountPill === 'function')window.syncLiveDownloadCountPill(node,desiredCount,`profile-download-count:${liveOwner}:${key}`);
node.dataset.profileListSignature = desiredNode.dataset.profileListSignature || '';
}else if(node && node.dataset.profileListSignature !== desiredNode.dataset.profileListSignature){
node.replaceWith(desiredNode);
node = desiredNode;
}else if(!node){
node = desiredNode;
}
if(node !== cursor)body.insertBefore(node,cursor);
if(!existingByKey.has(key)&& node.matches('.profile-list-group-divider')){
const pill = node.querySelector('.profile-list-group-divider-pill');
if(pill){
const next = Math.max(0,Number(String(pill.textContent || '').replace(/[^0-9]/g,''))|| 0);
const context = `profile-group:${liveOwner}:${key}`;
pill.dataset.liveCountValue = '0';
pill.dataset.liveCountOwner = context;
pill.dataset.liveCountInitialized = '1';
if(typeof window.setLiveCountText === 'function')window.setLiveCountText(pill,pill.textContent,next,context);
}
}
cursor = node.nextElementSibling;
});
existingNodes.forEach(node =>{
if(!desiredKeys.has(node.dataset.profileListKey)&& node.isConnected)node.remove();
});
body.scrollTop = savedScrollTop;
return true;
};
window.cleanupProfileListBatchPaging = function(body){
if(!body)return;
if(body.__profileListBatchObserver){
try{body.__profileListBatchObserver.disconnect();}catch(err){}
body.__profileListBatchObserver = null;
}
if(body.__profileListBatchScrollHandler){
try{body.removeEventListener('scroll',body.__profileListBatchScrollHandler);}catch(err){}
body.__profileListBatchScrollHandler = null;
}
if(body.__profileListBatchFrame){
try{cancelAnimationFrame(body.__profileListBatchFrame);}catch(err){}
body.__profileListBatchFrame = 0;
}
const sentinel = body.__profileListBatchSentinel;
if(sentinel && sentinel.isConnected)sentinel.remove();
body.__profileListBatchSentinel = null;
body.__profileListBatchKick = null;
};
const profileListRendererUrl=document.currentScript?.src?new URL('profile-list-renderer.a28b7d79.js',document.currentScript.src).href:'';
let profileListRendererRequest=null,profileListRendererScript=null,profileListRendererQueued=null;
function ensureProfileListRenderer(priority='low'){
if(typeof window.__psnRenderFetchedListImpl==='function')return Promise.resolve(window.__psnRenderFetchedListImpl);
if(profileListRendererRequest){
if(priority==='high'&&profileListRendererScript)profileListRendererScript.fetchPriority='high';
return profileListRendererRequest;
}
if(!profileListRendererUrl)return Promise.resolve(null);
profileListRendererRequest=new Promise(resolve=>{
const script=document.createElement('script');profileListRendererScript=script;
script.src=profileListRendererUrl;script.async=true;script.fetchPriority=priority;
const finish=ok=>{
script.onload=script.onerror=null;
if(!ok)script.remove();
resolve(ok&&typeof window.__psnRenderFetchedListImpl==='function'?window.__psnRenderFetchedListImpl:null);
};
script.onload=()=>finish(true);script.onerror=()=>finish(false);
document.head.appendChild(script);
}).finally(()=>{profileListRendererRequest=null;profileListRendererScript=null;});
return profileListRendererRequest;
}
window.renderFetchedList=function(targetUser,listType,rawData){
if(typeof window.__psnRenderFetchedListImpl==='function'&&!profileListRendererQueued)return window.__psnRenderFetchedListImpl(targetUser,listType,rawData);
const modal=document.getElementById('modal-sys-list');
if(!modal||modal.style.display==='none'||modal.dataset.profileTarget!==String(targetUser)||modal.dataset.profileListType!==String(listType))return;
const generation=modal.dataset.profileListGeneration;
const hadQueue=!!profileListRendererQueued;
profileListRendererQueued={targetUser,listType,rawData,generation,modal};
if(hadQueue)return;
ensureProfileListRenderer('high').then(render=>{
const queued=profileListRendererQueued;profileListRendererQueued=null;
if(!queued)return;
const {targetUser,listType,rawData,generation,modal}=queued;
if(!modal.isConnected||modal.style.display==='none'||modal.dataset.profileListGeneration!==generation||modal.dataset.profileTarget!==String(targetUser)||modal.dataset.profileListType!==String(listType))return;
if(render)render(targetUser,listType,rawData);
else if(typeof window.showProfileListFetchError==='function')window.showProfileListFetchError(targetUser,listType,'Could not load this list. Open it again to retry.');
});
};
function rememberCommittedThemeColor(color){
const value = getSelectableThemeColor(color);
safeLocalStorageSet('psn_theme_color',value);
}
function refreshRgbThemeRewardOption(){
const button = document.querySelector('.theme-btn[data-color="rgb"]');
if(!button)return;
const unlocked = isRgbThemeUnlocked();
button.classList.toggle('is-locked',!unlocked);
button.setAttribute('aria-disabled',String(!unlocked));
button.setAttribute('aria-label',unlocked ? 'RGB Glass Theme':'RGB Glass Theme, requires A Brighter Future');
button.title = unlocked ? 'RGB Glass Theme':'Requires: A Brighter Future';
}
function showRgbThemeLocked(){
if(typeof playUiError === 'function')playUiError();
showLockedRewardToast('Theme Locked','rew_theme_1','modal-sys-theme');
}
function setTheme(color,btnElement){
if(normalizeSystemTheme(color)=== 'rgb' && !isRgbThemeUnlocked()){showRgbThemeLocked();return;}
if(typeof playUiClick === 'function')playUiClick();
const safeColor = normalizeSystemTheme(color);
const modal = document.getElementById('modal-sys-theme');
if(modal)modal.dataset.themePending = safeColor;
applyThemeColorPreview(safeColor,btnElement);
document.querySelectorAll('.theme-btn').forEach(b =>{
const shouldBeActive = b === btnElement;
if(b.classList.contains('active')!== shouldBeActive)b.classList.toggle('active',shouldBeActive);
});
}
function revertThemePreview(){
const modal = document.getElementById('modal-sys-theme');
const originalColor = getSelectableThemeColor(modal?.dataset.themeOriginal || localStorage.getItem('psn_theme_color'));
applyThemeColorPreview(originalColor);
document.querySelectorAll('.theme-btn').forEach(btn =>{
const btnColor =(btn.getAttribute('data-color')|| '').toLowerCase();
btn.classList.toggle('active',btnColor === String(originalColor).toLowerCase());
});
}
function confirmThemeSelection(){
const modal = document.getElementById('modal-sys-theme');
const pendingColor =(modal && modal.dataset.themePending)? modal.dataset.themePending:(localStorage.getItem('psn_theme_color')|| '#0070cc');
if(!commitSystemTheme(pendingColor,true))return;
if(modal)modal.dataset.themeConfirmed = 'true';
closeSysModal(null,'modal-sys-theme');
}
function commitSystemTheme(color,preserveReveal = false){
const username = localStorage.getItem('psn_username');
const pendingColor = normalizeSystemTheme(color);
if(pendingColor === 'rgb' && !isRgbThemeUnlocked()){showRgbThemeLocked();return false;}
if(pendingColor === 'rgb' && !psnRgbAssets.isReady()){
if(typeof showToastNotification === 'function')showToastNotification('RGB Glass Theme','Please wait for the background to load.');
return false;
}
if(!preserveReveal || psnThemeReveal?.color !== pendingColor || psnThemeReveal.generation !== window.__psnAccountSessionGeneration){
applyThemeColorPreview(pendingColor);
}
if(username){
safeLocalStorageSet(`${username}_psn_theme_color`,pendingColor);
}
rememberCommittedThemeColor(pendingColor);
window.syncPsnRewardApplyButtons?.('theme');
if(typeof playUiSuccess === 'function')playUiSuccess();
const themeChangedAt = Math.max(Date.now(),(typeof getProfileThemeColorUpdatedAtForUser === 'function' ? getProfileThemeColorUpdatedAtForUser(username || ''):0)+ 1);
if(typeof setProfileThemeColorUpdatedAtForUser === 'function')setProfileThemeColorUpdatedAtForUser(username || '',themeChangedAt);
if(typeof markProfileSettingsChanged === 'function')markProfileSettingsChanged(themeChangedAt);
if(typeof emitRealtimeSettingsUpdate === 'function')emitRealtimeSettingsUpdate('theme');
if(typeof broadcastProfileUpdate === 'function'){
broadcastProfileUpdate();
}
return true;
}
window.commitRewardSystemTheme = function(color){
if(!isPsnAccountSessionCurrent(capturePsnAccountSession()))return false;
const selected = normalizeSystemTheme(color);
if(selected === 'rgb' && !isRgbThemeUnlocked()){showRgbThemeLocked();return false;}
const apply =()=>{
const committed = commitSystemTheme(selected);
if(committed && typeof showToastNotification === 'function')showToastNotification('Theme Applied','RGB Glass Theme');
return committed;
};
if(selected !== 'rgb' || psnRgbAssets.isReady())return apply();
const session = capturePsnAccountSession();
const request = ++rgbThemePreviewRequest;
stopPsnThemeReveal();
return psnRgbAssets.load().then(ready =>{
if(request !== rgbThemePreviewRequest || !isPsnAccountSessionCurrent(session)|| !isRgbThemeUnlocked())return false;
if(ready)return apply();
if(typeof showToastNotification === 'function')showToastNotification('RGB Glass Theme','Could not load the background. Please try again.');
return false;
});
};
window.setTheme = setTheme;
window.confirmThemeSelection = confirmThemeSelection;
window.revertThemePreview = revertThemePreview;
document.addEventListener('DOMContentLoaded',()=>{
const redeemInput = document.getElementById('redeem-input-field');
if(redeemInput){
redeemInput.addEventListener('keydown',function(e){
if(e.key === 'Enter'){
e.preventDefault();
processRedeemCode();
}else if(e.key === 'Escape'){
e.preventDefault();
e.stopImmediatePropagation();
closeSysModal(null,'modal-sys-redeem');
}
});
}
});
function openRedeemModal(){
closeDropdownMenu();
const input = document.getElementById('redeem-input-field');
input.value = '';
const modal = document.getElementById('modal-sys-redeem');
modal.style.display = 'flex';
requestAnimationFrame(()=>{
requestAnimationFrame(()=>{
modal.classList.add('show');
if(typeof shouldAutoFocusCountrySearch === 'function' && shouldAutoFocusCountrySearch()){
try{input.focus({preventScroll:true});}catch(e){input.focus();}
}else{
input.blur();
}
});
});
}
function formatRedeemCode(input){
if(typeof playUiInput === 'function')playUiInput();
let val = input.value.replace(/[^a-zA-Z0-9]/g,'').toUpperCase();
if(val.length > 4 && val.length <= 8){
val = val.slice(0,4)+ '-' + val.slice(4);
}else if(val.length > 8){
val = val.slice(0,4)+ '-' + val.slice(4,8)+ '-' + val.slice(8,12);
}
input.value = val;
}
window.processRedeemCode = function(){
if(typeof playUiClick === 'function')playUiClick();
if(typeof closeDropdownMenu === 'function')closeDropdownMenu();
const input = document.getElementById('redeem-input-field');
const btn = document.getElementById('btn-redeem-action');
const code = input.value.replace(/-/g,'').toUpperCase();
const targetBtn = btn || document.querySelector('#modal-sys-redeem button.action-btn');
let originalHtml = "REDEEM";
let originalBg = "";
if(targetBtn){
originalHtml = targetBtn.innerHTML;
originalBg = targetBtn.style.background;
targetBtn.style.transition = 'all 0.3s ease';
}
const MIN_SPINNER_TIME = 1500;
const FEEDBACK_PAUSE = 1800;
const startTime = Date.now();
const resetState =()=>{
if(targetBtn){
targetBtn.innerHTML = originalHtml;
delete targetBtn.dataset.redeemState;
targetBtn.style.background = originalBg;
targetBtn.disabled = false;
}
input.disabled = false;
};
const showError =(msg)=>{
if(targetBtn){
const btnText =(msg && msg.length < 25)? msg:'Invalid';
targetBtn.innerHTML = `<i class="fas fa-times"></i> ${btnText}`;
targetBtn.dataset.redeemState = 'invalid';
}
if(typeof playUiError === 'function')playUiError();
setTimeout(()=>{
resetState();
},FEEDBACK_PAUSE);
};
const showSuccess =(callback)=>{
if(targetBtn){
targetBtn.innerHTML = '<i class="fas fa-check"></i> Accepted';
targetBtn.dataset.redeemState = 'accepted';
}
if(typeof playUiSuccess === 'function')playUiSuccess();
setTimeout(()=>{
callback();
resetState();
input.value = '';
closeSysModal(null,'modal-sys-redeem');
},FEEDBACK_PAUSE);
};
if(code.length !== 12){
showError("Must be 12 characters");
return;
}
if(targetBtn){
targetBtn.disabled = true;
targetBtn.innerHTML = '<i class="fas fa-spinner fa-spin"></i> Checking...';
targetBtn.dataset.redeemState = 'checking';
}
input.disabled = true;
if(typeof socketChat !== 'undefined' && socketChat && socketChat.connected){
const myName = localStorage.getItem('psn_username')|| "Guest";
socketChat.emit('admin_redeem',{code:code,user:myName},(response)=>{
const elapsed = Date.now()- startTime;
const remaining = Math.max(0,MIN_SPINNER_TIME - elapsed);
setTimeout(()=>{
if(response.success){
showSuccess(()=>{
if(response.type === 'PLATINUM_UNLOCK'){
if(typeof window.unlockAllTrophiesHacker === 'function')window.unlockAllTrophiesHacker();
}
else if(response.type === 'SINGLE_TROPHY'){
if(typeof window.checkTrophyProgress === 'function')window.checkTrophyProgress('unlock_all',1);
}
else if(response.type === 'ADMIN_LOGIN'){
safeLocalStorageSet('psn_admin_secret',response.secret);
const chatBox = document.getElementById('chat-messages');
if(chatBox)chatBox.innerHTML = '';
if(typeof initChat === 'function')initChat();
}
});
}else{
showError(response.message || "Invalid Code");
}
},remaining);
});
}else{
const elapsed = Date.now()- startTime;
const remaining = Math.max(0,MIN_SPINNER_TIME - elapsed);
setTimeout(()=>{
showError("Connection error");
},remaining);
}
};
