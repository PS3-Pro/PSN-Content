
const PSN_MY_XP_BY_GRADE = {bronze:15,silver:30,gold:90,platinum:300};
function closeDropdownMenu() {
const menu = document.getElementById('profile-dropdown');
const trigger = document.getElementById('user-profile-trigger');
if (menu) menu.classList.remove('show');
if (trigger) trigger.classList.remove('menu-active');
}


const PROFILE_CARD_STYLE_OPTIONS = [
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
const PROFILE_CARD_STYLE_BY_ID = new Map(PROFILE_CARD_STYLE_OPTIONS.map(item => [item.id,item]));
const PROFILE_CARD_STYLE_CLASSES = PROFILE_CARD_STYLE_OPTIONS.map(item => `profile-card-style-${item.id}`);

function getProfileCardStylePreviewMarkup(styleId) {
switch (styleId) {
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

function normalizeProfileCardStyle(style) {
const aliases = {none:'default',original:'default',normal:'default',blue:'neon',purple:'galaxy',violet:'galaxy',xmbglow:'lovely',waveglass:'wave',nightgrid:'nightgrid',grid:'nightgrid',glassrays:'glass'};
let value = String(style || 'default').toLowerCase().replace(/[^a-z0-9_-]/g,'');
value = aliases[value] || value;
return PROFILE_CARD_STYLE_BY_ID.has(value) ? value:'default';
}

function readProfileCardStyleLocalValue(username,fallback = 'default') {
const activeUser = localStorage.getItem('psn_username') || '';
const safeUser = username || activeUser || '';
if (safeUser) {
const scoped = localStorage.getItem(`${safeUser}_${STORAGE_KEY_PROFILE_CARD_STYLE}`) || localStorage.getItem(`${safeUser}_psn_profile_card_theme`) || localStorage.getItem(`${safeUser}_psn_profile_card_style`);
if (scoped) return normalizeProfileCardStyle(scoped);
if (activeUser && safeUser !== activeUser) return normalizeProfileCardStyle(fallback);
}
const globalValue = localStorage.getItem(STORAGE_KEY_PROFILE_CARD_STYLE) || loadState(STORAGE_KEY_PROFILE_CARD_STYLE) || localStorage.getItem('psn_profile_card_theme') || localStorage.getItem('psn_profile_card_style');
return normalizeProfileCardStyle(globalValue || fallback);
}

function writeProfileCardStyleForUser(username,style,updatedAt = 0) {
const safeUser = username || localStorage.getItem('psn_username') || '';
const safeStyle = normalizeProfileCardStyle(style || 'default');
if (!safeUser) return safeStyle;
const storageKey = `${safeUser}_${STORAGE_KEY_PROFILE_CARD_STYLE}`;
const storedStyle = localStorage.getItem(storageKey);
if (storedStyle === null || normalizeProfileCardStyle(storedStyle) !== safeStyle) safeLocalStorageSet(storageKey,safeStyle);
if (updatedAt && typeof setProfileCardStyleUpdatedAtForUser === 'function') setProfileCardStyleUpdatedAtForUser(safeUser,updatedAt);
return safeStyle;
}

function getStoredProfileCardStyle(username,sourceUser = null) {
const safeUser = username || '';
const freshUser = safeUser && typeof window.getFreshPsnUserMeta === 'function' ? window.getFreshPsnUserMeta(safeUser):null;
const candidates = freshUser && freshUser !== sourceUser ? [freshUser,sourceUser]:[sourceUser];
for (const candidate of candidates) {
const sourceSettings = (candidate && candidate.settingsData && typeof candidate.settingsData === 'object') ? candidate.settingsData:{};
const sourceStyle = sourceSettings.profileCardStyle || sourceSettings.profileCardEffect || sourceSettings.profileCardTheme || candidate?.profileCardStyle || candidate?.profileCardEffect || candidate?.profileCardTheme || '';
if (!sourceStyle) continue;
const sourceUpdatedAt = Number(sourceSettings.profileCardStyleUpdatedAt || sourceSettings.profileCardEffectUpdatedAt || sourceSettings.profileCardThemeUpdatedAt || candidate?.profileCardStyleUpdatedAt || candidate?.profileUpdatedAt || 0);
const storedUpdatedAt = typeof getProfileCardStyleUpdatedAtForUser === 'function' ? getProfileCardStyleUpdatedAtForUser(safeUser):0;
if (candidate === freshUser || !storedUpdatedAt || !sourceUpdatedAt || sourceUpdatedAt >= storedUpdatedAt) return writeProfileCardStyleForUser(safeUser,sourceStyle,sourceUpdatedAt);
}
return readProfileCardStyleLocalValue(safeUser,'default');
}


function getProfileCardStyleMeta(style) {
return PROFILE_CARD_STYLE_BY_ID.get(normalizeProfileCardStyle(style)) || PROFILE_CARD_STYLE_OPTIONS[0];
}

function isProfileCardRewardUnlocked(style) {
const meta = getProfileCardStyleMeta(style);
if (!meta || !meta.rewardReq) return true;
return !!(window.userTrophies && window.userTrophies[meta.rewardReq] && window.userTrophies[meta.rewardReq].unlocked);
}

function applyProfileCardStyle(style) {
const modalContent = document.querySelector('#modal-sys-profile .sys-modal-content');
if (!modalContent) return;
const targetClass = `profile-card-style-${normalizeProfileCardStyle(style)}`;
const activeStyleClasses = PROFILE_CARD_STYLE_CLASSES.filter(className => modalContent.classList.contains(className));
if (activeStyleClasses.length === 1 && activeStyleClasses[0] === targetClass) return;
activeStyleClasses.forEach(className => modalContent.classList.remove(className));
modalContent.classList.add(targetClass);
}

function refreshOpenProfileCardStyleForUser(username) {
const profileModal = document.getElementById('modal-sys-profile');
if (!profileModal || (profileModal.style.display !== 'flex' && profileModal.style.display !== 'block')) return;
if (!username || profileModal.dataset.profileUsername !== username) return;
applyProfileCardStyle(getStoredProfileCardStyle(username));
}

function syncProfileCardStyleOptionStates(grid,pendingStyle = '') {
if (!grid) return;
const myName = localStorage.getItem('psn_username') || '';
const current = readProfileCardStyleLocalValue(myName,'default');
const pending = normalizeProfileCardStyle(pendingStyle || window.pendingProfileCardStyleSelection || current);
grid.querySelectorAll(':scope > .profile-card-style-option').forEach(btn => {
const styleId = btn.dataset.style || 'default';
const meta = getProfileCardStyleMeta(styleId);
btn.classList.toggle('active',styleId === pending);
btn.classList.toggle('is-locked',!!(meta?.rewardReq && !window.userTrophies?.[meta.rewardReq]?.unlocked));
});
}

function renderProfileCardStyleOptions() {
const grid = document.getElementById('profile-card-style-grid');
if (!grid) return;
const alreadyBuilt = grid.dataset.profileCardStylesBuilt === '1' && grid.children.length === PROFILE_CARD_STYLE_OPTIONS.length;
if (!alreadyBuilt) {
grid.innerHTML = PROFILE_CARD_STYLE_OPTIONS.map(item => {
const unlocked = !item.rewardReq || !!window.userTrophies?.[item.rewardReq]?.unlocked;
const isReward = !!item.rewardReq;
const premiumIcon = isReward ? '<span class="profile-card-style-premium-star" title="Premium reward"><i class="fas fa-star"></i></span><i class="fas fa-lock reward-preview-lock" aria-hidden="true"></i>':'';
const previewVfx = getProfileCardStylePreviewMarkup(item.id);
return `
					<button type="button" class="profile-card-style-option ${(!unlocked && isReward) ? 'is-locked':''}" data-style="${item.id}" onmouseenter="playUiArrow()" onclick="selectProfileCardStyle('${item.id}')">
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
function prewarmProfileCardStyleOptions() {
const grid = document.getElementById('profile-card-style-grid');
if (!grid || grid.dataset.profileCardStylesBuilt === '1' || profileCardStylePrewarmScheduled) return;
profileCardStylePrewarmScheduled = true;
const run = () => {
profileCardStylePrewarmScheduled = false;
const picker = document.getElementById('modal-sys-profile-card-style');
if (!picker || picker.style.display === 'flex' || picker.style.display === 'block') return;
renderProfileCardStyleOptions();
};
if (window.requestIdleCallback) window.requestIdleCallback(run,{timeout:900});
else setTimeout(run,250);
}

function openProfileCardStyleModal(event) {
if (event) {
event.preventDefault();
event.stopPropagation();
}
const myName = localStorage.getItem('psn_username');
const openedName = document.getElementById('profile-name-val')?.innerText;
if (!myName || openedName !== myName) return;
if (typeof playUiClick === 'function') playUiClick();
const modal = document.getElementById('modal-sys-profile-card-style');
if (!modal) return;
const current = readProfileCardStyleLocalValue(myName,'default');
window.pendingProfileCardStyleSelection = current;
modal.dataset.profileCardOriginal = current;
modal.dataset.profileCardPending = current;
modal.dataset.profileCardConfirmed = 'false';
renderProfileCardStyleOptions();
modal.style.display = 'flex';
requestAnimationFrame(() => requestAnimationFrame(() => modal.classList.add('show')));
}

function resolveSelectableProfileCardStyle(style) {
const safeStyle = normalizeProfileCardStyle(style);
const styleMeta = getProfileCardStyleMeta(safeStyle);
if (!styleMeta || !styleMeta.rewardReq || isProfileCardRewardUnlocked(safeStyle)) return safeStyle;
if (typeof playUiError === 'function') playUiError();
const reward = (window.REWARDS_DATA || []).find(item => item.kind === 'banner' && item.styleId === safeStyle);
if (reward) showLockedRewardToast('Banner Locked',reward.id,'modal-sys-profile-card-style');
return '';
}

let profileBannerClickPressTimer = 0;
function pulseProfileCardStyleOption(style) {
const grid = document.getElementById('profile-card-style-grid');
if (!grid) return;
const previous = grid.querySelector('.profile-banner-click-press');
if (previous) previous.classList.remove('profile-banner-click-press');
const option = grid.querySelector(`.profile-card-style-option[data-style="${style}"]`);
if (!option || option.classList.contains('is-locked')) return;
clearTimeout(profileBannerClickPressTimer);
option.classList.add('profile-banner-click-press');
profileBannerClickPressTimer = setTimeout(() => option.classList.remove('profile-banner-click-press'),110);
}

function selectProfileCardStyle(style) {
const myName = localStorage.getItem('psn_username');
if (!myName) return;
const safeStyle = resolveSelectableProfileCardStyle(style);
if (!safeStyle) return;
pulseProfileCardStyleOption(safeStyle);
window.pendingProfileCardStyleSelection = safeStyle;
const modal = document.getElementById('modal-sys-profile-card-style');
if (modal) modal.dataset.profileCardPending = safeStyle;
const grid = document.getElementById('profile-card-style-grid');
if (grid) syncProfileCardStyleOptionStates(grid,safeStyle);
if (typeof playUiClick === 'function') playUiClick();
}

function cancelProfileCardStyleSelection() {
const modal = document.getElementById('modal-sys-profile-card-style');
const original = modal ? modal.dataset.profileCardOriginal:'';
window.pendingProfileCardStyleSelection = original || '';
}

function confirmProfileCardStyleSelection() {
const modal = document.getElementById('modal-sys-profile-card-style');
const pending = normalizeProfileCardStyle((modal && modal.dataset.profileCardPending) || window.pendingProfileCardStyleSelection || readProfileCardStyleLocalValue(localStorage.getItem('psn_username') || '','default'));
if (modal) modal.dataset.profileCardConfirmed = 'true';
setProfileCardStyle(pending);
closeSysModal(null,'modal-sys-profile-card-style');
}

function setProfileCardStyle(style) {
const myName = localStorage.getItem('psn_username');
if (!myName) return;
const previousStyle = readProfileCardStyleLocalValue(myName,'default');
const safeStyle = resolveSelectableProfileCardStyle(style);
if (!safeStyle) return;
const styleUpdatedAt = (typeof markProfileCardStyleChanged === 'function') ? markProfileCardStyleChanged():Date.now();
writeProfileCardStyleForUser(myName,safeStyle,styleUpdatedAt);
safeLocalStorageSet(STORAGE_KEY_PROFILE_CARD_STYLE,safeStyle);
safeLocalStorageSet(STORAGE_KEY_PROFILE_CARD_STYLE_UPDATED_AT,String(styleUpdatedAt));
saveState(STORAGE_KEY_PROFILE_CARD_STYLE,safeStyle);
applyProfileCardStyle(safeStyle);
const styleGrid = document.getElementById('profile-card-style-grid');
if (styleGrid && styleGrid.dataset.profileCardStylesBuilt === '1') syncProfileCardStyleOptionStates(styleGrid,safeStyle);
if (typeof playUiSuccess === 'function') playUiSuccess();
if (previousStyle !== safeStyle && typeof checkTrophyProgress === 'function') {
checkTrophyProgress('banner_swap',1);
}
if (typeof socketChat !== 'undefined' && socketChat && socketChat.connected) {
const settingsPayload = (typeof getRuntimePluginSettingsPayload === 'function') ? getRuntimePluginSettingsPayload():{};
settingsPayload.profileCardStyle = safeStyle;
settingsPayload.profileCardEffect = safeStyle;
settingsPayload.profileCardStyleUpdatedAt = styleUpdatedAt;
socketChat.emit('update_profile',{settingsData:settingsPayload});
}
if (typeof broadcastProfileUpdate === 'function') broadcastProfileUpdate();
}

window.normalizeProfileCardStyle = normalizeProfileCardStyle;
window.applyProfileCardStyle = applyProfileCardStyle;
window.getStoredProfileCardStyle = getStoredProfileCardStyle;
window.writeProfileCardStyleForUser = writeProfileCardStyleForUser;
window.openProfileCardStyleModal = openProfileCardStyleModal;
window.selectProfileCardStyle = selectProfileCardStyle;
window.confirmProfileCardStyleSelection = confirmProfileCardStyleSelection;
window.setProfileCardStyle = setProfileCardStyle;

function closeSysModal(event,modalId,options = {}) {
if(modalId==='modal-support-donation') {closeSupportDonationModal();return;}
const modal = document.getElementById(modalId);
if (!modal) return;
const clickedClose = event && event.target && event.target.closest && event.target.closest('.sys-modal-close');
if (event && !clickedClose) return;

let deferredProfileOrigin = null;

if (modalId === 'modal-sys-profile' && modal.classList.contains('psn-profile-avatar-motion-closing') && options.skipProfileAvatarMotion !== true) return;
if (
modalId === 'modal-sys-profile' &&
options.skipProfileAvatarMotion !== true &&
typeof window.canRunPsnProfileAvatarMotionClose === 'function' &&
window.canRunPsnProfileAvatarMotionClose(modal) &&
typeof window.runPsnProfileAvatarMotionClose === 'function'
) {
if (options.silent !== true && typeof playUiBack === 'function') playUiBack();
window.runPsnProfileAvatarMotionClose(modal).catch(() => false).then(() => {
closeSysModal(null,modalId,{...options,silent:true,skipProfileAvatarMotion:true});
});
return;
}

if (modalId === 'modal-sys-profile') {
if (options.skipProfileAvatarMotion === true) modal.style.display = 'none';
if (typeof stopProfilePlayTimeTicker === 'function') stopProfilePlayTimeTicker();

const profileOrigin = modal.__psnProfileAvatarOrigin;
const deferOriginRelease = !!(
options.skipProfileAvatarMotion !== true &&
profileOrigin?.sourceElement?.isConnected
);
if (deferOriginRelease) deferredProfileOrigin = profileOrigin;

if (typeof window.cancelPsnProfileAvatarMotion === 'function') {
window.cancelPsnProfileAvatarMotion({
keepOrigin:deferOriginRelease,
keepSourceHidden:deferOriginRelease
});
}
modal.classList.remove('psn-profile-avatar-motion-opening','psn-profile-avatar-motion-closing','psn-profile-avatar-motion-settled');
if (!deferOriginRelease) modal.__psnProfileAvatarOrigin = null;
}

if (typeof cropperInstance !== 'undefined' && cropperInstance) {cropperInstance.destroy();cropperInstance = null;}
if (typeof activeEditorCanvas !== 'undefined' && activeEditorCanvas) {activeEditorCanvas.dispose();activeEditorCanvas = null;}

if (modalId === 'modal-sys-crop') {
if (typeof window.releasePsnMediaEditorResources === 'function') window.releasePsnMediaEditorResources();
if (typeof unlockMediaEditorModalSize === 'function') unlockMediaEditorModalSize();
if (typeof unlockMediaEditorCropPreviewSlot === 'function') unlockMediaEditorCropPreviewSlot();
if (!window.__mediaEditorConfirming) window.__mediaEditorReplacePendingIndex = null;
window.__mediaEditorTarget = 'chat';
}
if (modalId === 'modal-sys-theme' && modal.dataset.themeConfirmed !== 'true' && typeof revertThemePreview === 'function') {
revertThemePreview();
}
if (modalId === 'modal-sys-profile-card-style' && modal.dataset.profileCardConfirmed !== 'true' && typeof cancelProfileCardStyleSelection === 'function') {
cancelProfileCardStyleSelection();
}
if (modalId === 'modal-sys-list') {
const listBody = document.getElementById('list-modal-body');
if (typeof window.clearProfileListRequestTimeout === 'function') window.clearProfileListRequestTimeout();
else {
if (window.__activeProfileListRequest?.timeoutId) clearTimeout(window.__activeProfileListRequest.timeoutId);
window.__activeProfileListRequest = null;
}
if (listBody && typeof window.cancelProfileListResize === 'function') window.cancelProfileListResize(listBody);
if (listBody && typeof window.cleanupProfileListBatchPaging === 'function') window.cleanupProfileListBatchPaging(listBody);
else if (listBody && listBody.__profileListBatchScrollHandler) {
listBody.removeEventListener('scroll',listBody.__profileListBatchScrollHandler);
listBody.__profileListBatchScrollHandler = null;
}
window.__gamePlayersModalState = null;
delete modal.dataset.gamePlayers;
delete modal.dataset.gamePlayersToken;
}

if (options.silent !== true && typeof playUiBack === 'function') playUiBack();

modal.style.opacity = '';
modal.classList.remove('show');

const modalCloseDelay =
(modalId === 'modal-sys-profile' && options.skipProfileAvatarMotion === true)
? 0
:300;

setTimeout(() => {
if (modal.classList.contains('show')) return;
modal.style.display = 'none';

if (modalId === 'modal-sys-profile' && deferredProfileOrigin) {
if (deferredProfileOrigin.sourceElement?.isConnected) {
deferredProfileOrigin.sourceElement.style.visibility = deferredProfileOrigin.sourceVisibility || '';
}
if (modal.__psnProfileAvatarOrigin === deferredProfileOrigin) modal.__psnProfileAvatarOrigin = null;
deferredProfileOrigin = null;
}

if (modalId === 'modal-sys-list') {
const listBody = document.getElementById('list-modal-body');
if (listBody) listBody.innerHTML = '';
window.__lastProfileListRender = null;
requestAnimationFrame(() => {
if (typeof window.reconcilePsnModalMotionOrigins === 'function') {
window.reconcilePsnModalMotionOrigins();
}
});
}
if (modalId === 'modal-sys-theme') {
delete modal.dataset.themeOriginal;
delete modal.dataset.themePending;
delete modal.dataset.themeConfirmed;
}
if (modalId === 'modal-sys-profile-card-style') {
delete modal.dataset.profileCardOriginal;
delete modal.dataset.profileCardPending;
delete modal.dataset.profileCardConfirmed;
}

if (modalId === 'modal-sys-profile' && modal.dataset.returnToOnline === "true") {
modal.dataset.returnToOnline = "false";
const onlineModal = document.getElementById('modal-sys-online');
if (onlineModal) {
onlineModal.style.opacity = '';
onlineModal.style.pointerEvents = '';
}
}
if (modalId === 'modal-sys-profile' && modal.dataset.returnToGamePlayers === "true") {
modal.dataset.returnToGamePlayers = "false";
if (typeof window.restoreGamePlayersModalAfterProfile === 'function') window.restoreGamePlayersModalAfterProfile();
}
if (modalId === 'modal-sys-profile' && typeof window.resumeDirectNewMessagePickerAfterProfile === 'function') {
window.resumeDirectNewMessagePickerAfterProfile();
}
if (modalId === 'modal-sys-profile' && typeof window.resumeDirectGroupPickerAfterProfile === 'function') window.resumeDirectGroupPickerAfterProfile();
},modalCloseDelay);
}

function openProfileModal(targetUser = null,seedMeta = null) {
const profileMotionUsername = targetUser ? decodeURIComponent(targetUser):(localStorage.getItem('psn_username') || "Guest");
const profileModal = document.getElementById('modal-sys-profile');
const profileAlreadyOpenSameUser = !!(
profileModal &&
profileModal.classList.contains('show') &&
profileModal.style.display !== 'none' &&
String(profileModal.dataset.profileUsername || '').trim().toLowerCase() === String(profileMotionUsername || '').trim().toLowerCase()
);
const preserveOwnedProfileOrigin = !!(profileAlreadyOpenSameUser && profileModal.__psnProfileAvatarOrigin);
const profileAvatarMotion = consumePsnProfileAvatarMotion(profileMotionUsername);
if (typeof window.cancelPsnProfileAvatarMotion === 'function') {
window.cancelPsnProfileAvatarMotion({
keepOrigin:preserveOwnedProfileOrigin,
keepSourceHidden:preserveOwnedProfileOrigin
});
}
closeDropdownMenu();
if (typeof stopProfilePlayTimeTicker === 'function') stopProfilePlayTimeTicker();
if (typeof window.closeMobileSidebarIfOpen === 'function') window.closeMobileSidebarIfOpen();

const onlineModal = document.getElementById('modal-sys-online');
if (profileModal) {
profileModal.classList.remove('psn-profile-avatar-motion-opening');
if (!profileAlreadyOpenSameUser) profileModal.classList.remove('psn-profile-avatar-motion-settled');
}

if (onlineModal && (onlineModal.style.display === 'flex' || onlineModal.style.display === 'block') && onlineModal.style.opacity !== '0') {
if (profileModal) profileModal.dataset.returnToOnline = "true";
onlineModal.style.opacity = '0';
onlineModal.style.pointerEvents = 'none';
onlineModal.style.transition = 'opacity 0.2s ease';
}

const myName = localStorage.getItem('psn_username') || "Guest";
const username = profileMotionUsername;
if (profileModal) profileModal.dataset.profileUsername = username;
const isMe = (username === myName);
if (!isMe && targetUser) {
if (window.__trophiesHydrated === true && typeof window.checkTrophyProgress === 'function') {
window.checkTrophyProgress('profile_view_first',1);
} else {
window.__pendingOtherProfileVisitTrophy = true;
}
}
const profileCardStyleBtn = document.getElementById('profile-card-style-btn');
if (profileCardStyleBtn) profileCardStyleBtn.classList.toggle('is-visible',isMe);

const networkUser = window.__currentOnlineUserByName instanceof Map
? (window.__currentOnlineUserByName.get(username) || null)
:(typeof window.getPsnNamedPoolUser === 'function' ? window.getPsnNamedPoolUser('online',typeof currentOnlineList !== 'undefined' ? currentOnlineList:[],username):(typeof currentOnlineList !== 'undefined' ? currentOnlineList.find(u => (u.name || u) === username):null));
let adminUser = null;
if (window.__adminAllUsersIndexByName instanceof Map && Array.isArray(window.adminAllUsers) && window.__adminAllUsersIndexSource === window.adminAllUsers) {
const adminIndex = window.__adminAllUsersIndexByName.get(username.toLowerCase());
if (adminIndex !== undefined) adminUser = window.adminAllUsers[adminIndex] || null;
} else if (typeof window.getPsnNamedPoolUser === 'function') adminUser = window.getPsnNamedPoolUser('admin',window.adminAllUsers,username);
const searchUser = typeof window.getPsnNamedPoolUser === 'function' ? window.getPsnNamedPoolUser('search',window.globalSearchResults,username):(window.globalSearchResults ? window.globalSearchResults.find(u => (u.name || u) === username):null);
const friendUser = typeof window.getPsnNamedPoolUser === 'function' ? window.getPsnNamedPoolUser('friends',window.friendsList,username):(Array.isArray(window.friendsList) ? window.friendsList.find(u => (u.name || u) === username):null);
const sharedFreshMeta = !isMe && seedMeta && typeof seedMeta === 'object' ? seedMeta:(!isMe && typeof window.getFreshPsnUserMeta === 'function' ? window.getFreshPsnUserMeta(username):null);
if (!isMe && typeof socketChat !== 'undefined' && socketChat && socketChat.connected) {
const now = Date.now();
const profileLookupKey = String(username || '').toLowerCase();
let lookupEntry = window.__freshPsnUserMetaByName instanceof Map ? window.__freshPsnUserMetaByName.get(profileLookupKey):null;
const profileLookupAt = Number(lookupEntry && lookupEntry.profileLookupAt) || 0;
if (!profileLookupAt || now - profileLookupAt > 5000) {
lookupEntry = lookupEntry && typeof lookupEntry === 'object' ? lookupEntry:{user:null,freshAt:0,syncedSignature:''};
lookupEntry.profileLookupAt = now;
touchPsnUserMetaCacheEntry(profileLookupKey,lookupEntry);
socketChat.emit('search_users',{query:username,targetName:username,purpose:'profile'});
}
}
const profileMeta = {...(friendUser || {}),...(adminUser || {}),...(searchUser || {}),...(networkUser || {}),...(sharedFreshMeta || {})};
if (networkUser && Object.prototype.hasOwnProperty.call(networkUser,'ps3Status')) profileMeta.ps3Status = networkUser.ps3Status || null;
const hasFreshProfileMeta = !!(sharedFreshMeta || networkUser || adminUser || searchUser);
if (!isMe && hasFreshProfileMeta && typeof window.syncPsnUserMeta === 'function') {
window.syncPsnUserMeta({name:username,...profileMeta},{skipDomAvatarUpdate:true,deferAdminInvalidation:true});
}
const cachedLastSeen = Number(localStorage.getItem(`${username}_psn_lastSeen`)) || 0;
const sourceLastSeen = Number(profileMeta.lastSeen || profileMeta.last_seen || 0);
if (cachedLastSeen > sourceLastSeen) profileMeta.lastSeen = cachedLastSeen;
const roleSource = profileMeta;
if (typeof applyProfileCardStyle === 'function') applyProfileCardStyle(getStoredProfileCardStyle(username,roleSource));
const profileRole = typeof window.getPsnUserRole === 'function' ? window.getPsnUserRole(username,roleSource):(roleSource.isAdmin ? 'admin':'user');
const isTargetAdmin = (networkUser && networkUser.isAdmin === true) || profileRole === 'admin' || (localStorage.getItem(`${username}_psn_isAdmin`) === 'true');
const isTargetBanned = typeof window.isPsnUserBanned === 'function' ? window.isPsnUserBanned(username,roleSource):((roleSource && roleSource.isBanned === true) || profileRole === 'banned' || (localStorage.getItem(`${username}_psn_isBanned`) === 'true'));
const adminTagHtml = typeof window.buildPsnRoleBadge === 'function' ? window.buildPsnRoleBadge(username,roleSource,'profile'):(isTargetAdmin ? ` <span style="color:#ff4444; font-size:12px; font-weight:bold; font-style: italic; text-shadow: 0 0 8px rgba(255, 68, 68, 0.4); margin-left: 5px;">(Admin)</span>`:'');
const avatarUrl = (typeof getResolvedUserAvatar === 'function')
? getResolvedUserAvatar(username,profileMeta.avatar || '',{preferredAvatarIsFresh:!!sharedFreshMeta})
:(profileMeta.avatar || localStorage.getItem(`${username}_psn_avatar`) || (isMe ? AVAILABLE_AVATARS[0]:"https://raw.githubusercontent.com/PS3-Pro/PSN-Content/main/resources/interface/modern/images/avatars/default.png"));
const joinedDate = profileMeta.joined || localStorage.getItem(`${username}_psn_joined`) || (isMe ? (localStorage.getItem(`${myName}_joined_date`) || "2026"):"---");

const profileFriendList = Array.isArray(window.friendsList) ? window.friendsList:[];
const profileFriendMap = typeof window.getPsnNamedPoolMap === 'function' ? window.getPsnNamedPoolMap('friends',profileFriendList):null;
const isFriend = profileFriendMap instanceof Map ? profileFriendMap.has(username):profileFriendList.some(f => f && f.name === username);
let friendIconHtml = '';
let messageIconHtml = '';
if (!isMe) {
messageIconHtml = `<button class="btn-profile-friend btn-profile-message" title="Private Chat" aria-label="Private Chat with ${username}" onclick="event.stopPropagation(); if(typeof playUiClick === 'function') playUiClick(); window.openProfileDirectMessage(decodeURIComponent('${encodeURIComponent(username)}'));"><i class="fas fa-comment-dots"></i></button>`;
const friendMutationPending = window.__friendMutationsInFlight instanceof Set && window.__friendMutationsInFlight.has(getFriendMutationKey(myName,username));
friendIconHtml = `<button class="btn-profile-friend ${isFriend ? 'is-friend':'not-friend'}" ${friendMutationPending ? 'disabled':''} title="${friendMutationPending ? 'Updating friendship...':(isFriend ? 'Remove Friend':'Add Friend')}" aria-label="${friendMutationPending ? 'Updating friendship...':(isFriend ? 'Remove Friend':'Add Friend')}" onclick="event.stopPropagation(); window.toggleFriend('${username}', '${avatarUrl}', null, { desiredFriendState: this.classList.contains('not-friend') });"><i class="fas ${friendMutationPending ? 'fa-spinner fa-spin':(isFriend ? 'fa-user-minus':'fa-user-plus')}"></i></button>`;
}
const profileHeaderActionsHtml = (messageIconHtml || friendIconHtml) ? `<span class="profile-header-actions">${messageIconHtml}${friendIconHtml}</span>`:'';

document.getElementById('card-username').innerHTML = `<span id="profile-name-val" data-no-translate="true" translate="no">${username}</span>${adminTagHtml}${profileHeaderActionsHtml}`;
const profileAvatarImg = document.getElementById('card-avatar');
if (profileAvatarImg) {profileAvatarImg.src = avatarUrl;profileAvatarImg.dataset.user = username;}

const avatarContainer = document.getElementById('profile-avatar-container');
if (avatarContainer) {
if (isMe) {
avatarContainer.classList.add('can-edit');
avatarContainer.onmouseenter = () => {if (typeof playUiArrow === 'function') playUiArrow();};
avatarContainer.onclick = () => {
if (typeof playUiClick === 'function') playUiClick();
openAvatarModal();
};
} else {
avatarContainer.classList.remove('can-edit');
avatarContainer.onclick = null;
}
}

const cardJoined = document.getElementById('card-joined');
cardJoined.innerText = `Joined: ${joinedDate}`;
renderProfileCountry(username,roleSource,isMe);

let playingElem = document.getElementById('card-playing');
if (!playingElem) {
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
if (statusContainer && playingElem.parentElement !== statusContainer) statusContainer.appendChild(playingElem);

let isUserOnline = false;
if (statusIcon) {statusIcon.className = "fas fa-circle";statusIcon.style.display = "none";}

if (isMe) {
const sCont = document.getElementById('sidebar-status-container');
const sText = document.getElementById('sidebar-status-text');
statusText.innerText = sText ? "Status: " + sText.innerText:(typeof socketChat !== 'undefined' && socketChat.connected ? "Status: Online":"Status: Offline");
statusContainer.style.color = sCont ? sCont.style.color:(typeof socketChat !== 'undefined' && socketChat.connected ? "#4caf50":"#8b96a8");

isUserOnline = (statusText.innerText.includes("Online") || statusText.innerText.includes("Connecting"));


} else if (networkUser) {
if (networkUser.online) {
statusText.innerText = "Status: Online";
statusContainer.style.color = "#4caf50";
isUserOnline = true;
} else {
const offlineLastSeen = Math.max(Number(networkUser.lastSeen || networkUser.last_seen || 0),Number(profileMeta.lastSeen || profileMeta.last_seen || 0),Number(window.__presenceLastSeenByUser && window.__presenceLastSeenByUser[username] || 0),Number(localStorage.getItem(`${username}_psn_lastSeen`)) || 0);
const timeAgo = offlineLastSeen && typeof formatLastSeen === 'function' ? formatLastSeen(offlineLastSeen):'';
statusText.innerText = timeAgo ? `Last seen: ${timeAgo}`:"Status: Offline";
statusContainer.style.color = "#8b96a8";
isUserOnline = false;
}
} else {
const offlineLastSeen = Math.max(Number(profileMeta.lastSeen || profileMeta.last_seen || 0),Number(window.__presenceLastSeenByUser && window.__presenceLastSeenByUser[username] || 0),Number(localStorage.getItem(`${username}_psn_lastSeen`)) || 0);
const timeAgo = offlineLastSeen && typeof formatLastSeen === 'function' ? formatLastSeen(offlineLastSeen):'';
statusText.innerText = timeAgo ? `Last seen: ${timeAgo}`:"Status: Offline";
statusContainer.style.color = "#8b96a8";
isUserOnline = false;
}

if (isTargetBanned) {
statusText.innerText = isUserOnline ? "Status: Banned • Online":"Status: Banned";
statusContainer.style.color = "#ff7777";
if (statusIcon) {statusIcon.className = "fas fa-ban";statusIcon.style.display = "inline-block";}
}

const profilePresenceDot = document.getElementById('profile-avatar-presence');
if (profilePresenceDot) {
const profileConnecting = isMe && /Connecting/i.test(statusText.innerText || '');
profilePresenceDot.classList.toggle('online',isUserOnline && !profileConnecting);
profilePresenceDot.classList.toggle('connecting',profileConnecting);
profilePresenceDot.setAttribute('data-user',username);
}
if (!isTargetBanned && statusIcon) statusIcon.style.display = 'none';

let finalBorderColor = isMe ? "#4caf50":statusContainer.style.color;

const ps3 = isMe ? window.myCurrentPS3Status:((networkUser && networkUser.ps3Status) || profileMeta.ps3Status || null);
finalBorderColor = renderProfilePs3Status({name:username,online:isUserOnline,ps3Status:ps3},isMe,finalBorderColor) || finalBorderColor;

let playerLevel = 1;
const trophySummary = isMe ? {}:null;
if (isMe) {
const totalXp = calculateMyXp(trophySummary);
playerLevel = Math.floor(totalXp / 100) + 1;
} else {
const cachedLevel = Number(localStorage.getItem(`${username}_psn_level`)) || 0;
playerLevel = Math.max(Number(profileMeta.level) || 0,cachedLevel,1);
}
document.getElementById('card-level').innerText = playerLevel;

const readProfileCount = (key,storageKey) => {
const hasDirect = !!(profileMeta && Object.prototype.hasOwnProperty.call(profileMeta,key));
const direct = hasDirect ? Number(profileMeta[key]):NaN;
if (Number.isFinite(direct) && direct >= 0) return direct;
const storedRaw = localStorage.getItem(`${username}_psn_${storageKey}`);
const stored = storedRaw === null ? NaN:Number(storedRaw);
return Number.isFinite(stored) && stored >= 0 ? stored:0;
};
const countDownloads = isMe ? (window.downloadHistory?.length || 0):readProfileCount('downloads','downloads');
const countWishlist = isMe ? (window.wishlist?.length || 0):readProfileCount('wishlist','wishlist');
const countFavs = isMe ? (typeof favoritesLibrary !== 'undefined' ? favoritesLibrary.length:0):readProfileCount('favorites','favs');
const countTrophies = isMe ? trophySummary.count:readProfileCount('trophies','trophies');
const countLibrary = isMe ? (typeof lastScannedGames !== 'undefined' ? lastScannedGames.length:0):readProfileCount('library','library');

const setProfileStatCount = (id,value) => {
const el = document.getElementById(id);
if (!el) return;
if (typeof window.setLiveCountText === 'function') window.setLiveCountText(el,String(value),value,`profile:${username}`);
else el.innerText = String(value);
};
setProfileStatCount('card-downloads',countDownloads);
setProfileStatCount('card-wishlist',countWishlist);
setProfileStatCount('card-favs',countFavs);
setProfileStatCount('card-trophies',countTrophies);
setProfileStatCount('card-library',countLibrary);

if (profileModal) {
const profileAvatarDestination = document.getElementById('card-avatar');
let profileAvatarLandingRect = null;
const canRunAvatarMotion = !!(
profileAvatarMotion?.snapshot &&
profileAvatarDestination &&
typeof window.runPsnProfileAvatarMotion === 'function' &&
!isPsnSharedMotionReduced()
);

if (canRunAvatarMotion) {
profileModal.classList.add('psn-profile-avatar-motion-opening');
profileAvatarDestination.__psnProfileMotionOriginalOpacity = profileAvatarDestination.style.opacity || '';
profileAvatarDestination.style.opacity = '0';
}
profileModal.style.display = 'flex';
if (canRunAvatarMotion) {
const panel = profileModal.querySelector(':scope > .sys-modal-content');
if (panel) {
const originalTransform = panel.style.getPropertyValue('transform');
const originalPriority = panel.style.getPropertyPriority('transform');
panel.style.setProperty('transform','none','important');
const finalRect = profileAvatarDestination.getBoundingClientRect();
profileAvatarLandingRect = {
left:finalRect.left,top:finalRect.top,
width:finalRect.width,height:finalRect.height
};
if (originalTransform) panel.style.setProperty('transform',originalTransform,originalPriority);
else panel.style.removeProperty('transform');
}
}

requestAnimationFrame(() => {
profileModal.classList.add('show');
if (!profileAlreadyOpenSameUser) window.psnRevealAccentText(profileModal.querySelector('#profile-name-val'));
if (typeof window.updateOpenProfileSpamProtection === 'function') window.updateOpenProfileSpamProtection(username);
if (isMe) prewarmProfileCardStyleOptions();

if (canRunAvatarMotion) {
if (profileModal.classList.contains('show') && profileModal.dataset.profileUsername === username) {
const finalAvatar = document.getElementById('card-avatar');
if (finalAvatar) window.runPsnProfileAvatarMotion(profileAvatarMotion,profileModal,finalAvatar,profileAvatarLandingRect);
}
}

setTimeout(() => {
const modalContent = document.querySelector('#modal-sys-profile .modal-content');
if (modalContent) modalContent.scrollTop = 0;
},50);
});
}
}

window.tempAvatarSelection = null;

function getAvatarSelectionOptions() {
const displayAvatars = AVAILABLE_AVATARS.map(url => ({url,isReward:false,isLocked:false,rewardId:''}));
if (window.REWARDS_DATA) {
const seenUrls = new Set(AVAILABLE_AVATARS);
for (const reward of window.REWARDS_DATA) {
if (!reward || (reward.kind || 'avatar') !== 'avatar' || !reward.img || seenUrls.has(reward.img)) continue;
seenUrls.add(reward.img);
const isUnlocked = !!(window.userTrophies && window.userTrophies[reward.req] && window.userTrophies[reward.req].unlocked);
displayAvatars.push({url:reward.img,isReward:true,isLocked:!isUnlocked,rewardId:reward.id});
}
}
return displayAvatars;
}

function syncAvatarSelectionGrid(grid,current,selectionOnly = false) {
if (!grid) return;
const options = selectionOnly
? grid.querySelectorAll(':scope > .avatar-option.selected, :scope > .avatar-option[data-avatar-url="' + CSS.escape(current) + '"]')
:grid.children;
for (const option of options) {
if (!option.classList || !option.classList.contains('avatar-option')) continue;
const locked = option.classList.contains('locked');
const selected = option.dataset.avatarUrl === current && !locked;
if (option.classList.contains('selected') !== selected) option.classList.toggle('selected',selected);
if (locked) continue;
const image = option.querySelector('img');
if (image) {
const nextOpacity = selected ? '1':'0.6';
if (image.style.opacity !== nextOpacity) image.style.opacity = nextOpacity;
}
}
}

function ensureAvatarSelectionGrid(grid,options) {
if (!grid) return;
const signature = options.map(item => `${item.url}|${item.isReward ? 1:0}|${item.isLocked ? 1:0}|${item.rewardId || ''}`).join('\n');
if (grid.dataset.avatarOptionsReady === '1' && grid.__avatarOptionsSignature === signature &&
grid.querySelectorAll(':scope > .avatar-option').length === options.length) return;
grid.innerHTML = '';
const fragment = document.createDocumentFragment();
options.forEach(avatarObj => {
const div = document.createElement('div');
div.className = `avatar-option${avatarObj.isLocked ? ' locked':''}`;
div.dataset.avatarUrl = avatarObj.url;
div.style.overflow = 'visible';
div.style.position = 'relative';
div.onmouseenter = () => {if (typeof playUiHover === 'function') playUiArrow();};
const starIcon = avatarObj.isReward ? '<div style="position:absolute;bottom:-2px;left:-2px;color:#ffcc00;font-size:14px;filter:drop-shadow(0 0 3px rgba(0,0,0,0.9));z-index:10;pointer-events:none;"><i class="fas fa-star"></i></div>':'';
if (avatarObj.isLocked) {
div.innerHTML = `<img src="${avatarObj.url}" loading="lazy" decoding="async"><i class="fas fa-lock reward-preview-lock" aria-hidden="true"></i>${starIcon}`;
div.onclick = () => {
if (typeof playUiError === 'function') playUiError();
showLockedRewardToast('Avatar Locked',avatarObj.rewardId,'modal-sys-avatar');
};
} else {
div.innerHTML = `<img src="${avatarObj.url}" loading="lazy" decoding="async" style="width:100%;height:100%;object-fit:cover;opacity:.6;transition:.2s;border-radius:50%;">${starIcon}`;
div.onclick = () => {
if (typeof playUiClick === 'function') playUiClick();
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

window.openAvatarModal = function() {
const grid = document.getElementById('avatar-selection-grid');
const myName = localStorage.getItem('psn_username');
const current = window.tempAvatarSelection || localStorage.getItem(`${myName}_psn_avatar`) || AVAILABLE_AVATARS[0];
const displayAvatars = getAvatarSelectionOptions();
ensureAvatarSelectionGrid(grid,displayAvatars);
syncAvatarSelectionGrid(grid,current);

const modal = document.getElementById('modal-sys-avatar');
const pickerScroll = modal ? modal.querySelector('.avatar-picker-scroll'):null;
if (pickerScroll) pickerScroll.scrollTop = 0;
const avatarOptions = grid ? Array.from(grid.querySelectorAll('.avatar-option')):[];
avatarOptions.forEach(option => {
option.classList.remove('avatar-picker-reveal');
option.style.removeProperty('--profile-picker-delay');
});
modal.style.display = 'flex';
if (pickerScroll) {
const viewportRect = pickerScroll.getBoundingClientRect();
const visibleOptions = avatarOptions.filter(option => {
const rect = option.getBoundingClientRect();
return rect.bottom > viewportRect.top && rect.top < viewportRect.bottom && rect.right > viewportRect.left && rect.left < viewportRect.right;
});
visibleOptions.forEach((option,revealIndex) => {
option.classList.add('avatar-picker-reveal');
option.style.setProperty('--profile-picker-delay',`${(0.13 + (revealIndex * 0.05)).toFixed(2)}s`);
});
}
requestAnimationFrame(() => modal.classList.add('show'));
};

window.confirmAvatarSelection = function() {
if (window.tempAvatarSelection) {
playUiSuccess();
updateMyAvatar(window.tempAvatarSelection);
window.tempAvatarSelection = null;
}
closeSysModal(null,'modal-sys-avatar');
};

window.updateMyAvatar = function(newUrl) {
const myName = localStorage.getItem('psn_username');
if (!myName) return;

safeLocalStorageSet(`${myName}_psn_avatar`,newUrl);
saveState('psn_avatar',newUrl);

const sidebarAvatar = document.querySelector('.user-profile .user-avatar');
if (sidebarAvatar) sidebarAvatar.style.backgroundImage = `url('${newUrl}')`;
const cardAvatar = document.getElementById('card-avatar');
if (cardAvatar) cardAvatar.src = newUrl;

document.querySelectorAll(`.chat-avatar-status[data-user="${myName}"]`).forEach(img => {
img.src = newUrl;
});

if (window.REWARDS_DATA && window.REWARDS_DATA.some(r => r && (r.kind || 'avatar') === 'avatar' && r.img === newUrl)) {
if (typeof checkTrophyProgress === 'function') {
checkTrophyProgress('avatar_premium',1);
}
}

if (typeof broadcastProfileUpdate === 'function') broadcastProfileUpdate();
};

function calculateMyXp(summary = null) {
let totalXp = 0,count = 0;
const trophies = window.userTrophies;
if (trophies) {
for (const id of Object.keys(trophies)) {
if (!trophies[id]?.unlocked) continue;
count++;
const definition = TROPHY_DATA[id];
if (definition) totalXp += PSN_MY_XP_BY_GRADE[definition.type] || 0;
}
}
if (summary) summary.count = count;
return totalXp;
}

window.updateGlobalOnlineStatus = function(state) {
window.globalOnlineState = state || 'offline';
if (psnOfflineModeActive) {
if (state === 'connecting' && psnOfflineModeReconnectCycleActive) setPsnOfflineModeBadgeState('reconnecting');
else if (state === 'offline' || (state === 'connecting' && !psnOfflineModeReconnectCycleActive)) setPsnOfflineModeBadgeState('offline');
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
const isMyProfileOpen = document.getElementById('profile-name-val')?.innerText === myName;

let config = {
text:"Offline",
color:"#8b96a8",
icon:"fas fa-circle",
borderColor:"#8b96a8"
};

if (state === 'online') {
config.text = "Online";
config.color = "#4caf50";
config.icon = "fas fa-circle";
config.borderColor = "#4caf50";

if (window.myCurrentPS3Status) {
if (window.myCurrentPS3Status.status === 'playing') {
config.borderColor = "var(--ps-blue)";
} else if (window.myCurrentPS3Status.status === 'idle') {
config.borderColor = "#ffa500";
}
}
} else if (state === 'connecting') {
config.text = "Connecting...";
config.color = "orange";
config.icon = "fas fa-circle-notch fa-spin";
config.borderColor = "orange";
}

if (sText && sText.innerText !== config.text) sText.innerText = config.text;
if (sCont && sCont.dataset.globalStatusColor !== config.color) {sCont.dataset.globalStatusColor = config.color;sCont.style.color = config.color;}

if (sidebarPresenceDot) {
const nextPresenceState = state === 'online' ? 'online':(state === 'connecting' ? 'connecting':'offline');
if (sidebarPresenceDot.dataset.presenceState !== nextPresenceState) {
sidebarPresenceDot.dataset.presenceState = nextPresenceState;
sidebarPresenceDot.classList.toggle('online',state === 'online');
sidebarPresenceDot.classList.toggle('connecting',state === 'connecting');
}
if (myName && sidebarPresenceDot.getAttribute('data-user') !== myName) sidebarPresenceDot.setAttribute('data-user',myName);
}

if (sidebarAvatar && sidebarAvatar.dataset.globalStatusBorder !== config.borderColor) {
sidebarAvatar.dataset.globalStatusBorder = config.borderColor;
sidebarAvatar.style.border = `2px solid ${config.borderColor}`;
if (sidebarAvatar.style.boxSizing !== "border-box") sidebarAvatar.style.boxSizing = "border-box";
}

if (gIcon) {
const isPs3Active = !!(window.myCurrentPS3Status && (window.myCurrentPS3Status.status === 'playing' || window.myCurrentPS3Status.status === 'idle'));
const nextGlobalPresenceState = isPs3Active ? 'active':'inactive';
if (gIcon.dataset.globalPresenceState !== nextGlobalPresenceState) {
gIcon.dataset.globalPresenceState = nextGlobalPresenceState;
gIcon.classList.toggle('status-pulsing-soft',isPs3Active);
const nextColor = isPs3Active ? "#4caf50":"#ff4444";
gIcon.dataset.ps3StatusColor = nextColor;
gIcon.style.color = nextColor;
}
}

if (isMyProfileOpen && mText) {
const nextProfileStatusText = `Status: ${config.text}`;
if (mText.innerText !== nextProfileStatusText) mText.innerText = nextProfileStatusText;
if (mCont && mCont.dataset.globalStatusColor !== config.color) {mCont.dataset.globalStatusColor = config.color;mCont.style.color = config.color;}

if (mIcon) {
if (mIcon.className !== 'fas fa-circle') mIcon.className = 'fas fa-circle';
if (mIcon.style.display !== "none") mIcon.style.display = "none";
}
if (mPresenceDot) {
mPresenceDot.classList.toggle('online',state === 'online');
mPresenceDot.classList.toggle('connecting',state === 'connecting');
if (myName && mPresenceDot.getAttribute('data-user') !== myName) mPresenceDot.setAttribute('data-user',myName);
}

const cardAvatar = document.getElementById('card-avatar');
if (cardAvatar && cardAvatar.dataset.globalStatusBorder !== config.borderColor) {
cardAvatar.dataset.globalStatusBorder = config.borderColor;
cardAvatar.style.borderColor = config.borderColor;
}

const playingElem = document.getElementById('card-playing');
if (playingElem) {
const ps3 = window.myCurrentPS3Status;
if (state === 'online' && ps3 && (ps3.status === 'playing' || ps3.status === 'idle')) {
const activity = getPsnPresenceActivity({online:true,ps3Status:ps3},true);
const next = activity.kind === 'playing' ? 'Status: 🎮 Playing':'Status: ' + activity.text;
if (mText.innerText !== next) mText.innerText = next;
if (mCont) mCont.style.color = activity.color;
}
if (state === 'online' && ps3 && (ps3.status === 'playing' || ps3.status === 'idle')) {
if (playingElem.style.display !== 'flex') playingElem.style.display = 'flex';
if (ps3.status === 'playing') {
if (playingElem.dataset.profilePlayingColor !== 'blue') {playingElem.dataset.profilePlayingColor = 'blue';playingElem.style.color = "var(--ps-blue)";}
if (playingElem.style.fontWeight !== "bold") playingElem.style.fontWeight = "bold";
const nextPlayingHtml = buildProfilePlayingMarkup(ps3,true);
if (playingElem.innerHTML !== nextPlayingHtml) {playingElem.innerHTML = nextPlayingHtml;startProfilePlayTimeTicker();}
} else {
if (playingElem.style.display !== 'none') playingElem.style.display = 'none';
}
} else if (playingElem.style.display !== 'none') {
playingElem.style.display = 'none';
}
}
}
};

function openThemeModal() {
closeDropdownMenu();

const username = localStorage.getItem('psn_username');
const currentColor = getSelectableThemeColor(localStorage.getItem(`${username}_psn_theme_color`) || localStorage.getItem('psn_theme_color'));
refreshRgbThemeRewardOption();

const modal = document.getElementById('modal-sys-theme');
if (!modal) return;
modal.dataset.themeOriginal = currentColor;
modal.dataset.themePending = currentColor;
modal.dataset.themeConfirmed = 'false';
modal.style.display = 'flex';

document.querySelectorAll('.theme-btn').forEach(btn => {
const btnColor = (btn.getAttribute('data-color') || '').toLowerCase();
const shouldBeActive = btnColor === currentColor;
if (btn.classList.contains('active') !== shouldBeActive) btn.classList.toggle('active',shouldBeActive);
});

requestAnimationFrame(() => requestAnimationFrame(() => modal.classList.add('show')));
}

window.searchGameFromProfileList = function(realId,targetUser,listType,bgView,returnToOnline,category = '',contentId = '') {
const body = document.getElementById('list-modal-body');
const savedScroll = body ? body.scrollTop:0;

const safeCategory = category || '';
const returnPath = `profilelist|${targetUser}|${listType}|${bgView}|${returnToOnline}|${savedScroll}`;

if (typeof searchGameOnSite === 'function') {
searchGameOnSite(realId,returnPath,safeCategory,null,contentId);
}
};

function profileListHasContent(body) {
if (!body) return false;
if (body.firstElementChild) return true;
for (let node = body.firstChild;node;node = node.nextSibling) {
if (node.nodeType !== 3 || node.nodeValue) return true;
}
return false;
}

window.restoreExistingProfileListModal = function(targetUser,listType,savedScroll) {
const modal = document.getElementById('modal-sys-list');
const body = document.getElementById('list-modal-body');
if (!modal || !body) return false;
if (String(modal.dataset.profileTarget || '') !== String(targetUser || '')) return false;
if (String(modal.dataset.profileListType || '') !== String(listType || '')) return false;
if (!profileListHasContent(body) || body.querySelector('.profile-ps-list-loader')) return false;

window.cancelProfileListResize(body);
modal.dataset.profileListReady = '1';

const targetScroll = Math.max(0,Number(savedScroll) || 0);
const previousBehavior = body.style.scrollBehavior;
body.style.scrollBehavior = 'auto';
body.scrollTop = targetScroll;

modal.classList.remove('show');
modal.classList.add('profile-list-restoring');
modal.style.display = 'flex';
void modal.offsetWidth;

requestAnimationFrame(() => {
body.scrollTop = targetScroll;
requestAnimationFrame(() => {
modal.classList.add('show');
body.scrollTop = targetScroll;
body.style.scrollBehavior = previousBehavior || 'smooth';
if (typeof body.__profileListBatchKick === 'function') body.__profileListBatchKick();
else if (typeof body.__profileListBatchScrollHandler === 'function') body.__profileListBatchScrollHandler();
});
});
return true;
};


window.getPlayerListMeta = function(listType) {
const metas = {
wishlist:{title:'Wishlist',label:'WISHLIST',icon:'fa-heart',desc:'Content this player saved to install or check later.'},
downloads:{title:'Downloads',label:'DOWNLOADS',icon:'fa-download',desc:'Download history saved by this player.'},
favs:{title:'Favorites',label:'FAVORITES',icon:'fa-star',desc:'Favorite items marked by this player.'},
library:{title:'Library',label:'LIBRARY',icon:'fa-gamepad',desc:'Games detected in this player library.'},
trophies:{title:'Trophies',label:'TROPHIES',icon:'fa-trophy',desc:'Trophy progress shared by this player.'}
};
return metas[listType] || {title:'Collection',label:'COLLECTION',icon:'fa-list',desc:'Shared player collection.'};
};

window.escapePlayerListText = function(value) {
return String(value == null ? '':value).replace(/[&<>'"]/g,function(ch) {
return ({'&':'&amp;','<':'&lt;','>':'&gt;',"'":'&#39;','"':'&quot;'})[ch];
});
};

window.getPlayerListTitleHtml = function(targetUser,listMeta,itemCount) {
const safeUser = window.escapePlayerListText(targetUser || 'Player');
const safeTitle = window.escapePlayerListText((listMeta && listMeta.title) || 'Collection');
const safeIcon = window.escapePlayerListText((listMeta && listMeta.icon) || 'fa-list');
const encodedOwner = encodeURIComponent(String(targetUser || 'Player'));
let html = `<i class="fas ${safeIcon}"></i><span class="profile-list-modal-title-text profile-list-possessive-title" data-interface-owner-name="${encodedOwner}">${safeUser}'s ${safeTitle}</span>`;
if (itemCount !== undefined && itemCount !== null) {
const count = Number(itemCount || 0);
const itemWord = count === 1 ? 'item':'items';
html += `<span class="profile-list-modal-count">${count} ${itemWord}</span>`;
}
return html;
};


window.getProfilePsListLoaderHtml = function(safeTargetUser,listMeta,layoutClass) {
return `
			<div class="profile-ps-list-loader ${layoutClass}" role="status" aria-live="polite" aria-label="Loading ${safeTargetUser}'s ${listMeta.title}">
				${getProfilePsListSymbolsHtml()}
				<div class="profile-ps-list-title">Loading</div>
			</div>`;
};

window.restartProfilePsListLoader = function() {
const loader = document.querySelector('#list-modal-body .profile-ps-list-loader');
if (!loader) return;
loader.classList.remove('is-running');
void loader.offsetWidth;
requestAnimationFrame(() => {
const currentLoader = document.querySelector('#list-modal-body .profile-ps-list-loader');
if (currentLoader) currentLoader.classList.add('is-running');
});
};

window.__profileListResizeGeneration = 0;
window.__profileListResizeAnimation = null;

window.cancelProfileListResize = function(body) {
const animation = window.__profileListResizeAnimation;
if (animation) {
try {animation.cancel();} catch (e) {}
window.__profileListResizeAnimation = null;
}
if (!body) return;
if (body.__profileListLiveResizeAnimation) {
try {body.__profileListLiveResizeAnimation.cancel();} catch (e) {}
body.__profileListLiveResizeAnimation = null;
}
body.classList.remove('profile-list-resizing');
body.style.height = '';
};

window.animateProfileListLiveUpdate = function(body,update) {
if (typeof update !== 'function') return false;
const modal = document.getElementById('modal-sys-list');
const visible = !!(body && modal && modal.classList.contains('show') && modal.style.display !== 'none');
const reduceMotion = !!(window.matchMedia && window.matchMedia('(prefers-reduced-motion: reduce)').matches);
const canAnimate = visible && typeof body.animate === 'function' && !reduceMotion && !body.querySelector('.profile-ps-list-loader');
const startHeight = canAnimate ? body.getBoundingClientRect().height:0;
const wasScrolled = canAnimate && (body.scrollTop > 1 || (!body.__profileListLiveResizeAnimation && body.scrollHeight > body.clientHeight + 2));
if (body && body.__profileListLiveResizeAnimation) {
try {body.__profileListLiveResizeAnimation.cancel();} catch (e) {}
body.__profileListLiveResizeAnimation = null;
}
const result = update();
if (!canAnimate || !body.isConnected || !modal.classList.contains('show') || wasScrolled || body.scrollTop > 1) return result;
const endHeight = body.getBoundingClientRect().height;
if (!startHeight || !endHeight || Math.abs(endHeight - startHeight) < 2 || body.scrollHeight > body.clientHeight + 2) return result;
const animation = body.animate(
[{height:`${startHeight}px`},{height:`${endHeight}px`}],
{duration:280,easing:'cubic-bezier(.22,.8,.24,1)'}
);
body.__profileListLiveResizeAnimation = animation;
animation.finished.then(() => {
if (body.__profileListLiveResizeAnimation === animation) body.__profileListLiveResizeAnimation = null;
}).catch(() => {});
return result;
};

window.measureProfileListVisualHeight = function(body,html) {
const modalContent = body && body.parentElement;
if (!body || !modalContent) return 0;

const bodyStyle = window.getComputedStyle(body);
const bodyRect = body.getBoundingClientRect();
const maxHeight = parseFloat(bodyStyle.maxHeight);
const probe = document.createElement('div');
probe.className = 'sys-modal-body';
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
if (typeof html === 'string') probe.innerHTML = html;
else probe.appendChild(html.cloneNode(true));
probe.querySelectorAll('img').forEach(img => {
img.removeAttribute('src');
img.removeAttribute('srcset');
img.removeAttribute('onload');
img.removeAttribute('onerror');
});
modalContent.appendChild(probe);
const naturalHeight = probe.scrollHeight;
probe.remove();

if (!Number.isFinite(maxHeight) || maxHeight <= 0) return naturalHeight;
return Math.min(naturalHeight,maxHeight);
};

window.swapProfileListLoaderToContent = function(body,html,targetUser,listType,onCommit) {
const modal = document.getElementById('modal-sys-list');
if (!body || !modal) return;

const generation = String(modal.dataset.profileListGeneration || '');
const expectedTarget = String(targetUser || '');
const expectedType = String(listType || '');
const hasLoader = !!body.querySelector('.profile-ps-list-loader');

const isCurrent = function() {
return String(modal.dataset.profileListGeneration || '') === generation
&& String(modal.dataset.profileTarget || '') === expectedTarget
&& String(modal.dataset.profileListType || '') === expectedType;
};

const commit = function() {
if (!isCurrent()) return;
window.cancelProfileListResize(body);
if (typeof html === 'string') body.innerHTML = html;
else body.replaceChildren(html);
if (typeof onCommit === 'function') onCommit();
};

if (!hasLoader || typeof body.animate !== 'function' || window.matchMedia('(prefers-reduced-motion: reduce)').matches) {
commit();
return;
}

const waitForVisibleModal = function() {
if (!isCurrent()) return;
if (modal.style.display === 'none') return;
if (modal.dataset.profileListReady !== '1') {
requestAnimationFrame(waitForVisibleModal);
return;
}

const startHeight = body.getBoundingClientRect().height;
const targetHeight = window.measureProfileListVisualHeight(body,html);
if (!startHeight || !targetHeight || Math.abs(targetHeight - startHeight) < 1) {
commit();
return;
}

body.classList.add('profile-list-resizing');
body.style.height = `${startHeight}px`;

requestAnimationFrame(() => {
requestAnimationFrame(() => {
if (!isCurrent()) {
window.cancelProfileListResize(body);
return;
}

const animation = body.animate(
[{height:`${startHeight}px`},{height:`${targetHeight}px`}],
{duration:280,easing:'cubic-bezier(.22,.8,.24,1)',fill:'forwards'}
);
window.__profileListResizeAnimation = animation;

animation.finished.then(() => {
if (!isCurrent()) {
window.cancelProfileListResize(body);
return;
}
body.style.height = `${targetHeight}px`;
try {animation.cancel();} catch (e) {}
window.__profileListResizeAnimation = null;
if (typeof html === 'string') body.innerHTML = html;
else body.replaceChildren(html);
body.classList.remove('profile-list-resizing');
body.style.height = '';
if (typeof onCommit === 'function') onCommit();
}).catch(() => {});
});
});
};

requestAnimationFrame(waitForVisibleModal);
};


window.__activeProfileListRequest = null;

window.sendProfileListRequest = function(targetUser,listType,requestId) {
if (!socketChat || !socketChat.connected) return false;
const payload = {targetName:targetUser,type:listType,requestId};
if (listType === 'trophies') {
socketChat.emit('request_user_data',payload,response => {
if (response && typeof window.handlePlayerListResponse === 'function') window.handlePlayerListResponse(response);
});
} else socketChat.emit('request_user_data',payload);
return true;
};

window.armTrophyListRecovery = function(active) {
if (!active || active.listType !== 'trophies') return;
active.retryId = setTimeout(() => {
if (window.__activeProfileListRequest !== active || !socketChat || !socketChat.connected) return;
const modal = document.getElementById('modal-sys-list');
if (!modal || modal.style.display === 'none' || modal.dataset.profileTarget !== active.targetUser || modal.dataset.profileListType !== active.listType) return;
active.requestId = `plist-retry-${Date.now()}-${Math.random().toString(36).slice(2,8)}`;
window.sendProfileListRequest(active.targetUser,active.listType,active.requestId);
},5500);
};

window.revalidateOpenProfileListAfterSocketConnect = function() {
const modal = document.getElementById('modal-sys-list');
if (!modal || modal.style.display === 'none') return;
const name = String(modal.dataset.profileTarget || '');
const type = String(modal.dataset.profileListType || '');
if (!name || !['trophies','wishlist','downloads','library','favs','favorites'].includes(type) ||
name === String(localStorage.getItem('psn_username') || '')) return;
const active = window.__activeProfileListRequest;
if (active && active.targetUser === name && active.listType === type) {
if (active.retryId) {clearTimeout(active.retryId);active.retryId = null;}
active.requestId = `plist-reconnect-${Date.now()}-${Math.random().toString(36).slice(2,8)}`;
window.sendProfileListRequest(name,type,active.requestId);
} else {
window.requestLiveProfileListRefresh?.(name,type,true);
}
};
window.installProfileListReconnectListener = function(socket) {
if (!socket || typeof socket.on !== 'function' || socket.__psnProfileListReconnectInstalled) return;
socket.__psnProfileListReconnectInstalled = true;
socket.on('connect',window.revalidateOpenProfileListAfterSocketConnect);
};
if (typeof socketChat !== 'undefined' && socketChat) window.installProfileListReconnectListener(socketChat);

window.requestLiveProfileListRefresh = function(targetUser,listType,supersede = false) {
const modal = document.getElementById('modal-sys-list');
if (!modal || modal.style.display === 'none' ||
modal.dataset.profileTarget !== targetUser || modal.dataset.profileListType !== listType ||
!socketChat || !socketChat.connected) return false;
const active = window.__activeProfileListRequest;
if (!supersede && active && active.targetUser === targetUser && active.listType === listType) {
active.refreshAfterResponse = true;
return true;
}
if (active && active.timeoutId) clearTimeout(active.timeoutId);
if (active && active.retryId) clearTimeout(active.retryId);
const requestId = `plist-live-${Date.now()}-${Math.random().toString(36).slice(2,8)}`;
const activeRequest = {
requestId,targetUser,listType,
timeoutId:setTimeout(() => {
if (window.__activeProfileListRequest === activeRequest) window.__activeProfileListRequest = null;
},listType === 'trophies' ? 17000:12000)
};
window.__activeProfileListRequest = activeRequest;
window.armTrophyListRecovery(activeRequest);
window.sendProfileListRequest(targetUser,listType,requestId);
return true;
};

window.clearProfileListRequestTimeout = function(requestId) {
const active = window.__activeProfileListRequest;
if (!active) return;
if (requestId && active.requestId !== requestId) return;
if (active.timeoutId) clearTimeout(active.timeoutId);
if (active.retryId) clearTimeout(active.retryId);
window.__activeProfileListRequest = null;
};

window.showProfileListFetchError = function(targetUser,listType,message) {
const body = document.getElementById('list-modal-body');
const titleEl = document.getElementById('list-modal-title');
const listMeta = window.getPlayerListMeta(listType);
if (titleEl) titleEl.innerHTML = window.getPlayerListTitleHtml(targetUser,listMeta);
if (body) {
body.innerHTML = `<div style="text-align:center; padding:40px; color:#ffb3b3; font-size:13px;"><i class="fas fa-triangle-exclamation" style="display:block; font-size:24px; margin-bottom:10px; color:#ff4444;"></i>${window.escapePlayerListText(message || 'Could not load this list from the server cache.')}</div>`;
}
};

window.handlePlayerListResponse = function(data = {}) {
const active = window.__activeProfileListRequest;
const responseTarget = String(data.targetName || '');
const responseType = String(data.type || '');
const responseRequestId = data.requestId || null;
const modal = document.getElementById('modal-sys-list');
const modalCurrentTarget = modal ? String(modal.dataset.profileTarget || ''):'';
const modalCurrentType = modal ? String(modal.dataset.profileListType || ''):'';
const modalIsOpen = !!(modal && modal.style.display !== 'none' && (modal.classList.contains('show') || modal.style.display === 'flex' || modal.style.display === 'block'));
if (responseRequestId && (!active || active.requestId !== responseRequestId)) return;
if (!modalIsOpen || modalCurrentTarget !== responseTarget || modalCurrentType !== responseType) return;
if (active && !responseRequestId && (active.targetUser !== responseTarget || active.listType !== responseType)) return;
if (active?.invalidated) return;
const refreshAfterResponse = !!active?.refreshAfterResponse;
if (active) window.clearProfileListRequestTimeout(active.requestId);

if (data.error) {
window.showProfileListFetchError(responseTarget,responseType,data.error);
return;
}

if (responseType === 'downloads' && Array.isArray(data.rawData) && window.__profileListNormalizedDownloadSources) {
window.__profileListNormalizedDownloadSources.add(data.rawData);
}
if (typeof renderFetchedList === 'function') renderFetchedList(responseTarget,responseType,data.rawData);
if (refreshAfterResponse) {
setTimeout(() => {
if (typeof window.requestLiveProfileListRefresh === 'function') window.requestLiveProfileListRefresh(responseTarget,responseType);
},0);
}
};

window.openPlayerList = function(listType) {
const freshListModal = document.getElementById('modal-sys-list');
if (freshListModal) freshListModal.classList.remove('profile-list-restoring');
if (typeof playUiClick === 'function') playUiClick();
if (typeof window.closeMobileSidebarIfOpen === 'function') window.closeMobileSidebarIfOpen();

const nameSpan = document.getElementById('profile-name-val');
const targetUser = nameSpan ? nameSpan.innerText:document.getElementById('card-username').innerText;
const myName = localStorage.getItem('psn_username') || "Guest";
const isMe = (targetUser === myName);

const modal = document.getElementById('modal-sys-list');
const body = document.getElementById('list-modal-body');
const titleEl = document.getElementById('list-modal-title');
if (modal) {
modal.style.opacity = '';
modal.style.pointerEvents = '';
}

const previousRequest = window.__activeProfileListRequest;
const reusePendingRequest = !isMe && socketChat?.connected && previousRequest &&
previousRequest.targetUser === targetUser && previousRequest.listType === listType;
if (!reusePendingRequest) {
if (previousRequest?.timeoutId) clearTimeout(previousRequest.timeoutId);
if (previousRequest?.retryId) clearTimeout(previousRequest.retryId);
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
if (typeof window.restartProfilePsListLoader === 'function') window.restartProfilePsListLoader();
setTimeout(() => {
if (modal.dataset.profileListGeneration !== profileListGeneration) return;
modal.classList.add('show');
const modalContent = modal.querySelector('.sys-modal-content');
if (!modalContent) {
modal.dataset.profileListReady = '1';
return;
}

let ready = false;
const markReady = function() {
if (ready) return;
ready = true;
modalContent.removeEventListener('transitionend',handleModalReady);
if (modal.dataset.profileListGeneration === profileListGeneration && modal.classList.contains('show')) {
modal.dataset.profileListReady = '1';
}
};
const handleModalReady = function(event) {
if (event.target === modalContent && event.propertyName === 'transform') markReady();
};
modalContent.addEventListener('transitionend',handleModalReady);
setTimeout(markReady,340);
},10);

if (isMe) {
let myData = null;
if (listType === 'wishlist') myData = window.wishlist || [];
if (listType === 'downloads') myData = window.downloadHistory || [];
if (listType === 'favs') myData = window.favoritesLibrary || [];
if (listType === 'library') myData = typeof lastScannedGames !== 'undefined' ? lastScannedGames:[];
if (listType === 'trophies') myData = window.userTrophies || {};

renderFetchedList(targetUser,listType,myData);
} else {
const cachedDataStr = localStorage.getItem(`${targetUser}_psn_${listType}_data`);
let cachedData = null;
try {cachedData = cachedDataStr ? JSON.parse(cachedDataStr):null;} catch(e) {cachedData = null;}

if (cachedData && (Array.isArray(cachedData) ? cachedData.length > 0:Object.keys(cachedData).length > 0)) {
renderFetchedList(targetUser,listType,cachedData);
if (socketChat?.connected) window.requestLiveProfileListRefresh?.(targetUser,listType,true);
}
else {
if (socketChat && socketChat.connected) {
if (reusePendingRequest) return;
const requestId = `plist-${Date.now()}-${Math.random().toString(36).slice(2,8)}`;
if (window.__activeProfileListRequest && window.__activeProfileListRequest.timeoutId) clearTimeout(window.__activeProfileListRequest.timeoutId);
const activeRequest = {
requestId,
targetUser,
listType,
timeoutId:setTimeout(() => {
if (window.__activeProfileListRequest !== activeRequest) return;
window.__activeProfileListRequest = null;
window.showProfileListFetchError(targetUser,listType,'This list took too long to load from the server cache. Try opening it again.');
},listType === 'trophies' ? 17000:12000)
};
window.__activeProfileListRequest = activeRequest;
window.armTrophyListRecovery(activeRequest);
console.log(`[Social] Fetching ${listType} data from the server...`);
window.sendProfileListRequest(targetUser,listType,requestId);
} else {
body.innerHTML = `<div style="text-align:center; padding:40px; color: #ff4444;">Offline: Cannot fetch remote data.</div>`;
}
}
}
};


window.normalizeProfileListGroupingType = function(listType) {
const normalized = String(listType || '').trim().toLowerCase();
return normalized === 'favorites' ? 'favs':normalized;
};

window.getOwnProfileListDataForComparison = function(listType) {
const normalized = window.normalizeProfileListGroupingType(listType);
if (normalized === 'wishlist') return Array.isArray(window.wishlist) ? window.wishlist:[];
if (normalized === 'downloads') {
return Array.isArray(window.downloadHistory) ? window.downloadHistory:[];
}
if (normalized === 'favs') return Array.isArray(window.favoritesLibrary) ? window.favoritesLibrary:[];
if (normalized === 'library') {
if (typeof lastScannedGames !== 'undefined' && Array.isArray(lastScannedGames)) return lastScannedGames;
return Array.isArray(window.lastScannedGames) ? window.lastScannedGames:[];
}
return [];
};

window.getComparableProfileListItemKey = function(item,listType) {
const normalizedType = window.normalizeProfileListGroupingType(listType);
if (!item || typeof item !== 'object') return '';

if (normalizedType === 'library') {
const titleId = typeof getLibraryGameTitleId === 'function' ? String(getLibraryGameTitleId(item) || '').trim().toUpperCase():String(item.titleId || item.id || '').trim().toUpperCase();
if (titleId) return `lib:${titleId}`;
const path = typeof normalizeLibraryGamePath === 'function' ? normalizeLibraryGamePath(item.path):String(item.path || '').trim().toUpperCase();
if (path) return `path:${path}`;
const title = typeof normalizeLibraryIdentityText === 'function'
? normalizeLibraryIdentityText(item.title || item.name)
:String(item.title || item.name || '').trim().toLowerCase().replace(/[^a-z0-9]/g,'');
return title ? `name:${title}`:'';
}

const rawCategory = (typeof window.getProfileListItemCategory === 'function')
? window.getProfileListItemCategory(item,item.category || item.rawCategory || 'games')
:(item.category || item.rawCategory || 'games');
const category = (typeof window.normalizeContentCategoryKey === 'function')
? window.normalizeContentCategoryKey(rawCategory,'games')
:String(rawCategory || 'games').trim().toLowerCase();
const contentId = String(item.contentId || item.contentID || '').trim().toUpperCase();
if (contentId) return `content:${category}|${contentId}`;
const titleCandidates = [item.titleId,item.titleID,item.titleid,item.id]
.map(value => String(value || '').trim().toUpperCase())
.filter(value => value && /[A-Z]/.test(value) && value.length >= 4);
if (titleCandidates.length) return `title:${category}|${titleCandidates[0]}`;
const rawName = String(item.cleanName || item.name || item.title || item.rawName || '').trim();
const normalizedName = typeof window.normalizePsnStoreLookupName === 'function'
? window.normalizePsnStoreLookupName(rawName)
:rawName.toLowerCase().replace(/[^a-z0-9]/g,'');
return normalizedName ? `name:${category}|${normalizedName}`:'';
};

window.getProfileSharedGroupOtherLabel = function(listType) {
const normalized = window.normalizeProfileListGroupingType(listType);
if (normalized === 'library') return 'Other Games';
if (normalized === 'downloads') return 'Other Downloads';
if (normalized === 'wishlist') return 'Other Wishlist Items';
if (normalized === 'favs') return 'Other Favorites';
return 'Everything Else';
};

window.getProfileListGroupDividerHtml = function(group = {}) {
const tone = group.tone === 'shared' ? 'shared':'other';
const icon = tone === 'shared' ? 'fa-link':'fa-layer-group';
const label = window.escapePlayerListText ? window.escapePlayerListText(group.label || ''):String(group.label || '');
const count = Math.max(0,Number(group.count) || 0).toLocaleString('en-US');
return `<div class="profile-list-group-divider is-${tone}"><span class="profile-list-group-divider-main"><i class="fas ${icon}"></i><span class="profile-list-group-divider-label">${label}</span></span><span class="profile-list-group-divider-pill">${count}</span></div>`;
};

window.decorateRemoteProfileListWithSharedGroups = function(targetUser,listType,dataArray) {
const normalized = window.normalizeProfileListGroupingType(listType);
const source = Array.isArray(dataArray) ? dataArray:[];
const currentUser = localStorage.getItem('psn_username') || 'Guest';
if (!source.length || !targetUser || targetUser === currentUser) return {items:source,sharedCount:0,otherCount:source.length};
if (!['library','wishlist','downloads','favs'].includes(normalized)) return {items:source,sharedCount:0,otherCount:source.length};

const ownKeys = window.getProfileListOwnComparableKeySet(normalized);
if (!ownKeys.size) return {items:source,sharedCount:0,otherCount:source.length};

const shared = [];
const other = [];
source.forEach(item => {
const key = window.getCachedComparableProfileListItemKey(item,normalized);
(key && ownKeys.has(key) ? shared:other).push(item);
});

if (!shared.length) return {items:source,sharedCount:0,otherCount:other.length};

const grouped = [];
grouped.push({__profileListGroupDivider:true,tone:'shared',label:'In Common',count:shared.length});
grouped.push(...shared);
if (other.length) {
grouped.push({__profileListGroupDivider:true,tone:'other',label:window.getProfileSharedGroupOtherLabel(normalized),count:other.length});
grouped.push(...other);
}
return {items:grouped,sharedCount:shared.length,otherCount:other.length};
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

window.getProfileListObjectId = function(value) {
if (!value || (typeof value !== 'object' && typeof value !== 'function')) return 'primitive';
let id = window.__profileListObjectIds.get(value);
if (!id) {
id = ++window.__profileListObjectIdSeq;
window.__profileListObjectIds.set(value,id);
}
return String(id);
};

window.getProfileListRenderToken = function(targetUser,listType,rawData) {
const normalized = window.normalizeProfileListGroupingType(listType);
if (normalized === 'trophies') return {token:'',reliable:false};
const currentUser = localStorage.getItem('psn_username') || 'Guest';
const length = Array.isArray(rawData) ? rawData.length:(rawData && typeof rawData === 'object' ? Object.keys(rawData).length:0);
const refId = window.getProfileListObjectId(rawData);
if (targetUser === currentUser) {
const timestampType = normalized === 'favs' ? 'favorites':normalized;
if (['downloads','wishlist','favorites','library'].includes(timestampType)) {
const stampKey = `${targetUser}_${getProfileListTimestampStorageKey(timestampType)}`;
const stamp = normalizeProfileListTimestamp(localStorage.getItem(stampKey));
if (stamp) {
const structuralRevision = timestampType === 'library'
? Number(window.__libraryDataRevision || 0)
:(timestampType === 'favorites' ? Number(window.__favoritesDataRevision || 0):0);
return {token:`self:${timestampType}:${stamp}:${structuralRevision}:${length}:${refId}`,reliable:true};
}
}
return {token:'',reliable:false};
}
if (rawData && typeof rawData === 'object') return {token:`remote:${normalized}:${length}:${refId}`,reliable:true};
return {token:'',reliable:false};
};

window.getProfileListItemQuickFingerprint = function(item,listType) {
if (!item || typeof item !== 'object') return String(item == null ? '':item);
const normalized = window.normalizeProfileListGroupingType(listType);
if (item.__profileListGroupDivider === true) return `group|${item.tone || ''}|${item.label || ''}|${Number(item.count) || 0}`;
if (normalized === 'trophies') {
return [
item.id,item.title,item.desc,item.type,item.unlocked ? 1:0,item.unlockDate,item.unlockAt,
item.hidden ? 1:0,item.rarity,item.rarityPercent
].join('\x1f');
}
return [
item.titleId,item.titleID,item.titleid,item.id,
item.contentId,item.contentID,item.cleanName,item.name,item.title,item.rawName,
item.category,item.rawCategory,item.cTag,item.console,item.region,
item.path,item.cover,item.noBingCover ? 1:0,
item.date,item.addedAt,item.lastPlayed,item.lastPlayedAt,item.lastDownloadedAt,item.downloadCount,
item.sentToPs3 ? 1:0,item.sizeText,item.size,item.sizeBytes
].join('\x1f');
};

window.getCachedComparableProfileListItemKey = function(item,listType) {
if (!item || typeof item !== 'object') return '';
const normalized = window.normalizeProfileListGroupingType(listType);
const fingerprint = window.getProfileListItemQuickFingerprint(item,normalized);
let byType = window.__profileListComparableKeyCache.get(item);
if (!byType) {
byType = Object.create(null);
window.__profileListComparableKeyCache.set(item,byType);
}
const cached = byType[normalized];
if (cached && cached.fingerprint === fingerprint) return cached.key;
const key = window.getComparableProfileListItemKey(item,normalized);
byType[normalized] = {fingerprint,key};
return key;
};

window.getProfileListRowHtmlCache = function(ownerKey) {
const caches = window.__profileListRowHtmlCaches;
let cache = caches.get(ownerKey);
if (!cache) {
cache = new Map();
caches.set(ownerKey,cache);
} else {
caches.delete(ownerKey);
caches.set(ownerKey,cache);
}
while (caches.size > 4) {
const oldest = caches.keys().next().value;
if (oldest === undefined) break;
caches.delete(oldest);
}
return cache;
};

window.getProfileListOwnComparisonToken = function(listType,data) {
const normalized = window.normalizeProfileListGroupingType(listType);
const currentUser = localStorage.getItem('psn_username') || 'Guest';
const timestampType = normalized === 'favs' ? 'favorites':normalized;
const length = Array.isArray(data) ? data.length:0;
let stamp = 0;
if (['downloads','wishlist','favorites','library'].includes(timestampType)) {
stamp = normalizeProfileListTimestamp(localStorage.getItem(`${currentUser}_${getProfileListTimestampStorageKey(timestampType)}`));
}
const structuralRevision = timestampType === 'library'
? Number(window.__libraryDataRevision || 0)
:(timestampType === 'favorites' ? Number(window.__favoritesDataRevision || 0):0);
return `${timestampType}:${stamp}:${structuralRevision}:${length}:${window.getProfileListObjectId(data)}`;
};

window.getProfileListOwnComparableKeySet = function(listType) {
const normalized = window.normalizeProfileListGroupingType(listType);
const ownData = window.getOwnProfileListDataForComparison(normalized);
const token = window.getProfileListOwnComparisonToken(normalized,ownData);
const cached = window.__profileListSharedOwnKeyCache.get(normalized);
if (cached && cached.token === token) return cached.keys;
const keys = new Set();
for (let i = 0;i < ownData.length;i++) {
const key = window.getCachedComparableProfileListItemKey(ownData[i],normalized);
if (key) keys.add(key);
}
window.__profileListSharedOwnKeyCache.set(normalized,{token,keys});
return keys;
};

window.getPreparedProfileDownloadsForRender = function(targetUser,rawData,isMe) {
const source = Array.isArray(rawData) ? rawData:[];
if (isMe || window.__profileListNormalizedDownloadSources.has(source)) return source;
const cached = window.__profileListNormalizedDownloadCache.get(source);
if (cached) return cached;
const normalized = (typeof normalizeDownloadHistoryRecords === 'function')
? normalizeDownloadHistoryRecords(source).history
:source;
if (normalized && typeof normalized === 'object') window.__profileListNormalizedDownloadSources.add(normalized);
window.__profileListNormalizedDownloadCache.set(source,normalized);
return normalized;
};

window.getProfileListDownloadStableSignature = function(item) {
const raw = [
item && item.titleId,item && item.titleID,item && item.titleid,item && item.id,
item && item.contentId,item && item.contentID,item && item.cleanName,item && item.name,
item && item.title,item && item.rawName,item && item.category,item && item.rawCategory,
item && item.cTag,item && item.console,item && item.region,item && item.path,
item && item.cover,item && item.noBingCover ? 1:0,
item && item.sentToPs3 ? 1:0,item && item.sizeText,item && item.size,item && item.sizeBytes
].join('\x1f');
let hash = 2166136261;
for (let i = 0;i < raw.length;i++) {
hash ^= raw.charCodeAt(i);
hash = Math.imul(hash,16777619);
}
return (hash >>> 0).toString(36);
};

window.getProfileListDomSignature = function(value,quickFingerprint = '') {
const cacheable = !!(value && typeof value === 'object');
const fingerprint = String(quickFingerprint || '');
if (cacheable && fingerprint) {
const cached = window.__profileListDomSignatureCache.get(value);
if (cached && cached.fingerprint === fingerprint) return cached.signature;
}
let raw = '';
try {
raw = JSON.stringify(value == null ? null:value);
} catch (e) {
raw = String(value == null ? '':value);
}
let hash = 2166136261;
for (let i = 0;i < raw.length;i++) {
hash ^= raw.charCodeAt(i);
hash = Math.imul(hash,16777619);
}
const signature = (hash >>> 0).toString(36);
if (cacheable && fingerprint) window.__profileListDomSignatureCache.set(value,{fingerprint,signature});
return signature;
};

window.reconcileProfileListHtml = function(body,html,options = {}) {
if (!body || body.querySelector('.profile-ps-list-loader')) return false;
const liveOwner = `${String(options.targetUser || '')}:${String(options.listType || '')}`;
const staging = document.createElement('div');
staging.innerHTML = String(html || '');
const desiredNodes = Array.from(staging.children);
const existingNodes = Array.from(body.children);
if (!desiredNodes.length || desiredNodes.some(node => !node.dataset.profileListKey) || existingNodes.some(node => !node.dataset.profileListKey)) return false;

const existingByKey = new Map();
existingNodes.forEach(node => existingByKey.set(node.dataset.profileListKey,node));
const desiredKeys = new Set(desiredNodes.map(node => node.dataset.profileListKey));
const savedScrollTop = body.scrollTop;
let cursor = body.firstElementChild;

desiredNodes.forEach(desiredNode => {
const key = desiredNode.dataset.profileListKey;
let node = existingByKey.get(key) || null;
if (node && node.matches('.profile-list-group-divider') && desiredNode.matches('.profile-list-group-divider')) {
node.className = desiredNode.className;
const currentLabel = node.querySelector('.profile-list-group-divider-label');
const desiredLabel = desiredNode.querySelector('.profile-list-group-divider-label');
if (currentLabel && desiredLabel) currentLabel.textContent = desiredLabel.textContent;
const currentIcon = node.querySelector('.profile-list-group-divider-main i');
const desiredIcon = desiredNode.querySelector('.profile-list-group-divider-main i');
if (currentIcon && desiredIcon) currentIcon.className = desiredIcon.className;
const currentPill = node.querySelector('.profile-list-group-divider-pill');
const desiredPill = desiredNode.querySelector('.profile-list-group-divider-pill');
if (currentPill && desiredPill) {
const previous = Math.max(0,Number(String(currentPill.textContent || '').replace(/[^0-9]/g,'')) || 0);
const next = Math.max(0,Number(String(desiredPill.textContent || '').replace(/[^0-9]/g,'')) || 0);
const context = `profile-group:${liveOwner}:${key}`;
if (currentPill.dataset.liveCountInitialized !== '1') {
currentPill.dataset.liveCountValue = String(previous);
currentPill.dataset.liveCountOwner = context;
currentPill.dataset.liveCountInitialized = '1';
}
if (typeof window.setLiveCountText === 'function') window.setLiveCountText(currentPill,desiredPill.textContent,next,context);
else currentPill.textContent = desiredPill.textContent;
}
node.dataset.profileListSignature = desiredNode.dataset.profileListSignature || '';
} else if (node && node.classList.contains('download-item') && desiredNode.classList.contains('download-item')
&& node.dataset.profileListStableSignature && node.dataset.profileListStableSignature === desiredNode.dataset.profileListStableSignature
&& node.dataset.profileListSignature !== desiredNode.dataset.profileListSignature) {
const currentDate = node.querySelector('.dl-date');
const desiredDate = desiredNode.querySelector('.dl-date');
if (currentDate && desiredDate) currentDate.innerHTML = desiredDate.innerHTML;
const desiredCountPill = desiredNode.querySelector('.dl-download-count:not(.dl-remote-status)');
const desiredCount = desiredCountPill ? Math.max(2,Number(String(desiredCountPill.textContent || '').replace(/[^0-9]/g,'')) || 2):1;
if (typeof window.syncLiveDownloadCountPill === 'function') window.syncLiveDownloadCountPill(node,desiredCount,`profile-download-count:${liveOwner}:${key}`);
node.dataset.profileListSignature = desiredNode.dataset.profileListSignature || '';
} else if (node && node.dataset.profileListSignature !== desiredNode.dataset.profileListSignature) {
node.replaceWith(desiredNode);
node = desiredNode;
} else if (!node) {
node = desiredNode;
}
if (node !== cursor) body.insertBefore(node,cursor);
if (!existingByKey.has(key) && node.matches('.profile-list-group-divider')) {
const pill = node.querySelector('.profile-list-group-divider-pill');
if (pill) {
const next = Math.max(0,Number(String(pill.textContent || '').replace(/[^0-9]/g,'')) || 0);
const context = `profile-group:${liveOwner}:${key}`;
pill.dataset.liveCountValue = '0';
pill.dataset.liveCountOwner = context;
pill.dataset.liveCountInitialized = '1';
if (typeof window.setLiveCountText === 'function') window.setLiveCountText(pill,pill.textContent,next,context);
}
}
cursor = node.nextElementSibling;
});

existingNodes.forEach(node => {
if (!desiredKeys.has(node.dataset.profileListKey) && node.isConnected) node.remove();
});
body.scrollTop = savedScrollTop;
return true;
};

window.cleanupProfileListBatchPaging = function(body) {
if (!body) return;
if (body.__profileListBatchObserver) {
try {body.__profileListBatchObserver.disconnect();} catch (err) {}
body.__profileListBatchObserver = null;
}
if (body.__profileListBatchScrollHandler) {
try {body.removeEventListener('scroll',body.__profileListBatchScrollHandler);} catch (err) {}
body.__profileListBatchScrollHandler = null;
}
if (body.__profileListBatchFrame) {
try {cancelAnimationFrame(body.__profileListBatchFrame);} catch (err) {}
body.__profileListBatchFrame = 0;
}
const sentinel = body.__profileListBatchSentinel;
if (sentinel && sentinel.isConnected) sentinel.remove();
body.__profileListBatchSentinel = null;
body.__profileListBatchKick = null;
};

window.renderFetchedList = function(targetUser,listType,rawData) {
const body = document.getElementById('list-modal-body');
const titleEl = document.getElementById('list-modal-title');
const myName = localStorage.getItem('psn_username') || "Guest";
const isMe = (targetUser === myName);
const profileListRenderTokenState = (typeof window.getProfileListRenderToken === 'function')
? window.getProfileListRenderToken(targetUser,listType,rawData)
:{token:'',reliable:false};
const profileListMetadataRevision = Number(window.__contentMetadataOverridesRevision || 0);
const profileListRenderSignatureBase = profileListRenderTokenState.reliable
? profileListRenderTokenState.token
:((typeof window.getProfileSyncComparableSignature === 'function') ? window.getProfileSyncComparableSignature(rawData || []):JSON.stringify(rawData || []));
const profileDateLocale = typeof getChatDateLocale === 'function' ? getChatDateLocale():'en';
const profileTimeZone = Intl.DateTimeFormat().resolvedOptions().timeZone || '';
const profileListRenderSignature = `${profileListRenderSignatureBase}|metadata:${profileListMetadataRevision}|time:${profileDateLocale}:${profileTimeZone}`;
const lastProfileListRender = window.__lastProfileListRender;
const isLiveProfileListRefresh = !!(lastProfileListRender
&& lastProfileListRender.targetUser === targetUser
&& lastProfileListRender.listType === listType
&& !window.pendingProfileListScroll
&& profileListHasContent(body)
&& !body.querySelector('.profile-ps-list-loader'));
if (isLiveProfileListRefresh && lastProfileListRender.signature === profileListRenderSignature) return;
window.__lastProfileListRender = {targetUser,listType,rawData,signature:profileListRenderSignature};

const listMeta = window.getPlayerListMeta(listType);


if (!window.pendingProfileListScroll && !isLiveProfileListRefresh) {
body.scrollTop = 0;
}

const isTrophyView = (listType === 'trophies');
let dataArray = [];

if (isTrophyView) {
const allTrophies = rawData || {};
Object.keys(allTrophies).forEach(id => {
if (allTrophies[id].unlocked || isMe) {
const baseData = (typeof TROPHY_DATA !== 'undefined' && TROPHY_DATA[id]) ? TROPHY_DATA[id]:{};
dataArray.push({...baseData,...allTrophies[id],id:id});
}
});
const weight = {platinum:1,gold:2,silver:3,bronze:4};
dataArray.sort((a,b) => weight[a.type] - weight[b.type]);
} else {
dataArray = Array.isArray(rawData) ? rawData:[];
if (listType === 'downloads') dataArray = window.getPreparedProfileDownloadsForRender(targetUser,dataArray,isMe);
}

let titleCountPill = titleEl ? titleEl.querySelector('.profile-list-modal-count'):null;
if (!isLiveProfileListRefresh || !titleCountPill) {
titleEl.innerHTML = window.getPlayerListTitleHtml(targetUser,listMeta,dataArray.length);
titleCountPill = titleEl.querySelector('.profile-list-modal-count');
}
if (titleCountPill && typeof window.setLiveCountText === 'function') {
window.setLiveCountText(titleCountPill,`${dataArray.length} ${dataArray.length === 1 ? 'item':'items'}`,dataArray.length,`profile-list:${targetUser}:${listType}`);
}
const sharedGrouping = (!isMe && !isTrophyView && typeof window.decorateRemoteProfileListWithSharedGroups === 'function')
? window.decorateRemoteProfileListWithSharedGroups(targetUser,listType,dataArray)
:null;
const profileCommonLibraryOwnKeys = (!isMe && listType === 'library' && sharedGrouping && sharedGrouping.sharedCount > 0 && typeof window.getProfileListOwnComparableKeySet === 'function')
? window.getProfileListOwnComparableKeySet('library')
:null;
if (profileCommonLibraryOwnKeys && profileCommonLibraryOwnKeys.size && typeof window.refreshViewerPlayTogetherTitles === 'function') window.refreshViewerPlayTogetherTitles(false);
const renderItems = sharedGrouping && Array.isArray(sharedGrouping.items) ? sharedGrouping.items:dataArray;
const profileListBaseKeyCounts = new Map();
const profileListBaseKeys = renderItems.map((item,index) => {
let key;
if (item && item.__profileListGroupDivider === true) key = `group:${item.tone || 'other'}`;
else if (isTrophyView) key = `trophy:${String(item && item.id || index)}`;
else key = (typeof window.getCachedComparableProfileListItemKey === 'function' ? window.getCachedComparableProfileListItemKey(item,listType):'') || `row:${index}`;
profileListBaseKeyCounts.set(key,(profileListBaseKeyCounts.get(key) || 0) + 1);
return key;
});
const getProfileListDomKey = index => {
const baseKey = profileListBaseKeys[index] || `row:${index}`;
return (profileListBaseKeyCounts.get(baseKey) || 0) > 1 ? `${baseKey}#${index}`:baseKey;
};

if (dataArray.length === 0) {
if (window.__profileListRowHtmlCaches instanceof Map) window.__profileListRowHtmlCaches.delete(`${targetUser}|${listType}`);
const emptyHtml = `<div style="text-align:center; padding: 40px; color: var(--text-muted); font-size: 13px;">No items in this ${listMeta.title.toLowerCase()} yet.</div>`;
if (isLiveProfileListRefresh) {
window.animateProfileListLiveUpdate(body,() => window.swapProfileListLoaderToContent(body,emptyHtml,targetUser,listType));
} else window.swapProfileListLoaderToContent(body,emptyHtml,targetUser,listType);
return;
}

const activeView = getCurrentPsnViewElement()?.id || 'view-explore';
let bgView = activeView.replace('view-','');

if (bgView === 'chat') {
bgView = document.getElementById('subview-play-together')?.style.display === 'flex'
? 'playTogether'
:(document.getElementById('subview-activity')?.style.display === 'flex'
? 'activity'
:(document.getElementById('subview-friends')?.style.display === 'flex'
? 'friends'
:(document.getElementById('subview-messages')?.style.display === 'flex' ? 'messages':'chat')));
} else if (bgView === 'library') {
if (document.getElementById('subview-monitor')?.style.display === 'block') {
bgView = 'library_monitor';
} else if (document.getElementById('subview-files')?.style.display === 'block') {
bgView = 'library_files';
} else if (document.getElementById('subview-favs')?.style.display === 'block' || document.getElementById('subview-favs')?.style.display === 'flex') {
bgView = 'library_favs';
} else {
bgView = 'library_games';
}
} else if (bgView === 'online') {
const isRevived = document.getElementById('subview-online-revived')?.style.display === 'block';
bgView = isRevived ? 'online_revived':'online_featured';
}

const pModal = document.getElementById('modal-sys-profile');
const returnToOnline = (pModal && pModal.dataset.returnToOnline === "true") ? "true":"false";
const profileListRowCacheOwner = `${targetUser}|${listType}`;
const profileListRowCache = window.getProfileListRowHtmlCache(profileListRowCacheOwner);
if (profileListRowCache.size) {
const currentProfileListRowKeys = new Set();
for (let i = 0;i < renderItems.length;i++) currentProfileListRowKeys.add(getProfileListDomKey(i));
for (const cachedKey of Array.from(profileListRowCache.keys())) {
if (!currentProfileListRowKeys.has(cachedKey)) profileListRowCache.delete(cachedKey);
}
}
const profileListRowContextToken = [
profileListRowCacheOwner,
isMe ? 'self':'remote',
bgView,
returnToOnline,
profileDateLocale,
profileTimeZone,
Number(window.__psnStoreCacheRevision || 0),
Number(window.__libraryDataRevision || 0),
Number(window.__contentMetadataOverridesRevision || 0),
Number(window.__profileListVisualRevision || 0)
].join('|');

const profileTrophyColors = {bronze:'#cd7f32',silver:'#c0c0c0',gold:'#ffcc00',platinum:'#00f0ff'};
const profileTrophyRgbColors = {bronze:'205, 127, 50',silver:'192, 192, 192',gold:'255, 204, 0',platinum:'0, 240, 255'};
const buildProfileListItemsHtml = function(items,startIndex = 0) {
let html = '';
let profileCoverLookup;
items.forEach((item,itemIndex) => {
const profileListIndex = startIndex + itemIndex;
const profileListDomKey = window.escapePlayerListText(getProfileListDomKey(profileListIndex));
const profileListQuickFingerprint = window.getProfileListItemQuickFingerprint(item,listType);
const profileListDomSignature = window.getProfileListDomSignature(item,profileListQuickFingerprint);
let profileListStableSignature = profileListDomSignature;
if (listType === 'downloads' && item && typeof item === 'object' && !Array.isArray(item) && item.__profileListGroupDivider !== true) {
profileListStableSignature = window.getProfileListDownloadStableSignature(item);
}
if (item && item.__profileListGroupDivider === true) {
const dividerHtml = typeof window.getProfileListGroupDividerHtml === 'function' ? window.getProfileListGroupDividerHtml(item):'';
html += dividerHtml.replace('<div ',`<div data-profile-list-key="${profileListDomKey}" data-profile-list-signature="${profileListDomSignature}" `);
return;
}
const cachedProfileListRow = profileListRowCache.get(profileListDomKey);
if (cachedProfileListRow
&& cachedProfileListRow.signature === profileListDomSignature
&& cachedProfileListRow.stableSignature === profileListStableSignature
&& cachedProfileListRow.context === profileListRowContextToken) {
html += cachedProfileListRow.html;
return;
}
const profileListRowHtmlStart = html.length;
if (isTrophyView) {
const color = profileTrophyColors[item.type] || '#fff';
const cardRgb = profileTrophyRgbColors[item.type] || '255, 255, 255';
const isLocked = !item.unlocked;
const lockClass = isLocked ? 'locked':'';
const trophyIconMarkup = isLocked ? '<i class="fas fa-lock" style="color: rgba(255,255,255,0.28);"></i>':`<span class="ps-trophy-icon ps-trophy-${item.type}" aria-hidden="true"></span>`;
const trophyDate = item.unlocked ? window.formatPsnLocalEventDate(item.unlockAt,item.unlockDate || 'Locked').split(' - ')[0]:'Locked';
html += `
						<div class="trophy-card social-list-item ${lockClass}" data-profile-list-key="${profileListDomKey}" data-profile-list-signature="${profileListDomSignature}" style="--trophy-rgb: ${cardRgb};" onmouseenter="if(typeof playUiHover === 'function') playUiHover()">
							<div class="trophy-card-icon" style="background: rgba(0,0,0,0.28); border-radius: 6px; border: 1px solid rgba(255,255,255,0.06);">${trophyIconMarkup}</div>
							<div class="trophy-card-info"><h3>${item.title || 'Trophy'}</h3><p>${item.desc || 'Unlocked Achievement'}</p></div>
							<div class="trophy-date"><div style="color: ${color}; font-weight: bold; font-size: 10px; margin-bottom: 5px;">${(item.type || 'trophy').toUpperCase()}</div><i class="far fa-clock"></i> ${trophyDate}</div>
						</div>`;
} else {
if (profileCoverLookup === undefined) profileCoverLookup = createDownloadCoverLookupContext(items);
if (['downloads','wishlist','library','favs','favorites'].includes(listType) && typeof window.sanitizeDownloadCoverRecord === 'function') item = window.sanitizeDownloadCoverRecord(item,listType,false,profileCoverLookup);
const realId = item.titleId || item.id;
const itemTypeCategory = (typeof window.getProfileListItemCategory === 'function') ? window.getProfileListItemCategory(item,listType):(item.category || 'games');
const rawItemName = item.cleanName || item.name || item.title || "Unknown Game";
const itemName = realId && typeof window.getEffectiveContentTitle === 'function'
? (window.getEffectiveContentTitle({...item,id:realId,titleId:realId},itemTypeCategory,rawItemName) || rawItemName)
:rawItemName;
const itemPathUpper = String(item.path || '').toUpperCase();
const profileUsesBingCover = ['downloads','wishlist','library','favs','favorites'].includes(listType);
const itemCoverData = (typeof window.getDownloadCoverData === 'function') ? window.getDownloadCoverData(item,itemTypeCategory,listType,profileCoverLookup):{id:realId,titleId:realId,contentId:item.contentId,cleanName:itemName,cTag:item.cTag || item.console || 'ps3',category:itemTypeCategory};
let itemFinalCategory = itemCoverData.category || itemTypeCategory;
if (typeof window.isWebmanBackedProfileList === 'function' && window.isWebmanBackedProfileList(listType) && typeof window.isLibraryBlockedContentCategory === 'function' && window.isLibraryBlockedContentCategory(itemFinalCategory)) itemFinalCategory = itemTypeCategory || 'games';
const itemCoverId = realId || itemCoverData.titleId || itemCoverData.id || '';
const rawItemConsoleTag = itemCoverData.cTag || item.cTag || item.console || (itemPathUpper.includes('/PS2ISO/') ? 'ps2':(itemPathUpper.includes('/PSXISO/') ? 'psx':(itemPathUpper.includes('/PSPISO/') ? 'psp':'ps3')));
const itemConsoleTag = (typeof window.getSafeConsoleTagForItem === 'function')
? window.getSafeConsoleTagForItem(Object.assign({},item,itemCoverData,{category:itemFinalCategory,cTag:rawItemConsoleTag,console:rawItemConsoleTag}),itemFinalCategory)
:rawItemConsoleTag;
const itemCover = (typeof window.getProfileListSafeCover === 'function')
? window.getProfileListSafeCover({item,listType,itemCoverData,itemFinalCategory,itemCoverId,isMe})
:(profileUsesBingCover ? ((typeof getItemCover === 'function' && itemCoverId && isNaN(itemCoverId)) ? getItemCover(itemCoverData,itemFinalCategory):(item.cover || FALLBACK_IMG)):((typeof getOptimizedCover === 'function' && itemCoverId && isNaN(itemCoverId)) ? getOptimizedCover(itemCoverId):FALLBACK_IMG));
const profileCoverKey = (['library','favs','favorites'].includes(listType) && typeof window.getLibraryCardCoverKey === 'function')
? window.getLibraryCardCoverKey(Object.assign({},item,{titleId:itemCoverId,id:itemCoverId,cTag:itemConsoleTag}),{id:itemCoverId})
:((typeof window.getStoreCardCoverKey === 'function' && itemCoverId && isNaN(itemCoverId)) ? window.getStoreCardCoverKey(itemFinalCategory,itemCoverId,itemCoverData.contentId || item.contentId || ''):'');
const resolvedItemCover = (profileCoverKey && typeof window.getCachedCardCoverSrc === 'function'
? window.getCachedCardCoverSrc(profileCoverKey,itemFinalCategory,itemCover)
:'') || itemCover;
const itemGithubCover = (typeof window.getGithubItemCover === 'function' && itemCoverId && isNaN(itemCoverId)) ? window.getGithubItemCover(itemCoverData,itemFinalCategory):FALLBACK_IMG;
const itemCoverName = window.escapePlayerListText(itemName || itemCoverData.cleanName || '');
const itemCoverConsole = window.escapePlayerListText(itemConsoleTag);
const itemCoverCategoryRaw = String(itemFinalCategory || itemTypeCategory || 'games');
const itemCoverCategory = itemCoverCategoryRaw.replace(/"/g,'&quot;');
const itemNoBingCover = (itemCoverCategoryRaw === 'avatars' || itemCoverCategoryRaw === 'themes') ? 'true':'false';
const isSearchable = itemCoverId && isNaN(itemCoverId) && itemCoverId.length >= 5;

let existsInStore = false;
let matchedStoreCategory = '';
let matchedStoreItem = null;
let searchId = itemCoverId ? itemCoverId.toUpperCase():"";
const normalizeProfileStoreName = typeof window.normalizePsnStoreLookupName === 'function'
? window.normalizePsnStoreLookupName
:value => String(value || '').trim().toLowerCase().replace(/[^a-z0-9]/g,'');
let storeAvailabilityKnown = true;
if (listType === 'downloads' || listType === 'wishlist') {
matchedStoreCategory = itemFinalCategory || itemTypeCategory || item.category || 'games';
if (typeof window.findSavedStoreItemExact === 'function') {
const exactStoreResult = window.findSavedStoreItemExact(Object.assign({},item,{id:realId || item.id || '',titleId:realId || item.titleId || ''}),matchedStoreCategory);
storeAvailabilityKnown = exactStoreResult.ready === true;
if (exactStoreResult.match) {
existsInStore = true;
matchedStoreItem = exactStoreResult.match.item || null;
matchedStoreCategory = exactStoreResult.match.category || matchedStoreCategory;
}
} else {
storeAvailabilityKnown = false;
}
}

else if (window.psnStoreCache) {
const isWebmanList = (typeof window.isWebmanBackedProfileList === 'function') ? window.isWebmanBackedProfileList(listType):(listType === 'library');
const hasProfileExactLookup = isWebmanList && typeof window.findPsnStoreExactMatchInCategory === 'function';
// Saved lists and searchable WebMAN IDs never need a name comparison.
// Keep the original short-ID/name gate and legacy fuzzy priority.
const searchTitle = !hasProfileExactLookup || !isSearchable ? normalizeProfileStoreName(itemName):'';
const canSearchProfileItemByName = !!(searchTitle && searchTitle.length > 2);
if (isSearchable || canSearchProfileItemByName) {
const searchableStoreCategories = (isWebmanList && typeof window.getLibraryStoreCategoryPriority === 'function')
? window.getLibraryStoreCategoryPriority()
:Object.keys(window.psnStoreCache);
const searchContentId = String(itemCoverData.contentId || item.contentId || item.contentID || '').trim().toUpperCase();

let profileStoreNameKeys;
// The exact path trims IDs; retain the original untrimmed display ID
// and the legacy fuzzy matching rules separately.
const profileExactId = hasProfileExactLookup && searchId ? searchId.trim():'';
const profileExactIds = profileExactId ? [profileExactId]:[];
const profileExactContents = hasProfileExactLookup && searchContentId ? [searchContentId]:[];
for (let cat of searchableStoreCategories) {
if (isWebmanList && typeof window.isLibraryBlockedContentCategory === 'function' && window.isLibraryBlockedContentCategory(cat)) continue;
if (!Array.isArray(window.psnStoreCache[cat])) continue;
let foundStoreItem = null;
if (hasProfileExactLookup) {
foundStoreItem = window.findPsnStoreExactMatchInCategory(cat,profileExactIds,profileExactContents,true);
if (!foundStoreItem && !searchId && !searchContentId && canSearchProfileItemByName && typeof window.findPsnStoreExactNameMatchInCategory === 'function') {
if (!profileStoreNameKeys) profileStoreNameKeys = window.getPsnStoreExactNameKeys([itemName]);
foundStoreItem = window.findPsnStoreExactNameMatchInCategory(cat,profileStoreNameKeys,true);
}
} else {
foundStoreItem = window.psnStoreCache[cat].find(g => {
if (searchContentId && String(g.contentId || g.contentID || '').trim().toUpperCase() === searchContentId) return true;
// Preserve the first matching row, including fuzzy-name hits before
// a later exact ID. Only skip comparisons that cannot possibly match.
if (searchId && (
String(g.id || '').trim().toUpperCase() === searchId ||
String(g.titleId || '').trim().toUpperCase() === searchId ||
String(g.titleID || '').trim().toUpperCase() === searchId ||
String(g.titleid || '').trim().toUpperCase() === searchId
)) return true;
if (searchTitle.length > 3 && g.cleanName) {
const gName = g.cleanName.toLowerCase().replace(/[^a-z0-9]/g,'');
if (gName.length > 3 && (gName === searchTitle || searchTitle.includes(gName))) return true;
}
return false;
});
}

if (foundStoreItem) {
existsInStore = true;
matchedStoreItem = foundStoreItem;
matchedStoreCategory = (isWebmanList && typeof window.resolveLibraryStoreMatchCategory === 'function')
? window.resolveLibraryStoreMatchCategory(cat,foundStoreItem,item)
:cat;
break;
}
}
}
}

let clickAction = '';
let searchTagHtml = '';
let cursorStyle = '';
const itemResolvedSearchCategory = matchedStoreCategory || itemFinalCategory || item.category || '';
const itemSearchCategory = String(itemResolvedSearchCategory).replace(/'/g,"\'");
const matchedStoreId = String(
(matchedStoreItem && (matchedStoreItem.id || matchedStoreItem.titleId || matchedStoreItem.titleID || matchedStoreItem.titleid)) || ''
).trim();
const effectiveSearchId = String(itemCoverId || matchedStoreId || '').trim();
const itemSearchContentId = String(
(matchedStoreItem && (matchedStoreItem.contentId || matchedStoreItem.contentID)) || itemCoverData.contentId || item.contentId || ''
).replace(/'/g,"\'");
const canOpenProfileStoreSearch = !!(effectiveSearchId && isNaN(effectiveSearchId) && effectiveSearchId.length >= 5);

const profileWebmanMissingId = (typeof window.isWebmanBackedProfileList === 'function' ? window.isWebmanBackedProfileList(listType):listType === 'library') && !isSearchable && storeAvailabilityKnown && !existsInStore;
const profileStoreUnavailable = !!(storeAvailabilityKnown && !existsInStore && (isSearchable || profileWebmanMissingId));
if (existsInStore && canOpenProfileStoreSearch) {
clickAction = `onclick="playUiClick(); searchGameFromProfileList('${effectiveSearchId}', '${targetUser}', '${listType}', '${bgView}', '${returnToOnline}', '${itemSearchCategory}', '${itemSearchContentId}')"`;
searchTagHtml = `<div class="profile-list-search-status">SEARCH</div>`;
} else if (profileStoreUnavailable) {
searchTagHtml = searchId
? `<div class="profile-list-search-status profile-list-search-status--missing"><span class="profile-list-search-id">${searchId}</span><span class="profile-list-search-sep"> - </span><span class="profile-list-search-missing">NOT FOUND</span></div>`
:`<div class="profile-list-search-status profile-list-search-status--missing"><span class="profile-list-search-missing">NOT FOUND</span></div>`;
cursorStyle = 'style="cursor: default;"';
}

const profileDownloadCount = listType === 'downloads' ? getDownloadHistoryItemCount(item):1;
let dateDisp;
if (listType === 'library') {
const lastPlayed = window.formatPsnLocalEventDate(item.lastPlayedAt,item.lastPlayed || '');
dateDisp = lastPlayed ? `Last played: <span style="color:#fff;">${lastPlayed}</span>`:'Last played: Unknown';
} else if (listType === 'downloads') {
const dateText = window.getPsnDownloadDisplayDate(item);
dateDisp = `<i class="far fa-clock"></i>${profileDownloadCount > 1 ? `Last download: ${dateText}`:dateText}`;
} else {
dateDisp = `<i class="far fa-clock"></i> ${window.formatPsnLocalEventDate(item.addedAt,item.date || 'Recently')}`;
}
const profileRemoteStatusHtml = listType === 'downloads' && item.sentToPs3 === true
? `<span class="dl-download-count dl-remote-status" title="Sent to PS3™" aria-label="Sent to PS3™"><i class="fas fa-paper-plane"></i><span>PS3</span></span>`
:'';
const profileDownloadCountHtml = listType === 'downloads' && profileDownloadCount > 1
? `<span class="dl-download-count" title="Downloaded ${profileDownloadCount.toLocaleString('en-US')} times"><i class="fas fa-download"></i><span>${profileDownloadCount.toLocaleString('en-US')}</span></span>`
:'';
const itemTypeCategoryForDisplay = itemResolvedSearchCategory || itemFinalCategory || itemTypeCategory;
const profileCommonComparableKey = profileCommonLibraryOwnKeys && typeof window.getCachedComparableProfileListItemKey === 'function'
? window.getCachedComparableProfileListItemKey(item,'library')
:'';
const profileCommonPlayTogetherTitleId = profileCommonComparableKey && profileCommonLibraryOwnKeys.has(profileCommonComparableKey)
? normalizeGamePlayersTitleId(realId || itemCoverData.titleId || matchedStoreId || effectiveSearchId)
:'';
const profileCommonPlayTogetherHtml = profileCommonPlayTogetherTitleId
? `<button type="button" class="profile-common-play-together-btn" data-title-id="${window.escapePlayerListText(profileCommonPlayTogetherTitleId)}" data-game-title="${window.escapePlayerListText(itemName)}" data-active="0" aria-pressed="false" title="Add to Play Together" onmouseenter="if(typeof playUiHover==='function') playUiHover()" onclick="if(typeof window.toggleProfileCommonGamePlayTogether==='function') window.toggleProfileCommonGamePlayTogether(this,event)"><i class="fas fa-handshake"></i><span class="profile-common-play-together-label">Play Together</span></button>`
:'';
const typeMeta = window.getDownloadTypeMeta(itemTypeCategoryForDisplay,itemCoverData || item);
const typeTagHtml = window.getDownloadTypeTagHtml(itemTypeCategoryForDisplay,itemCoverData || item);
const typeClass = `dl-kind-${typeMeta.cls || 'default'}`;
const profileCoverKeyAttr = window.escapePlayerListText(profileCoverKey || '');
const profileCoverImgHtml = profileUsesBingCover
? `<img src="${resolvedItemCover}" loading="lazy" decoding="async" data-cover-key="${profileCoverKeyAttr}" data-name="${itemCoverName}" data-console="${itemCoverConsole}" data-cover-category="${itemCoverCategory}" data-no-bing="${itemNoBingCover}" data-title-id="${itemCoverData.id || itemCoverData.titleId || ''}" data-content-id="${itemCoverData.contentId || ''}" data-region="${itemCoverData.region || ''}" data-github-cover="${String(itemGithubCover || '').replace(/"/g,'&quot;')}" onload="markCoverLoaded(this)" onerror="handleCoverError(this, this.getAttribute('data-cover-category'))">`
:`<img src="${resolvedItemCover}" loading="lazy" decoding="async" data-cover-key="${profileCoverKeyAttr}" data-name="${itemCoverName}" data-console="${itemCoverConsole}" data-cover-category="${itemCoverCategory}" data-github-cover="${String(itemGithubCover || '').replace(/"/g,'&quot;')}" data-title-id="${itemCoverData.id || itemCoverData.titleId || ''}" data-content-id="${itemCoverData.contentId || ''}" data-region="${itemCoverData.region || ''}" onload="markCoverLoaded(this)" onerror="handleCoverError(this, this.getAttribute('data-cover-category'))">`;

const profileUnavailableClass = profileStoreUnavailable ? ' profile-list-item-unavailable':'';
const profileHoverAttr = profileStoreUnavailable ? '':`onmouseenter="if(typeof playUiHover === 'function') playUiHover()"`;
html += `
						<div class="download-item social-list-item ${typeClass}${profileUnavailableClass}" data-profile-list-key="${profileListDomKey}" data-profile-list-signature="${profileListDomSignature}" data-profile-list-stable-signature="${profileListStableSignature}" ${profileHoverAttr} ${clickAction} ${cursorStyle}>
							<div style="display: flex; align-items: center; gap: 15px;">
								<div class="dl-cover-wrap dl-cover-social">
									${profileCoverImgHtml}
									${typeTagHtml}
								</div>
								<div class="dl-main-info"><div class="dl-title-row"><span class="dl-name profile-list-game-name" data-no-translate="true" translate="no" style="font-size: 14px; color: #fff; font-weight: 500;">${itemName}</span></div><div class="dl-meta-row"><span class="dl-date" style="font-size: 11px; color: var(--text-muted); white-space: nowrap; overflow: hidden; text-overflow: ellipsis; display: block;">${dateDisp}</span>${profileRemoteStatusHtml}${profileDownloadCountHtml}</div></div>
							</div>
							<div class="dl-side-info" style="text-align: right;"><span class="dl-size-tag" style="font-size: 12px; color: var(--text-muted);">${item.sizeText || item.size || ''}</span><div class="profile-list-side-actions">${profileCommonPlayTogetherHtml}${searchTagHtml}</div></div>
						</div>`;
}
const generatedProfileListRowHtml = html.slice(profileListRowHtmlStart);
profileListRowCache.set(profileListDomKey,{
signature:profileListDomSignature,
stableSignature:profileListStableSignature,
context:profileListRowContextToken,
html:generatedProfileListRowHtml
});
});
return html;
};

if (body && typeof window.cleanupProfileListBatchPaging === 'function') window.cleanupProfileListBatchPaging(body);

const shouldBatchProfileList = dataArray.length > 120;
const profileListBatchSize = 60;
const savedProfileListScroll = window.pendingProfileListScroll != null ? Math.max(0,Number(window.pendingProfileListScroll) || 0):null;
const existingRenderedCount = isLiveProfileListRefresh && body
? body.querySelectorAll(':scope > [data-profile-list-key]').length
:0;
let renderedProfileListCount = shouldBatchProfileList
? Math.min(renderItems.length,Math.max(profileListBatchSize,existingRenderedCount))
:renderItems.length;
let html = buildProfileListItemsHtml(renderItems.slice(0,renderedProfileListCount),0);

const finalizeProfileListContent = function() {
if (profileCommonLibraryOwnKeys && typeof window.syncProfileCommonPlayTogetherButtons === 'function') window.syncProfileCommonPlayTogetherButtons(body);
let profileListBatchSentinel = null;
const appendNextProfileListBatch = function() {
if (!shouldBatchProfileList || renderedProfileListCount >= renderItems.length) return false;
const nextCount = Math.min(renderItems.length,renderedProfileListCount + profileListBatchSize);
const nextHtml = buildProfileListItemsHtml(renderItems.slice(renderedProfileListCount,nextCount),renderedProfileListCount);
const batchTemplate = document.createElement('template');
batchTemplate.innerHTML = nextHtml;
if (profileCommonLibraryOwnKeys && typeof window.syncProfileCommonPlayTogetherButtons === 'function') window.syncProfileCommonPlayTogetherButtons(batchTemplate.content);
const activeSentinel = profileListBatchSentinel && profileListBatchSentinel.isConnected ? profileListBatchSentinel:null;
if (activeSentinel) activeSentinel.parentNode.insertBefore(batchTemplate.content,activeSentinel);
else body.appendChild(batchTemplate.content);
renderedProfileListCount = nextCount;
return renderedProfileListCount < renderItems.length;
};

if (shouldBatchProfileList) {
const ensureScrollTargetRendered = function(targetScroll) {
const neededHeight = Math.max(0,Number(targetScroll) || 0) + body.clientHeight + 160;
while (renderedProfileListCount < renderItems.length && body.scrollHeight < neededHeight) {
appendNextProfileListBatch();
}
};
if (savedProfileListScroll != null) ensureScrollTargetRendered(savedProfileListScroll);

const preloadDistance = Math.max(700,Math.round((body.clientHeight || 0) * 1.5));
const finishProfileListPaging = function() {
if (body.__profileListBatchObserver) {
try {body.__profileListBatchObserver.disconnect();} catch (err) {}
body.__profileListBatchObserver = null;
}
if (body.__profileListBatchScrollHandler) {
try {body.removeEventListener('scroll',body.__profileListBatchScrollHandler);} catch (err) {}
body.__profileListBatchScrollHandler = null;
}
if (profileListBatchSentinel && profileListBatchSentinel.isConnected) profileListBatchSentinel.remove();
body.__profileListBatchSentinel = null;
body.__profileListBatchKick = null;
};

profileListBatchSentinel = document.createElement('div');
profileListBatchSentinel.className = 'profile-list-batch-sentinel';
profileListBatchSentinel.setAttribute('aria-hidden','true');
profileListBatchSentinel.style.cssText = 'height:1px;width:100%;pointer-events:none;opacity:0;flex:0 0 1px;';
body.appendChild(profileListBatchSentinel);
body.__profileListBatchSentinel = profileListBatchSentinel;

const runProfileListBatchCheck = function() {
body.__profileListBatchFrame = 0;
if (!body.isConnected || !profileListBatchSentinel || !profileListBatchSentinel.isConnected || renderedProfileListCount >= renderItems.length) {
finishProfileListPaging();
return;
}
const bodyRect = body.getBoundingClientRect();
const sentinelRect = profileListBatchSentinel.getBoundingClientRect();
const nearViewport = sentinelRect.top <= bodyRect.bottom + preloadDistance && sentinelRect.bottom >= bodyRect.top - preloadDistance;
if (!nearViewport) return;
const hasMore = appendNextProfileListBatch();
if (!hasMore) {
finishProfileListPaging();
return;
}
body.__profileListBatchFrame = requestAnimationFrame(runProfileListBatchCheck);
};
const kickProfileListBatchPaging = function() {
if (body.__profileListBatchFrame) return;
body.__profileListBatchFrame = requestAnimationFrame(runProfileListBatchCheck);
};
body.__profileListBatchKick = kickProfileListBatchPaging;

if (typeof IntersectionObserver === 'function') {
const observer = new IntersectionObserver(entries => {
if (entries.some(entry => entry.isIntersecting)) kickProfileListBatchPaging();
},{root:body,rootMargin:`${preloadDistance}px 0px ${preloadDistance}px 0px`,threshold:0});
body.__profileListBatchObserver = observer;
observer.observe(profileListBatchSentinel);
} else {
const handleProfileListBatchScroll = function() {kickProfileListBatchPaging();};
body.__profileListBatchScrollHandler = handleProfileListBatchScroll;
body.addEventListener('scroll',handleProfileListBatchScroll,{passive:true});
}
requestAnimationFrame(kickProfileListBatchPaging);
}

if (window.pendingProfileListScroll != null) {
const savedScroll = window.pendingProfileListScroll;
window.pendingProfileListScroll = null;
const previousBehavior = body.style.scrollBehavior;
body.style.scrollBehavior = 'auto';
body.scrollTop = savedScroll || 0;
requestAnimationFrame(() => {
body.scrollTop = savedScroll || 0;
body.style.scrollBehavior = previousBehavior || 'smooth';
});
}
};

if (isLiveProfileListRefresh && typeof window.reconcileProfileListHtml === 'function') {
const reconciled = window.animateProfileListLiveUpdate(body,() => {
if (!window.reconcileProfileListHtml(body,html,{targetUser,listType})) return false;
finalizeProfileListContent();
return true;
});
if (reconciled) return;
}

window.swapProfileListLoaderToContent(body,html,targetUser,listType,finalizeProfileListContent);
};


function rememberCommittedThemeColor(color) {
const value = getSelectableThemeColor(color);
safeLocalStorageSet('psn_theme_color',value);
}

function refreshRgbThemeRewardOption() {
const button = document.querySelector('.theme-btn[data-color="rgb"]');
if (!button) return;
const unlocked = isRgbThemeUnlocked();
button.classList.toggle('is-locked',!unlocked);
button.setAttribute('aria-disabled',String(!unlocked));
button.setAttribute('aria-label',unlocked ? 'RGB Glass Theme':'RGB Glass Theme, requires A Brighter Future');
button.title = unlocked ? 'RGB Glass Theme':'Requires: A Brighter Future';
}
function showRgbThemeLocked() {
if (typeof playUiError === 'function') playUiError();
showLockedRewardToast('Theme Locked','rew_theme_1','modal-sys-theme');
}
function setTheme(color,btnElement) {
if (normalizeSystemTheme(color) === 'rgb' && !isRgbThemeUnlocked()) {showRgbThemeLocked();return;}
if (typeof playUiClick === 'function') playUiClick();
const safeColor = normalizeSystemTheme(color);
const modal = document.getElementById('modal-sys-theme');
if (modal) modal.dataset.themePending = safeColor;

applyThemeColorPreview(safeColor,btnElement);

document.querySelectorAll('.theme-btn').forEach(b => {
const shouldBeActive = b === btnElement;
if (b.classList.contains('active') !== shouldBeActive) b.classList.toggle('active',shouldBeActive);
});
}

function revertThemePreview() {
const modal = document.getElementById('modal-sys-theme');
const originalColor = getSelectableThemeColor(modal?.dataset.themeOriginal || localStorage.getItem('psn_theme_color'));
applyThemeColorPreview(originalColor);
document.querySelectorAll('.theme-btn').forEach(btn => {
const btnColor = (btn.getAttribute('data-color') || '').toLowerCase();
btn.classList.toggle('active',btnColor === String(originalColor).toLowerCase());
});
}

function confirmThemeSelection() {
const modal = document.getElementById('modal-sys-theme');
const pendingColor = (modal && modal.dataset.themePending) ? modal.dataset.themePending:(localStorage.getItem('psn_theme_color') || '#0070cc');

if (!commitSystemTheme(pendingColor,true)) return;
if (modal) modal.dataset.themeConfirmed = 'true';
closeSysModal(null,'modal-sys-theme');
}

function commitSystemTheme(color,preserveReveal = false) {
const username = localStorage.getItem('psn_username');
const pendingColor = normalizeSystemTheme(color);
if (pendingColor === 'rgb' && !isRgbThemeUnlocked()) {showRgbThemeLocked();return false;}
if (pendingColor === 'rgb' && !psnRgbAssets.isReady()) {
// Never persist a theme whose assets have not loaded successfully.
if (typeof showToastNotification === 'function') showToastNotification('RGB Glass Theme','Please wait for the background to load.');
return false;
}
// Confirming a swatch already being revealed must not cancel its animation.
if (!preserveReveal || psnThemeReveal?.color !== pendingColor || psnThemeReveal.generation !== window.__psnAccountSessionGeneration) {
applyThemeColorPreview(pendingColor);
}

if (username) {
safeLocalStorageSet(`${username}_psn_theme_color`,pendingColor);
}

rememberCommittedThemeColor(pendingColor);

if (typeof playUiSuccess === 'function') playUiSuccess();

const themeChangedAt = Math.max(Date.now(),(typeof getProfileThemeColorUpdatedAtForUser === 'function' ? getProfileThemeColorUpdatedAtForUser(username || ''):0) + 1);
if (typeof setProfileThemeColorUpdatedAtForUser === 'function') setProfileThemeColorUpdatedAtForUser(username || '',themeChangedAt);
if (typeof markProfileSettingsChanged === 'function') markProfileSettingsChanged(themeChangedAt);
if (typeof emitRealtimeSettingsUpdate === 'function') emitRealtimeSettingsUpdate('theme');
if (typeof broadcastProfileUpdate === 'function') {
broadcastProfileUpdate();
}

return true;
}

window.applyRewardSystemTheme = function(button,color,event) {
if (event) event.stopPropagation();
if (!isPsnAccountSessionCurrent(capturePsnAccountSession())) return;
const selected = normalizeSystemTheme(color);
if (selected === 'rgb' && !isRgbThemeUnlocked()) {showRgbThemeLocked();return;}
const apply = () => {
if (commitSystemTheme(selected) && typeof showToastNotification === 'function') showToastNotification('Theme Applied','RGB Glass Theme');
};
if (selected !== 'rgb' || psnRgbAssets.isReady()) {apply();return;}
const session = capturePsnAccountSession();
const request = ++rgbThemePreviewRequest;
stopPsnThemeReveal();
psnRgbAssets.load().then(ready => {
if (request !== rgbThemePreviewRequest || !isPsnAccountSessionCurrent(session) || !isRgbThemeUnlocked()) return;
if (ready) apply();
else if (typeof showToastNotification === 'function') showToastNotification('RGB Glass Theme','Could not load the background. Please try again.');
});
};

window.setTheme = setTheme;
window.confirmThemeSelection = confirmThemeSelection;
window.revertThemePreview = revertThemePreview;

document.addEventListener('DOMContentLoaded',() => {
const redeemInput = document.getElementById('redeem-input-field');
if (redeemInput) {
redeemInput.addEventListener('keydown',function(e) {
if (e.key === 'Enter') {
e.preventDefault();
processRedeemCode();
} else if (e.key === 'Escape') {
e.preventDefault();
e.stopImmediatePropagation();
closeSysModal(null,'modal-sys-redeem');
}
});
}
});

function openRedeemModal() {
closeDropdownMenu();
const input = document.getElementById('redeem-input-field');
input.value = '';

const modal = document.getElementById('modal-sys-redeem');
modal.style.display = 'flex';
requestAnimationFrame(() => {
requestAnimationFrame(() => {
modal.classList.add('show');
if (typeof shouldAutoFocusCountrySearch === 'function' && shouldAutoFocusCountrySearch()) {
try {input.focus({preventScroll:true});} catch (e) {input.focus();}
} else {
input.blur();
}
});
});
}

function formatRedeemCode(input) {
if (typeof playUiInput === 'function') playUiInput();
let val = input.value.replace(/[^a-zA-Z0-9]/g,'').toUpperCase();
if (val.length > 4 && val.length <= 8) {
val = val.slice(0,4) + '-' + val.slice(4);
} else if (val.length > 8) {
val = val.slice(0,4) + '-' + val.slice(4,8) + '-' + val.slice(8,12);
}
input.value = val;
}

window.processRedeemCode = function() {
if (typeof playUiClick === 'function') playUiClick();

if (typeof closeDropdownMenu === 'function') closeDropdownMenu();

const input = document.getElementById('redeem-input-field');
const btn = document.getElementById('btn-redeem-action');
const code = input.value.replace(/-/g,'').toUpperCase();

const targetBtn = btn || document.querySelector('#modal-sys-redeem button.action-btn');

let originalHtml = "REDEEM";
let originalBg = "";

if (targetBtn) {
originalHtml = targetBtn.innerHTML;
originalBg = targetBtn.style.background;
targetBtn.style.transition = 'all 0.3s ease';
}

const MIN_SPINNER_TIME = 1500;
const FEEDBACK_PAUSE = 1800;
const startTime = Date.now();

const resetState = () => {
if (targetBtn) {
targetBtn.innerHTML = originalHtml;
targetBtn.style.background = originalBg;
targetBtn.disabled = false;
}
input.disabled = false;
};

const showError = (msg) => {
if (targetBtn) {
const btnText = (msg && msg.length < 25) ? msg:'Invalid';
targetBtn.innerHTML = `<i class="fas fa-times"></i> ${btnText}`;
targetBtn.style.background = '#ff4444';
}
if (typeof playUiError === 'function') playUiError();

setTimeout(() => {
resetState();
},FEEDBACK_PAUSE);
};

const showSuccess = (callback) => {
if (targetBtn) {
targetBtn.innerHTML = '<i class="fas fa-check"></i> Accepted';
targetBtn.style.background = '#4caf50';
}
if (typeof playUiSuccess === 'function') playUiSuccess();

setTimeout(() => {
callback();
resetState();
input.value = '';
closeSysModal(null,'modal-sys-redeem');
},FEEDBACK_PAUSE);
};

if (code.length !== 12) {
showError("Must be 12 characters");
return;
}

if (targetBtn) {
targetBtn.disabled = true;
targetBtn.innerHTML = '<i class="fas fa-spinner fa-spin"></i> Checking...';
targetBtn.style.background = '#ffa500';
}
input.disabled = true;

if (typeof socketChat !== 'undefined' && socketChat && socketChat.connected) {
const myName = localStorage.getItem('psn_username') || "Guest";

socketChat.emit('admin_redeem',{code:code,user:myName},(response) => {
const elapsed = Date.now() - startTime;
const remaining = Math.max(0,MIN_SPINNER_TIME - elapsed);

setTimeout(() => {
if (response.success) {
showSuccess(() => {
if (response.type === 'PLATINUM_UNLOCK') {
if (typeof window.unlockAllTrophiesHacker === 'function') window.unlockAllTrophiesHacker();
}
else if (response.type === 'SINGLE_TROPHY') {
if (typeof window.checkTrophyProgress === 'function') window.checkTrophyProgress('unlock_all',1);
}
else if (response.type === 'ADMIN_LOGIN') {
safeLocalStorageSet('psn_admin_secret',response.secret);
const chatBox = document.getElementById('chat-messages');
if (chatBox) chatBox.innerHTML = '';
if (typeof initChat === 'function') initChat();
}
});
} else {
showError(response.message || "Invalid Code");
}
},remaining);
});
} else {
const elapsed = Date.now() - startTime;
const remaining = Math.max(0,MIN_SPINNER_TIME - elapsed);
setTimeout(() => {
showError("Connection error");
},remaining);
}
};
