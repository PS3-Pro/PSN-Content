
let connectionMonitorTimer = null;
let _lastConnectionState = null;
let ps3PingInFlight = false;
let ps3PingAbortController = null;
let ps3PingRequestRevision = 0;
let ps3ConnectionMisses = 0;
let ps3AutoScanBusy = false;
let ps3AutoScanTimer = null;
let ps3LibraryScanInProgress = false;
let ps3LastAutoScanAt = 0;
let companionPluginLastLoadAt = 0;
let ps3NoIpUiStable = false;

function playPs3OfflineSound() {
try {
if (typeof playSystemSound === 'function') {
playSystemSound('sound-ui-error',0.75);
} else if (typeof playUiError === 'function') {
playUiError();
}
} catch (err) {}
}

const PS3_OFFLINE_MISSES_REQUIRED = 3;
const PS3_AUTO_SCAN_COOLDOWN_MS = 60000;
const PS3_LIBRARY_REENTRY_CACHE_MS = 15000;
let ps3LibraryLastRefreshAt = 0;
const PS3_AUTO_SCAN_CONNECT_DELAY_MS = 5000;
const COMPANION_PLUGIN_LOAD_COOLDOWN_MS = 45000;

function isUserSessionReadyForConsole() {
const boot = document.getElementById('ps5-boot-container');
if (boot && boot.style.display !== 'none') return false;
const loginOverlay = document.getElementById('login-input-overlay');
if (loginOverlay && loginOverlay.style.display === 'flex') return false;
const user = localStorage.getItem('psn_username');
return !!(user && user !== 'null' && user !== 'undefined');
}
window.isUserSessionReadyForConsole = isUserSessionReadyForConsole;

function formatIPInput(input) {
let value = input.value.replace(/[^0-9.]/g,'');
value = value.replace(/\.+/g,'.');
let parts = value.split('.');
if (parts.length > 4) parts = parts.slice(0,4);
parts = parts.map(part => part.slice(0,3));
input.value = parts.join('.');
}

function shouldRunAutomaticPs3Scan() {
if (typeof isAutomaticLibraryScanEnabled === 'function' && !isAutomaticLibraryScanEnabled()) return false;
const now = Date.now();
const cachedGames = Array.isArray(window.lastScannedGames)
? window.lastScannedGames
:((typeof lastScannedGames !== 'undefined' && Array.isArray(lastScannedGames)) ? lastScannedGames:[]);
const hasCachedGames = cachedGames.length > 0;
if (ps3AutoScanBusy) return false;
if (hasCachedGames && (now - ps3LastAutoScanAt) < PS3_AUTO_SCAN_COOLDOWN_MS) return false;
return true;
}

function cancelScheduledAutomaticPs3Scan() {
if (!ps3AutoScanTimer) return;
clearTimeout(ps3AutoScanTimer);
ps3AutoScanTimer = null;
}

function scheduleAutomaticPs3ScanAfterConnect(ip,delayMs = PS3_AUTO_SCAN_CONNECT_DELAY_MS) {
const targetIp = String(ip || '').trim();
if (!targetIp) return false;
if (typeof isAutomaticLibraryScanEnabled === 'function' && !isAutomaticLibraryScanEnabled()) {
cancelScheduledAutomaticPs3Scan();
return false;
}
if (ps3AutoScanTimer) return false;

ps3AutoScanTimer = setTimeout(() => {
ps3AutoScanTimer = null;
const currentIp = String(document.getElementById('ps3-ip')?.value || '').trim();
if (_lastConnectionState !== true || currentIp !== targetIp) return;
if (shouldRunAutomaticPs3Scan()) scanConsoleAndReload(true);
},Math.max(0,Number(delayMs) || PS3_AUTO_SCAN_CONNECT_DELAY_MS));
return true;
}

function revealMyGamesAfterPendingScan() {
if (window.__pendingMyGamesScanReveal !== true || window.isRestoringHistory) return false;
requestAnimationFrame(() => requestAnimationFrame(() => {
if (window.__pendingMyGamesScanReveal !== true || window.isRestoringHistory) return;
const libraryView = document.getElementById('view-library');
const gamesSubview = document.getElementById('subview-games');
const grid = document.getElementById('ps3-local-grid');
const libraryVisible = !!libraryView && window.getComputedStyle(libraryView).display !== 'none';
const gamesVisible = !!gamesSubview && window.getComputedStyle(gamesSubview).display !== 'none';
if (!libraryVisible || !gamesVisible || !grid || !grid.querySelector('.game-card')) return;
if (typeof setupRevealAnimations === 'function') setupRevealAnimations('ps3-local-grid');
window.__pendingMyGamesScanReveal = false;
}));
return true;
}
window.revealMyGamesAfterPendingScan = revealMyGamesAfterPendingScan;

function setPs3ConnectingVisual() {
const globalIcon = document.getElementById('global-status-icon');
if (!globalIcon) return;
const nextClass = "fas fa-circle-notch fa-spin status-dot-base status-dot-connecting";
if (globalIcon.className !== nextClass) globalIcon.className = nextClass;
if (globalIcon.dataset.ps3StatusColor !== 'orange') {globalIcon.dataset.ps3StatusColor = 'orange';globalIcon.style.color = "orange";}
syncBrowseRemoteDownloadStatusFromIpDot();
}

function syncBrowseRemoteDownloadStatusFromIpDot() {
const status = document.getElementById('browse-remote-status');
if (!status) return;
const statusText = document.getElementById('browse-remote-status-text');
const globalIcon = document.getElementById('global-status-icon');
const isConnected = !!(globalIcon && globalIcon.classList.contains('status-dot-connected'));
const nextText = isConnected ? "Connected":"Disconnected";
if (statusText && statusText.textContent !== nextText) statusText.innerText = nextText;
if (status.classList.contains('is-connected') !== isConnected) status.classList.toggle('is-connected',isConnected);
if (typeof window.setSidebarCountPill === 'function') {
const options = {sidebarContext:{activeUser:String(localStorage.getItem('psn_username') || ''),consoleConnected:isConnected}};
window.setSidebarCountPill('games',Array.isArray(window.lastScannedGames) ? window.lastScannedGames.length:0,options);
window.setSidebarCountPill('favorites',Array.isArray(window.favoritesLibrary) ? window.favoritesLibrary.length:0,options);
}
}

let _lastGameTitle = null;

const PS3_PLAYTIME_SYNC_INTERVAL_MS = 60000;
window.__ps3PlayTimeLastSyncAt = Number(window.__ps3PlayTimeLastSyncAt || 0);
window.__ps3PlayTimeLastSyncTitleId = String(window.__ps3PlayTimeLastSyncTitleId || '');

// The local clock, compact badge, and remote profile can request the same
// value several times per tick. Keep just the two latest parsed strings.
const invalidPs3PlayTime = {normalized:'',seconds:-1};
let ps3PlayTimeParseRecent = null,ps3PlayTimeParsePrevious = null;
function parsePs3PlayTimeClient(value) {
const text = String(value || '').trim();
if (ps3PlayTimeParseRecent?.text === text) return ps3PlayTimeParseRecent.result;
if (ps3PlayTimeParsePrevious?.text === text) {
const entry = ps3PlayTimeParsePrevious;
ps3PlayTimeParsePrevious = ps3PlayTimeParseRecent;
ps3PlayTimeParseRecent = entry;
return entry.result;
}
const match = text.match(/^(\d{1,4}):([0-5]\d):([0-5]\d)$/);
const result = match ? {
normalized:`${String(match[1]).padStart(2,'0')}:${match[2]}:${match[3]}`,
seconds:Number(match[1]) * 3600 + Number(match[2]) * 60 + Number(match[3])
}:invalidPs3PlayTime;
if (text.length <= 20) {
ps3PlayTimeParsePrevious = ps3PlayTimeParseRecent;
ps3PlayTimeParseRecent = {text,result};
}
return result;
}

function normalizePs3PlayTimeClient(value) {
return parsePs3PlayTimeClient(value).normalized;
}

function ps3PlayTimeToSeconds(value) {
return parsePs3PlayTimeClient(value).seconds;
}

function formatPs3PlayTimeSeconds(totalSeconds) {
const total = Math.max(0,Math.floor(Number(totalSeconds) || 0));
const hours = Math.floor(total / 3600);
const minutes = Math.floor((total % 3600) / 60);
const seconds = total % 60;
return `${String(hours).padStart(2,'0')}:${String(minutes).padStart(2,'0')}:${String(seconds).padStart(2,'0')}`;
}

window.__localPs3PlayTimeClock = window.__localPs3PlayTimeClock || {baseSeconds:-1,baseAt:0,titleId:''};
window.__localPs3PlayTimeTicker = window.__localPs3PlayTimeTicker || null;
window.__localPs3PlayTimeTargets = Array.isArray(window.__localPs3PlayTimeTargets) ? window.__localPs3PlayTimeTargets:[];

function getActiveLocalPs3TitleId() {
const status = window.myCurrentPS3Status;
return status && status.status === 'playing' ? String(status.titleId || '').toUpperCase().trim():'';
}

function getLocalPs3PlayTimeDisplayValue() {
const status = window.myCurrentPS3Status;
if (!status || status.status !== 'playing') return normalizePs3PlayTimeClient(window.currentPs3PlayTime) || '--:--:--';

const state = window.__localPs3PlayTimeClock;
const activeTitleId = getActiveLocalPs3TitleId();
if (!state || state.baseSeconds < 0 || !state.baseAt || (state.titleId && activeTitleId && state.titleId !== activeTitleId)) {
const fallback = normalizePs3PlayTimeClient(window.currentPs3PlayTime) || '--:--:--';
const seed = ps3PlayTimeToSeconds(fallback);
if (seed < 0) return fallback;
window.__localPs3PlayTimeClock = {baseSeconds:seed,baseAt:Date.now(),titleId:activeTitleId};
}

const clock = window.__localPs3PlayTimeClock;
const elapsed = Math.max(0,Math.floor((Date.now() - clock.baseAt) / 1000));
return formatPs3PlayTimeSeconds(clock.baseSeconds + elapsed);
}

function formatCompactPs3PlayTime(value) {
const seconds = ps3PlayTimeToSeconds(value);
if (seconds < 0) return '';
if (seconds < 60) return '<1m';
const hours = Math.floor(seconds / 3600);
const minutes = Math.floor((seconds % 3600) / 60);
if (hours > 0) return minutes > 0 ? `${hours}h ${minutes}m`:`${hours}h`;
return `${minutes}m`;
}

function isSidebarPlayTimeVisible() {
const pill = document.getElementById('sidebar-playtime-pill');
if (!pill || !pill.classList.contains('is-visible')) return false;
const sidebar = pill.closest('.sidebar');
if (!sidebar) return false;
if (window.innerWidth <= 768 && !sidebar.classList.contains('active')) return false;
const rect = pill.getBoundingClientRect();
return rect.width > 0 && rect.height > 0 && rect.bottom > 0 && rect.right > 0 && rect.top < window.innerHeight && rect.left < window.innerWidth;
}

function syncSidebarPs3PlayTimeBadge() {
const pill = document.getElementById('sidebar-playtime-pill');
const valueEl = document.getElementById('sidebar-playtime-value');
if (!pill || !valueEl) return false;
const playing = !!(window.myCurrentPS3Status && window.myCurrentPS3Status.status === 'playing');
pill.classList.toggle('is-visible',playing);
const ariaHidden = playing ? 'false':'true';
if (pill.getAttribute('aria-hidden') !== ariaHidden) pill.setAttribute('aria-hidden',ariaHidden);
if (!playing) return false;
const compact = formatCompactPs3PlayTime(getLocalPs3PlayTimeDisplayValue());
if (compact && valueEl.textContent !== compact) valueEl.textContent = compact;
return true;
}

function getVisibleLocalPs3PlayTimeTargets() {
const targets = [];
const registerTarget = (el,host,root = host) => {
if (!el) return;
el.__localPs3PlayTimeHost = host || null;
el.__localPs3PlayTimeRoot = root || host || null;
targets.push(el);
};
syncSidebarPs3PlayTimeBadge();
const sidebarTime = document.getElementById('sidebar-playtime-value');
if (sidebarTime && isSidebarPlayTimeVisible()) registerTarget(sidebarTime,document.getElementById('user-profile-trigger'),document.querySelector('.sidebar'));
const profileModal = document.getElementById('modal-sys-profile');
if (profileModal && profileModal.classList.contains('show') && profileModal.style.display !== 'none') {
const profileTime = document.querySelector('#profile-playing-time[data-playtime-local="1"]');
registerTarget(profileTime,profileModal);
}
const libraryView = document.getElementById('view-library');
if (!libraryView || libraryView.style.display === 'none') return targets;
const gamesView = document.getElementById('subview-games');
if (gamesView && gamesView.style.display !== 'none') {
const gameTime = document.querySelector('#ps3-local-grid .game-card.is-playing .my-games-playing-time');
registerTarget(gameTime,gamesView,libraryView);
}
const favsView = document.getElementById('subview-favs');
if (favsView && favsView.style.display !== 'none') {
const favTime = document.querySelector('#ps3-favs-grid .game-card.is-playing .my-games-playing-time');
registerTarget(favTime,favsView,libraryView);
}
return targets;
}

function refreshLocalPs3PlayTimeDisplays(targets = null) {
const status = window.myCurrentPS3Status;
if (!status || status.status !== 'playing') return false;
const value = getLocalPs3PlayTimeDisplayValue();
if (!normalizePs3PlayTimeClient(value)) return false;
let changed = false;
if (window.currentPs3PlayTime !== value) {window.currentPs3PlayTime = value;changed = true;}
const liveTargets = Array.isArray(targets) ? targets:getVisibleLocalPs3PlayTimeTargets();
let compactValue;
liveTargets.forEach(el => {
if (!el) return;
const targetValue = el.dataset && el.dataset.playtimeFormat === 'compact' ? (compactValue ??= formatCompactPs3PlayTime(value)):value;
if (targetValue && el.textContent !== targetValue) {el.textContent = targetValue;changed = true;}
});
return changed;
}

function stopLocalPs3PlayTimeTicker() {
if (window.__localPs3PlayTimeTargets.length) window.__localPs3PlayTimeTargets = [];
if (!window.__localPs3PlayTimeTicker) return;
clearInterval(window.__localPs3PlayTimeTicker);
window.__localPs3PlayTimeTicker = null;
if (!document.hidden) {
const profileTime = getVisibleProfilePlayTimeElement();
if (profileTime && profileTime.dataset.playtimeLocal !== '1') {
setTimeout(() => {
if (!window.__localPs3PlayTimeTicker && isProfilePlayTimeTickerVisible()) startProfilePlayTimeTicker();
},0);
}
}
}

function isLocalPs3PlayTimeTickerNeeded(targets = null) {
if (document.hidden || !window.myCurrentPS3Status || window.myCurrentPS3Status.status !== 'playing') return false;
const liveTargets = Array.isArray(targets) ? targets:getVisibleLocalPs3PlayTimeTargets();
return liveTargets.length > 0;
}

function getCachedLocalPs3PlayTimeTargets() {
let targets = Array.isArray(window.__localPs3PlayTimeTargets) ? window.__localPs3PlayTimeTargets:[];
const targetIsUsable = el => {
if (!el || !el.isConnected) return false;
const host = el.__localPs3PlayTimeHost;
const root = el.__localPs3PlayTimeRoot;
if (host && (!host.isConnected || host.style.display === 'none')) return false;
if (host?.id === 'modal-sys-profile' && !host.classList.contains('show')) return false;
if (root && (!root.isConnected || root.style.display === 'none')) return false;
return true;
};
if (!targets.length || targets.some(el => !targetIsUsable(el))) {
targets = getVisibleLocalPs3PlayTimeTargets();
window.__localPs3PlayTimeTargets = targets;
}
return targets;
}

function startLocalPs3PlayTimeTicker(targets = getVisibleLocalPs3PlayTimeTargets()) {
window.__localPs3PlayTimeTargets = targets;
if (!isLocalPs3PlayTimeTickerNeeded(targets)) {
stopLocalPs3PlayTimeTicker();
return false;
}
refreshLocalPs3PlayTimeDisplays(targets);
if (window.__localPs3PlayTimeTicker) return true;
if (window.__profilePlayTimeTicker) {
clearInterval(window.__profilePlayTimeTicker);
window.__profilePlayTimeTicker = null;
}
window.__localPs3PlayTimeTicker = setInterval(() => {
if (document.hidden || window.myCurrentPS3Status?.status !== 'playing') {
stopLocalPs3PlayTimeTicker();
return;
}
const liveTargets = getCachedLocalPs3PlayTimeTargets();
if (!isLocalPs3PlayTimeTickerNeeded(liveTargets)) {
stopLocalPs3PlayTimeTicker();
return;
}
refreshLocalPs3PlayTimeDisplays(liveTargets);
const profileTime = getVisibleProfilePlayTimeElement();
if (profileTime && profileTime.dataset.playtimeLocal !== '1') refreshProfilePlayTimeTicker(profileTime);
},1000);
return true;
}

function refreshLocalPs3PlayTimeTickerState() {
const targets = getVisibleLocalPs3PlayTimeTargets();
window.__localPs3PlayTimeTargets = targets;
if (!isLocalPs3PlayTimeTickerNeeded(targets)) {
stopLocalPs3PlayTimeTicker();
return false;
}
if (!window.__localPs3PlayTimeTicker) return startLocalPs3PlayTimeTicker(targets);
refreshLocalPs3PlayTimeDisplays(targets);
return true;
}

function syncLocalPs3PlayTimeClock(playTime,updatedAt = Date.now(),titleId = '') {
const seconds = ps3PlayTimeToSeconds(playTime);
if (seconds < 0) return false;
const now = Date.now();
const sourceAt = Number(updatedAt || 0) || now;
const cleanTitleId = String(titleId || getActiveLocalPs3TitleId()).toUpperCase().trim();
const previous = window.__localPs3PlayTimeClock || {baseSeconds:-1,baseAt:0,titleId:''};
const sameGame = !previous.titleId || !cleanTitleId || previous.titleId === cleanTitleId;
const incomingNow = seconds + Math.max(0,Math.floor((now - sourceAt) / 1000));
let nextSeconds = incomingNow;
if (sameGame && previous.baseSeconds >= 0 && previous.baseAt > 0) {
const localNow = previous.baseSeconds + Math.max(0,Math.floor((now - previous.baseAt) / 1000));
nextSeconds = Math.max(localNow,incomingNow);
}
window.__localPs3PlayTimeClock = {baseSeconds:nextSeconds,baseAt:now,titleId:cleanTitleId || previous.titleId || ''};
window.currentPs3PlayTime = formatPs3PlayTimeSeconds(nextSeconds);
refreshLocalPs3PlayTimeTickerState();
return true;
}

function resetLocalPs3PlayTimeClock(clearValue = false) {
stopLocalPs3PlayTimeTicker();
window.__localPs3PlayTimeTargets = [];
window.__localPs3PlayTimeClock = {baseSeconds:-1,baseAt:0,titleId:''};
if (clearValue) window.currentPs3PlayTime = '--:--:--';
syncSidebarPs3PlayTimeBadge();
}

window.getLocalPs3PlayTimeDisplayValue = getLocalPs3PlayTimeDisplayValue;
window.refreshLocalPs3PlayTimeDisplays = refreshLocalPs3PlayTimeDisplays;
window.isLocalPs3PlayTimeTickerNeeded = isLocalPs3PlayTimeTickerNeeded;
window.startLocalPs3PlayTimeTicker = startLocalPs3PlayTimeTicker;
window.stopLocalPs3PlayTimeTicker = stopLocalPs3PlayTimeTicker;
window.refreshLocalPs3PlayTimeTickerState = refreshLocalPs3PlayTimeTickerState;
window.syncSidebarPs3PlayTimeBadge = syncSidebarPs3PlayTimeBadge;

function syncPs3PlayTimePresence(playTime) {
const status = window.myCurrentPS3Status;
if (!status || status.status !== 'playing') return;
if (typeof socketChat === 'undefined' || !socketChat || !socketChat.connected) return;

const titleId = String(status.titleId || '').toUpperCase().trim();
const now = Date.now();
const titleChanged = window.__ps3PlayTimeLastSyncTitleId !== titleId;
const throttled = !titleChanged && now - window.__ps3PlayTimeLastSyncAt < PS3_PLAYTIME_SYNC_INTERVAL_MS;
const clock = window.__localPs3PlayTimeClock;
if (throttled && clock && clock.baseSeconds >= 0 && clock.baseAt && (!clock.titleId || !titleId || clock.titleId === titleId)) return;

const liveValue = (typeof getLocalPs3PlayTimeDisplayValue === 'function')
? getLocalPs3PlayTimeDisplayValue()
:playTime;
const normalized = normalizePs3PlayTimeClient(liveValue) || normalizePs3PlayTimeClient(playTime);
if (!normalized || throttled) return;

window.__ps3PlayTimeLastSyncAt = now;
window.__ps3PlayTimeLastSyncTitleId = titleId;
status.playTime = normalized;
status.playTimeUpdatedAt = now;

socketChat.emit('ps3_playtime_update',{
titleId,
playTime:normalized
});
}

function escapeProfilePlayingText(value) {
return String(value == null ? '':value).replace(/[&<>"']/g,function(ch) {
return ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'})[ch];
});
}

window.openProfilePlayingGame = function(titleId = '',title = '') {
if (typeof playUiClick === 'function') playUiClick();
const searchId = String(titleId || '').trim().toUpperCase();
const searchTitle = String(title || '').trim();
let resolved = null;

if (window.psnStoreCache && typeof window.findExactLibraryStoreMatchForItem === 'function') {
if (searchId) {
resolved = window.findExactLibraryStoreMatchForItem({
id:searchId,
titleId:searchId,
title:searchTitle,
name:searchTitle
},{});
}
const hasAuthoritativePsnTitleId = /^[BN][A-Z0-9]{8}$/.test(searchId);
if (!resolved && searchTitle && !hasAuthoritativePsnTitleId) {
resolved = window.findExactLibraryStoreMatchForItem({
title:searchTitle,
name:searchTitle,
cleanName:searchTitle
},{});
}
}

if (resolved && resolved.item) {
const matched = resolved.item;
const resolvedId = String(matched.id || matched.titleId || matched.titleID || matched.titleid || searchId || '').trim().toUpperCase();
const resolvedContentId = String(matched.contentId || matched.contentID || '').trim();
if (typeof searchGameOnSite === 'function') searchGameOnSite(resolvedId,null,resolved.category || null,searchTitle,resolvedContentId);
return;
}

if (typeof searchGameOnSite === 'function') searchGameOnSite(searchId,null,null,searchTitle);
};

function buildProfilePlayingMarkup(ps3,isMe) {
const titleId = escapeProfilePlayingText(ps3 && ps3.titleId || '');
const title = escapeProfilePlayingText(ps3 && ps3.title || 'Unknown Game');
return `<a href="javascript:void(0)" data-playing-title-id="${titleId}" data-playing-title="${title}" onclick="openProfilePlayingGame(this.dataset.playingTitleId, this.dataset.playingTitle)" class="playing-link profile-playing-title" title="${title}" style="color:inherit; font-weight:bold; text-decoration:underline;">${title}</a>${buildProfilePlayTimePill(ps3,isMe)}`;
}

function buildProfilePlayTimePill(ps3,isMe) {
const raw = isMe ? getLocalPs3PlayTimeDisplayValue():normalizePs3PlayTimeClient(ps3 && ps3.playTime);
if (!isMe && !raw) return '';

const updatedAt = isMe ? 0:(Number(ps3 && ps3.playTimeUpdatedAt) || 0);
const displayValue = raw || '--:--:--';
return ` <span class="profile-playing-time-pill" title="Time played in the current game session" style="white-space:nowrap; display:inline-flex; align-items:center; gap:3px; margin-left:7px; color:#17202b; font-size:.82em; font-weight:700; line-height:1; background:rgba(255,255,255,.94); border:1px solid rgba(255,255,255,.98); border-radius:999px; padding:2px 6px; box-shadow:0 1px 4px rgba(0,0,0,.18),inset 0 1px 0 #fff; vertical-align:middle; transform:none;"><i class="far fa-clock" style="font-size:.92em;"></i><span id="profile-playing-time" data-playtime-local="${isMe ? '1':'0'}" data-playtime-base="${displayValue}" data-playtime-updated-at="${updatedAt}">${displayValue}</span></span>`;
}

function renderProfilePs3Status(user = {},isMe = false,baseBorderColor = '') {
const playingElem = document.getElementById('card-playing');
const avatar = document.getElementById('card-avatar');
if (!playingElem) return baseBorderColor;
const online = user.online === true;
const ps3 = user.ps3Status && typeof user.ps3Status === 'object' ? user.ps3Status:null;
const status = String(ps3 && ps3.status || '');
let borderColor = baseBorderColor || (online ? '#4caf50':'#8b96a8');

if (!online || !ps3 || (status !== 'playing' && status !== 'idle')) {
if (playingElem.style.display !== 'none') playingElem.style.display = 'none';
if (typeof stopProfilePlayTimeTicker === 'function') stopProfilePlayTimeTicker();
} else {
playingElem.style.display = 'flex';
playingElem.style.fontWeight = 'bold';
if (status === 'playing') {
borderColor = isMe ? 'var(--ps-blue)':'#FF1493';
playingElem.style.color = borderColor;
const nextPlayingHtml = buildProfilePlayingMarkup(ps3,isMe);
if (playingElem.innerHTML !== nextPlayingHtml) playingElem.innerHTML = nextPlayingHtml;
if (typeof startProfilePlayTimeTicker === 'function') startProfilePlayTimeTicker();
} else {
borderColor = '#ffa500';
playingElem.style.display = 'none';
if (typeof stopProfilePlayTimeTicker === 'function') stopProfilePlayTimeTicker();
}
}
const statusText = document.getElementById('card-status-text');
const statusContainer = document.getElementById('card-status-container');
if (online && statusText && statusContainer && !/Banned/.test(statusText.textContent || '')) {
const activity = getPsnPresenceActivity(user,isMe);
const next = activity.kind === 'playing' ? 'Status: 🎮 Playing':'Status: ' + activity.text;
if (statusText.textContent !== next) statusText.textContent = next;
statusContainer.style.color = activity.color;
}
if (avatar) avatar.style.borderColor = borderColor;
return borderColor;
}

function refreshProfilePlayTimeTicker(el = document.getElementById('profile-playing-time')) {
if (!el) return false;

if (el.dataset.playtimeLocal === '1') {
refreshLocalPs3PlayTimeDisplays();
return true;
}

const base = ps3PlayTimeToSeconds(el.dataset.playtimeBase || el.textContent);
if (base < 0) return true;

const updatedAt = Number(el.dataset.playtimeUpdatedAt || 0);
const elapsed = updatedAt > 0 ? Math.max(0,Math.floor((Date.now() - updatedAt) / 1000)):0;
const nextText = formatPs3PlayTimeSeconds(base + elapsed);
if (el.textContent !== nextText) el.textContent = nextText;
return true;
}

function stopProfilePlayTimeTicker() {
const hadTicker = !!window.__profilePlayTimeTicker;
if (hadTicker) {
clearInterval(window.__profilePlayTimeTicker);
window.__profilePlayTimeTicker = null;
}
if (hadTicker) {
setTimeout(() => {
if (typeof window.refreshLocalPs3PlayTimeTickerState === 'function') window.refreshLocalPs3PlayTimeTickerState();
},0);
}
}

function getVisibleProfilePlayTimeElement() {
if (document.hidden) return null;
const modal = document.getElementById('modal-sys-profile');
if (!modal || !modal.classList.contains('show') || (modal.style.display !== 'flex' && modal.style.display !== 'block')) return null;
return document.getElementById('profile-playing-time');
}

function isProfilePlayTimeTickerVisible() {
return !!getVisibleProfilePlayTimeElement();
}

function startProfilePlayTimeTicker() {
stopProfilePlayTimeTicker();
const el = document.getElementById('profile-playing-time');
if (el && el.dataset.playtimeLocal === '1') {
if (!startLocalPs3PlayTimeTicker()) refreshLocalPs3PlayTimeDisplays();
return;
}
if (!refreshProfilePlayTimeTicker(el)) return;
if (window.__localPs3PlayTimeTicker) return;

window.__profilePlayTimeTicker = setInterval(() => {
const target = getVisibleProfilePlayTimeElement();
if (!target || !refreshProfilePlayTimeTicker(target)) stopProfilePlayTimeTicker();
},1000);
}

document.addEventListener('visibilitychange',() => {
if (document.hidden) {
stopProfilePlayTimeTicker();
stopLocalPs3PlayTimeTicker();
return;
}
refreshLocalPs3PlayTimeTickerState();
if (isProfilePlayTimeTickerVisible()) startProfilePlayTimeTicker();
});

function applyPs3DisconnectedUi(favDot,globalIcon,btnConnect,btnShutdown) {
if (typeof window.invalidatePS3LibraryRefresh === 'function') window.invalidatePS3LibraryRefresh();
if (favDot && favDot.style.display !== 'none') favDot.style.display = 'none';
if (globalIcon) {
if (globalIcon.dataset.ps3StatusColor !== '#ff4444') {globalIcon.dataset.ps3StatusColor = '#ff4444';globalIcon.style.color = '#ff4444';}
const nextClass = 'fas fa-circle status-dot-base status-dot-disconnected';
if (globalIcon.className !== nextClass) globalIcon.className = nextClass;
}
syncBrowseRemoteDownloadStatusFromIpDot();
if (btnConnect && btnConnect.style.display !== 'flex') btnConnect.style.display = 'flex';
if (btnShutdown && btnShutdown.style.display !== 'none') btnShutdown.style.display = 'none';
if (_lastConnectionState !== false) {
const wasConnectedBeforeOffline = _lastConnectionState === true;
_lastConnectionState = false;
if (wasConnectedBeforeOffline) playPs3OfflineSound();
onConnectionChanged(false);
window.psnRefreshChatPlaying?.();
}
}

let ps3CurrentGameHeadingCache = null;

function parseCurrentPs3GameFromWebmanHtml(html = '') {
const source = String(html || '');
const h2Match = source.match(/<h2\b[^>]*>([\s\S]*?)<\/h2>/i);
if (!h2Match) return null;
const heading = h2Match[1];
if (ps3CurrentGameHeadingCache?.heading === heading) {
const value = ps3CurrentGameHeadingCache.value;
return value ? {...value}:null;
}
const anchors = [];
const anchorRegex = /<a\b[^>]*>([\s\S]*?)<\/a>/gi;
let match;
while (anchors.length < 2 && (match = anchorRegex.exec(heading))) {
anchors.push(decodeConsoleHtmlEntities(String(match[1] || '').replace(/<[^>]+>/g,' ')).replace(/\s+/g,' ').trim());
}
const value = anchors.length >= 2 && anchors[0] ? {titleId:anchors[0],rawTitle:anchors[1] || ''}:null;
ps3CurrentGameHeadingCache = {heading,value};
return value ? {...value}:null;
}

let ps3PlayingIdentityCache = null;

function getPs3PlayingIdentity(playingInfo) {
const {titleId,rawTitle} = playingInfo;
if (ps3PlayingIdentityCache?.titleId === titleId && ps3PlayingIdentityCache.rawTitle === rawTitle) return ps3PlayingIdentityCache;
const versionMatch = rawTitle.match(/\s+v?(\d{1,2}\.\d{1,2})$/i);
const appVersion = versionMatch ? normalizeGameVersion(versionMatch[1]):'';
const cleanTitle = rawTitle.replace(/\s+v?\d{1,2}\.\d{1,2}$/i,'').trim();
return ps3PlayingIdentityCache = {titleId,rawTitle,appVersion,cleanTitle};
}

function parseCurrentPs3PlayTimeFromWebmanHtml(html = '') {
const source = String(html || '');
const patterns = [
/<label[^>]*title\s*=\s*(["'])Play\1[^>]*>[\s\S]{0,180}?<\/label>\s*(\d{1,4}:\d{2}:\d{2})/i,
/title\s*=\s*(["'])Play\1[\s\S]{0,220}?(\d{1,4}:\d{2}:\d{2})/i
];
for (const regex of patterns) {
const match = source.match(regex);
const value = match ? normalizePs3PlayTimeClient(match[2] || ''):'';
if (value) return value;
}
return '';
}

function isSamePs3RuntimeStatus(a,b) {
if (a === b) return true;
if (!a || !b) return false;
return String(a.status || '') === String(b.status || '') &&
String(a.title || '') === String(b.title || '') &&
String(a.titleId || '') === String(b.titleId || '') &&
String(a.appVersion || '') === String(b.appVersion || '') &&
String(a.playTime || '') === String(b.playTime || '') &&
(Number(a.playTimeUpdatedAt || 0) || 0) === (Number(b.playTimeUpdatedAt || 0) || 0);
}

function stopConnectionMonitorRuntime() {
if (connectionMonitorTimer) {
clearInterval(connectionMonitorTimer);
connectionMonitorTimer = null;
}
ps3PingRequestRevision++;
if (ps3PingAbortController) {
try {ps3PingAbortController.abort();} catch (e) {}
ps3PingAbortController = null;
}
ps3PingInFlight = false;
}

async function pingConsole() {
if (ps3PingInFlight) return;
if (typeof isUserSessionReadyForConsole === 'function' && !isUserSessionReadyForConsole()) return;
ps3PingInFlight = true;
const pingRevision = ps3PingRequestRevision;
const pingUsername = String(localStorage.getItem('psn_username') || '').trim();

const ipInput = document.getElementById('ps3-ip');
const ip = String(ipInput?.value || '').trim();
const isCurrentPing = () => pingRevision === ps3PingRequestRevision
&& String(localStorage.getItem('psn_username') || '').trim() === pingUsername
&& String(document.getElementById('ps3-ip')?.value || '').trim() === ip
&& (typeof isUserSessionReadyForConsole !== 'function' || isUserSessionReadyForConsole());
if (!ip) {
ps3PingInFlight = false;
ps3ConnectionMisses = 0;
if (ps3NoIpUiStable && _lastConnectionState === false && window.myCurrentPS3Status === null) return;

if (typeof setCompanionPluginProDetected === 'function') setCompanionPluginProDetected(false);
if (window.myCurrentPS3Status !== null) {
const previousPlayingStatus = window.myCurrentPS3Status;
window.myCurrentPS3Status = null;
window.psnRefreshChatPlaying?.();
if (typeof window.refreshBrowsePlayingCards === 'function') window.refreshBrowsePlayingCards(previousPlayingStatus,null);
else if (typeof window.refreshStoreInstalledChecks === 'function') window.refreshStoreInstalledChecks();
if (typeof window.syncConsoleLibraryPlayingState === 'function') window.syncConsoleLibraryPlayingState(previousPlayingStatus,null);
if (typeof broadcastProfileUpdate === 'function') broadcastProfileUpdate();
if (typeof socketChat !== 'undefined' && socketChat && socketChat.connected) {
if (typeof updateGlobalOnlineStatus === 'function') updateGlobalOnlineStatus('online');
}
}

const libraryView = document.getElementById('view-library');
const gamesView = document.getElementById('subview-games');
if (libraryView?.style.display === 'block' && (gamesView?.style.display === 'block' || gamesView?.style.display === 'flex')) {
const searchBar = document.querySelector('.search-bar');
setPsnStyleIfChanged(searchBar,'display','none');
}

applyPs3DisconnectedUi(
document.getElementById('fav-dot'),
document.getElementById('global-status-icon'),
document.getElementById('btn-connect-ps3'),
document.getElementById('btn-shutdown-ps3')
);
ps3NoIpUiStable = true;
return;
}

ps3NoIpUiStable = false;
const globalIcon = document.getElementById('global-status-icon');
const btnConnect = document.getElementById('btn-connect-ps3');
const btnShutdown = document.getElementById('btn-shutdown-ps3');
const favDot = document.getElementById('fav-dot');

const searchBar = document.querySelector('.search-bar');
const isLibraryActive = document.getElementById('view-library')?.style.display === 'block';
const gamesSubview = document.getElementById('subview-games');
const isGamesSubActive = gamesSubview?.style.display === 'block' || gamesSubview?.style.display === 'flex';
const shouldManageSearch = isLibraryActive && isGamesSubActive;

let controller = null;
let timeoutId = null;
try {
controller = new AbortController();
ps3PingAbortController = controller;
timeoutId = setTimeout(() => controller.abort(),3000);
const res = await fetch(`http://${ip}/cpursx.ps3`,{signal:controller.signal,cache:'no-store'});
const html = await res.text();
if (!isCurrentPing()) return;
window.__latestWebmanHealthHtml = html;
const monitorLiveVisible = typeof isVisibleConsoleLibrarySection === 'function'
? (isVisibleConsoleLibrarySection('view-library') && isVisibleConsoleLibrarySection('subview-monitor'))
:false;
if (monitorLiveVisible && typeof updateConsoleDashboardFromWebmanHtml === 'function') updateConsoleDashboardFromWebmanHtml(html,true);

ps3ConnectionMisses = 0;

if (globalIcon) {
if (globalIcon.dataset.ps3StatusColor !== '#4caf50') {globalIcon.dataset.ps3StatusColor = '#4caf50';globalIcon.style.color = "#4caf50";}
const nextClass = "fas fa-circle status-dot-base status-dot-connected";
if (globalIcon.className !== nextClass) globalIcon.className = nextClass;
}
syncBrowseRemoteDownloadStatusFromIpDot();
if (btnConnect && btnConnect.style.display !== 'none') btnConnect.style.display = 'none';
if (btnShutdown && btnShutdown.style.display !== 'flex') btnShutdown.style.display = 'flex';

if (_lastConnectionState !== true) {
_lastConnectionState = true;
window.psnRefreshChatPlaying?.();
sendConnectionPopup(ip);
scheduleAutomaticPs3ScanAfterConnect(ip);

if (typeof window.refreshCategoryDot === 'function') {
window.refreshCategoryDot('favorites');
} else {
const isFavView = document.getElementById('subview-favs')?.style.display === 'block';
if (favDot && loadState('psn_fav_dot') === 'true' && !isFavView) {
favDot.style.display = 'block';
}
}
onConnectionChanged(true);
if (typeof syncFpsCounterOnConnect === 'function') {
syncFpsCounterOnConnect(ip);
}
}

if (shouldManageSearch && searchBar && searchBar.style.display !== 'flex') {
searchBar.style.display = 'flex';
}

const playingInfo = parseCurrentPs3GameFromWebmanHtml(html);
let currentStatus = {status:'idle',title:'On XMB™'};

if (playingInfo) {
const {titleId,appVersion,cleanTitle} = getPs3PlayingIdentity(playingInfo);
const previousPlayingStatus = window.myCurrentPS3Status;
const samePlayingGame = previousPlayingStatus && previousPlayingStatus.status === 'playing' &&
((previousPlayingStatus.titleId && previousPlayingStatus.titleId === titleId) || previousPlayingStatus.title === cleanTitle);
const previousPlayTime = samePlayingGame ? normalizePs3PlayTimeClient(previousPlayingStatus.playTime):'';
currentStatus = {status:'playing',titleId:titleId,title:cleanTitle,appVersion:appVersion};
if (previousPlayTime) {
currentStatus.playTime = previousPlayTime;
currentStatus.playTimeUpdatedAt = Number(previousPlayingStatus.playTimeUpdatedAt || 0) || Date.now();
} else {
const livePlayTime = normalizePs3PlayTimeClient(window.currentPs3PlayTime);
if (livePlayTime) {
currentStatus.playTime = livePlayTime;
currentStatus.playTimeUpdatedAt = Date.now();
}
}
if (typeof updateLibraryLastPlayed === 'function') {
updateLibraryLastPlayed(cleanTitle,titleId);
}
}

if (!isSamePs3RuntimeStatus(currentStatus,window.myCurrentPS3Status)) {
const previousStatus = window.myCurrentPS3Status;
window.myCurrentPS3Status = currentStatus;
window.psnRefreshChatPlaying?.();
_lastGameTitle = currentStatus.title;
if (currentStatus.status === 'playing') {
const localSeed = normalizePs3PlayTimeClient(currentStatus.playTime) || normalizePs3PlayTimeClient(window.currentPs3PlayTime);
if (localSeed) syncLocalPs3PlayTimeClock(localSeed,Number(currentStatus.playTimeUpdatedAt || 0) || Date.now(),currentStatus.titleId || '');
else startLocalPs3PlayTimeTicker();
} else {
resetLocalPs3PlayTimeClock(true);
}
if (typeof window.refreshBrowsePlayingCards === 'function') window.refreshBrowsePlayingCards(previousStatus,currentStatus);
else if (typeof window.refreshStoreInstalledChecks === 'function') window.refreshStoreInstalledChecks();
if (typeof window.syncConsoleLibraryPlayingState === 'function') window.syncConsoleLibraryPlayingState(previousStatus,currentStatus);

if (typeof broadcastProfileUpdate === 'function') broadcastProfileUpdate();
if (typeof isOnlinePlayersModalVisible === 'function' && isOnlinePlayersModalVisible() && typeof renderOnlineList === 'function') renderOnlineList();
if (typeof socketChat !== 'undefined' && socketChat && socketChat.connected) {
if (typeof updateGlobalOnlineStatus === 'function') updateGlobalOnlineStatus('online');
}
}

if (currentStatus.status === 'playing') {
if (typeof checkTrophyProgress === 'function') checkTrophyProgress('play_game_connected',1);
const polledPlayTime = parseCurrentPs3PlayTimeFromWebmanHtml(html);
if (polledPlayTime) syncLocalPs3PlayTimeClock(polledPlayTime,Date.now(),currentStatus.titleId || '');
syncPs3PlayTimePresence(window.currentPs3PlayTime);
}
const ps3HealthSnapshot = {ip,at:Date.now(),xmb:currentStatus.status === 'idle'};
window.__ps3QueueHealthPing = ps3HealthSnapshot;
try {window.ps3DownloadQueueOnConsolePing?.(ps3HealthSnapshot);} catch (e) {console.warn('PS3 queue ping callback',e);}
try {window.psnFileManagerPkgOnConsolePing?.(ps3HealthSnapshot);} catch (e) {console.warn('File Manager PKG monitor',e);}

} catch (err) {
if (!isCurrentPing()) return;
ps3ConnectionMisses++;

if (_lastConnectionState === true && ps3ConnectionMisses < PS3_OFFLINE_MISSES_REQUIRED) {
setPs3ConnectingVisual();
ps3PingInFlight = false;
return;
}

if (shouldManageSearch && searchBar && searchBar.style.display !== 'none') {
searchBar.style.display = 'none';
}

if (window.myCurrentPS3Status !== null) {
const previousPlayingStatus = window.myCurrentPS3Status;
window.myCurrentPS3Status = null;
window.psnRefreshChatPlaying?.();
_lastGameTitle = null;
resetLocalPs3PlayTimeClock(true);
if (typeof window.refreshBrowsePlayingCards === 'function') window.refreshBrowsePlayingCards(previousPlayingStatus,null);
else if (typeof window.refreshStoreInstalledChecks === 'function') window.refreshStoreInstalledChecks();
if (typeof window.syncConsoleLibraryPlayingState === 'function') window.syncConsoleLibraryPlayingState(previousPlayingStatus,null);
if (typeof broadcastProfileUpdate === 'function') broadcastProfileUpdate();
if (typeof socketChat !== 'undefined' && socketChat && socketChat.connected) {
if (typeof updateGlobalOnlineStatus === 'function') updateGlobalOnlineStatus('online');
}
}
applyPs3DisconnectedUi(favDot,globalIcon,btnConnect,btnShutdown);
} finally {
if (timeoutId !== null) clearTimeout(timeoutId);
if (ps3PingAbortController === controller) ps3PingAbortController = null;
if (pingRevision === ps3PingRequestRevision) ps3PingInFlight = false;
}
}

function isVisibleConsoleLibrarySection(id) {
if (typeof isPsnDomSectionVisible === 'function') return isPsnDomSectionVisible(id);
const el = document.getElementById(id);
return !!(el && window.getComputedStyle(el).display !== 'none');
}

function onConnectionChanged(isConnected) {
if (isConnected && isRevivedPlayersOnlineViewActive() && PSN_STATIC_NAV_DOM.onlineRevived?.style.display === 'block') {
window.ensureProfileSectionHydrated?.('library',{reason:'open-revived'});
}
syncBrowseRemoteDownloadStatusFromIpDot();
if (typeof updateAutomaticLibraryScanStatus === 'function') updateAutomaticLibraryScanStatus(isConnected);
if (typeof window.refreshVisibleFavoriteCardsFromProfileSync === 'function') window.refreshVisibleFavoriteCardsFromProfileSync();
if (typeof window.refreshStoreInstalledChecksAfterConnectionChange === 'function') window.refreshStoreInstalledChecksAfterConnectionChange();
else if (typeof window.refreshStoreInstalledChecks === 'function') window.refreshStoreInstalledChecks();

if (!isVisibleConsoleLibrarySection('view-library')) return;

const gamesVisible = isVisibleConsoleLibrarySection('subview-games');
const filesVisible = isVisibleConsoleLibrarySection('subview-files');
const favsVisible = isVisibleConsoleLibrarySection('subview-favs');
const monitorVisible = isVisibleConsoleLibrarySection('subview-monitor');

if (gamesVisible) {
const gamesSubview = document.getElementById('subview-games');
if (isConnected) {
if (gamesSubview) gamesSubview.classList.remove('my-games-offline');
const cachedGames = (typeof lastScannedGames !== 'undefined' && Array.isArray(lastScannedGames)) ? lastScannedGames:[];
if (cachedGames.length > 0) {
if (typeof window.applyLibraryFilters === 'function') window.applyLibraryFilters(true);
else if (typeof renderLocalLibrary === 'function') renderLocalLibrary(cachedGames,true,true);
}
}
Promise.resolve(refreshPS3Library()).catch(err => console.warn('[PS3 Library] Reconnect refresh failed:',err));
}

if (filesVisible && typeof explorePath === 'function') explorePath(currentPath || '/');
if (favsVisible && typeof updateFavoritesLibraryUI === 'function') updateFavoritesLibraryUI(true);
if (monitorVisible && typeof updateConsoleDashboardUI === 'function') updateConsoleDashboardUI();
}

function startConnectionMonitor() {
if (typeof isUserSessionReadyForConsole === 'function' && !isUserSessionReadyForConsole()) return;
stopConnectionMonitorRuntime();
pingConsole();
connectionMonitorTimer = setInterval(pingConsole,5000);
}

function sendConnectionPopup(ip) {
if (!ip || window.__ps3ConnectionPopupSentThisSession) return false;
window.__ps3ConnectionPopupSentThisSession = true;

const message = "PlayStation%20Network%20Database:%20Connected!";
const url = `http://${ip}/popup.ps3?${message}&icon=0&snd=8`;

fetch(url,{mode:'no-cors'}).catch(err => {
window.__ps3ConnectionPopupSentThisSession = false;
console.error("Error sending popup:",err);
});
return true;
}


const ARTEMIS_CHEATS_TREE_URL = "https://api.github.com/repos/PS3-Pro/PSN-Content/git/trees/main?recursive=1";
const ARTEMIS_CHEATS_RAW_BASE = "https://raw.githubusercontent.com/PS3-Pro/PSN-Content/main/";
let artemisCheatsIndexPromise = null;
window.artemisCheatsIndex = window.artemisCheatsIndex || null;
window.currentArtemisCheatState = null;

function normalizeGameVersion(value) {
const raw = String(value || "").trim().replace(/^v/i,"").replace(/^av/i,"");
const match = raw.match(/(\d{1,2})\.(\d{1,2})/);
if (!match) return "";
return `${match[1].padStart(2,"0")}.${match[2].padStart(2,"0")}`;
}

function escapeArtemisHtml(value) {
return String(value || "")
.replace(/&/g,"&amp;")
.replace(/</g,"&lt;")
.replace(/>/g,"&gt;")
.replace(/"/g,"&quot;")
.replace(/'/g,"&#039;");
}

function getArtemisTitleIds(value) {
return [...new Set((String(value || "").match(/\b[A-Z]{4}\d{5}\b/gi) || []).map(id => id.toUpperCase()))];
}

function getArtemisFileMeta(path) {
const fileName = path.split('/').pop() || path;
const titleIds = getArtemisTitleIds(fileName);
const appVersions = [...new Set([...fileName.matchAll(/\bav\s*(\d{1,2}\.\d{1,2})\b/gi)].map(m => normalizeGameVersion(m[1])).filter(Boolean))];
const versions = [...new Set([...fileName.matchAll(/(?:^|\s)v?\s*(\d{1,2}\.\d{1,2})(?=\s|\.ncl|$)/gi)].map(m => normalizeGameVersion(m[1])).filter(Boolean))]
.filter(v => !appVersions.includes(v) || !new RegExp(`av\\s*${v.replace('.','\\.')}`,'i').test(fileName));

return {path,fileName,titleIds,versions,appVersions};
}

async function loadArtemisCheatsIndex(forceReload = false) {
if (!forceReload && Array.isArray(window.artemisCheatsIndex)) return window.artemisCheatsIndex;
if (!forceReload && artemisCheatsIndexPromise) return artemisCheatsIndexPromise;

artemisCheatsIndexPromise = fetch(ARTEMIS_CHEATS_TREE_URL,{cache:'force-cache'})
.then(res => {
if (!res.ok) throw new Error(`GitHub returned ${res.status}`);
return res.json();
})
.then(data => {
const files = (data.tree || [])
.filter(item => item && item.type === 'blob' && item.path && item.path.startsWith('resources/database/cheats/') && item.path.toLowerCase().endsWith('.ncl'))
.map(item => getArtemisFileMeta(item.path))
.filter(item => item.titleIds.length > 0);

window.artemisCheatsIndex = files;
return files;
});

return artemisCheatsIndexPromise;
}

function getArtemisCandidateScore(file,titleId,appVersion) {
let score = 0;
const cleanId = String(titleId || "").toUpperCase();
const cleanVersion = normalizeGameVersion(appVersion);

if (!file.titleIds.includes(cleanId)) return -1;
score += 1000;

if (cleanVersion) {
if (file.appVersions.includes(cleanVersion)) score += 300;
if (file.versions.includes(cleanVersion)) score += 180;
if (!file.versions.length && !file.appVersions.length) score += 30;
} else if (!file.versions.length && !file.appVersions.length) {
score += 25;
}

const exactSingleId = file.titleIds.length === 1 && file.titleIds[0] === cleanId;
if (exactSingleId) score += 20;
return score;
}

function getArtemisVersionLabel(file) {
const parts = [];
if (file.versions.length) parts.push(`Game v${file.versions.join(', v')}`);
if (file.appVersions.length) parts.push(`App v${file.appVersions.join(', v')}`);
return parts.length ? parts.join(' / '):'Version not specified';
}

function findArtemisCheatCandidates(index,titleId,appVersion) {
return (index || [])
.map(file => ({...file,score:getArtemisCandidateScore(file,titleId,appVersion)}))
.filter(file => file.score >= 0)
.sort((a,b) => b.score - a.score || a.fileName.localeCompare(b.fileName));
}

function getRawArtemisUrl(path) {
return ARTEMIS_CHEATS_RAW_BASE + path.split('/').map(part => encodeURIComponent(part)).join('/');
}

function parseArtemisNcl(text) {
const normalized = String(text || "").replace(/\r\n/g,"\n").replace(/\r/g,"\n").trim();
if (!normalized) return [];

return normalized
.split(/\n\s*#\s*(?:\n|$)/g)
.map(block => block.trim())
.filter(Boolean)
.map((block,index) => {
const lines = block.split('\n').map(line => line.trimEnd());
const nonEmpty = lines.map(line => line.trim()).filter(Boolean);
const name = nonEmpty[0] || `Cheat ${index + 1}`;
let author = '';
if (nonEmpty[1] && /^[01]$/.test(nonEmpty[1]) && nonEmpty[2] && !/^[0-9A-FBD]{1}\s/i.test(nonEmpty[2])) {
author = nonEmpty[2];
}
return {index,name,author,body:block};
});
}

function renderArtemisStatus(message,type = 'info') {
const status = document.getElementById('artemis-cheats-status');
if (!status) return;
const colors = {info:'var(--text-muted)',ok:'#4caf50',warn:'#ffcc00',error:'#ff4444'};
status.style.color = colors[type] || colors.info;
status.innerHTML = message;
}

function renderArtemisCheatRows() {
const state = window.currentArtemisCheatState;
const list = document.getElementById('artemis-cheats-list');
if (!state || !list) return;

if (!state.cheats || !state.cheats.length) {
list.innerHTML = `
				<div class="artemis-empty-state">
					<i class="fas fa-exclamation-triangle"></i>
					<div>No readable cheats were found in this NCL.</div>
				</div>`;
return;
}

list.innerHTML = state.cheats.map(cheat => `
			<label class="artemis-cheat-row" onmouseenter="if(typeof playUiHover === 'function') playUiHover()">
				<div class="artemis-cheat-info">
					<div class="artemis-cheat-name">${escapeArtemisHtml(cheat.name)}</div>
					${cheat.author ? `<div class="artemis-cheat-author">${escapeArtemisHtml(cheat.author)}</div>`:''}
				</div>
				<input type="checkbox" class="artemis-cheat-toggle" data-cheat-index="${cheat.index}" onchange="if(this.checked){ if(typeof playUiSwitchOn === 'function') playUiSwitchOn(); } else { if(typeof playUiSwitchOff === 'function') playUiSwitchOff(); }">
				<span class="artemis-switch"><span></span></span>
			</label>
		`).join('');
}

async function loadSelectedArtemisFile(path) {
const state = window.currentArtemisCheatState;
if (!state) return;

const selected = state.candidates.find(file => file.path === path) || state.candidates[0];
if (!selected) return;

state.selectedFile = selected;
state.cheats = [];
renderArtemisStatus(`<i class="fas fa-circle-notch fa-spin"></i> Loading ${escapeArtemisHtml(selected.fileName)}...`);

const list = document.getElementById('artemis-cheats-list');
if (list) {
list.innerHTML = `
				<div class="artemis-loading-state">
					<i class="fas fa-circle-notch fa-spin"></i>
					<div>Reading NCL file...</div>
				</div>`;
}

let text;
try {
const res = await fetch(getRawArtemisUrl(selected.path),{cache:'force-cache'});
if (!res.ok) throw new Error(`Could not load NCL (${res.status})`);
text = await res.text();
} catch (err) {
console.error('[ARTEMIS] NCL download failed:',err);
renderArtemisStatus(`<i class="fas fa-times-circle"></i> Failed to load cheat file.`,'error');
if (list) {
list.innerHTML = `
					<div class="artemis-empty-state">
						<i class="fas fa-plug-circle-xmark"></i>
						<div>Could not download the NCL from GitHub.</div>
					</div>`;
}
return;
}

try {
state.rawText = text;
state.cheats = parseArtemisNcl(text);

const meta = `${escapeArtemisHtml(getArtemisVersionLabel(selected))} • ${state.cheats.length} cheat${state.cheats.length === 1 ? '':'s'}`;
renderArtemisStatus(`<i class="fas fa-check-circle"></i> ${meta}`,'ok');
renderArtemisCheatRows();
} catch (err) {
console.error('[ARTEMIS] NCL read/parse failed:',err);
renderArtemisStatus(`<i class="fas fa-times-circle"></i> Failed to read cheat file.`,'error');
if (list) {
list.innerHTML = `
					<div class="artemis-empty-state">
						<i class="fas fa-exclamation-triangle"></i>
						<div>Could not read the NCL file.</div>
					</div>`;
}
}
}
window.loadSelectedArtemisFile = loadSelectedArtemisFile;

function getSelectedArtemisCheats() {
const state = window.currentArtemisCheatState;
if (!state || !Array.isArray(state.cheats)) return [];
const selectedIndexes = new Set(Array.from(document.querySelectorAll('#artemis-cheats-list .artemis-cheat-toggle:checked'))
.map(input => Number(input.dataset.cheatIndex))
.filter(Number.isFinite));
return state.cheats.filter(cheat => selectedIndexes.has(cheat.index));
}

function getSelectedArtemisNclText() {
const selectedBlocks = getSelectedArtemisCheats().map(cheat => cheat.body.trim()).filter(Boolean);
return selectedBlocks.length ? `${selectedBlocks.join('\n#\n')}\n#\n`:"";
}

async function sendWebmanCommand(path) {
const ip = document.getElementById('ps3-ip')?.value?.trim();
if (!ip) throw new Error('PS3 IP is empty.');
await fetch(`http://${ip}${path}`,{mode:'no-cors',cache:'no-store'});
}


window.applySelectedArtemisCheats = async function() {
const selectedCheats = getSelectedArtemisCheats();
const nclText = getSelectedArtemisNclText();
if (!nclText) {
if (typeof playUiError === 'function') playUiError();
renderArtemisStatus(`<i class="fas fa-exclamation-circle"></i> Select at least one cheat first.`,'warn');
return;
}

const webmanText = nclText.replace(/\r/g,'').replace(/\n/g,'|');
if (webmanText.length > 7000) {
if (typeof playUiError === 'function') playUiError();
renderArtemisStatus(`<i class="fas fa-exclamation-triangle"></i> Too many cheats selected. Select fewer to keep the webMAN write URL safe.`,'warn');
return;
}

try {
if (typeof playUiClick === 'function') playUiClick();
renderArtemisStatus(`<i class="fas fa-circle-notch fa-spin"></i> Writing /dev_hdd0/tmp/art.txt and attaching Artemis...`);

await sendWebmanCommand('/artemis.ps3?detach');
await waitForDelay(300);
await sendWebmanCommand(`/write.ps3/dev_hdd0/tmp/art.txt&t=${encodeURIComponent(webmanText)}`);
await waitForDelay(600);
await sendWebmanCommand('/artemis.ps3?attach');
await sendWebmanCommand('/popup.ps3?Artemis%20cheats%20attached!&icon=0&snd=5');

renderArtemisStatus(`<i class="fas fa-check-circle"></i> Cheats sent. Open in-game XMB/start combo if your Artemis setup still requires manual attach.`,'ok');
const state = window.currentArtemisCheatState || {};
if (typeof window.emitFriendActivityContentAction === 'function') {
window.emitFriendActivityContentAction('cheat',{
titleId:String(state.titleId || ''),
title:String(state.title || 'Current Game'),
category:'games'
},'use',{
cheatCount:selectedCheats.length,
cheatSignature:[String(state.selectedFile && state.selectedFile.path || ''),selectedCheats.map(cheat => String(cheat.index)).sort(function(a,b){return Number(a)-Number(b);}).join(',')].filter(Boolean).join('|')
});
}
} catch (err) {
console.error(err);
if (typeof playUiError === 'function') playUiError();
renderArtemisStatus(`<i class="fas fa-times-circle"></i> Could not send commands to webMAN. Check the PS3 IP and webMAN MOD.`,'error');
}
};

window.detachArtemisCheats = async function() {
try {
if (typeof playUiBack === 'function') playUiBack();
renderArtemisStatus(`<i class="fas fa-circle-notch fa-spin"></i> Detaching Artemis...`);
await sendWebmanCommand('/artemis.ps3?detach');
await sendWebmanCommand('/popup.ps3?Artemis%20detached&icon=0&snd=9');
renderArtemisStatus(`<i class="fas fa-check-circle"></i> Artemis detached. Some one-shot cheats may need a game reload to fully undo.`,'ok');
} catch (err) {
console.error(err);
if (typeof playUiError === 'function') playUiError();
renderArtemisStatus(`<i class="fas fa-times-circle"></i> Could not detach Artemis.`,'error');
}
};

window.reloadCurrentPS3Game = async function() {
if (!confirm('Are you sure you want to relaunch the game?')) return;
try {
if (typeof playUiClick === 'function') playUiClick();
await sendWebmanCommand('/xmb.ps3$reloadgame');
} catch (err) {
console.error(err);
if (typeof playUiError === 'function') playUiError();
}
};


function setArtemisCheatsButtonState(button,state = 'idle') {
if (!button) return;
if (!button.dataset.cheatsOriginalHtml) button.dataset.cheatsOriginalHtml = button.innerHTML;
button.classList.remove('cheat-searching','cheat-found','cheat-missing','cheat-error');
button.disabled = false;

if (state === 'loading') {
button.disabled = true;
button.classList.add('cheat-searching');
button.title = 'Searching compatible Artemis cheats...';
button.innerHTML = '<i class="fas fa-layer-group"></i> CHECK';
return;
}

if (state === 'found') {
button.classList.add('cheat-found');
button.title = 'Compatible cheats found.';
button.innerHTML = '<i class="fas fa-check-circle"></i> CHEATS';
return;
}

if (state === 'missing') {
button.classList.add('cheat-missing');
button.title = 'No compatible Artemis cheats found for this Title ID/version.';
button.innerHTML = '<i class="fas fa-times-circle"></i> CHEATS';
return;
}

if (state === 'error') {
button.classList.add('cheat-error');
button.title = 'Could not check the cheat database.';
button.innerHTML = '<i class="fas fa-wifi"></i> CHEATS';
return;
}

button.title = 'Check Artemis Cheats';
button.innerHTML = button.dataset.cheatsOriginalHtml || '<i class="fas fa-wand-magic-sparkles"></i><span class="btn-mini-label">CHEATS</span>';
}

window.checkAndOpenArtemisCheats = async function(button,titleId,title,appVersion = '') {
const cleanTitleId = String(titleId || window.myCurrentPS3Status?.titleId || '').toUpperCase().trim();
const cleanTitle = String(title || window.myCurrentPS3Status?.title || 'Current Game').trim();
const cleanVersion = normalizeGameVersion(appVersion || window.myCurrentPS3Status?.appVersion || '');

if (!cleanTitleId || !/^[A-Z]{4}\d{5}$/.test(cleanTitleId)) {
setArtemisCheatsButtonState(button,'error');
if (typeof playUiError === 'function') playUiError();
alert('No valid PS3 Title ID was detected for the current game.');
return;
}

try {
if (typeof playUiClick === 'function') playUiClick();
setArtemisCheatsButtonState(button,'loading');

const [index] = await Promise.all([
loadArtemisCheatsIndex(),
waitForDelay(450)
]);
const candidates = findArtemisCheatCandidates(index,cleanTitleId,cleanVersion);

if (!candidates.length) {
setArtemisCheatsButtonState(button,'missing');
if (typeof playUiError === 'function') playUiError();
if (typeof showNotification === 'function') showNotification(`No Artemis cheats found for ${cleanTitleId}.`,'warning');
return;
}

setArtemisCheatsButtonState(button,'found');
await waitForDelay(180);
openArtemisCheatsModal(cleanTitleId,cleanTitle,cleanVersion,candidates);
} catch (err) {
console.error(err);
setArtemisCheatsButtonState(button,'error');
if (typeof playUiError === 'function') playUiError();
if (typeof showNotification === 'function') showNotification('Could not check the Artemis cheat database.','error');
}
};

window.openArtemisCheatsModal = async function(titleId,title,appVersion = '',preloadedCandidates = null) {
const cleanTitleId = String(titleId || window.myCurrentPS3Status?.titleId || '').toUpperCase().trim();
const cleanTitle = String(title || window.myCurrentPS3Status?.title || 'Current Game').trim();
const cleanVersion = normalizeGameVersion(appVersion || window.myCurrentPS3Status?.appVersion || '');

if (!cleanTitleId || !/^[A-Z]{4}\d{5}$/.test(cleanTitleId)) {
if (typeof playUiError === 'function') playUiError();
alert('No valid PS3 Title ID was detected for the current game.');
return;
}

const oldModal = document.getElementById('modal-sys-cheats');
if (oldModal) oldModal.remove();

const modal = document.createElement('div');
modal.id = 'modal-sys-cheats';
modal.className = 'sys-modal-overlay artemis-cheats-modal';
modal.style.display = 'flex';
modal.innerHTML = `
			<div class="sys-modal-content artemis-cheats-content">
				<div class="sys-modal-header">
					<h2><i class="fas fa-wand-magic-sparkles"></i> Artemis Cheats</h2>
					<button type="button" class="sys-modal-close" onclick="closeArtemisCheatsModal()"><i class="fas fa-times"></i></button>
				</div>
				<div class="sys-modal-body artemis-cheats-body">
					<div class="artemis-game-head">
						<div>
							<div class="artemis-game-title">${escapeArtemisHtml(cleanTitle)}</div>
							<div class="artemis-game-meta">${escapeArtemisHtml(cleanTitleId)}${cleanVersion ? ` • Running v${escapeArtemisHtml(cleanVersion)}`:''}</div>
						</div>
						<button class="btn-mini btn-upd" onclick="reloadCurrentPS3Game()" onmouseenter="if(typeof playUiArrow === 'function') playUiArrow()"><i class="fas fa-sync-alt"></i> RELOAD</button>
					</div>

					<div id="artemis-file-picker-wrap" class="artemis-file-picker-wrap" style="display:none;"></div>
					<div id="artemis-cheats-status" class="artemis-cheats-status"><i class="fas fa-circle-notch fa-spin"></i> Loading cheat database...</div>
					<div id="artemis-cheats-list" class="artemis-cheats-list">
						<div class="artemis-loading-state"><i class="fas fa-circle-notch fa-spin"></i><div>Searching compatible NCL files...</div></div>
					</div>

					<div class="artemis-actions">
						<button class="btn-mini btn-multi" onclick="applySelectedArtemisCheats()" onmouseenter="if(typeof playUiArrow === 'function') playUiArrow()"><i class="fas fa-bolt"></i> APPLY SELECTED</button>
						<button class="btn-mini btn-upd" onclick="detachArtemisCheats()" onmouseenter="if(typeof playUiArrow === 'function') playUiArrow()"><i class="fas fa-plug-circle-xmark"></i> DETACH</button>
					</div>
					<div class="artemis-warning"><i class="fas fa-circle-info"></i> Use only offline/single-player. Some one-shot cheats may require reloading the game to fully disable.</div>
				</div>
			</div>`;


document.body.appendChild(modal);
requestAnimationFrame(() => requestAnimationFrame(() => modal.classList.add('show')));
if (typeof playUiModal === 'function') playUiModal();

try {
const candidates = Array.isArray(preloadedCandidates)
? preloadedCandidates
:findArtemisCheatCandidates(await loadArtemisCheatsIndex(),cleanTitleId,cleanVersion);
window.currentArtemisCheatState = {titleId:cleanTitleId,title:cleanTitle,appVersion:cleanVersion,candidates,selectedFile:null,cheats:[],rawText:''};

if (!candidates.length) {
renderArtemisStatus(`<i class="fas fa-exclamation-triangle"></i> No NCL file found for ${escapeArtemisHtml(cleanTitleId)}.`,'warn');
const list = document.getElementById('artemis-cheats-list');
if (list) {
list.innerHTML = `
						<div class="artemis-empty-state">
							<i class="fas fa-magnifying-glass"></i>
							<div>No compatible cheat file was found in the database.</div>
						</div>`;
}
return;
}

const pickerWrap = document.getElementById('artemis-file-picker-wrap');
if (pickerWrap) {
pickerWrap.style.display = candidates.length > 1 ? 'block':'none';
pickerWrap.innerHTML = `
					<label>Compatible NCL File</label>
					<select id="artemis-cheat-file-select" onchange="loadSelectedArtemisFile(this.value)">
						${candidates.map(file => `<option value="${escapeArtemisHtml(file.path)}">${escapeArtemisHtml(file.fileName)} — ${escapeArtemisHtml(getArtemisVersionLabel(file))}</option>`).join('')}
					</select>`;
}

await loadSelectedArtemisFile(candidates[0].path);
} catch (err) {
console.error(err);
window.currentArtemisCheatState = null;
renderArtemisStatus(`<i class="fas fa-times-circle"></i> Could not load the cheat index from GitHub.`,'error');
const list = document.getElementById('artemis-cheats-list');
if (list) {
list.innerHTML = `
					<div class="artemis-empty-state">
						<i class="fas fa-wifi"></i>
						<div>Check the internet connection or GitHub rate limit.</div>
					</div>`;
}
}
};

window.closeArtemisCheatsModal = function() {
const modal = document.getElementById('modal-sys-cheats');
if (!modal) return;
if (typeof playUiBack === 'function') playUiBack();
modal.classList.remove('show');
setTimeout(() => modal.remove(),250);
};

window.searchGameOnSite = function(titleId,optionalReturnPath = null,forcedCategory = null,fallbackTitle = null,focusContentId = '') {
let searchId = (titleId && titleId !== 'undefined' && titleId !== 'null') ? titleId.toUpperCase().trim():"";
let searchTitle = fallbackTitle ? fallbackTitle.toLowerCase().replace(/[^a-z0-9]/g,''):"";

if (!searchId && !searchTitle) return;

let returnPath = optionalReturnPath;
if (!returnPath) {
const nameSpan = document.getElementById('profile-name-val');
const profileModal = document.getElementById('modal-sys-profile');
const profileOpen = profileModal?.style.display === 'flex' || profileModal?.classList.contains('show');
const onlineOpen = document.getElementById('modal-sys-online')?.style.display === 'flex';
const wasOnline = profileModal?.dataset.returnToOnline === "true";

const activeView = getCurrentPsnViewElement()?.id || 'view-explore';
let viewKey = activeView.replace('view-','');

if (viewKey === 'chat') {
const isActivity = document.getElementById('subview-activity')?.style.display === 'flex';
const isFriends = document.getElementById('subview-friends')?.style.display === 'flex';
viewKey = isActivity ? 'activity':(isFriends ? 'friends':'chat');
} else if (viewKey === 'library') {
const isMonitor = document.getElementById('subview-monitor')?.style.display === 'block';
const isFiles = document.getElementById('subview-files')?.style.display === 'block';
const isFavs = document.getElementById('subview-favs')?.style.display === 'flex' || document.getElementById('subview-favs')?.style.display === 'block';

if (isMonitor) viewKey = 'library_monitor';
else if (isFiles) viewKey = 'library_files';
else if (isFavs) viewKey = 'library_favs';
else viewKey = 'library_games';
} else if (viewKey === 'online') {
const isRevived = document.getElementById('subview-online-revived')?.style.display === 'block';
viewKey = isRevived ? 'online_revived':'online_featured';
}

if (profileOpen && nameSpan) {
returnPath = `profile|${nameSpan.innerText}|${viewKey}${wasOnline ? '|fromOnline':''}`;
} else if (onlineOpen) {
returnPath = `online_modal|${viewKey}`;
} else {
returnPath = viewKey === 'explore' ? true:viewKey;
}
}

let categoryToSearch = 'games';
const blacklist = ['avatars','dlcs','updates','themes'];
let foundInDb = false;
let finalIdToSearch = searchId;

if (forcedCategory && forcedCategory !== 'null' && forcedCategory !== 'undefined' && forcedCategory !== '') {
categoryToSearch = forcedCategory;
foundInDb = true;
}
else if (window.psnStoreCache) {
const priorityCats = ['prototypes','homebrew_games','emulators','ports','legacy','no_psn','tools','dev_tools','backup_manager','launchers','apps','demos','games','guides','soundtracks','videos'];

for (let cat of priorityCats) {
if (!window.psnStoreCache[cat] || blacklist.includes(cat)) continue;

let foundItem = null;
if (searchId && typeof window.findPsnStoreExactMatchInCategory === 'function') {
foundItem = window.findPsnStoreExactMatchInCategory(cat,[searchId],[]);
} else {
foundItem = window.psnStoreCache[cat].find(g => {
const gId = (g.id || g.titleId || g.titleid || "").toUpperCase();
if (searchId && gId === searchId) return true;
if (!searchId && g.cleanName) {
const gName = g.cleanName.toLowerCase().replace(/[^a-z0-9]/g,'');
if (gName.length > 3 && (gName === searchTitle || searchTitle.includes(gName))) return true;
}
return false;
});
}

if (foundItem) {
if (cat === 'games' || cat === 'apps' || cat === 'demos') {
let rawName = foundItem.title || foundItem.name || foundItem.cleanName || "";
const isTestVersion = isDemoLikeTitle(rawName);

const upName = rawName.toUpperCase();
let aTag = "media";
if (upName.includes("FIRSTPLAY") || upName.includes("FIRST PLAY")) aTag = "firstplay";
else if (upName.includes("QORE")) aTag = "qore";

const actualId = foundItem.id || foundItem.titleid || foundItem.titleId || searchId;
const isAppItem = (typeof DICT_APPS_FILTER !== 'undefined' && DICT_APPS_FILTER[actualId] === 1) || (aTag !== "media");

if (isTestVersion) categoryToSearch = 'demos';
else if (isAppItem) categoryToSearch = 'apps';
else categoryToSearch = 'games';
} else {
categoryToSearch = cat;
}

finalIdToSearch = foundItem.id || foundItem.titleid || foundItem.titleId || searchId;
foundInDb = true;
break;
}
}
}

if (!foundInDb && !forcedCategory) {
if (typeof playUiError === 'function') playUiError();

let displayQuery = searchId || fallbackTitle;
let errorMessage = `Oops! The game (${displayQuery}) is not cataloged in our Database.\n\n`;

if (searchId && searchId.charAt(0) === 'B') {
errorMessage += "This is a Physical (Disc) game, which cannot be downloaded directly from the PSN Store.";
} else if (searchId && searchId.charAt(0) === 'N') {
errorMessage += "This is a Digital (PSN) game, but it seems to be missing from our current servers.";
} else {
errorMessage += "This appears to be an unofficial release, homebrew, or an invalid entry.";
}

alert(errorMessage);
return;
}

const stackedGameModal = document.getElementById('game-modal');
const restoreGameModalOnBack = !!(
typeof returnPath === 'string' && returnPath.startsWith('profilelist|') &&
window.__gamePlayersProfileReturnState && stackedGameModal &&
(stackedGameModal.style.display === 'flex' || stackedGameModal.classList.contains('show'))
);

if (typeof returnPath === 'string' && (returnPath.startsWith('profilelist|') || returnPath.startsWith('profile|'))) {
window.psnSocialSuspendCommentModalForNavigation?.();
}
if (typeof window.releasePsnModalMotionOriginsForNavigation === 'function') {
window.releasePsnModalMotionOriginsForNavigation();
}
document.querySelectorAll('.sys-modal-overlay.show, .modal-overlay.show, .show').forEach(el => el.classList.remove('show'));
document.querySelectorAll('.modal-overlay, .sys-modal-overlay').forEach(modal => modal.style.display = 'none');

if (typeof switchAndSearch === 'function') {
switchAndSearch(categoryToSearch,finalIdToSearch || fallbackTitle,returnPath,focusContentId,null,{restoreGameModal:restoreGameModalOnBack});
}
};

function renderPS3LibraryOfflineState(noIp = false) {
const status = PSN_STATIC_NAV_DOM.libraryStatus || document.getElementById('library-status');
const grid = PSN_STATIC_NAV_DOM.localGrid || document.getElementById('ps3-local-grid');
const actions = document.querySelector('.library-actions');
const subviewGames = PSN_STATIC_NAV_DOM.libraryGames || document.getElementById('subview-games');
const libraryLetterFilter = document.getElementById('library-letter-filter');
const libraryToolbar = document.getElementById('library-console-filters')?.closest('.browse-toolbar');
const searchBar = PSN_STATIC_NAV_DOM.searchBar || document.getElementById('search-input')?.closest('.search-bar');

if (subviewGames) subviewGames.classList.add('my-games-offline');
if (status) {status.innerText = '(Disconnected)';status.style.color = '#ff4444';}
if (actions) actions.style.display = 'none';
if (libraryToolbar) libraryToolbar.style.display = 'none';
if (libraryLetterFilter) libraryLetterFilter.style.display = 'none';
if (searchBar) searchBar.style.display = 'none';
if (!grid) return;

const nextHtml = noIp ? `
			<div class="psn-page-empty-state" style="grid-column: 1/-1; text-align: center; color: #888; padding: 100px 50px; background: rgba(0,0,0,0.2); border-radius: 12px; border: 1px dashed rgba(255,255,255,0.05); margin-top: 10px; backdrop-filter: blur(5px);">
				<i class="fas fa-gamepad" style="font-size: 50px; margin-bottom: 20px; opacity: 0.2;"></i>
				<div style="font-size: 18px;">Console Not Connected</div>
				<p style="font-size: 13px; color: var(--text-muted);">Please enter your PS3™ IP in the top header and click the connect icon to list your games.</p>
			</div>`:`
			<div class="psn-page-empty-state" style="grid-column: 1/-1; text-align: center; color: #888; padding: 100px 50px; background: rgba(0,0,0,0.2); border-radius: 12px; border: 1px dashed rgba(255,255,255,0.05); margin-top: 10px; backdrop-filter: blur(5px)">
				<i class="fas fa-power-off" style="font-size: 50px; margin-bottom: 20px; opacity: 0.2;"></i>
				<div style="font-size: 18px;">Console Offline</div>
				<p style="font-size: 13px; color: var(--text-muted);">Please click the connect button in the header when the PS3™ is turned on.</p>
			</div>`;
clearProgressiveGridObserver('my-games',grid);
delete grid.__localLibraryRenderSignature;
delete grid.dataset.progressiveGridRendered;
const offlineKey = noIp ? 'no-ip':'offline';
if (grid.__psnLibraryOfflineKey !== offlineKey || grid.firstElementChild !== grid.__psnLibraryOfflineNode || grid.children.length !== 1) {
grid.innerHTML = nextHtml;
grid.__psnLibraryOfflineKey = offlineKey;
grid.__psnLibraryOfflineNode = grid.firstElementChild;
}
if (typeof window.registerPsnPageEmptyStates === 'function') window.registerPsnPageEmptyStates(grid.firstElementChild);
}
window.renderPS3LibraryOfflineState = renderPS3LibraryOfflineState;

let ps3LibraryRefreshToken = 0;
window.invalidatePS3LibraryRefresh = function() {ps3LibraryRefreshToken++;};

window.commitDeferredConsoleLibraryScan = function() {
const pending = window.__pendingConsoleLibraryScan;
if (!pending) return false;
const username = String(localStorage.getItem('psn_username') || '');
const ip = String(document.getElementById('ps3-ip')?.value || '').trim();
if (username !== pending.username || ip !== pending.ip) {
window.__pendingConsoleLibraryScan = null;
return false;
}
const hydrationKey = typeof window.getProfileHydrationKey === 'function' ? window.getProfileHydrationKey('library',username):'';
if (!hydrationKey || !(window.__profileHydratedSections instanceof Set) || !window.__profileHydratedSections.has(hydrationKey)) return false;
window.__pendingConsoleLibraryScan = null;
const prior = Array.isArray(lastScannedGames) ? lastScannedGames:[];
const merged = mergeLibraryLastPlayedLists(pending.games,prior);
if (sameLocalLibraryDataSignature(prior,merged)) return true;
lastScannedGames = merged;
window.lastScannedGames = merged;
if (typeof window.bumpLibraryCollectionRevision === 'function') window.bumpLibraryCollectionRevision('library');
saveState('psn_local_library',JSON.stringify(merged));
markProfileListChanged('library');
const libraryVisible = document.getElementById('view-library')?.style.display === 'block' && ['block','flex'].includes(document.getElementById('subview-games')?.style.display || '');
if (libraryVisible) window.applyLibraryFilters(true);
if (typeof window.refreshInstalledCardsForLibraryChange === 'function') window.refreshInstalledCardsForLibraryChange(prior,merged);
else if (typeof window.refreshStoreInstalledChecks === 'function') window.refreshStoreInstalledChecks();
if (typeof window.broadcastProfileUpdate === 'function') window.broadcastProfileUpdate({silentIndicator:true});
return true;
};

let ps3LibraryRefreshPending = null;
function refreshPS3Library(options = {}) {
const ip = String(document.getElementById('ps3-ip')?.value || '').trim();
const username = String(localStorage.getItem('psn_username') || '');
const pending = ps3LibraryRefreshPending;
if (options.force !== true && pending && pending.ip === ip && pending.username === username && pending.token === ps3LibraryRefreshToken) {
return pending.promise;
}
const promise = refreshPS3LibraryImpl();
const request = {ip,username,token:ps3LibraryRefreshToken,promise};
ps3LibraryRefreshPending = request;
promise.finally(() => {
if (ps3LibraryRefreshPending === request) ps3LibraryRefreshPending = null;
}).catch(() => {});
return promise;
}

async function refreshPS3LibraryImpl() {
const refreshToken = ++ps3LibraryRefreshToken;
const ip = document.getElementById('ps3-ip').value;
const refreshUser = String(localStorage.getItem('psn_username') || '');
const refreshStillCurrent = () => refreshToken === ps3LibraryRefreshToken
&& String(document.getElementById('ps3-ip')?.value || '') === String(ip || '')
&& String(localStorage.getItem('psn_username') || '') === refreshUser;
const libraryGamesVisibleNow = () => document.getElementById('view-library')?.style.display === 'block'
&& ['block','flex'].includes(document.getElementById('subview-games')?.style.display || '');
const status = document.getElementById('library-status');
const grid = document.getElementById('ps3-local-grid');
const globalIcon = document.getElementById('global-status-icon');
const actions = document.querySelector('.library-actions');
const subviewGames = document.getElementById('subview-games');
const libraryLetterFilter = document.getElementById('library-letter-filter');

const libraryToolbar = document.getElementById('library-console-filters')?.closest('.browse-toolbar');

const searchInput = document.getElementById('search-input');
const searchBar = searchInput ? searchInput.closest('.search-bar'):null;

const isLibraryActive = document.getElementById('view-library')?.style.display === 'block';
const isGamesActive = document.getElementById('subview-games')?.style.display === 'block' || document.getElementById('subview-games')?.style.display === 'flex';

const canToggleSearch = isLibraryActive && isGamesActive;

if (!ip) {
renderPS3LibraryOfflineState(true);
return;
}

const isConnected = globalIcon && (globalIcon.classList.contains('status-dot-connected') || globalIcon.style.color === "rgb(76, 175, 80)");

if (!isConnected) {
renderPS3LibraryOfflineState(false);
return;
}

if (typeof window.ensureProfileSectionHydrated === 'function') {
window.ensureProfileSectionHydrated('library',{reason:'library-refresh'}).then(ok => {
if (ok && typeof window.commitDeferredConsoleLibraryScan === 'function') window.commitDeferredConsoleLibraryScan();
}).catch(() => {});
}

if (subviewGames && libraryGamesVisibleNow()) subviewGames.classList.remove('my-games-offline');
const hasRenderedLocalCards = !!(grid && grid.querySelector('.game-card'));
const hadCachedLocalGames = typeof lastScannedGames !== 'undefined' && lastScannedGames.length > 0;
if (hadCachedLocalGames) {
if (!hasRenderedLocalCards) window.applyLibraryFilters(true);
} else {
grid.__localLibraryRenderSignature = '';
showSkeletons('ps3-local-grid',12);
}

saveState('ps3_ip',ip);
try {
const activeUserForIpSync = localStorage.getItem('psn_username');
if (activeUserForIpSync) safeLocalStorageSet(`${activeUserForIpSync}_ps3_ip`,ip);
safeLocalStorageSet('ps3_ip',ip);
} catch (ipStoreErr) {}

if (typeof markProfileSettingsChanged === 'function') markProfileSettingsChanged();

if (status) {status.innerText = "(Refreshing...)";status.style.color = "orange";}
if (libraryToolbar) {
showPsnFilterToolbar(libraryToolbar);
libraryToolbar.style.marginBottom = '20px';
}
if (libraryLetterFilter) {
renderLocalLibraryLetterFilter();
showPsnAlphabetStrip(libraryLetterFilter);
}

try {
const response = await fetch(`http://${ip}/index.ps3`,{cache:'no-store'});
const rawHtml = await response.text();
if (!refreshStillCurrent() || (typeof _lastConnectionState !== 'undefined' && _lastConnectionState !== true)) return;
const parser = new DOMParser();
const doc = parser.parseFromString(rawHtml,'text/html');
const discoveredGames = [];
for (const container of doc.querySelectorAll('.gc')) {
const mountLink = container.querySelector('.ic a[href*="/mount.ps3"]');
const path = mountLink ? mountLink.getAttribute('href'):"";
if (path === "") continue;
const nameLink = container.querySelector('.gn a');
const imgTag = container.querySelector('img');
const title = nameLink ? nameLink.innerText.trim():"Unknown Game";
const coverPath = imgTag ? imgTag.getAttribute('src'):"";
const idMatch = path.match(/([A-Z]{4}\d{5})/) || title.match(/([A-Z]{4}\d{5})/);
discoveredGames.push({
title:title,
id:idMatch ? idMatch[1]:null,
path:path,
cover:resolveWebmanLibraryCoverUrl(coverPath,ip)
});
}

let shouldRepaintLocalLibrary = false;
if (typeof lastScannedGames !== 'undefined') {
const previousScannedGames = Array.isArray(lastScannedGames) ? lastScannedGames:[];
const historyFallback = mergeLibraryLastPlayedLists(previousScannedGames,favoritesLibrary || []);
const mergedGames = mergeLibraryLastPlayedLists(discoveredGames,historyFallback).map(game => {
if (!game.titleId) game.titleId = getLibraryGameTitleId(game) || null;
return game;
});
shouldRepaintLocalLibrary = !sameLocalLibraryDataSignature(previousScannedGames,mergedGames);
const recordsUnchanged = !shouldRepaintLocalLibrary && sameConsoleLibraryScanRecords(previousScannedGames,mergedGames);
if (!recordsUnchanged) lastScannedGames = mergedGames;
window.lastScannedGames = lastScannedGames;
if (typeof recordMyGamesScanNovelty === 'function') recordMyGamesScanNovelty(previousScannedGames,mergedGames);
if (window.libCoverCache && typeof window.libCoverCache === 'object') {
if (pruneConsoleLibraryCoverCache(window.libCoverCache,mergedGames,favoritesLibrary)) window.__consoleLibraryCoverIdentityRevision++;
}
if (shouldRepaintLocalLibrary) {
if (typeof window.bumpLibraryCollectionRevision === 'function') window.bumpLibraryCollectionRevision('library');
if (typeof window.refreshInstalledCardsForLibraryChange === 'function') window.refreshInstalledCardsForLibraryChange(previousScannedGames,mergedGames);
else if (typeof window.refreshStoreInstalledChecks === 'function') window.refreshStoreInstalledChecks();
}
const hydrationKey = typeof window.getProfileHydrationKey === 'function' ? window.getProfileHydrationKey('library',refreshUser):'';
const profileLibraryReady = !!(hydrationKey && window.__profileHydratedSections instanceof Set && window.__profileHydratedSections.has(hydrationKey));
if (profileLibraryReady) {
window.__pendingConsoleLibraryScan = null;
if (shouldRepaintLocalLibrary) markProfileListChanged('library');
} else {
window.__pendingConsoleLibraryScan = {username:refreshUser,ip,games:discoveredGames};
}
if (shouldRepaintLocalLibrary) saveState('psn_local_library',JSON.stringify(lastScannedGames));
if (typeof window.checkLocalLibraryTrophyProgress === 'function') window.checkLocalLibraryTrophyProgress();
}

if (!refreshStillCurrent()) return;
let shouldCommitLibraryDom = libraryGamesVisibleNow();
if (shouldCommitLibraryDom) {
const hasRenderedLibraryCards = !!grid.querySelector('.game-card');
if (shouldRepaintLocalLibrary && hasRenderedLibraryCards) {
await animateLibraryRefreshMotion(lastScannedGames);
if (!refreshStillCurrent()) return;
shouldCommitLibraryDom = libraryGamesVisibleNow();
} else if (shouldRepaintLocalLibrary || !hasRenderedLibraryCards) {
if (lastScannedGames.length) window.applyLibraryFilters(true);else renderLocalLibrary(lastScannedGames,false,true);
} else if (typeof updateConsoleLibraryStatusUI === 'function') {
updateConsoleLibraryStatusUI(lastScannedGames);
}
}

if (typeof window.broadcastProfileUpdate === 'function') {
setTimeout(() => window.broadcastProfileUpdate(),900);
}

ps3LibraryLastRefreshAt = Date.now();
if (shouldCommitLibraryDom) {
if (actions) actions.style.display = 'flex';
if (typeof updateFpsCounterStatus === 'function') updateFpsCounterStatus();
if (status) {status.innerText = `(${window.formatUiCount ? window.formatUiCount(discoveredGames.length,'item','items'):`${discoveredGames.length} ${discoveredGames.length === 1 ? 'item':'items'}`})`;status.style.color = "var(--ps-blue)";}
if (searchBar && canToggleSearch) searchBar.style.display = 'flex';
if (!ps3LibraryScanInProgress && typeof revealMyGamesAfterPendingScan === 'function') revealMyGamesAfterPendingScan();
}

} catch (err) {
if (!refreshStillCurrent()) return;
console.error("Connection Error:",err);

if (libraryGamesVisibleNow() && status) {status.innerText = "(Failed to sync)";status.style.color = "#ff4444";}

if (libraryGamesVisibleNow() && searchBar && canToggleSearch) searchBar.style.display = 'none';

if (libraryGamesVisibleNow() && (!lastScannedGames || lastScannedGames.length === 0)) {
grid.innerHTML = `
				<div class="psn-page-empty-state" style="grid-column: 1/-1; text-align: center; color: #888; padding: 100px 50px; background: rgba(0,0,0,0.2); border-radius: 12px; border: 1px dashed rgba(255,255,255,0.05); margin-top: 10px;">
					<i class="fas fa-unlink" style="font-size: 50px; margin-bottom: 20px; opacity: 0.2;"></i>
					<div style="font-size: 18px;">Connection failed.</div>
					<p style="font-size: 13px; color: var(--text-muted);">Could not connect to PS3™. webMAN might be busy or the IP changed.</p>
				</div>`;
if (typeof window.registerPsnPageEmptyStates === 'function') window.registerPsnPageEmptyStates(grid.firstElementChild);
}
}
}

let lastScannedGames = [];
window.lastScannedGames = lastScannedGames;
window.libCoverCache = window.libCoverCache || {};
window.__consoleLibraryCoverIdentityRevision = Number(window.__consoleLibraryCoverIdentityRevision || 0);

function resolveWebmanLibraryCoverUrl(coverPath,ip) {
const raw = String(coverPath || '').trim();
const cleanIp = String(ip || '').trim();
if (!raw) return '';
if (/^https?:\/\//i.test(raw)) return raw;
if (/^\/\//.test(raw)) return `http:${raw}`;
if (!cleanIp) return raw;
return `http://${cleanIp}/${raw.replace(/^\/+/,'')}`;
}

function getUsableLibraryWebmanCover(game = {}) {
const cover = String(game.cover || '').trim();
if (!cover || cover === FALLBACK_IMG || /^data:/i.test(cover) || /NOCOVER00\.JPG/i.test(cover)) return '';
return cover;
}

function getLibraryGithubCover(game = {},gameId = '') {
const titleId = String(gameId || getLibraryGameTitleId(game) || '').trim().toUpperCase();
if (!titleId || isNaN(titleId) === false) return '';
const cover = getOptimizedCover(titleId);
if (!cover || /^data:image\/png;base64,(?:BING|COVER_INDEX_MISS)$/i.test(String(cover)) || cover === FALLBACK_IMG || /NOCOVER00\.JPG/i.test(String(cover))) return '';
return cover;
}

function ensureLibraryCoverCache(game = {},gameId = '') {
const path = String(game.path || '');
const titleId = String(gameId || getLibraryGameTitleId(game) || '').trim().toUpperCase();
const entry = window.libCoverCache[path] || {};
const nextId = titleId || entry.id || null;
if (entry.id !== nextId) window.__consoleLibraryCoverIdentityRevision++;
entry.id = nextId;
entry.githubCover = getLibraryGithubCover(game,titleId);
entry.webmanCover = getUsableLibraryWebmanCover(game);
window.libCoverCache[path] = entry;
return entry;
}

function getLibraryPreferredCover(game = {},cachedData = {}) {
return cachedData.githubCover || getLibraryGithubCover(game,cachedData.id) || '';
}

window.tryLibraryGithubCover = function(imgElement) {
if (!imgElement || imgElement.getAttribute('data-library-github-tried') === 'true') return false;
imgElement.setAttribute('data-library-github-tried','true');
const githubCover = normalizeCoverSrcForCache(imgElement.getAttribute('data-github-cover') || '');
const currentSrc = normalizeCoverSrcForCache(imgElement.currentSrc || imgElement.src);
if (!githubCover || githubCover === currentSrc) return false;
imgElement.setAttribute('data-cover-source','github');
imgElement.src = githubCover;
return true;
};

window.tryLibraryWebmanCover = function(imgElement) {
if (!imgElement || imgElement.getAttribute('data-library-webman-tried') === 'true') return false;
const webmanCover = normalizeCoverSrcForCache(imgElement.getAttribute('data-webman-cover') || '');
const currentSrc = normalizeCoverSrcForCache(imgElement.currentSrc || imgElement.src);
imgElement.setAttribute('data-library-webman-tried','true');
if (!webmanCover || webmanCover === currentSrc) return false;
if (imgElement.__libraryWebmanFallbackTimer) clearTimeout(imgElement.__libraryWebmanFallbackTimer);
imgElement.setAttribute('data-cover-source','webman');
imgElement.src = webmanCover;
imgElement.__libraryWebmanFallbackTimer = setTimeout(() => {
imgElement.__libraryWebmanFallbackTimer = null;
if (!imgElement.isConnected) return;
const activeSrc = normalizeCoverSrcForCache(imgElement.currentSrc || imgElement.src);
if (activeSrc !== webmanCover || (imgElement.complete && Number(imgElement.naturalWidth || 0) > 0)) return;
getOnlineCoverFallback(imgElement);
},2500);
return true;
};

window.handleLibraryCoverError = function(imgElement) {
if (!imgElement) return;
markCoverPending(imgElement);
if (imgElement.__libraryWebmanFallbackTimer) {
clearTimeout(imgElement.__libraryWebmanFallbackTimer);
imgElement.__libraryWebmanFallbackTimer = null;
}
const failedCoverKey = imgElement.getAttribute('data-cover-key') || '';
const failedCoverSrc = imgElement.currentSrc || imgElement.src || '';
rememberPsnCoverCandidateFailure(failedCoverSrc);
if (failedCoverKey && typeof window.forgetCardCoverSrc === 'function') window.forgetCardCoverSrc(failedCoverKey,failedCoverSrc);
if (window.tryLibraryGithubCover && window.tryLibraryGithubCover(imgElement)) return;
if (window.tryPsnStoreCover && window.tryPsnStoreCover(imgElement,'library')) return;
if(window.psnPdcTryCover?.(imgElement,'library',()=>window.handleLibraryCoverError(imgElement)))return;
if (window.trySonyIconCoverAfterGithub && window.trySonyIconCoverAfterGithub(imgElement,'library')) return;
if (window.tryLibraryWebmanCover && window.tryLibraryWebmanCover(imgElement)) return;
getOnlineCoverFallback(imgElement);
};

function normalizeLibraryIdentityText(value) {
return String(value || '')
.normalize('NFD')
.replace(/[\u0300-\u036f]/g,'')
.toLowerCase()
.replace(/&amp;/g,'&')
.replace(/[^a-z0-9]+/g,'');
}

function normalizeLibraryGamePath(value) {
return String(value || '')
.trim()
.replace(/^https?:\/\/[^/]+/i,'')
.replace(/\\/g,'/')
.replace(/\/{2,}/g,'/')
.toLowerCase();
}

// Identity normalization is shared by automatic scans, favorites and the
// play-history index. Keep only exact source-field hits on live game objects.
const libraryNormalizedRecordIdentityCache = new WeakMap();
function getLibraryNormalizedRecordField(game,titleField = false) {
const raw = titleField ? (game?.title || game?.name):game?.path;
const normalize = titleField ? normalizeLibraryIdentityText:normalizeLibraryGamePath;
if (!game || typeof game !== 'object' || (raw != null && typeof raw !== 'string')) return normalize(raw);
let cache = libraryNormalizedRecordIdentityCache.get(game);
if (!cache) libraryNormalizedRecordIdentityCache.set(game,cache = {});
if (titleField) {
if (cache.titleRaw === raw && typeof cache.titleValue === 'string') return cache.titleValue;
cache.titleRaw = raw;
return cache.titleValue = normalize(raw);
}
if (cache.pathRaw === raw && typeof cache.pathValue === 'string') return cache.pathValue;
cache.pathRaw = raw;
return cache.pathValue = normalize(raw);
}

function getLibraryGameTitleId(game = {}) {
const titleId = game.titleId,id = game.id,path = game.path,title = game.title;
// Game objects can be updated in place; only reuse an exact source-field match.
const cacheable = typeof game === 'object' &&
(titleId == null || typeof titleId === 'string') &&
(id == null || typeof id === 'string') &&
(path == null || typeof path === 'string') &&
(title == null || typeof title === 'string');
const cache = cacheable ? (getLibraryGameTitleId.cache || (getLibraryGameTitleId.cache = new WeakMap())):null;
const previous = cache?.get(game);
if (previous && previous.titleId === titleId && previous.id === id && previous.path === path && previous.title === title) return previous.value;
const match = String(titleId || '').toUpperCase().match(/[A-Z]{4}\d{5}/) ||
String(id || '').toUpperCase().match(/[A-Z]{4}\d{5}/) ||
String(path || '').toUpperCase().match(/[A-Z]{4}\d{5}/) ||
String(title || '').toUpperCase().match(/[A-Z]{4}\d{5}/);
const value = match ? match[0]:'';
if (cache) cache.set(game,{titleId,id,path,title,value});
return value;
}

window.getLibraryCardCoverKey = function(game = {},cachedData = {}) {
const titleId = String(cachedData.id || getLibraryGameTitleId(game) || '').trim().toUpperCase();
if (titleId && typeof window.getStoreCardCoverKey === 'function') {
return window.getStoreCardCoverKey('games',titleId,'');
}
const pathConsoleTag = (typeof getConsoleTypeFromPath === 'function') ? getConsoleTypeFromPath(game.path || ''):'';
const consoleTag = String(game.console || game.cTag || pathConsoleTag || 'ps3').trim().toLowerCase();
const identity = normalizeLibraryGamePath(game.path || '') || normalizeLibraryIdentityText(game.title || game.name || 'unknown');
return `library|${consoleTag}|${encodeURIComponent(identity || 'unknown')}`;
};

const LIBRARY_PLAYED_MONTHS = Object.freeze(['jan','feb','mar','apr','may','jun','jul','aug','sep','oct','nov','dec']);
function getLibraryLastPlayedTimestamp(game = {}) {
const explicit = Number(game.lastPlayedAt || 0);
if (Number.isFinite(explicit) && explicit > 0) return Math.floor(explicit);

const text = String(game.lastPlayed || '').trim();
if (!text) return 0;

const match = text.match(/^([A-Za-z]{3})\s+(\d{1,2}),\s+(\d{4})\s+-\s+(\d{1,2}):(\d{2})$/);
if (match) {
const monthIndex = LIBRARY_PLAYED_MONTHS.indexOf(match[1].toLowerCase());
if (monthIndex >= 0) {
const parsed = new Date(
Number(match[3]),
monthIndex,
Number(match[2]),
Number(match[4]),
Number(match[5]),
0,
0
).getTime();
if (Number.isFinite(parsed) && parsed > 0) return parsed;
}
}

const fallback = Date.parse(text.replace(/\s+-\s+/,' '));
return Number.isFinite(fallback) && fallback > 0 ? fallback:0;
}

function formatLibraryLastPlayedBadge(game = {}) {
const timestamp = getLibraryLastPlayedTimestamp(game);
const raw = String(game.lastPlayed || '').trim();

if (!timestamp) {
return raw ? raw.split(' - ')[0]:'';
}

const diff = Math.max(0,Date.now() - timestamp);
const minute = 60 * 1000;
const hour = 60 * minute;
const day = 24 * hour;

if (diff < minute) return 'Just now';
if (diff < hour) return `${Math.max(1,Math.floor(diff / minute))}m ago`;
if (diff < day) return `${Math.max(1,Math.floor(diff / hour))}h ago`;
if (diff < 2 * day) return 'Yesterday';
if (diff < 7 * day) return `${Math.max(2,Math.floor(diff / day))}d ago`;

const date = new Date(timestamp);
if (!Number.isFinite(date.getTime())) return raw ? raw.split(' - ')[0]:'';
return formatPsnShortDate(date,date.getFullYear() !== new Date().getFullYear());
}

function isSameLibraryGameRecord(first = {},second = {}) {
const firstTitleId = getLibraryGameTitleId(first);
const secondTitleId = getLibraryGameTitleId(second);
if (firstTitleId && secondTitleId && firstTitleId === secondTitleId) return true;

const firstPath = getLibraryNormalizedRecordField(first);
const secondPath = getLibraryNormalizedRecordField(second);
if (firstPath && secondPath && firstPath === secondPath) return true;

if (firstTitleId && secondTitleId) return false;
const firstTitle = getLibraryNormalizedRecordField(first,true);
const secondTitle = getLibraryNormalizedRecordField(second,true);
return !!(firstTitle && secondTitle && firstTitle === secondTitle);
}


function createLibraryGameIdentityMatcher(second,secondTitleId = getLibraryGameTitleId(second)) {
const secondPath = getLibraryNormalizedRecordField(second);
const secondTitle = getLibraryNormalizedRecordField(second,true);
return first => {
const firstTitleId = getLibraryGameTitleId(first);
return !!((firstTitleId && secondTitleId && firstTitleId === secondTitleId) ||
(secondPath && getLibraryNormalizedRecordField(first) === secondPath) ||
(!(firstTitleId && secondTitleId) && secondTitle && getLibraryNormalizedRecordField(first,true) === secondTitle));
};
}

const MY_GAMES_NEW_PENDING_KEY = 'psn_my_games_new_pending_v1';
const MY_GAMES_NEW_PENDING_MAX = 500;

function getMyGamesNoveltyKey(game = {}) {
const titleId = getLibraryGameTitleId(game);
if (titleId) return `id:${titleId}`;
const title = getLibraryNormalizedRecordField(game,true);
if (title && title !== 'unknown game') return `title:${title}`;
const path = getLibraryNormalizedRecordField(game);
return path ? `path:${path}`:(title ? `title:${title}`:'');
}

function readMyGamesPendingNewKeys() {
try {
const parsed = JSON.parse(loadState(MY_GAMES_NEW_PENDING_KEY) || '[]');
return Array.isArray(parsed) ? Array.from(new Set(parsed.map(String).filter(Boolean))):[];
} catch (err) {return [];}
}

function writeMyGamesPendingNewKeys(values) {
const clean = Array.from(new Set((values || []).map(String).filter(Boolean)));
const limited = clean.length > MY_GAMES_NEW_PENDING_MAX ? clean.slice(clean.length - MY_GAMES_NEW_PENDING_MAX):clean;
const serialized = JSON.stringify(limited);
if ((loadState(MY_GAMES_NEW_PENDING_KEY) || '[]') !== serialized) saveState(MY_GAMES_NEW_PENDING_KEY,serialized);
return limited;
}

function recordMyGamesScanNovelty(previousGames = [],nextGames = []) {
const previous = Array.isArray(previousGames) ? previousGames:[];
const next = Array.isArray(nextGames) ? nextGames:[];
const previousKeys = new Set();
previous.forEach(game => {const key = getMyGamesNoveltyKey(game);if (key) previousKeys.add(key);});
const hadCachedBaseline = previousKeys.size > 0 || loadState('psn_local_library') !== null;
const newlyDetected = [];
const savedPending = readMyGamesPendingNewKeys();
// The live index was only consulted for already-pending highlights.
// Keep just those keys, rather than indexing the entire new scan.
const missingPending = new Set(savedPending);
if (hadCachedBaseline || missingPending.size) for (const game of next) {
const key = getMyGamesNoveltyKey(game);
if (!key) continue;
missingPending.delete(key);
if (hadCachedBaseline && !previousKeys.has(key)) newlyDetected.push(key);
if (!hadCachedBaseline && !missingPending.size) break;
}

const pending = new Set();
for (const key of savedPending) if (!missingPending.has(key)) pending.add(key);
newlyDetected.forEach(key => pending.add(key));
writeMyGamesPendingNewKeys(Array.from(pending));
return newlyDetected;
}
window.recordMyGamesScanNovelty = recordMyGamesScanNovelty;

function revealMyGamesPendingNewCards() {
const grid = document.getElementById('ps3-local-grid');
if (!grid || window.isRestoringHistory) return 0;
const pending = new Set(readMyGamesPendingNewKeys());
if (!pending.size) return 0;
let scheduled = 0;

grid.querySelectorAll(':scope > .game-card[data-my-games-new-key]').forEach(card => {
const key = String(card.dataset.myGamesNewKey || '');
if (!key || !pending.has(key) || card.dataset.myGamesNewArmed === '1') return;
card.dataset.myGamesNewArmed = '1';
scheduled++;

const startHighlight = () => {
if (!card.isConnected || !pending.has(key)) return;
card.classList.remove('anim-reveal');
card.classList.add('no-anim','no-img-fade');
card.style.opacity = '';
card.style.transform = '';
void card.offsetWidth;
card.classList.add('category-new-highlight');
setTimeout(() => {
if (card.isConnected) card.classList.remove('category-new-highlight');
const remaining = readMyGamesPendingNewKeys().filter(item => item !== key);
writeMyGamesPendingNewKeys(remaining);
},6500);
};

requestAnimationFrame(() => requestAnimationFrame(() => {
if (!card.isConnected) return;
const running = typeof card.getAnimations === 'function'
? card.getAnimations().filter(animation => animation && animation.playState !== 'finished' && animation.playState !== 'idle')
:[];
if (!running.length) {startHighlight();return;}
let settled = false;
const finish = () => {if (settled) return;settled = true;startHighlight();};
Promise.allSettled(running.map(animation => animation.finished)).then(finish);
setTimeout(finish,2600);
}));
});
return scheduled;
}
window.revealMyGamesPendingNewCards = revealMyGamesPendingNewCards;

function getLibraryFirstSeenTimestamp(game = {}) {
const timestamp = Number(game && game.firstSeenAt || 0);
return Number.isFinite(timestamp) && timestamp > 0 ? Math.floor(timestamp):0;
}

function mergeLibraryLastPlayedRecord(primary = {},fallback = {},firstSeenFallbackAt = Date.now(),knownMatch = undefined,reuseOwnedRecord = false) {
// Only the caller's freshly copied merge output may be reused. Installed,
// favorite and persisted history source records must never be mutated here.
const merged = reuseOwnedRecord ? primary:{...primary};
const fallbackMatches = knownMatch === undefined ? !!(fallback && typeof fallback === 'object' && isSameLibraryGameRecord(merged,fallback)):knownMatch;
const primaryFirstSeenAt = getLibraryFirstSeenTimestamp(merged);
const fallbackFirstSeenAt = fallbackMatches ? getLibraryFirstSeenTimestamp(fallback):0;
const earliestFirstSeenAt = primaryFirstSeenAt && fallbackFirstSeenAt
? Math.min(primaryFirstSeenAt,fallbackFirstSeenAt)
:(primaryFirstSeenAt || fallbackFirstSeenAt || 0);
if (earliestFirstSeenAt) merged.firstSeenAt = earliestFirstSeenAt;
else {
merged.firstSeenAt = Math.max(1,Number(firstSeenFallbackAt) || Date.now());
window.__libraryFirstSeenMigrationDirty = true;
window.__libraryFirstSeenMigrationUser = String(localStorage.getItem('psn_username') || '').trim();
}

if (!fallbackMatches) {
const ownTimestamp = getLibraryLastPlayedTimestamp(merged);
if (ownTimestamp && !Number(merged.lastPlayedAt)) merged.lastPlayedAt = ownTimestamp;
return merged;
}

if (!merged.titleId && fallback.titleId) merged.titleId = fallback.titleId;
if (!merged.id && fallback.id) merged.id = fallback.id;

const primaryTimestamp = getLibraryLastPlayedTimestamp(merged);
const fallbackTimestamp = getLibraryLastPlayedTimestamp(fallback);
const shouldUseFallback = fallbackTimestamp > primaryTimestamp ||
(!merged.lastPlayed && !!fallback.lastPlayed) ||
(!primaryTimestamp && fallbackTimestamp > 0);

if (shouldUseFallback) {
if (fallback.lastPlayed) merged.lastPlayed = fallback.lastPlayed;
if (fallbackTimestamp) merged.lastPlayedAt = fallbackTimestamp;
} else if (primaryTimestamp && !Number(merged.lastPlayedAt)) {
merged.lastPlayedAt = primaryTimestamp;
}

return merged;
}

function buildLibraryRecordMatchIndex(list = []) {
const byTitleId = new Map();
const byPath = new Map();
const byTitle = new Map();
const byTitleWithoutId = new Map();
// This index is local to a synchronous merge; its source records are not mutated.
const add = (map,key,entry) => {if (key && !map.has(key)) map.set(key,entry);};
(Array.isArray(list) ? list:[]).forEach((candidate,index) => {
if (!candidate || typeof candidate !== 'object' || Array.isArray(candidate)) return;
const entry = {candidate,index};
const titleId = getLibraryGameTitleId(candidate);
const path = getLibraryNormalizedRecordField(candidate);
const title = getLibraryNormalizedRecordField(candidate,true);
add(byTitleId,titleId,entry);
add(byPath,path,entry);
add(byTitle,title,entry);
if (!titleId) add(byTitleWithoutId,title,entry);
});
return {byTitleId,byPath,byTitle,byTitleWithoutId};
}

function findLibraryRecordMatch(item = {},index = null) {
if (!index || (!index.byTitleId.size && !index.byPath.size && !index.byTitle.size)) return null;
const titleId = getLibraryGameTitleId(item);
if (index.byTitleWithoutId) {
let best = titleId ? index.byTitleId.get(titleId):null;
if (best && best.index === 0) return best.candidate;
if (index.byPath.size) {
const path = getLibraryNormalizedRecordField(item);
const pathMatch = path && index.byPath.get(path);
if (pathMatch && (!best || pathMatch.index < best.index)) best = pathMatch;
if (best && best.index === 0) return best.candidate;
}
// An ID-bearing item can only use the title fallback against an ID-less
// source record. Empty identity buckets do not require normalization.
const titleMap = titleId ? index.byTitleWithoutId:index.byTitle;
if (titleMap.size) {
const title = getLibraryNormalizedRecordField(item,true);
const titleMatch = title && titleMap.get(title);
if (titleMatch && (!best || titleMatch.index < best.index)) best = titleMatch;
}
return best ? best.candidate:null;
}
let path,title;
let best = null;
// Preserve the earliest matching source record without collecting or sorting candidates.
// Verify live records: play-history entries can gain identity fields after indexing.
const consider = (entries,requireMissingTitleId) => {
if (!Array.isArray(entries)) return;
for (const entry of entries) {
if (!entry || (best && entry.index >= best.index) || (requireMissingTitleId && entry.titleId)) continue;
const candidate = entry.candidate;
const candidateId = getLibraryGameTitleId(candidate);
if ((titleId && candidateId && titleId === candidateId) ||
((path ??= getLibraryNormalizedRecordField(item)) && path === getLibraryNormalizedRecordField(candidate)) ||
(!(titleId && candidateId) && (title ??= getLibraryNormalizedRecordField(item,true)) && title === getLibraryNormalizedRecordField(candidate,true))) {
best = entry;
}
}
};
if (titleId) consider(index.byTitleId.get(titleId),false);
if (best && best.index === 0) return best.candidate;
if (index.byPath.size && (path ??= getLibraryNormalizedRecordField(item))) consider(index.byPath.get(path),false);
if (best && best.index === 0) return best.candidate;
// The history index is mutable. This flag is conservative: stale ID-less
// entries keep it true until a rebuild, so title fallback is never lost.
if (index.byTitle.size && (!titleId || index.hasIdlessTitle !== false) && (title ??= getLibraryNormalizedRecordField(item,true))) consider(index.byTitle.get(title),!!titleId);
return best ? best.candidate:null;
}

const LIBRARY_PLAY_HISTORY_STORAGE_KEY = 'psn_library_play_history_v1';
const LIBRARY_PLAY_HISTORY_MAX = 4000;
let libraryPlayHistoryCacheUser = null;
let libraryPlayHistoryCache = null;
let libraryPlayHistoryCacheIndex = null;
let libraryPlayHistoryCachePositions = null;

function getLibraryPlayHistoryCacheUser() {
return String(localStorage.getItem('psn_username') || '').trim() || '__guest__';
}

function toLibraryPlayHistoryRecord(item = {}) {
if (!item || typeof item !== 'object' || Array.isArray(item)) return null;
const timestamp = getLibraryLastPlayedTimestamp(item);
if (!timestamp) return null;
const titleId = getLibraryGameTitleId(item);
const title = String(item.title || item.name || '').trim();
const path = String(item.path || '').trim();
const lastPlayed = String(item.lastPlayed || '').trim();
return {
...(title ? {title}:{}),
...(titleId ? {titleId,id:titleId}:(item.id ? {id:item.id}:{})),
...(path ? {path}:{}),
...(lastPlayed ? {lastPlayed}:{}),
lastPlayedAt:timestamp
};
}

function addLibraryPlayHistoryIndexEntry(index,candidate,itemIndex) {
if (!index || !candidate || itemIndex < 0) return;
const entry = {
candidate,
index:itemIndex,
titleId:getLibraryGameTitleId(candidate),
path:getLibraryNormalizedRecordField(candidate),
title:getLibraryNormalizedRecordField(candidate,true)
};
// Fresh positions cannot already occur in any identity bucket.
const isNewPosition = itemIndex > (index.maxIndexedPosition ?? -1);
if (isNewPosition) index.maxIndexedPosition = itemIndex;
const add = function(map,key) {
if (!key) return;
let entries = map.get(key);
if (!entries) {
entries = [];
map.set(key,entries);
} else if (!isNewPosition && entries.some(existingEntry => existingEntry.index === itemIndex)) {
return;
}
entries.push(entry);
};
add(index.byTitleId,entry.titleId);
add(index.byPath,entry.path);
add(index.byTitle,entry.title);
if (!entry.titleId && entry.title) index.hasIdlessTitle = true;
}

function rebuildLibraryPlayHistoryCacheIndex() {
const index = {byTitleId:new Map(),byPath:new Map(),byTitle:new Map(),hasIdlessTitle:false};
const positions = new WeakMap();
(Array.isArray(libraryPlayHistoryCache) ? libraryPlayHistoryCache:[]).forEach((candidate,itemIndex) => {
positions.set(candidate,itemIndex);
addLibraryPlayHistoryIndexEntry(index,candidate,itemIndex);
});
libraryPlayHistoryCacheIndex = index;
libraryPlayHistoryCachePositions = positions;
return index;
}

function loadLibraryPlayHistoryCache() {
const activeUser = getLibraryPlayHistoryCacheUser();
if (libraryPlayHistoryCacheUser === activeUser && Array.isArray(libraryPlayHistoryCache)) return libraryPlayHistoryCache;

let parsed = [];
try {
const raw = loadState(LIBRARY_PLAY_HISTORY_STORAGE_KEY);
const value = raw ? JSON.parse(raw):[];
if (Array.isArray(value)) parsed = value;
} catch (err) {}

libraryPlayHistoryCacheUser = activeUser;
const records = [];
for (const item of parsed) {
const record = toLibraryPlayHistoryRecord(item);
if (record) records.push(record);
}
records.sort((a,b) => b.lastPlayedAt - a.lastPlayedAt);
if (records.length > LIBRARY_PLAY_HISTORY_MAX) records.length = LIBRARY_PLAY_HISTORY_MAX;
libraryPlayHistoryCache = records;
rebuildLibraryPlayHistoryCacheIndex();
return libraryPlayHistoryCache;
}

function readLibraryPlayHistorySnapshot() {
return loadLibraryPlayHistoryCache();
}

function persistLibraryPlayHistoryCache(reorder = false) {
const history = loadLibraryPlayHistoryCache();
if (reorder) {
// Records enter this cache only through toLibraryPlayHistoryRecord;
// their lastPlayedAt is already a normalized positive integer.
history.sort((a,b) => b.lastPlayedAt - a.lastPlayedAt);
}
if (history.length > LIBRARY_PLAY_HISTORY_MAX) history.splice(LIBRARY_PLAY_HISTORY_MAX);
if (reorder) rebuildLibraryPlayHistoryCacheIndex();
try {saveState(LIBRARY_PLAY_HISTORY_STORAGE_KEY,JSON.stringify(history));} catch (err) {}
return history;
}

function rememberLibraryPlayHistory(...lists) {
const history = loadLibraryPlayHistoryCache();
const index = libraryPlayHistoryCacheIndex || rebuildLibraryPlayHistoryCacheIndex();
const positions = libraryPlayHistoryCachePositions;
let changed = false;
let reorder = false;

lists.forEach(list => {
(Array.isArray(list) ? list:[]).forEach(item => {
const incoming = toLibraryPlayHistoryRecord(item);
if (!incoming) return;
const existing = findLibraryRecordMatch(incoming,index);
if (existing) {
const existingTimestamp = getLibraryLastPlayedTimestamp(existing);
const incomingTimestamp = incoming.lastPlayedAt;
let identityChanged = false;
if (incomingTimestamp > existingTimestamp) {
if (incoming.lastPlayed) existing.lastPlayed = incoming.lastPlayed;
existing.lastPlayedAt = incomingTimestamp;
changed = true;
reorder = true;
}
if (!existing.title && incoming.title) {existing.title = incoming.title;changed = true;identityChanged = true;}
if (!existing.titleId && incoming.titleId) {existing.titleId = incoming.titleId;changed = true;identityChanged = true;}
if (!existing.id && incoming.id) {existing.id = incoming.id;changed = true;identityChanged = true;}
if (!existing.path && incoming.path) {existing.path = incoming.path;changed = true;identityChanged = true;}
if (identityChanged && positions) {
const itemIndex = positions.get(existing);
if (Number.isInteger(itemIndex)) addLibraryPlayHistoryIndexEntry(index,existing,itemIndex);
}
return;
}

const nextIndex = history.length;
history.push(incoming);
if (positions) positions.set(incoming,nextIndex);
addLibraryPlayHistoryIndexEntry(index,incoming,nextIndex);
changed = true;
reorder = true;
});
});

if (changed) persistLibraryPlayHistoryCache(reorder);
return history;
}
window.rememberLibraryPlayHistory = rememberLibraryPlayHistory;

function mergeLibraryLastPlayedLists(primaryList = [],fallbackList = []) {
const primary = Array.isArray(primaryList) ? primaryList:[];
const fallback = Array.isArray(fallbackList) ? fallbackList:[];
const firstSeenFallbackAt = Date.now();
// Empty or invalid primary scans still preserve play history below, but
// cannot consume a fallback index. Build it only for the first valid row.
let fallbackIndex = null;
const merged = [];
for (const item of primary) {
if (item && typeof item === 'object' && !Array.isArray(item)) {
if (!fallbackIndex) fallbackIndex = buildLibraryRecordMatchIndex(fallback);
const match = findLibraryRecordMatch(item,fallbackIndex);
merged.push(mergeLibraryLastPlayedRecord(item,match,firstSeenFallbackAt,!!match));
}
}

const history = readLibraryPlayHistorySnapshot();
if (history.length) {
const historyIndex = libraryPlayHistoryCacheIndex || rebuildLibraryPlayHistoryCacheIndex();
for (let i = 0;i < merged.length;i++) {
const item = merged[i];
const match = findLibraryRecordMatch(item,historyIndex);
merged[i] = mergeLibraryLastPlayedRecord(item,match,firstSeenFallbackAt,!!match,true);
}
}

rememberLibraryPlayHistory(fallback,merged);
return merged;
}

window.mergeLibraryLastPlayedLists = mergeLibraryLastPlayedLists;

function fillLocalLibraryRowSignatureFields(g,fields) {
fields[0] = g.path || '';
fields[1] = g.title || '';
fields[2] = g.id || '';
fields[3] = g.cover || '';
fields[4] = g.lastPlayed || '';
fields[5] = Number(g.lastPlayedAt || 0) || 0;
fields[6] = Number(g.firstSeenAt || 0) || 0;
fields[7] = g.titleId || '';
}
// Reuse row strings when the card data is unchanged. The scratch fields
// still detect in-place edits, and unusual non-primitive values keep the
// original string conversion behavior.
const localLibraryRowSignatures = new WeakMap();
function getLocalLibraryRowSignature(g,fields) {
fillLocalLibraryRowSignatureFields(g,fields);
if (!g || typeof g !== 'object') return fields.join('\u001f');
const prior = localLibraryRowSignatures.get(g);
if (prior && prior.fields.length === fields.length) {
let i = 0;
while (i < fields.length && fields[i] === prior.fields[i]) i++;
if (i === fields.length) return prior.signature;
}
const signature = fields.join('\u001f');
if (fields.every(value=>typeof value === 'string' || typeof value === 'number')) {
localLibraryRowSignatures.set(g,{fields:fields.slice(),signature});
} else if (prior) localLibraryRowSignatures.delete(g);
return signature;
}

function getLocalLibraryDataSignature(games) {
const fields = new Array(8);
return (games || []).map(g => getLocalLibraryRowSignature(g,fields)).join('\u001e');
}

// Do not build two full catalog strings on every automatic console scan.
// Preserve the original string comparison for unusual embedded separators.
function sameLocalLibraryDataSignature(left,right) {
if (left === right) return true;
if (left.length !== right.length) return getLocalLibraryDataSignature(left) === getLocalLibraryDataSignature(right);
const a = new Array(8),b = new Array(8);
for (let i = 0;i < left.length;i++) {
if (left[i] === right[i]) continue;
if (!(i in left) || !(i in right)) return getLocalLibraryDataSignature(left) === getLocalLibraryDataSignature(right);
fillLocalLibraryRowSignatureFields(left[i],a);
fillLocalLibraryRowSignatureFields(right[i],b);
let same = true;
for (let j = 0;j < a.length;j++) if (a[j] !== b[j]) {same = false;break;}
if (same) continue;
const before = a.join('\u001f'),after = b.join('\u001f');
if (before === after) continue;
if (before.includes('\u001e') || after.includes('\u001e')) return getLocalLibraryDataSignature(left) === getLocalLibraryDataSignature(right);
return false;
}
return true;
}

// Compare only the keys currently cached; an empty cache requires no
// library walk. Once every cached path is live, no deletion is possible.
function pruneConsoleLibraryCoverCache(cache,installed,favorites) {
const stale = new Set(Object.keys(cache));
if (!stale.size) return false;
const retain = source => {
for (let i = 0;i < source.length && stale.size;i++) {
const game = source[i];
const path = String(game && game.path || '');
if (path) stale.delete(path);
}
};
retain(installed);
if (stale.size && Array.isArray(favorites)) retain(favorites);
if (!stale.size) return false;
for (const path of stale) delete cache[path];
return true;
}

function sameConsoleLibraryScanRecords(left,right) {
if (left === right) return true;
const exact = () => JSON.stringify(left) === JSON.stringify(right);
// Ordinary arrays cannot serialize equally if their lengths differ.
// Nonstandard arrays retain the original serialization fallback.
if (!Array.isArray(left) || !Array.isArray(right) ||
typeof left.toJSON === 'function' || typeof right.toJSON === 'function') return exact();
if (left.length !== right.length) return false;
const primitive = value => value === null || typeof value === 'string' || typeof value === 'number' || typeof value === 'boolean';
for (let i = 0;i < left.length;i++) {
const a = left[i],b = right[i];
if (!a || !b || Object.getPrototypeOf(a) !== Object.prototype || Object.getPrototypeOf(b) !== Object.prototype ||
'toJSON' in a || 'toJSON' in b) return exact();
const keys = Object.keys(a),otherKeys = Object.keys(b);
if (keys.length !== otherKeys.length) return exact();
for (let j = 0;j < keys.length;j++) {
const key = keys[j],value = a[key],other = b[key];
if (key !== otherKeys[j] || !primitive(value) || !primitive(other)) return exact();
// A differing primitive needs only scalar comparison, not two full
// library serializations. Preserve JSON's null/non-finite equivalence.
if (value !== other && JSON.stringify(value) !== JSON.stringify(other)) return false;
}
}
return true;
}

function getLibrarySignaturePrefixEnd(length,count) {
if (count === undefined) return length;
const end = Math.trunc(Number(count)) || 0;
return end < 0 ? Math.max(0,length + end):Math.min(length,end);
}

function getLocalLibraryFavoritesSignature() {
const lookups = getLibraryCardLookups();
if (typeof lookups.favoritesSignature === 'string') return lookups.favoritesSignature;
lookups.favoritesSignature = (favoritesLibrary || []).map(f => f.path || '').sort().join('|');
return lookups.favoritesSignature;
}

function getLocalLibraryRenderSignature(games) {
const matchesPlayTogether = createViewerPlayTogetherMatcher();
const source = games || [];
const rows = new Array(source.length);
const fields = new Array(8);
const playTogetherSignature = source.map((game,index) => {
const titleId = getLibraryGameTitleId(game);
rows[index] = getLocalLibraryRowSignature(game,fields);
return `${titleId}:${titleId && matchesPlayTogether(titleId) ? 1:0}`;
}).join('|');
return [
rows.join('\u001e'),
getLocalLibraryFavoritesSignature(),
playTogetherSignature,
Number(window.__contentMetadataOverridesRevision || 0)
].join('::');
}

function buildConsoleLibraryCardActions(game,options = {}) {
const currentPlaying = options.currentPlaying || {};
const cachedData = options.cachedData || {};
const ip = options.ip || '';
const region = options.region || '';
const existsInStore = options.existsInStore === true;
const storeSearchId = options.storeSearchId || '';
const targetCategory = options.targetCategory || 'games';
const searchId = options.searchId || '';
const missingLabel = options.missingLabel || 'MISSING';
const isInstalled = options.isInstalled !== false;
const cheatsTitleId = encodeURIComponent(currentPlaying.titleId || cachedData.id || '');
const cheatsTitle = encodeURIComponent(currentPlaying.title || game.title || 'Current Game');
const cheatsVersion = encodeURIComponent(currentPlaying.appVersion || '');

if (options.isPlaying === true) {
return `
				<div class="btn-group" style="display: grid; grid-template-columns: 1fr 1fr; gap: 6px;">
					<button class="btn-mini btn-upd" onmouseenter="playUiArrow()" onclick="if(confirm('Are you sure you want to exit the game?')) { playUiClick(); fetch('http://${ip}/xmb.ps3$exit', {mode:'no-cors'}); }" title="Exit to XMB">
						<i class="fas fa-sign-out-alt"></i><span class="btn-mini-label">EXIT</span>
					</button>
					<button class="btn-mini btn-multi btn-cheats" onmouseenter="playUiArrow()" onclick="checkAndOpenArtemisCheats(this, decodeURIComponent('${cheatsTitleId}'), decodeURIComponent('${cheatsTitle}'), decodeURIComponent('${cheatsVersion}'))" title="Check Artemis Cheats">
						<i class="fas fa-wand-magic-sparkles"></i><span class="btn-mini-label">CHEATS</span>
					</button>
				</div>`;
}

const btnAction = getWebmanGameActionInfo(game.path,region);
const safeGamePath = String(game.path || '').replace(/\\/g,'\\\\').replace(/'/g,"\\'").replace(/[\r\n]/g,' ');
let storeBtnHtml = '';
if (existsInStore) {
const searchAction = `searchGameOnSite('${storeSearchId}', null, '${targetCategory}')`;
storeBtnHtml = `
			<button class="btn-mini btn-pkg" style="background: rgba(0, 112, 204, 0.3); border-color: var(--ps-blue);" title="Find in Store" onmouseenter="playUiArrow()" onclick="playUiClick(); ${searchAction}">
				<i class="fas fa-search"></i><span class="btn-mini-label">STORE</span>
			</button>`;
} else if (searchId) {
storeBtnHtml = `
			<button class="btn-mini btn-upd" style="background: rgba(255, 68, 68, 0.14); border-color: rgba(255, 68, 68, 0.45); color: #ff7777; cursor: default;" title="Not found in database" disabled>
				<i class="fas fa-ban"></i><span class="btn-mini-label">${missingLabel}</span>
			</button>`;
}

if (!isInstalled) {
return storeBtnHtml ? `<div class="btn-group">${storeBtnHtml}</div>`:'';
}

return `
			<div class="btn-group">
				<button class="btn-mini btn-multi" title="${btnAction.tooltip}" onmouseenter="playUiArrow()" onclick="playUiClick(); mountGame('${safeGamePath}')">
					<i class="fas fa-play"></i><span class="btn-mini-label">${btnAction.label}</span>
				</button>
				${storeBtnHtml}
			</div>`;
}

function getRenderedConsoleLibraryGame(card) {
if (!card) return null;
const image = card.querySelector('.game-img');
const rendered = {
path:image?.dataset.libPath || '',
titleId:image?.dataset.titleId || '',
id:image?.dataset.titleId || '',
title:card.querySelector('.game-title')?.textContent || image?.dataset.name || ''
};
const id = getLibraryGameTitleId(rendered);
const path = normalizeLibraryGamePath(rendered.path);
const title = normalizeLibraryIdentityText(rendered.title);
const lookups = getLibraryRecordMatchLookups();
const resolve = maps => {
const candidates = [
id ? maps.byId.get(id):null,
path ? maps.byPath.get(path):null,
title ? (id ? maps.byTitleWithoutId.get(title):maps.byTitle.get(title)):null
];
let earliest = null;
for (const entry of candidates) {
if (!entry || (earliest && earliest.index <= entry.index)) continue;
if (isSameLibraryGameRecord(entry.game,rendered)) earliest = entry;
}
return earliest?.game || null;
};
const installedMatch = resolve(lookups.installed);
if (installedMatch) return installedMatch;
const favoriteMatch = resolve(lookups.favorites);
if (favoriteMatch) return favoriteMatch;
return (lastScannedGames || []).find(game => game && isSameLibraryGameRecord(game,rendered)) ||
(favoritesLibrary || []).find(game => game && isSameLibraryGameRecord(game,rendered)) || null;
}

function isPhysicalPs3TitleId(value) {
return String(value || '').trim().toUpperCase().charAt(0) === 'B';
}

window.openConsoleLibraryDetails = function(card) {
if (!card || card.nodeType !== 1) return false;
const game = getRenderedConsoleLibraryGame(card);
if (!game) return false;
const gameId = game.id || game.titleId || (String(game.path || '').match(/[A-Z]{4}\d{5}/) || [])[0] || null;
const cachedData = ensureLibraryCoverCache(game,gameId);
const exactStoreMatch = (typeof window.findExactLibraryStoreMatchForItem === 'function')
? window.findExactLibraryStoreMatchForItem(game,cachedData)
:null;
const physicalTitleId = String(gameId || cachedData.id || '').trim().toUpperCase();
if (!exactStoreMatch?.item && !isPhysicalPs3TitleId(physicalTitleId)) {
if (typeof playUiError === 'function') playUiError();
return false;
}
const category = exactStoreMatch?.category || exactStoreMatch?.rawCategory || 'games';
const localName = String(game.cleanName || game.name || game.title || '').trim();
const modalGame = exactStoreMatch?.item || Object.assign({},game,{
id:physicalTitleId,
titleId:physicalTitleId,
cleanName:localName,
name:game.name || localName,
cTag:'ps3',
region:game.region || cachedData.region || inferLibraryFilterRegionFromTitleId(physicalTitleId) || '',
contentId:game.contentId || cachedData.contentId || '',
size:game.size || game.sizeText || ''
});
openModal(-1,'',false,card,{infoOnly:true,game:modalGame,category});
return true;
};

function buildPlayingNowBadgeHtml(extraClass = '') {
const className = extraClass ? ` ${extraClass}`:'';
const playingChars = 'PLAYING'.split('').map((char,index) => `<span class="playing-now-char" style="--pn-i:${index}">${char}</span>`).join('');
const nowChars = 'NOW'.split('').map((char,index) => `<span class="playing-now-char" style="--pn-i:${index + 7}">${char}</span>`).join('');
const dots = [0,1,2].map(index => `<span class="playing-now-dot" style="--pn-dot-i:${index}">.</span>`).join('');
return `<div class="playing-now-badge${className}" aria-hidden="true">${playingChars}<span class="playing-now-gap"></span>${nowChars}<span class="playing-now-dots">${dots}</span></div>`;
}

function isConsoleLibraryGamePlaying(game,cachedData,currentPlaying) {
if (!game || !currentPlaying || currentPlaying.status !== 'playing') return false;
const playingId = String(currentPlaying.titleId || '').trim().toUpperCase();
const cachedId = String(cachedData?.id || '').trim().toUpperCase();
const gameId = String(getLibraryGameTitleId(game) || '').trim().toUpperCase();
return game.title === currentPlaying.title || (!!playingId && (cachedId === playingId || gameId === playingId));
}

function syncConsoleLibraryPlayingCard(card,game,missingLabel) {
if (!card || !game) return false;
const pathUpper = String(game.path || '').toUpperCase();
let region = 'HDD';
if (pathUpper.includes('USB')) region = 'USB';
else if (pathUpper.includes('NET')) region = 'NET';

const gameId = game.id || (String(game.path || '').match(/[A-Z]{4}\d{5}/) || [])[0] || null;
const cachedData = ensureLibraryCoverCache(game,gameId);
const currentPlaying = window.myCurrentPS3Status || {status:'idle'};
const isPlaying = isConsoleLibraryGamePlaying(game,cachedData,currentPlaying);
if (card.classList.contains('is-playing') === isPlaying) return false;

card.classList.toggle('is-playing',isPlaying);
const imageContainer = card.querySelector('.game-img-container');
if (imageContainer) {
imageContainer.querySelectorAll('.playing-now-badge,.my-games-playing-time-badge,.my-games-last-played-badge').forEach(el => el.remove());
if (isPlaying) {
const playTime = typeof getLocalPs3PlayTimeDisplayValue === 'function' ? getLocalPs3PlayTimeDisplayValue():(window.currentPs3PlayTime || '--:--:--');
imageContainer.insertAdjacentHTML('afterbegin',`${buildPlayingNowBadgeHtml()}<div class="my-games-playing-time-badge"><i class="far fa-clock"></i><span class="my-games-playing-time">${playTime}</span></div>`);
} else {
const lastPlayedText = formatLibraryLastPlayedBadge(game);
if (lastPlayedText) imageContainer.insertAdjacentHTML('afterbegin',`<div class="my-games-last-played-badge"><i class="far fa-clock"></i><span>${lastPlayedText}</span></div>`);
}
}


let existsInStore = false;
let targetCategory = 'games';
const searchId = cachedData.id ? String(cachedData.id).toUpperCase():'';
const exactStoreMatch = (typeof window.findExactLibraryStoreMatchForItem === 'function') ? window.findExactLibraryStoreMatchForItem(game,cachedData):null;
let storeSearchId = searchId;
if (exactStoreMatch) {
targetCategory = exactStoreMatch.category || 'games';
storeSearchId = storeSearchId || String(exactStoreMatch.item?.id || exactStoreMatch.item?.titleId || exactStoreMatch.item?.titleID || exactStoreMatch.item?.titleid || '').trim().toUpperCase();
existsInStore = !!storeSearchId;
}
const buttonsHtml = buildConsoleLibraryCardActions(game,{
currentPlaying,cachedData,isPlaying,ip:document.getElementById('ps3-ip')?.value || '',region,
existsInStore,storeSearchId,targetCategory,searchId,missingLabel
});
const gameInfo = card.querySelector('.game-info');
const oldActions = gameInfo ? Array.from(gameInfo.children).find(el => el.classList.contains('btn-group')):null;
if (oldActions) oldActions.outerHTML = buttonsHtml;
else if (gameInfo) gameInfo.insertAdjacentHTML('beforeend',buttonsHtml);
return true;
}

function consoleLibraryCardMatchesPlayingStatus(card,status) {
if (!card || !status || status.status !== 'playing') return false;
const image = card.querySelector('.game-img');
const statusId = String(status.titleId || '').trim().toUpperCase();
const cardId = String(image?.dataset.titleId || '').trim().toUpperCase();
if (statusId && cardId && statusId === cardId) return true;
return !!(status.title && card.querySelector('.game-title')?.textContent === status.title);
}

window.syncConsoleLibraryPlayingState = function(previousStatus,currentStatus) {
const targeted = arguments.length > 0;
const statuses = targeted ? [previousStatus,currentStatus]:[window.myCurrentPS3Status];
let changed = false;
[['ps3-local-grid','MISSING'],['ps3-favs-grid','NOT FOUND']].forEach(([gridId,missingLabel]) => {
const grid = document.getElementById(gridId);
if (!grid) return;
grid.querySelectorAll(':scope > .game-card').forEach(card => {
if (!card.classList.contains('is-playing') && !statuses.some(status => consoleLibraryCardMatchesPlayingStatus(card,status))) return;
const game = getRenderedConsoleLibraryGame(card);
if (game && syncConsoleLibraryPlayingCard(card,game,missingLabel)) changed = true;
});
});
if (changed && typeof refreshLocalPs3PlayTimeTickerState === 'function') refreshLocalPs3PlayTimeTickerState();
if (targeted && window.librarySortMode === 'recent' && typeof window.applyLibraryFilters === 'function') {
const librarySubview = document.getElementById('subview-games');
if (librarySubview && (librarySubview.style.display === 'block' || librarySubview.style.display === 'flex')) {
requestAnimationFrame(() => window.applyLibraryFilters(true));
}
}
return changed;
};

let libraryCardLookups = null;
function getLibraryCardLookups() {
const source = lastScannedGames || [];
const favorites = favoritesLibrary || [];
const libraryRevision = Number(window.__libraryStructureRevision || 0);
const favoritesRevision = Number(window.__favoritesDataRevision || 0);
const cached = libraryCardLookups;
if (cached && cached.source === source && cached.favorites === favorites &&
cached.sourceLength === source.length && cached.favoritesLength === favorites.length &&
cached.sourceFirst === source[0] && cached.sourceLast === source[source.length - 1] &&
cached.favoritesFirst === favorites[0] && cached.favoritesLast === favorites[favorites.length - 1] &&
cached.libraryRevision === libraryRevision && cached.favoritesRevision === favoritesRevision) return cached;

// The signature, favorite-button sync and details lookup consume different
// indexes. Keep the same revision guards, but build each index on demand.
let favoritePaths = null,sourceIndexByObject = null;
libraryCardLookups = {
source,favorites,sourceLength:source.length,favoritesLength:favorites.length,
sourceFirst:source[0],sourceLast:source[source.length - 1],
favoritesFirst:favorites[0],favoritesLast:favorites[favorites.length - 1],
libraryRevision,favoritesRevision,
get favoritePaths() {
if (!favoritePaths) {
favoritePaths = new Set();
for (const item of favorites) if (item && item.path) favoritePaths.add(item.path);
}
return favoritePaths;
},
get sourceIndexByObject() {
if (!sourceIndexByObject) {
sourceIndexByObject = new Map();
source.forEach((game,index) => sourceIndexByObject.set(game,index));
}
return sourceIndexByObject;
}
};
return libraryCardLookups;
}

function getLibraryRecordMatchLookups() {
const cache = getLibraryCardLookups();
if (cache.recordMatchLookups) return cache.recordMatchLookups;
const indexList = items => {
const maps = {byId:new Map(),byPath:new Map(),byTitle:new Map(),byTitleWithoutId:new Map()};
items.forEach((game,index) => {
if (!game) return;
const id = getLibraryGameTitleId(game);
const path = getLibraryNormalizedRecordField(game);
const title = getLibraryNormalizedRecordField(game,true);
const entry = {game,index};
if (id && !maps.byId.has(id)) maps.byId.set(id,entry);
if (path && !maps.byPath.has(path)) maps.byPath.set(path,entry);
if (title && !maps.byTitle.has(title)) maps.byTitle.set(title,entry);
if (title && !id && !maps.byTitleWithoutId.has(title)) maps.byTitleWithoutId.set(title,entry);
});
return maps;
};
// Installed records keep precedence; opening their details must not
// normalize or index every favorite unless the installed lookup misses.
let installed = null,favorites = null;
cache.recordMatchLookups = {
get installed() {return installed || (installed = indexList(cache.source));},
get favorites() {return favorites || (favorites = indexList(cache.favorites));}
};
return cache.recordMatchLookups;
}

function getLocalLibraryVisiblePrefixSignatures(games,count) {
const source = games || [];
const end = getLibrarySignaturePrefixEnd(source.length,count);
const {favoritePaths,sourceIndexByObject} = getLibraryCardLookups();
const playing = window.myCurrentPS3Status || {};
const dataRows = new Array(end);
const fields = new Array(8);
const sourcePositions = [];
const favoriteFlags = [];
const playTogetherFlags = [];
const matchesPlayTogether = createViewerPlayTogetherMatcher();
for (let i = 0;i < end;i++) {
const game = source[i];
dataRows[i] = getLocalLibraryRowSignature(game,fields);
sourcePositions.push(sourceIndexByObject.get(game) ?? -1);
favoriteFlags.push(favoritePaths.has(game.path) ? '1':'0');
const id = getLibraryGameTitleId(game);
playTogetherFlags.push(id && matchesPlayTogether(id) ? '1':'0');
}
const commonParts = [
dataRows.join('\u001e'),sourcePositions.join(','),playTogetherFlags.join(''),
String(playing.status || ''),String(playing.titleId || ''),String(playing.title || ''),
Number(window.__contentMetadataOverridesRevision || 0)
];
return {
full:getProgressiveGridSignature([commonParts[0],commonParts[1],favoriteFlags.join(''),...commonParts.slice(2)]),
withoutFavorites:getProgressiveGridSignature(commonParts)
};
}

function syncRetainedLibraryFavoriteButtons(cards,games) {
const {favoritePaths} = getLibraryCardLookups();
for (let i = 0;i < cards.length;i++) {
const card = cards[i];
const isFav = favoritePaths.has(games[i]?.path);
if (card.classList.contains('is-favorited') === isFav) continue;
card.classList.toggle('is-favorited',isFav);
const button = card.querySelector('.fav-btn');
if (!button) continue;
button.title = isFav ? 'Remove from Favorites':'Add to Favorites';
const icon = button.querySelector('i');
if (icon) {
icon.className = isFav ? 'fas fa-star':'far fa-star';
icon.style.color = isFav ? '#ffcc00':'rgba(255,255,255,0.6)';
}
}
}

function renderLocalLibrary(games,isFiltering = false,isSilent = false,progressiveMode = 'reset') {
isSilent = isSilent || !!window.isRestoringHistory;
const appendProgressive = progressiveMode === 'append';
const grid = PSN_STATIC_NAV_DOM.localGrid;
if (!grid) return;

const renderSignature = getLocalLibraryRenderSignature(games || []);
const replacingLibrarySkeletons = !appendProgressive && !!grid.querySelector('.skeleton-card');
const libraryPreviouslyRendered = Number(grid.dataset.progressiveGridRendered || 0);
const hasRenderedCards = !!grid.querySelector('.game-card');
const sameSignature = grid.__localLibraryRenderSignature === renderSignature;
const canAppend = appendProgressive && sameSignature;
const libraryVisibleCount = Math.max(0,Number(grid.dataset.progressiveGridRendered || 0));
const renderedLibraryCards = isFiltering && !appendProgressive && hasRenderedCards
? grid.querySelectorAll(':scope > .game-card'):null;
const canCheckLibraryCards = !!renderedLibraryCards && !replacingLibrarySkeletons && libraryVisibleCount > 0 &&
libraryVisibleCount >= Math.min((games || []).length,getProgressiveGridInitialLimit()) &&
(games || []).length >= libraryVisibleCount && renderedLibraryCards.length === libraryVisibleCount;
const currentLibraryPrefix = canCheckLibraryCards ? getLocalLibraryVisiblePrefixSignatures(games,libraryVisibleCount):null;
const sameVisiblePrefix = !!currentLibraryPrefix && grid.__localLibraryVisiblePrefixSignature === currentLibraryPrefix.full;
const favoritesOnlyChange = !sameVisiblePrefix && !!currentLibraryPrefix &&
grid.__localLibraryVisiblePrefixSignatureNoFavorites === currentLibraryPrefix.withoutFavorites;
const canRetainLibraryCards = canCheckLibraryCards && (sameVisiblePrefix || favoritesOnlyChange);
if (!appendProgressive && hasRenderedCards && (isFiltering ? canRetainLibraryCards:sameSignature)) {
if (favoritesOnlyChange) syncRetainedLibraryFavoriteButtons(renderedLibraryCards,games);
if (currentLibraryPrefix) {
grid.__localLibraryVisiblePrefixSignature = currentLibraryPrefix.full;
grid.__localLibraryVisiblePrefixSignatureNoFavorites = currentLibraryPrefix.withoutFavorites;
}
grid.__localLibraryRenderSignature = renderSignature;
if (typeof updateConsoleLibraryStatusUI === 'function') updateConsoleLibraryStatusUI(lastScannedGames);
const renderedCount = Number(grid.dataset.progressiveGridRendered || grid.querySelectorAll(':scope > .game-card').length);
setupProgressiveGridObserver('my-games',grid,renderedCount,(games || []).length,() => renderLocalLibrary(games,isFiltering,true,'append'),null,'',games);
return;
}
if (isSilent && !canAppend && typeof window.captureGridCoverCache === 'function') window.captureGridCoverCache(grid);
clearProgressiveGridObserver('my-games',grid);
if (!canAppend) {
grid.innerHTML = "";
grid.__localLibraryRenderSignature = renderSignature;
grid.dataset.progressiveGridRendered = '0';
}

if (!isFiltering && !appendProgressive) {
lastScannedGames = mergeLibraryLastPlayedLists(games || [],lastScannedGames || []);
window.lastScannedGames = lastScannedGames;
if (typeof window.bumpLibraryCollectionRevision === 'function') window.bumpLibraryCollectionRevision('library');
saveState('psn_local_library',JSON.stringify(lastScannedGames));
}
if (typeof updateConsoleLibraryStatusUI === 'function') updateConsoleLibraryStatusUI(lastScannedGames);

if (isFiltering && games.length === 0 && lastScannedGames.length > 0) {
grid.dataset.progressiveGridRendered = '0';
let activeConsoles = 0;
for (const input of PSN_STATIC_LIBRARY_CONSOLE_FILTERS) if (input.checked) activeConsoles++;
const typeFilter = document.getElementById('library-type-select')?.value || 'ALL';
const regionFilter = document.getElementById('library-region-select')?.value || 'ALL';
const locationFilter = document.getElementById('library-location-select')?.value || 'ALL';
const formatFilter = document.getElementById('library-format-select')?.value || 'ALL';
const playTogetherMatchesOnly = document.getElementById('library-play-together-only-toggle')?.checked === true;
const term = document.getElementById('search-input').value.trim();

let emptyTitle = '';
let emptyDesc = '';
let emptyIcon = '';
let actionBtn = '';

if (activeConsoles === 0) {
emptyTitle = 'All Consoles Disabled';
emptyDesc = 'Select at least one console filter to view the games.';
emptyIcon = 'fas fa-gamepad';
actionBtn = `<button class="ps5-pill-btn ps5-pill-primary ps5-pill-compact" onmouseenter="playUiHover()" onclick="playUiClick(); document.querySelectorAll('#library-console-filters input').forEach(cb => cb.checked = true); applyCollectionToolbarFilterChange('library');"><i class="fas fa-check-double"></i> Enable All Consoles</button>`;
} else if (playTogetherMatchesOnly) {
emptyTitle = 'No Players Looking for Your Games';
emptyDesc = 'None of your installed games currently have other players who want to play.';
emptyIcon = 'fas fa-handshake';
actionBtn = `<button class="ps5-pill-btn ps5-pill-primary ps5-pill-compact" onmouseenter="playUiHover()" onclick="playUiClick(); document.getElementById('library-play-together-only-toggle').checked = false; applyCollectionToolbarFilterChange('library');"><i class="fas fa-times"></i> Show All Games</button>`;
} else if (locationFilter !== 'ALL') {
const select = document.getElementById('library-location-select');
const locationName = select?.options?.[select.selectedIndex]?.text || locationFilter;
emptyTitle = 'Location Empty';
emptyDesc = `You don't have any installed items in ${locationName} with the current filters.`;
emptyIcon = 'fas fa-hard-drive';
actionBtn = `<button class="ps5-pill-btn ps5-pill-primary ps5-pill-compact" onmouseenter="playUiHover()" onclick="playUiClick(); document.getElementById('library-location-select').value = 'ALL'; applyCollectionToolbarFilterChange('library');"><i class="fas fa-times"></i> Show All Locations</button>`;
} else if (formatFilter !== 'ALL') {
const select = document.getElementById('library-format-select');
const formatName = select?.options?.[select.selectedIndex]?.text || formatFilter;
emptyTitle = 'Format Empty';
emptyDesc = `You don't have any installed ${formatName} items with the current filters.`;
emptyIcon = 'fas fa-compact-disc';
actionBtn = `<button class="ps5-pill-btn ps5-pill-primary ps5-pill-compact" onmouseenter="playUiHover()" onclick="playUiClick(); document.getElementById('library-format-select').value = 'ALL'; applyCollectionToolbarFilterChange('library');"><i class="fas fa-times"></i> Show All Formats</button>`;
} else if (psnMetadataDiscovery.collectionKey('library')) {
emptyTitle = 'Genre Empty';
emptyDesc = 'No games match the selected genre with the current filters.';
emptyIcon = 'fas fa-tag';
actionBtn = `<button class="ps5-pill-btn ps5-pill-primary ps5-pill-compact" onmouseenter="playUiHover()" onclick="playUiClick(); psnMetadataDiscovery.setCollectionKey('library'); applyCollectionToolbarFilterChange('library');"><i class="fas fa-times"></i> Show All Genres</button>`;
} else if (regionFilter !== 'ALL') {
emptyTitle = 'Region Empty';
emptyDesc = `You don't have any installed items from ${regionFilter} with the current filters.`;
emptyIcon = 'fas fa-globe';
actionBtn = `<button class="ps5-pill-btn ps5-pill-primary ps5-pill-compact" onmouseenter="playUiHover()" onclick="playUiClick(); document.getElementById('library-region-select').value = 'ALL'; applyCollectionToolbarFilterChange('library');"><i class="fas fa-globe"></i> Show All Regions</button>`;
} else if (typeFilter !== 'ALL') {
const select = document.getElementById('library-type-select');
const typeName = select?.options?.[select.selectedIndex]?.text || 'selected type';
emptyTitle = 'Type Empty';
emptyDesc = `You don't have any "${typeName}" items installed with the current filters.`;
emptyIcon = 'fas fa-box-open';
actionBtn = `<button class="ps5-pill-btn ps5-pill-primary ps5-pill-compact" onmouseenter="playUiHover()" onclick="playUiClick(); document.getElementById('library-type-select').value = 'ALL'; applyCollectionToolbarFilterChange('library');"><i class="fas fa-th-list"></i> Show All Types</button>`;
} else if (term !== "") {
emptyTitle = 'No Results Found';
emptyDesc = `We couldn't find anything matching "${term}". Try checking for typos.`;
emptyIcon = 'fas fa-search';
actionBtn = `<button class="ps5-pill-btn ps5-pill-primary ps5-pill-compact" onmouseenter="playUiHover()" onclick="playUiClick(); if (typeof clearGlobalSearch === 'function') clearGlobalSearch(); else { document.getElementById('search-input').value = ''; applyLibraryFilters(); }"><i class="fas fa-times"></i> Clear Search</button>`;
} else if (activeLibraryLetter !== 'ALL') {
emptyTitle = `Letter '${activeLibraryLetter}' is Empty`;
emptyDesc = `You don't have any installed games starting with '${activeLibraryLetter}'.`;
emptyIcon = 'fas fa-font';
actionBtn = `<button class="ps5-pill-btn ps5-pill-primary ps5-pill-compact" onmouseenter="playUiHover()" onclick="playUiClick(); setLibraryLetterFilter('ALL');"><i class="fas fa-times"></i> Show All Letters</button>`;
} else {
emptyTitle = 'Console Filter Empty';
emptyDesc = `You don't have any installed games for the selected consoles.`;
emptyIcon = 'fas fa-filter';
actionBtn = `<button class="ps5-pill-btn ps5-pill-primary ps5-pill-compact" onmouseenter="playUiHover()" onclick="playUiClick(); document.querySelectorAll('#library-console-filters input').forEach(cb => cb.checked = true); document.getElementById('library-type-select').value = 'ALL'; document.getElementById('library-region-select').value = 'ALL'; document.getElementById('library-location-select').value = 'ALL'; document.getElementById('library-format-select').value = 'ALL'; applyCollectionToolbarFilterChange('library');"><i class="fas fa-check-double"></i> Reset Filters</button>`;
}

grid.innerHTML = `
			<div class="psn-page-empty-state" style="grid-column: 1/-1; text-align: center; color: #888; padding: 60px; background: rgba(0,0,0,0.2); border-radius: 12px; border: 1px dashed rgba(255,255,255,0.05); backdrop-filter: blur(5px);">
				<i class="${emptyIcon}" style="font-size: 50px; margin-bottom: 20px; opacity: 0.2;"></i>
				<div style="font-size: 18px; color: #fff;">${emptyTitle}</div>
				<p style="font-size: 13px; color: var(--text-muted); margin-bottom: 20px;">${emptyDesc}</p>
				${actionBtn}
			</div>`;
if (typeof window.registerPsnPageEmptyStates === 'function') window.registerPsnPageEmptyStates(grid.firstElementChild);
return;
}

if (!games || games.length === 0) {
grid.dataset.progressiveGridRendered = '0';
grid.innerHTML = `
			<div class="psn-page-empty-state" style="grid-column: 1/-1; text-align: center; color: #888; padding: 100px 50px; background: rgba(0,0,0,0.2); border-radius: 12px; border: 1px dashed rgba(255,255,255,0.05); margin-top: 10px; backdrop-filter: blur(5px);">
				<i class="fas fa-gamepad" style="font-size: 50px; margin-bottom: 20px; opacity: 0.2;"></i>
				<div style="font-size: 18px;">No Installed Games</div>
				<p style="font-size: 13px; color: var(--text-muted);">We couldn't find any installed games on this console.</p>
			</div>`;
if (typeof window.registerPsnPageEmptyStates === 'function') window.registerPsnPageEmptyStates(grid.firstElementChild);
return;
}

const currentPlaying = window.myCurrentPS3Status || {status:'idle'};
const ip = PSN_STATIC_NAV_DOM.ps3Ip?.value || '';
const {favoritePaths:favoriteLibraryPaths,sourceIndexByObject:lastScannedIndexByObject} = getLibraryCardLookups();

const libraryRenderedBefore = canAppend ? Number(grid.dataset.progressiveGridRendered || 0):0;
const libraryResetTarget = (!canAppend && isSilent && libraryPreviouslyRendered > 0)
? Math.max(getProgressiveGridInitialLimit(),libraryPreviouslyRendered)
:getProgressiveGridInitialLimit();
const libraryRenderEnd = canAppend
? Math.min(games.length,libraryRenderedBefore + getProgressiveGridLoadAmount())
:Math.min(games.length,libraryResetTarget);
const libraryRenderTarget = document.createDocumentFragment();
const matchesPlayTogether = createViewerPlayTogetherMatcher();

for (let i = libraryRenderedBefore;i < libraryRenderEnd;i++) {
const game = games[i];
const pathUpper = game.path.toUpperCase();
let consoleType = "PS3",tagClass = "tag-ps3",region = "HDD";

if (pathUpper.includes("/PS2ISO/")) {consoleType = "PS2";tagClass = "tag-ps2";}
else if (pathUpper.includes("/PSXISO/")) {consoleType = "PS1";tagClass = "tag-ps1";}
else if (pathUpper.includes("/PSPISO/")) {consoleType = "PSP";tagClass = "tag-psp";}
else if (pathUpper.includes("/ROMS/")) {consoleType = "RETRO";tagClass = "tag-retro";}

if (pathUpper.includes("USB")) region = "USB";
else if (pathUpper.includes("NET")) region = "NET";

const gameId = game.id || game.path.match(/[A-Z]{4}\d{5}/)?.[0] || null;
const libraryPlayTogetherTitleId = getLibraryGameTitleId(game);
const isPlayTogether = !!libraryPlayTogetherTitleId && matchesPlayTogether(libraryPlayTogetherTitleId);
const cachedData = ensureLibraryCoverCache(game,gameId);
const isFav = favoriteLibraryPaths.has(game.path);
const favoriteClass = isFav ? "is-favorited":"";
const starIcon = isFav ? 'fas fa-star':'far fa-star';
const starColor = isFav ? '#ffcc00':'rgba(255,255,255,0.6)';

const starTooltip = isFav ? "Remove from Favorites":"Add to Favorites";
const favoriteSourceIndex = (game && typeof game === 'object' && lastScannedIndexByObject.has(game))
? lastScannedIndexByObject.get(game)
:lastScannedGames.findIndex(item => item && isSameLibraryGameRecord(item,game));

const isThisGamePlaying = (currentPlaying.status === 'playing' &&
(game.title === currentPlaying.title || (cachedData.id && cachedData.id === currentPlaying.titleId)));

const activeClass = isThisGamePlaying ? "is-playing":"";
const lastPlayedBadgeText = !isThisGamePlaying ? formatLibraryLastPlayedBadge(game):'';
const lastPlayedBadgeHtml = lastPlayedBadgeText ? `<div class="my-games-last-played-badge"><i class="far fa-clock"></i><span>${lastPlayedBadgeText}</span></div>`:'';
const animClass = isSilent ? "no-anim no-img-fade":"no-anim";

let existsInStore = false;
let targetCategory = 'games';
const searchId = cachedData.id ? cachedData.id.toUpperCase():"";
const exactStoreMatch = (typeof window.findExactLibraryStoreMatchForItem === 'function')
? window.findExactLibraryStoreMatchForItem(game,cachedData)
:null;

let storeSearchId = searchId;
if (exactStoreMatch) {
targetCategory = exactStoreMatch.category || 'games';
storeSearchId = storeSearchId || String(exactStoreMatch.item?.id || exactStoreMatch.item?.titleId || exactStoreMatch.item?.titleID || exactStoreMatch.item?.titleid || '').trim().toUpperCase();
existsInStore = !!storeSearchId;
}
const coverSearchName = exactStoreMatch?.item?.cleanName || exactStoreMatch?.item?.title || exactStoreMatch?.item?.name || game.title;
const coverConsoleTag = exactStoreMatch?.item?.cTag || consoleType;
const coverContentId = exactStoreMatch?.item?.contentId || exactStoreMatch?.item?.contentID || '';
const coverRegion = exactStoreMatch?.item?.region || '';
const resolvedLibraryCoverId = storeSearchId || cachedData.id || '';
const resolvedLibraryCoverIdentity = exactStoreMatch?.item || {id:resolvedLibraryCoverId,titleId:resolvedLibraryCoverId,contentId:coverContentId,category:targetCategory};
const resolvedLibraryGithubCover = (exactStoreMatch && resolvedLibraryCoverId && typeof getGithubItemCover === 'function')
? getGithubItemCover(Object.assign({},exactStoreMatch.item,{id:resolvedLibraryCoverId,titleId:resolvedLibraryCoverId}),targetCategory)
:(cachedData.githubCover || '');
const resolvedLibraryEffectiveCover = typeof getItemCover === 'function' ? getItemCover(resolvedLibraryCoverIdentity,targetCategory):resolvedLibraryGithubCover;
const resolvedLibraryDisplayTitle = typeof window.getEffectiveContentTitle === 'function'
? (window.getEffectiveContentTitle(resolvedLibraryCoverIdentity,targetCategory,coverSearchName || game.title) || game.title)
:(coverSearchName || game.title);

const buttonsHtml = buildConsoleLibraryCardActions(game,{
currentPlaying,cachedData,isPlaying:isThisGamePlaying,ip,region,
existsInStore,storeSearchId,targetCategory,searchId,missingLabel:'MISSING'
});

const localCoverKey = (exactStoreMatch && typeof window.getStoreCardCoverKey === 'function')
? window.getStoreCardCoverKey(targetCategory,storeSearchId,coverContentId)
:((typeof window.getLibraryCardCoverKey === 'function') ? window.getLibraryCardCoverKey(game,cachedData):(game.path || cachedData.id || game.title || ''));
const preferredLibraryCover = (typeof window.isContentMetadataOverrideCoverSrc === 'function' && window.isContentMetadataOverrideCoverSrc(resolvedLibraryEffectiveCover))
? resolvedLibraryEffectiveCover
:(resolvedLibraryGithubCover || getLibraryPreferredCover(game,cachedData) || resolvedLibraryEffectiveCover);
let displayCover = (typeof window.getCachedCardCoverSrc === 'function' ? window.getCachedCardCoverSrc(localCoverKey,'library',preferredLibraryCover):'') || preferredLibraryCover;
if ((!displayCover || displayCover === FALLBACK_IMG || /NOCOVER00\.JPG/i.test(String(displayCover))) && game.title) {
displayCover = 'data:image/png;base64,BING';
}
const libraryCopyId = String(resolvedLibraryCoverId || '').trim();
const libraryCopyIdHtml = libraryCopyId && !/^(?:UNKNOW|UNKNOWN|NO ID)$/i.test(libraryCopyId)
? `<button type="button" class="title-id-copy-btn" data-copy-title-id="${escapeCategoryDotAttr(libraryCopyId)}" data-copy-game-name="${escapeCategoryDotAttr(resolvedLibraryDisplayTitle || game.title || '')}" aria-label="Copy Game Name and Title ID" title="Copy Game Name + Title ID"><i class="far fa-copy"></i></button>`
:'';
const card = document.createElement('div');
const detailsAvailable = !!(exactStoreMatch && exactStoreMatch.item) || isPhysicalPs3TitleId(cachedData.id || gameId);
card.className = `game-card ${animClass} ${activeClass} ${favoriteClass} is-installed-on-ps3`
card.dataset.console = consoleType.toLowerCase();
card.dataset.myGamesNewKey = getMyGamesNoveltyKey(game);
card.dataset.libraryDetails = detailsAvailable ? 'available':'unavailable';
card.setAttribute("onclick","if(!event.target.closest('.btn-mini,.btn-mini-round,.fav-btn,.wish-btn,.action-btn,button,a')) openConsoleLibraryDetails(this);");
card.setAttribute("onmouseenter","window.psnPlayCardHoverSound(this,event); this.classList.remove('anim-reveal'); this.classList.add('no-anim');");
card.style.setProperty('--tile-idx',i % 50);

card.innerHTML = `
				<div class="game-img-container">
					${isThisGamePlaying ? `
					${buildPlayingNowBadgeHtml()}
					<div class="my-games-playing-time-badge">
						<i class="far fa-clock"></i><span class="my-games-playing-time">${typeof getLocalPs3PlayTimeDisplayValue === 'function' ? getLocalPs3PlayTimeDisplayValue():(window.currentPs3PlayTime || "--:--:--")}</span>
					</div>`:""}
					${lastPlayedBadgeHtml}
					<img src="${escapeCategoryDotAttr(displayCover)}" class="game-img" loading="lazy" decoding="async" data-cover-key="${escapeCategoryDotAttr(localCoverKey)}" data-cover-category="library" data-title-id="${escapeCategoryDotAttr(resolvedLibraryCoverId)}" data-github-cover="${escapeCategoryDotAttr(resolvedLibraryGithubCover || cachedData.githubCover || '')}" data-webman-cover="${escapeCategoryDotAttr(cachedData.webmanCover || '')}" data-lib-path="${String(game.path || '').replace(/"/g,'&quot;')}" data-name="${String(resolvedLibraryDisplayTitle || coverSearchName || game.title || '').replace(/"/g,'&quot;')}" data-console="${String(coverConsoleTag || consoleType).replace(/"/g,'&quot;')}" data-content-id="${escapeCategoryDotAttr(coverContentId)}" data-region="${escapeCategoryDotAttr(coverRegion)}" onload="markCoverLoaded(this)" onerror="handleLibraryCoverError(this)">
					${isPlayTogether ? '<div class="collection-play-together-pill" title="Play Together is active"><i class="fas fa-handshake"></i><span>Play Together</span></div>':''}
					<div class="console-tag ${tagClass}">${consoleType}</div>
					<div class="region-tag">${region}</div>
					<div class="card-details-hint${detailsAvailable ? '':' is-unavailable'}" aria-hidden="true"><i class="fas fa-circle-info"></i><span>${detailsAvailable ? 'Details':'Details not available'}</span></div>
					<div class="fav-btn" style="cursor: pointer;" title="${starTooltip}" onclick="toggleLocalFavorite(event, ${favoriteSourceIndex})">
						<i class="${starIcon}" style="color: ${starColor}; font-size: 14px;"></i>
					</div>
				</div>
				<div class="game-info">
					<div>
						<h3 class="game-title" title="${String(resolvedLibraryDisplayTitle || game.title).replace(/"/g,'&quot;')}">${resolvedLibraryDisplayTitle || game.title}</h3>
						<div class="game-meta-info" style="margin-top: 4px; display: flex; align-items: center;">
							<span class="game-id-copy-wrap"><span class="game-id">${resolvedLibraryCoverId || 'UNKNOW'}</span>${libraryCopyIdHtml}</span>
						</div>
					</div>
					${buttonsHtml}
				</div>`;
libraryRenderTarget.appendChild(card);
}
if (libraryRenderTarget.childNodes.length) grid.appendChild(libraryRenderTarget);
grid.dataset.progressiveGridRendered = String(libraryRenderEnd);
const libraryPrefixSignatures = getLocalLibraryVisiblePrefixSignatures(games,libraryRenderEnd);
grid.__localLibraryVisiblePrefixSignature = libraryPrefixSignatures.full;
grid.__localLibraryVisiblePrefixSignatureNoFavorites = libraryPrefixSignatures.withoutFavorites;

if (!isSilent || replacingLibrarySkeletons) {
if (replacingLibrarySkeletons) window.__pendingMyGamesScanReveal = false;
setupRevealAnimations('ps3-local-grid',{immediate:replacingLibrarySkeletons});
}
setupProgressiveGridObserver('my-games',grid,libraryRenderEnd,games.length,() => renderLocalLibrary(games,isFiltering,true,'append'),null,'',games);
if (typeof window.revealMyGamesPendingNewCards === 'function') window.revealMyGamesPendingNewCards();
}

// One last-played lookup per library identity. Unlike render revisions,
// a timestamp-only update cannot alter which games match the playing title.
const libraryLastPlayedMatchCache = new WeakMap();
function getLibraryLastPlayedMatches(source,title,cleanTitleId) {
const revision = Number(window.__libraryDataRevision || 0);
const cached = libraryLastPlayedMatchCache.get(source);
if (cached && cached.revision === revision && cached.length === source.length &&
cached.title === title && cached.cleanTitleId === cleanTitleId) return cached;

const playingGame = {title,titleId:cleanTitleId,id:cleanTitleId,path:cleanTitleId || ''};
const resolvedTitleId = getLibraryGameTitleId(playingGame);
const matchesPlayingGame = createLibraryGameIdentityMatcher(playingGame,resolvedTitleId);
const matches = [];
let exactTitleMatchCount = 0;
let fallbackPosition = -1;
for (const game of source) {
if (!game) continue;
const matchedByIdentity = matchesPlayingGame(game);
const exactTitle = !!title && game.title === title;
if (exactTitle) exactTitleMatchCount++;
if (matchedByIdentity) matches.push({game,matchedByIdentity:true});
else if (exactTitle && exactTitleMatchCount === 1) {
fallbackPosition = matches.length;
matches.push({game,matchedByIdentity:false});
}
}
if (fallbackPosition >= 0 && exactTitleMatchCount !== 1) matches.splice(fallbackPosition,1);
const entry = {revision,length:source.length,title,cleanTitleId,resolvedTitleId,matches};
libraryLastPlayedMatchCache.set(source,entry);
return entry;
}

window.updateLibraryLastPlayed = async function(title,titleId) {
const nowTimestamp = Date.now();
const cleanTitleId = String(titleId || '').trim().toUpperCase();
const cleanTitle = String(title || '').trim();
const minuteBucket = Math.floor(nowTimestamp / 60000);
const touchSignature = `${cleanTitleId}|${cleanTitle}|${minuteBucket}`;
if (window.__libraryLastPlayedAppliedSignature === touchSignature) return false;
if (typeof window.ensureMutableProfileSectionReady === 'function' && !(await window.ensureMutableProfileSectionReady('library','last-played-update'))) return false;
if (window.__libraryLastPlayedAppliedSignature === touchSignature) return false;
if (!lastScannedGames || lastScannedGames.length === 0) return false;

const source = lastScannedGames;
const matchCache = getLibraryLastPlayedMatches(source,title,cleanTitleId);
const {resolvedTitleId,matches} = matchCache;
if (!matches.length) return false;

const now = new Date(nowTimestamp);
const datePart = formatPsnShortDate(now);
const timePart = now.getHours().toString().padStart(2,'0') + ':' + now.getMinutes().toString().padStart(2,'0');
const dateTime = `${datePart} - ${timePart}`;
let updated = false,identityChanged = false;
for (const {game,matchedByIdentity} of matches) {
const storedTimestamp = Number(game.lastPlayedAt || 0);
const shouldUpdateTitleId = matchedByIdentity && resolvedTitleId && game.titleId !== resolvedTitleId;
if (game.lastPlayed !== dateTime || shouldUpdateTitleId || !Number.isFinite(storedTimestamp) || storedTimestamp <= 0) {
game.lastPlayed = dateTime;
game.lastPlayedAt = nowTimestamp;
if (shouldUpdateTitleId || !game.titleId) {
const nextId = resolvedTitleId || game.titleId || game.id || null;
if (game.titleId !== nextId) {game.titleId = nextId;identityChanged = true;}
}
updated = true;
}
}

window.__libraryLastPlayedAppliedSignature = touchSignature;

if (updated) {
if (typeof window.rememberLibraryPlayHistory === 'function') window.rememberLibraryPlayHistory(lastScannedGames);
const revisionBefore = Number(window.__libraryDataRevision || 0);
if (typeof window.bumpLibraryCollectionRevision === 'function') window.bumpLibraryCollectionRevision('library',!identityChanged);
const revisionAfter = Number(window.__libraryDataRevision || 0);
if (identityChanged) libraryLastPlayedMatchCache.delete(source);
else if (source === lastScannedGames && matchCache.revision === revisionBefore &&
revisionAfter === revisionBefore + 1) matchCache.revision = revisionAfter;
saveState('psn_local_library',JSON.stringify(lastScannedGames));
markProfileListChanged('library');

if (typeof broadcastProfileUpdate === 'function') {
broadcastProfileUpdate();
}
}
return updated;
};

async function reloadLocalLibrary() {
if (typeof playUiClick === "function") playUiClick();
try {
await refreshPS3Library({force:true});
} catch (error) {
console.error("Fail to synchronize UI:",error);
}
}

let activeLibraryLetter = "ALL";
let activeFavoriteLibraryLetter = "ALL";
window.librarySortMode = window.librarySortMode === 'recent' ? 'recent':'alpha';
const LIBRARY_ALPHABET_FILTERS = window.PSN_ALPHABET_FILTERS;

const libraryCollectionFastCache = {
library:{inputSignature:'',filtered:null},
favorites:{inputSignature:'',filtered:null,sourceSignature:'',allFavs:null,installedFavs:null,missingFavs:null}
};
const libraryAlphabetFastCache = {
library:{inputSignature:'',availability:null},
favorites:{inputSignature:'',availability:null}
};
let libraryFilterMetadataFastRevision = '';
let libraryFilterMetadataFastCache = new WeakMap();

function getStaticCheckedValues(inputs) {
const values = [];
for (const input of inputs || []) if (input && input.checked) values.push(input.value);
return values;
}

function getFavoriteInstallStatusFilter() {
const value = String(document.getElementById('fav-install-status-select')?.value || 'installed').toLowerCase();
return value === 'missing' || value === 'all' ? value:'installed';
}

function getFavoriteLibraryInstallSources() {
const cache = libraryCollectionFastCache.favorites;
const sourceSignature = `${Number(window.__libraryDataRevision || 0)}:${Number(window.__favoritesDataRevision || 0)}`;
if (cache.sourceSignature === sourceSignature && Array.isArray(cache.allFavs) && Array.isArray(cache.installedFavs) && Array.isArray(cache.missingFavs)) {
return {all:cache.allFavs,installed:cache.installedFavs,missing:cache.missingFavs};
}

// Only favorites' paths are relevant. Index those first, then resolve
// the first installed record for each path in original library order.
// Empty favorites avoid the entire installed-library scan; missing paths
// still trigger a complete search. No cross-revision cache is added.
const favorites = favoritesLibrary || [];
const favoritePaths = new Array(favorites.length);
const installedByPath = new Map();
for (let i = 0;i < favorites.length;i++) {
const fav = favorites[i];
if (!fav || typeof fav !== 'object') continue;
const path = getLibraryNormalizedRecordField(fav);
favoritePaths[i] = path;
if (path) installedByPath.set(path,null);
}
let remainingPaths = installedByPath.size;
if (remainingPaths) for (const installed of (lastScannedGames || [])) {
const path = getLibraryNormalizedRecordField(installed);
if (path && installedByPath.get(path) === null) {
installedByPath.set(path,installed);
if (!--remainingPaths) break;
}
}

const allFavs = [];
const installedFavs = [];
const missingFavs = [];
for (let i = 0;i < favorites.length;i++) {
const fav = favorites[i];
if (!fav || typeof fav !== 'object') continue;
const path = favoritePaths[i];
const installed = path ? installedByPath.get(path):null;
const merged = installed
? {...fav,...installed,date:fav.date || installed.date || '',__favoriteInstalled:true}
:{...fav,__favoriteInstalled:false};
allFavs.push(merged);
(installed ? installedFavs:missingFavs).push(merged);
}

cache.sourceSignature = sourceSignature;
cache.allFavs = allFavs;
cache.installedFavs = installedFavs;
cache.missingFavs = missingFavs;
return {all:allFavs,installed:installedFavs,missing:missingFavs};
}

function getFavoriteLibrarySourceForInstallFilter(filter = getFavoriteInstallStatusFilter()) {
const sources = getFavoriteLibraryInstallSources();
if (filter === 'missing') return sources.missing;
if (filter === 'all') return sources.all;
return sources.installed;
}

function getLibraryPlayTogetherFastSignature() {
const matchState = window.__collectionPlayTogetherMatchState;
return [
playTogetherViewerMembershipRevision,
window.__viewerPlayTogetherLoaded === true ? 1:0,
playTogetherCommunityMembershipRevision,
matchState?.loaded === true ? 1:0
].join(':');
}

function getLibraryFilterFastSignature(scope = 'library') {
const isFavorites = scope === 'favorites';
const prefix = isFavorites ? 'fav':'library';
const consoles = getStaticCheckedValues(isFavorites ? PSN_STATIC_FAVORITE_CONSOLE_FILTERS:PSN_STATIC_LIBRARY_CONSOLE_FILTERS);
const term = String(PSN_STATIC_NAV_DOM.searchInput?.value || '').toLowerCase().trim();
const type = document.getElementById(`${prefix}-type-select`)?.value || 'ALL';
const region = document.getElementById(`${prefix}-region-select`)?.value || 'ALL';
const location = isFavorites ? 'ALL':(document.getElementById('library-location-select')?.value || 'ALL');
const format = isFavorites ? 'ALL':(document.getElementById('library-format-select')?.value || 'ALL');
const playTogether = document.getElementById(isFavorites ? 'fav-play-together-only-toggle':'library-play-together-only-toggle')?.checked === true;
const letter = isFavorites ? activeFavoriteLibraryLetter:activeLibraryLetter;
const sort = window.sortOrders?.[isFavorites ? 'fav':'library'] || 'asc';
const sortMode = isFavorites ? 'alpha':(window.librarySortMode === 'recent' ? 'recent':'alpha');
return [
String(localStorage.getItem('psn_username') || ''),String(PSN_STATIC_NAV_DOM.ps3Ip?.value || ''),
Number(window.__libraryDataRevision || 0),
Number(window.__favoritesDataRevision || 0),
Number(window.__psnStoreCacheRevision || 0),
Number(window.__contentMetadataOverridesRevision || 0),
psnMetadataDiscovery.collectionSignature(scope),term,consoles.join(','),type,region,location,format,isFavorites ? getFavoriteInstallStatusFilter():'',playTogether ? 1:0,letter || 'ALL',sort,sortMode,
getLibraryPlayTogetherFastSignature()
].join('|');
}

function getLibraryAlphabetFastSignature(scope = 'library') {
const isFavorites = scope === 'favorites';
const prefix = isFavorites ? 'fav':'library';
const consoles = getStaticCheckedValues(isFavorites ? PSN_STATIC_FAVORITE_CONSOLE_FILTERS:PSN_STATIC_LIBRARY_CONSOLE_FILTERS);
return [
String(localStorage.getItem('psn_username') || ''),String(PSN_STATIC_NAV_DOM.ps3Ip?.value || ''),
Number(window.__libraryDataRevision || 0),
isFavorites ? Number(window.__favoritesDataRevision || 0):0,
Number(window.__psnStoreCacheRevision || 0),
Number(window.__contentMetadataOverridesRevision || 0),
consoles.join(','),
document.getElementById(`${prefix}-type-select`)?.value || 'ALL',
document.getElementById(`${prefix}-region-select`)?.value || 'ALL',
psnMetadataDiscovery.collectionSignature(scope),
isFavorites ? 'ALL':(document.getElementById('library-location-select')?.value || 'ALL'),
isFavorites ? 'ALL':(document.getElementById('library-format-select')?.value || 'ALL'),
isFavorites ? getFavoriteInstallStatusFilter():'',
document.getElementById(isFavorites ? 'fav-play-together-only-toggle':'library-play-together-only-toggle')?.checked === true ? 1:0,
getLibraryPlayTogetherFastSignature()
].join('|');
}

let libraryExactStoreMatchRevision = null;
let libraryExactStoreMatchCache = new WeakMap();
function getCachedLibraryExactStoreMatch(game,cachedData) {
if (typeof window.findExactLibraryStoreMatchForItem !== 'function') return null;
const structure = Number(window.__libraryStructureRevision || 0);
const store = Number(window.__psnStoreCacheRevision || 0);
const covers = Number(window.__consoleLibraryCoverIdentityRevision || 0);
const metadata = Number(window.__contentMetadataOverridesRevision || 0);
const revision = libraryExactStoreMatchRevision;
if (!revision || revision.structure !== structure || revision.store !== store || revision.covers !== covers || revision.metadata !== metadata) {
libraryExactStoreMatchRevision = {structure,store,covers,metadata};
libraryExactStoreMatchCache = new WeakMap();
}
if (!game || typeof game !== 'object') return window.findExactLibraryStoreMatchForItem(game,cachedData || {});
const previous = libraryExactStoreMatchCache.get(game);
if (previous && previous.cachedData === cachedData) return previous.match;
const match = window.findExactLibraryStoreMatchForItem(game,cachedData || {});
libraryExactStoreMatchCache.set(game,{cachedData,match});
return match;
}

function getCachedLibraryFilterMetadata(game = {}) {
const revision = `${Number(window.__libraryStructureRevision || 0)}:${Number(window.__psnStoreCacheRevision || 0)}:${Number(window.__consoleLibraryCoverIdentityRevision || 0)}`;
if (revision !== libraryFilterMetadataFastRevision) {
libraryFilterMetadataFastRevision = revision;
libraryFilterMetadataFastCache = new WeakMap();
}
if (!game || typeof game !== 'object') return getLibraryFilterMetadata(game);
let meta = libraryFilterMetadataFastCache.get(game);
if (!meta) {
meta = getLibraryFilterMetadata(game);
libraryFilterMetadataFastCache.set(game,meta);
}
return meta;
}


const libraryTypeAvailabilityFastCache = {
library:{signature:'',counts:null},
favorites:{signature:'',counts:null}
};

function syncLibraryTypeFilterAvailability(scope,items) {
if (typeof window.getPsnTypeAvailability !== 'function' || typeof window.syncPsnTypeSelectAvailability !== 'function') return;
const isFavorites = scope === 'favorites';
const cache = libraryTypeAvailabilityFastCache[isFavorites ? 'favorites':'library'];
const source = Array.isArray(items) ? items:[];
const signature = [
Number(window.__libraryDataRevision || 0),
isFavorites ? Number(window.__favoritesDataRevision || 0):0,
Number(window.__psnStoreCacheRevision || 0),
isFavorites ? getFavoriteInstallStatusFilter():'',
source.length
].join(':');
if (cache.signature !== signature || !(cache.counts instanceof Map)) {
cache.signature = signature;
cache.counts = window.getPsnTypeAvailability(source,game => getCachedLibraryFilterMetadata(game).category);
}
window.syncPsnTypeSelectAvailability(isFavorites ? 'fav-type-select':'library-type-select',cache.counts,{
allTitle:isFavorites ? 'Show every favorite type':'Show every installed type',
emptyTitle:isFavorites ? 'No active favorites of this type':'No installed items of this type',
itemLabel:isFavorites ? 'favorite':'installed item'
});
}

let libraryAlphabeticalTitleFastRevision = '';
let libraryAlphabeticalTitleFastCache = new WeakMap();
let libraryAlphabeticalCollatorLocale = '';
let libraryAlphabeticalCollator = null;

function normalizeLibraryAlphabeticalTitle(value) {
let title = String(value || '');
if (/[^\x00-\x7f]/.test(title)) {
try {title = title.normalize('NFKC');} catch (e) {}
title = title.replace(/[\u200B-\u200D\u2060\uFEFF]/g,'').replace(/\u00A0/g,' ');
}
return title
.replace(/\s+/g,' ')
.trim();
}

function getLibraryAlphabeticalCollator() {
const locale = (typeof getInterfaceDisplayLocale === 'function' && getInterfaceDisplayLocale()) || 'en';
if (!libraryAlphabeticalCollator || libraryAlphabeticalCollatorLocale !== locale) {
libraryAlphabeticalCollatorLocale = locale;
try {
libraryAlphabeticalCollator = new Intl.Collator(locale,{
sensitivity:'base',
numeric:true
});
} catch (e) {
libraryAlphabeticalCollator = null;
}
}
return libraryAlphabeticalCollator;
}

function getLibraryAlphabeticalDisplayTitle(game = {}) {
const revision = [
Number(window.__libraryStructureRevision || 0),
Number(window.__psnStoreCacheRevision || 0),
Number(window.__consoleLibraryCoverIdentityRevision || 0),
Number(window.__contentMetadataOverridesRevision || 0)
].join(':');
if (revision !== libraryAlphabeticalTitleFastRevision) {
libraryAlphabeticalTitleFastRevision = revision;
libraryAlphabeticalTitleFastCache = new WeakMap();
}

if (!game || typeof game !== 'object') return normalizeLibraryAlphabeticalTitle(game);
const cached = libraryAlphabeticalTitleFastCache.get(game);
if (cached !== undefined) return cached;

const cachedData = (game.path && window.libCoverCache) ? (window.libCoverCache[game.path] || null):null;
const exactStoreMatch = getCachedLibraryExactStoreMatch(game,cachedData);
const targetCategory = exactStoreMatch?.category || 'games';
const titleId = String(
exactStoreMatch?.item?.id ||
exactStoreMatch?.item?.titleId ||
cachedData?.id ||
getLibraryGameTitleId(game) ||
''
).trim().toUpperCase();
const fallbackTitle =
exactStoreMatch?.item?.cleanName ||
exactStoreMatch?.item?.title ||
exactStoreMatch?.item?.name ||
game.title ||
game.name ||
titleId ||
'';
const identity = exactStoreMatch?.item || {
id:titleId,
titleId,
contentId:game.contentId || '',
category:targetCategory
};
const effectiveTitle = (typeof window.getEffectiveContentTitle === 'function')
? (window.getEffectiveContentTitle(identity,targetCategory,fallbackTitle) || fallbackTitle)
:fallbackTitle;
const normalized = getPsnTitleSortKey(normalizeLibraryAlphabeticalTitle(effectiveTitle));
libraryAlphabeticalTitleFastCache.set(game,normalized);
return normalized;
}

function getLibraryAlphabeticalIdKey(game) {
return String(getLibraryGameTitleId(game) || game?.path || '').trim().toUpperCase();
}

function compareLibraryAlphabeticalTitles(a,b,collator) {
return collator
? collator.compare(a,b)
:a.localeCompare(b,undefined,{sensitivity:'base',numeric:true});
}

function sortLibraryAlphabetically(items,direction,source) {
if (items.length < 64) {
items.sort(createLibraryAlphabeticalComparator());
if (direction === 'desc') items.reverse();
return items;
}
const collator = getLibraryAlphabeticalCollator();
return sortPsnContentByTitle(items,direction,getLibraryAlphabeticalDisplayTitle,source,{
orderToken:collator,
getTieKey:getLibraryAlphabeticalIdKey,
compareTitles:(a,b) => compareLibraryAlphabeticalTitles(a,b,collator),
createComparator:createLibraryAlphabeticalComparator
});
}

function createLibraryAlphabeticalComparator() {
// Capture keys only for the current synchronous sort, not across data revisions.
const titles = new Map();
const ids = new Map();
let collator;
let collatorReady = false;
const titleKey = game => {
let key = titles.get(game);
if (key === undefined) {key = getLibraryAlphabeticalDisplayTitle(game);titles.set(game,key);}
return key;
};
const idKey = game => {
let key = ids.get(game);
if (key === undefined) {
key = getLibraryAlphabeticalIdKey(game);
ids.set(game,key);
}
return key;
};
return (a,b) => {
const titleA = titleKey(a),titleB = titleKey(b);
if (!collatorReady) {collator = getLibraryAlphabeticalCollator();collatorReady = true;}
const primary = compareLibraryAlphabeticalTitles(titleA,titleB,collator);
return primary || idKey(a).localeCompare(idKey(b));
};
}

let librarySearchMetadataFastRevision = '';
let librarySearchMetadataFastCache = new WeakMap();
function getCachedLibrarySearchMetadata(game = {}) {
const revision = String(Number(window.__libraryStructureRevision || 0));
if (revision !== librarySearchMetadataFastRevision) {
librarySearchMetadataFastRevision = revision;
librarySearchMetadataFastCache = new WeakMap();
}
if (!game || typeof game !== 'object') return {nameNormalized:'',idNormalized:'',pathLower:'',pathNormalized:''};
let meta = librarySearchMetadataFastCache.get(game);
if (!meta) {
meta = {nameNormalized:String(game.title || '').toLowerCase().replace(/[^a-z0-9]/g,'')};
librarySearchMetadataFastCache.set(game,meta);
}
return meta;
}

function matchesCachedLibrarySearch(game = {},term,termNormalized,includeRawPath) {
const meta = getCachedLibrarySearchMetadata(game);
if (meta.nameNormalized.includes(termNormalized)) return true;
// Keep each collection's original match order, but compute each key
// only if an earlier key did not already match.
if (!includeRawPath) {
if (meta.idNormalized === undefined) meta.idNormalized = String(game.id || game.titleId || getLibraryGameTitleId(game) || '').toLowerCase().replace(/[^a-z0-9]/g,'');
if (meta.idNormalized.includes(termNormalized)) return true;
}
if (meta.pathLower === undefined) meta.pathLower = String(game.path || '').toLowerCase();
if (includeRawPath && meta.pathLower.includes(term)) return true;
if (meta.pathNormalized === undefined) meta.pathNormalized = meta.pathLower.replace(/[^a-z0-9]/g,'');
if (meta.pathNormalized.includes(termNormalized)) return true;
if (!includeRawPath) return false;
if (meta.idNormalized === undefined) meta.idNormalized = String(game.id || game.titleId || getLibraryGameTitleId(game) || '').toLowerCase().replace(/[^a-z0-9]/g,'');
return meta.idNormalized.includes(termNormalized);
}

function matchesLibraryAlphabetFilter(title,letter) {
if (!letter || letter === 'ALL') return true;
const firstChar = String(title || '').trim().charAt(0).toUpperCase();
if (letter === '#') return !!firstChar && !/[A-Z0-9]/.test(firstChar);
if (letter === '0-9') return /[0-9]/.test(firstChar);
return firstChar === letter;
}

function getLibraryAlphabetAvailability(scope = 'library') {
const isFavorites = scope === 'favorites';
let source = Array.isArray(lastScannedGames) ? lastScannedGames:[];
if (isFavorites) source = getFavoriteLibrarySourceForInstallFilter();

const prefix = isFavorites ? 'fav':'library';
const activeConsoles = getStaticCheckedValues(isFavorites ? PSN_STATIC_FAVORITE_CONSOLE_FILTERS:PSN_STATIC_LIBRARY_CONSOLE_FILTERS);
const activeConsoleSet = new Set(activeConsoles);
const typeFilter = document.getElementById(`${prefix}-type-select`)?.value || 'ALL';
const regionFilter = document.getElementById(`${prefix}-region-select`)?.value || 'ALL';
const locationFilter = isFavorites ? 'ALL':(document.getElementById('library-location-select')?.value || 'ALL');
const formatFilter = isFavorites ? 'ALL':(document.getElementById('library-format-select')?.value || 'ALL');
const playTogetherToggleId = isFavorites ? 'fav-play-together-only-toggle':'library-play-together-only-toggle';
const playTogetherMatchesOnly = document.getElementById(playTogetherToggleId)?.checked === true;
const genreMatcher = psnMetadataDiscovery.collectionGenreMatcher(scope);

const available = new Set();
if (!activeConsoleSet.size) return available;
for (const game of source) {
const letter = window.getPsnAlphabetBucket(game?.title);
if (!letter || available.has(letter)) continue;
const meta = getCachedLibraryFilterMetadata(game);
if (!activeConsoleSet.has(meta.console)) continue;
if (typeFilter !== 'ALL' && meta.category !== typeFilter) continue;
if (regionFilter !== 'ALL' && meta.region !== regionFilter) continue;
if (locationFilter !== 'ALL' && meta.location !== locationFilter) continue;
if (formatFilter !== 'ALL' && meta.format !== formatFilter) continue;
const titleId = genreMatcher || playTogetherMatchesOnly ? getLibraryGameTitleId(game):'';
if (genreMatcher && !genreMatcher(titleId,meta.category)) continue;
if (playTogetherMatchesOnly) {
if (!titleId || typeof window.isCollectionPlayTogetherMatchTitle !== 'function' || !window.isCollectionPlayTogetherMatchTitle(titleId)) continue;
}
available.add(letter);
if (available.size === LIBRARY_ALPHABET_FILTERS.length - 1) break;
}
return available;
}

function renderLibraryAlphabetFilter(containerId,activeLetter,setterName,availableLetters) {
const container = document.getElementById(containerId);
if (!container) return;
const available = availableLetters instanceof Set ? availableLetters:null;
renderPsnBrowseAlphabet(container,activeLetter,available,setterName,false);
}

function renderLocalLibraryLetterFilter() {
if (!ENABLE_LETTER_GRAY_OUT) {
renderLibraryAlphabetFilter('library-letter-filter',activeLibraryLetter,'setLibraryLetterFilter');
return;
}
const availabilitySignature = getLibraryAlphabetFastSignature('library');
if (libraryAlphabetFastCache.library.inputSignature !== availabilitySignature || !(libraryAlphabetFastCache.library.availability instanceof Set)) {
libraryAlphabetFastCache.library.inputSignature = availabilitySignature;
libraryAlphabetFastCache.library.availability = getLibraryAlphabetAvailability('library');
}
window.__libraryAlphabetAvailability = libraryAlphabetFastCache.library.availability;
const term = document.getElementById('search-input')?.value.trim() || '';
if (!term && activeLibraryLetter !== 'ALL' && !window.__libraryAlphabetAvailability.has(activeLibraryLetter)) activeLibraryLetter = 'ALL';
renderLibraryAlphabetFilter('library-letter-filter',activeLibraryLetter,'setLibraryLetterFilter',window.__libraryAlphabetAvailability);
}

function renderFavoriteLibraryLetterFilter() {
if (!ENABLE_LETTER_GRAY_OUT) {
renderLibraryAlphabetFilter('fav-letter-filter',activeFavoriteLibraryLetter,'setFavoriteLibraryLetterFilter');
return;
}
const availabilitySignature = getLibraryAlphabetFastSignature('favorites');
if (libraryAlphabetFastCache.favorites.inputSignature !== availabilitySignature || !(libraryAlphabetFastCache.favorites.availability instanceof Set)) {
libraryAlphabetFastCache.favorites.inputSignature = availabilitySignature;
libraryAlphabetFastCache.favorites.availability = getLibraryAlphabetAvailability('favorites');
}
window.__favoriteLibraryAlphabetAvailability = libraryAlphabetFastCache.favorites.availability;
const term = document.getElementById('search-input')?.value.trim() || '';
if (!term && activeFavoriteLibraryLetter !== 'ALL' && !window.__favoriteLibraryAlphabetAvailability.has(activeFavoriteLibraryLetter)) activeFavoriteLibraryLetter = 'ALL';
renderLibraryAlphabetFilter('fav-letter-filter',activeFavoriteLibraryLetter,'setFavoriteLibraryLetterFilter',window.__favoriteLibraryAlphabetAvailability);
}

window.setLibraryLetterFilter = function(char) {
if (char === activeLibraryLetter) return;
const searchInput = document.getElementById('search-input');
if (searchInput) searchInput.value = '';
activeLibraryLetter = char;
renderLocalLibraryLetterFilter();
window.applyCollectionToolbarFilterChange('library');
};

window.setFavoriteLibraryLetterFilter = function(char) {
if (char === activeFavoriteLibraryLetter) return;
const searchInput = document.getElementById('search-input');
if (searchInput) searchInput.value = '';
activeFavoriteLibraryLetter = char;
renderFavoriteLibraryLetterFilter();
window.applyCollectionToolbarFilterChange('favorites');
};

function getLibraryConsoleFilterKey(game = {}) {
const pathUpper = String(game.path || '').toUpperCase();
if (pathUpper.includes('/PS2ISO/')) return 'ps2';
if (pathUpper.includes('/PSXISO/')) return 'ps1';
if (pathUpper.includes('/PSPISO/')) return 'psp';
if (pathUpper.includes('/ROMS/')) return 'retro';
return 'ps3';
}

function normalizeLibraryFilterRegion(value) {
const raw = String(value || '').trim().toUpperCase();
if (raw === 'US' || raw === 'USA' || raw === 'NA') return 'US';
if (raw === 'EU' || raw === 'EUR' || raw === 'EUROPE') return 'EU';
if (raw === 'JP' || raw === 'JPN' || raw === 'JAPAN') return 'JP';
if (raw === 'ASIA' || raw === 'AS' || raw === 'HK' || raw === 'KR' || raw === 'KOREA') return 'ASIA';
return '';
}

function inferLibraryFilterRegionFromTitleId(value) {
const id = String(value || '').trim().toUpperCase();
if (!id) return '';
if (/^(?:BLUS|BCUS|NPUA|NPUB|ULUS|UCUS|SLUS|SCUS)/.test(id)) return 'US';
if (/^(?:BLES|BCES|NPEA|NPEB|ULES|UCES|SLES|SCES)/.test(id)) return 'EU';
if (/^(?:BLJM|BCJS|NPJA|NPJB|ULJM|UCJS|SLPM|SLPS|SCPS)/.test(id)) return 'JP';
if (/^(?:BLAS|BCAS|BLKS|BCKS|NPHA|NPHB|NPKA|NPKB|ULAS|UCAS|ULKS|UCKS|SLKA|SCKA)/.test(id)) return 'ASIA';
return '';
}

function normalizeLibraryFilterCategory(value) {
let category = String(value || '').trim().toLowerCase();
if (!category || category === 'unknown' || ['ps2','ps1','psp','retro','roms'].includes(category)) return 'games';
if (category === 'dev') return 'dev_tools';
return category;
}

function getLibraryStorageLocation(path = '') {
const value = String(path || '').toUpperCase();
if (/\/DEV_HDD\d*(?=\/|$)/.test(value)) return 'HDD';
if (/\/DEV_USB\d{3}(?=\/|$)/.test(value)) return 'USB';
if (/\/DEV_NTFS\d*:?(?=\/|$)/.test(value)) return 'NTFS';
if (/\/(?:DEV_)?NET\d*(?=\/|$)/.test(value)) return 'NET';
return 'OTHER';
}

function getLibraryStorageFormat(path = '') {
const value = String(path || '').replace(/[?#].*$/,'').toUpperCase();
if (/\/(?:PS3ISO|PS2ISO|PSXISO|PSPISO|BDISO|DVDISO)(?:\/|$)/.test(value) || /\.(?:ISO|BIN|IMG|MDF|CSO)$/.test(value)) return 'ISO';
if (/\/(?:GAMES|GAMEZ|GAME)(?:\/|$)/.test(value)) return 'FOLDER';
return 'OTHER';
}

function getLibraryFilterMetadata(game = {}) {
const cachedData = (game && game.path && window.libCoverCache) ? (window.libCoverCache[game.path] || null):null;
const exactStoreMatch = getCachedLibraryExactStoreMatch(game,cachedData);

let category = exactStoreMatch?.category || '';
if (!category && typeof resolveConsoleLibraryCategory === 'function') {
category = resolveConsoleLibraryCategory(game)?.category || '';
}
category = normalizeLibraryFilterCategory(category);

let region = normalizeLibraryFilterRegion(
exactStoreMatch?.item?.region || game.region || cachedData?.region || ''
);
if (!region) region = inferLibraryFilterRegionFromTitleId(getLibraryGameTitleId(game));

return {
category,
region,
console:getLibraryConsoleFilterKey(game),
location:getLibraryStorageLocation(game.path),
format:getLibraryStorageFormat(game.path)
};
}

window.applyLibraryFilters = function(isSilent = false) {
if (!lastScannedGames || lastScannedGames.length === 0) {
if (typeof window.syncAlphabeticalSortButtonState === 'function') window.syncAlphabeticalSortButtonState('library',0);
return;
}

const grid = PSN_STATIC_NAV_DOM.localGrid;
psnMetadataDiscovery.prepareCollection('library',document.getElementById('library-type-select')?.value||'ALL');
const fastInputSignature = getLibraryFilterFastSignature('library');
const fastEntry = libraryCollectionFastCache.library;
const retainedCount = fastEntry.inputSignature === fastInputSignature && Array.isArray(fastEntry.filtered) &&
fastEntry.source === lastScannedGames && fastEntry.renderSignature === grid?.__localLibraryRenderSignature
? getReusableCollectionRenderedCount(grid,fastEntry.filtered.length,fastEntry.emptyNode):-1;
if (retainedCount >= 0) {
setupProgressiveGridObserver('my-games',grid,retainedCount,fastEntry.filtered.length,() => renderLocalLibrary(fastEntry.filtered,true,true,'append'),null,'',fastEntry.filtered);
return;
}

const term = document.getElementById('search-input').value.toLowerCase().trim();
const termNormalized = term.replace(/[^a-z0-9]/g,'');

const activeConsoles = getStaticCheckedValues(PSN_STATIC_LIBRARY_CONSOLE_FILTERS);
const activeConsoleSet = new Set(activeConsoles);
syncLibraryTypeFilterAvailability('library',lastScannedGames);
const typeFilter = document.getElementById('library-type-select')?.value || 'ALL';
const locationFilter = document.getElementById('library-location-select')?.value || 'ALL';
const formatFilter = document.getElementById('library-format-select')?.value || 'ALL';
const playTogetherMatchesOnly = document.getElementById('library-play-together-only-toggle')?.checked === true;
const libraryRegionSelect = document.getElementById('library-region-select');
let regionFilter = libraryRegionSelect?.value || 'ALL';
const getFilterMeta = getCachedLibraryFilterMetadata;
psnMetadataDiscovery.prepareCollection('library',typeFilter);

// No consoles selected: retain empty region/genre/UI updates, not a full metadata walk.
const libraryRegionBaseItems = activeConsoleSet.size ? lastScannedGames.filter(game => {
const meta = getFilterMeta(game);
if (!activeConsoleSet.has(meta.console)) return false;
if (typeFilter !== 'ALL' && meta.category !== typeFilter) return false;
if (locationFilter !== 'ALL' && meta.location !== locationFilter) return false;
if (formatFilter !== 'ALL' && meta.format !== formatFilter) return false;
if (playTogetherMatchesOnly) {
const titleId = getLibraryGameTitleId(game);
if (!titleId || typeof window.isCollectionPlayTogetherMatchTitle !== 'function' || !window.isCollectionPlayTogetherMatchTitle(titleId)) return false;
}
return true;
}):[];
if (libraryRegionSelect && ENABLE_REGION_GRAY_OUT) {
const restrictRegionByLetter = !term && activeLibraryLetter !== 'ALL';
regionFilter = window.syncPsnRegionSelectAvailability(libraryRegionSelect,window.getPsnRegionAvailability(libraryRegionBaseItems,game => (
!restrictRegionByLetter || matchesLibraryAlphabetFilter(game.title,activeLibraryLetter) ? getFilterMeta(game).region:''
)));
}

const passesLibraryLetterSearch = game => {
if (!term && activeLibraryLetter !== 'ALL' && !matchesLibraryAlphabetFilter(game.title,activeLibraryLetter)) return false;
if (term && termNormalized && !matchesCachedLibrarySearch(game,term,termNormalized,true)) return false;
return true;
};

const libraryBaseItems = regionFilter === 'ALL' ? libraryRegionBaseItems:libraryRegionBaseItems.filter(game => getFilterMeta(game).region === regionFilter);
let libraryFilterResult = psnMetadataDiscovery.filterCollection('library',libraryBaseItems,getLibraryGameTitleId,game=>getFilterMeta(game).category,passesLibraryLetterSearch);
if (ENABLE_LETTER_GRAY_OUT) {
window.__libraryAlphabetAvailability = window.getPsnAlphabetAvailability(libraryFilterResult.items,game => game.title);
if (!term && activeLibraryLetter !== 'ALL' && !window.__libraryAlphabetAvailability.has(activeLibraryLetter)) {
activeLibraryLetter = 'ALL';
libraryFilterResult = psnMetadataDiscovery.filterCollection('library',libraryBaseItems,getLibraryGameTitleId,game=>getFilterMeta(game).category,passesLibraryLetterSearch);
}
renderLibraryAlphabetFilter('library-letter-filter',activeLibraryLetter,'setLibraryLetterFilter',window.__libraryAlphabetAvailability);
}
let filtered = libraryFilterResult.matching;

if (typeof window.syncAlphabeticalSortButtonState === 'function') window.syncAlphabeticalSortButtonState('library',filtered.length);

const librarySortMode = window.librarySortMode === 'recent' ? 'recent':'alpha';
if (librarySortMode === 'recent') {
const currentPlaying = window.myCurrentPS3Status || {};
const playingRecord = currentPlaying.status === 'playing'
? {
title:currentPlaying.title || '',
titleId:currentPlaying.titleId || currentPlaying.id || '',
id:currentPlaying.titleId || currentPlaying.id || '',
path:currentPlaying.path || currentPlaying.gamePath || ''
}
:null;
const matchesPlayingGame = playingRecord ? createLibraryGameIdentityMatcher(playingRecord):null;
const recentSortKeys = new WeakMap();
const getRecentSortKey = game => {
let key = recentSortKeys.get(game);
if (!key) {
key = {
playing:matchesPlayingGame ? matchesPlayingGame(game):false,
lastPlayed:getLibraryLastPlayedTimestamp(game)
};
recentSortKeys.set(game,key);
}
return key;
};
const compareAlphabetically = createLibraryAlphabeticalComparator();
filtered.sort((a,b) => {
const aKey = getRecentSortKey(a);
const bKey = getRecentSortKey(b);
if (aKey.playing !== bKey.playing) return aKey.playing ? -1:1;
if (aKey.lastPlayed !== bKey.lastPlayed) return bKey.lastPlayed - aKey.lastPlayed;
return compareAlphabetically(a,b);
});
} else {
sortLibraryAlphabetically(filtered,window.sortOrders?.library || 'asc',lastScannedGames);
}
if (typeof window.syncLibrarySortControls === 'function') window.syncLibrarySortControls();

fastEntry.inputSignature = getLibraryFilterFastSignature('library');
fastEntry.filtered = filtered;

const status = document.getElementById('library-status');
if (status && lastScannedGames.length > 0) {
const label = `(${window.formatUiCount ? window.formatUiCount(filtered.length,'item','items'):`${filtered.length} ${filtered.length === 1 ? 'item':'items'}`})`;
if (status.textContent !== label) status.innerText = label;
if (status.style.color !== 'var(--ps-blue)') status.style.color = 'var(--ps-blue)';
}

renderLocalLibrary(filtered,true,!!isSilent);
fastEntry.source = lastScannedGames;
fastEntry.renderSignature = grid?.__localLibraryRenderSignature;
fastEntry.emptyNode = filtered.length === 0 ? grid?.firstElementChild:null;
};

window.toggleLocalFavorite = async function(event,index) {
const btn = event ? event.currentTarget:null;
if (event) event.stopPropagation();
if (!btn) return;
const favoriteMotionSource = typeof window.capturePsnCollectionCoverMotionSource === 'function'
? window.capturePsnCollectionCoverMotionSource(btn)
:null;
if (typeof window.ensureMutableProfileSectionReady === 'function' && !(await window.ensureMutableProfileSectionReady('favorites','favorite-toggle'))) return;
const card = btn.closest('.game-card');

const isFavView = document.getElementById('subview-favs').style.display === 'block';
if (isFavView) {
removeFromFavsOnly(event,index,btn);
return;
}

let game = lastScannedGames[index];
if (!game && card) {
const renderedPath = card.querySelector('.game-img')?.dataset.libPath || '';
if (renderedPath) {
const normalizedRenderedPath = normalizeLibraryGamePath(renderedPath);
game = lastScannedGames.find(item => item && getLibraryNormalizedRecordField(item) === normalizedRenderedPath);
}
}
if (!game) return;
const favoriteActivityItem = function(source) {
const item = source && typeof source === 'object' ? source:game;
const image = card ? card.querySelector('.game-img'):null;
return {
...item,
titleId:item.titleId || item.id || (image && image.dataset.titleId) || '',
contentId:item.contentId || (image && image.dataset.contentId) || '',
title:item.title || item.cleanName || item.name || game.title || '',
category:item.category || 'games'
};
};

const favIndex = favoritesLibrary.findIndex(f => f.path === game.path);
const removingFavorite = favIndex > -1;
let favoriteMotionEntry = null;
const icon = btn.querySelector('i');

if (favIndex > -1) {
if (window.__psnPendingUndoAction && typeof window.finalizePsnUndoAction === 'function') window.finalizePsnUndoAction('commit',window.__psnPendingUndoAction.token);
playUiRemove();
const removedFavoriteItem = favoritesLibrary[favIndex] || game;
favoritesLibrary.splice(favIndex,1);
if (typeof window.bumpLibraryCollectionRevision === 'function') window.bumpLibraryCollectionRevision('favorites');
if (typeof window.emitFriendActivityContentAction === 'function') window.emitFriendActivityContentAction('favorite',favoriteActivityItem(removedFavoriteItem),'remove');
if (typeof window.setSidebarCountPill === 'function') window.setSidebarCountPill('favorites',favoritesLibrary.length);
btn.style.pointerEvents = 'none';
btn.title = "Add to Favorites";
if (card) {
card.classList.remove('fav-effect');
card.classList.remove('fav-remove-effect');
void card.offsetWidth;
card.classList.add('fav-remove-effect');
}
if (icon) {
icon.className = 'fas fa-star';
icon.style.color = '#ffcc00';
}
if (typeof window.removeCategoryDotPending === 'function') window.removeCategoryDotPending('favorites',getFavoriteDotKey(game));

setTimeout(() => {
if (card) card.classList.remove('is-favorited','fav-remove-effect');
if (icon) {
icon.className = 'far fa-star';
icon.style.color = 'rgba(255,255,255,0.6)';
}
btn.style.pointerEvents = '';
updateFavoritesLibraryUI(true);
},460);
} else {
playUiSuccess();
if (card) {
card.classList.add('fav-effect');
setTimeout(() => card.classList.remove('fav-effect'),350);
}
const itemToAdd = {...game,addedAt:Date.now()};
if (!itemToAdd.date) {
const now = new Date();
const datePart = formatPsnShortDate(now);
const timePart = now.getHours().toString().padStart(2,'0') + ':' + now.getMinutes().toString().padStart(2,'0');
itemToAdd.date = `${datePart} - ${timePart}`;
}
favoritesLibrary.push(itemToAdd);
favoriteMotionEntry = itemToAdd;
if (typeof window.bumpLibraryCollectionRevision === 'function') window.bumpLibraryCollectionRevision('favorites');
if (typeof window.emitFriendActivityContentAction === 'function') window.emitFriendActivityContentAction('favorite',favoriteActivityItem(itemToAdd),'add');
if (typeof window.setSidebarCountPill === 'function') window.setSidebarCountPill('favorites',favoritesLibrary.length);
if (card) card.classList.add('is-favorited');
icon.className = 'fas fa-star';
icon.style.color = '#ffcc00';

btn.title = "Remove from Favorites";

if (document.getElementById('subview-favs').style.display !== 'block') {
if (typeof window.addCategoryDotPending === 'function') {
window.addCategoryDotPending('favorites',getFavoriteDotKey(itemToAdd));
} else {
const dot = document.getElementById('fav-dot');
if (dot) dot.style.display = 'block';
saveState('psn_fav_dot','true');
}
}
}

saveState(STORAGE_KEY_FAVS,JSON.stringify(favoritesLibrary));
markProfileListChanged('favorites');
checkTrophyProgress('fav_1',favoritesLibrary.length);
checkTrophyProgress('fav_10',favoritesLibrary.length);

const installedFavoritePaths = new Set((lastScannedGames || []).map(item => item?.path).filter(Boolean));
const hasInstalledFavorites = favoritesLibrary.some(fav => fav?.path && installedFavoritePaths.has(fav.path));

if (!hasInstalledFavorites) {
if (typeof window.clearCategoryDotPending === 'function') {
window.clearCategoryDotPending('favorites');
} else {
const dot = document.getElementById('fav-dot');
if (dot) dot.style.display = 'none';
saveState('psn_fav_dot','false');
}
}

if (!removingFavorite) {
updateFavoritesLibraryUI(true);
if (favoriteMotionSource && favoriteMotionEntry && typeof window.runFavoriteCoverTransferMotion === 'function') {
window.runFavoriteCoverTransferMotion(favoriteMotionSource,favoriteMotionEntry);
}
}
window.broadcastProfileUpdate();

};

window.removeFromFavsOnly = async function(event,index,buttonOverride = null) {
const btn = buttonOverride || (event ? event.currentTarget:null);
if (event) event.stopPropagation();
if (!btn) return;
if (typeof window.ensureMutableProfileSectionReady === 'function' && !(await window.ensureMutableProfileSectionReady('favorites','favorite-remove'))) return;
const card = btn.closest('.game-card');
if (!card) return;

const titleEl = card.querySelector('.game-title');
if (!titleEl) return;
const gameTitle = titleEl.getAttribute('title');
const renderedPath = card.querySelector('.game-img')?.dataset.libPath || '';
const normalizedRenderedPath = normalizeLibraryGamePath(renderedPath);

const realIndex = favoritesLibrary.findIndex(f =>
(normalizedRenderedPath && normalizeLibraryGamePath(f && f.path) === normalizedRenderedPath) ||
(!normalizedRenderedPath && f && f.title === gameTitle)
);
if (realIndex === -1) return;

if (window.__psnPendingUndoAction && typeof window.finalizePsnUndoAction === 'function') window.finalizePsnUndoAction('commit',window.__psnPendingUndoAction.token);
const removedFavoriteItem = favoritesLibrary[realIndex];
const image = card.querySelector('.game-img');
const favoriteUndoActivityItem = removedFavoriteItem ? {
...removedFavoriteItem,
titleId:removedFavoriteItem.titleId || removedFavoriteItem.id || (image && image.dataset.titleId) || '',
contentId:removedFavoriteItem.contentId || (image && image.dataset.contentId) || '',
title:removedFavoriteItem.title || removedFavoriteItem.cleanName || removedFavoriteItem.name || gameTitle || '',
category:removedFavoriteItem.category || 'games'
}:null;
favoritesLibrary.splice(realIndex,1);
if (typeof window.bumpLibraryCollectionRevision === 'function') window.bumpLibraryCollectionRevision('favorites');
if (typeof window.setSidebarCountPill === 'function') window.setSidebarCountPill('favorites',favoritesLibrary.length);
saveState(STORAGE_KEY_FAVS,JSON.stringify(favoritesLibrary));
markProfileListChanged('favorites');

const installFilter = typeof getFavoriteInstallStatusFilter === 'function' ? getFavoriteInstallStatusFilter():'installed';
const remainingSources = typeof getFavoriteLibraryInstallSources === 'function'
? getFavoriteLibraryInstallSources()
:{all:favoritesLibrary.slice(),installed:favoritesLibrary.slice(),missing:[]};
const remainingVisibleSource = installFilter === 'missing'
? remainingSources.missing
:(installFilter === 'all' ? remainingSources.all:remainingSources.installed);

if (remainingVisibleSource.length === 0) {
thanosSnapEffect(card,() => {
playUiRemove();
if (favoritesLibrary.length === 0) {
const dot = document.getElementById('fav-dot');
if (dot) dot.style.display = 'none';
saveState('psn_fav_dot','false');
}
updateFavoritesLibraryUI();
if (lastScannedGames && lastScannedGames.length > 0) renderLocalLibrary(lastScannedGames);
});
} else {
playUiRemove();
const favoritesGridMotion = typeof window.captureCategoryGridReflow === 'function'
? window.captureCategoryGridReflow(card && card.parentElement)
:null;
window.animateCategoryRemoveCard(card,() => {
if (card && card.parentNode) card.remove();
const countSpan = document.getElementById('fav-count');
if (countSpan) {
const countText = `(${window.formatUiCount ? window.formatUiCount(remainingVisibleSource.length,'item','items'):`${remainingVisibleSource.length} ${remainingVisibleSource.length === 1 ? 'item':'items'}`})`;
if (countSpan.childElementCount || countSpan.textContent !== countText) countSpan.innerText = countText;
}
if (typeof window.updateFavoritesLibraryUI === 'function') window.updateFavoritesLibraryUI(true);
if (typeof window.animateCategoryGridReflow === 'function') window.animateCategoryGridReflow(favoritesGridMotion);
});
}

if (removedFavoriteItem && typeof window.schedulePsnUndoAction === 'function') {
const expectedUser = String(localStorage.getItem('psn_username') || '').trim();
window.schedulePsnUndoAction({
title:'Removed from Favorites',
description:`${String(removedFavoriteItem.title || removedFavoriteItem.cleanName || removedFavoriteItem.name || gameTitle || 'Game')} was removed.`,
duration:5200,
stage:() => ({item:removedFavoriteItem,index:realIndex,activityItem:favoriteUndoActivityItem}),
commit:staged => {
if (!staged || (expectedUser && String(localStorage.getItem('psn_username') || '').trim() !== expectedUser)) return;
if (staged.activityItem && typeof window.emitFriendActivityContentAction === 'function') window.emitFriendActivityContentAction('favorite',staged.activityItem,'remove');
},
undo:staged => {
if (!staged || (expectedUser && String(localStorage.getItem('psn_username') || '').trim() !== expectedUser)) return;
const favoritesUndoGridMotion = typeof window.captureCategoryGridReflow === 'function'
? window.captureCategoryGridReflow(document.getElementById('ps3-favs-grid'))
:null;
if (!favoritesLibrary.some(item => item && item.path === staged.item.path)) favoritesLibrary.splice(Math.max(0,Math.min(staged.index,favoritesLibrary.length)),0,staged.item);
if (typeof window.bumpLibraryCollectionRevision === 'function') window.bumpLibraryCollectionRevision('favorites');
if (typeof window.setSidebarCountPill === 'function') window.setSidebarCountPill('favorites',favoritesLibrary.length);
saveState(STORAGE_KEY_FAVS,JSON.stringify(favoritesLibrary));
markProfileListChanged('favorites');
updateFavoritesLibraryUI(true);
if (typeof window.animateCategoryGridReflow === 'function') window.animateCategoryGridReflow(favoritesUndoGridMotion);
if (lastScannedGames && lastScannedGames.length > 0) renderLocalLibrary(lastScannedGames);
if (typeof window.animatePsnUndoRestore === 'function') {
const restoredPath = String(staged.item && staged.item.path || '');
window.animatePsnUndoRestore(() => {
const grid = document.getElementById('ps3-favs-grid');
return grid ? Array.from(grid.querySelectorAll('.game-card')).find(node => String(node.querySelector('.game-img')?.dataset.libPath || '') === restoredPath) || null:null;
},'card');
}
if (typeof window.broadcastProfileUpdate === 'function') window.broadcastProfileUpdate();
}
});
}
};

function getFavoritesVisiblePrefixSignature(items,count) {
const end = getLibrarySignaturePrefixEnd(items.length,count);
const playing = window.myCurrentPS3Status || {};
const dataRows = new Array(end);
const fields = new Array(8);
const itemSignatures = [];
const matchesPlayTogether = createViewerPlayTogetherMatcher();
for (let i = 0;i < end;i++) {
const game = items[i];
dataRows[i] = getLocalLibraryRowSignature(game,fields);
itemSignatures.push([
game.__favoriteInstalled === true ? 1:0,
game.cover || '',game.githubCover || '',game.webmanCover || '',
game.contentId || '',game.version || '',
matchesPlayTogether(getLibraryGameTitleId(game)) ? 1:0
].join('~'));
}
return getProgressiveGridSignature([
dataRows.join('\u001e'),
Number(window.__contentMetadataOverridesRevision || 0),
String(playing.status || ''),String(playing.titleId || ''),String(playing.title || ''),
itemSignatures.join('|')
]);
}

window.updateFavoritesLibraryUI = function(isSilent = false,progressiveMode = 'reset') {
if (typeof window.setSidebarCountPill === 'function') window.setSidebarCountPill('favorites',Array.isArray(window.favoritesLibrary) ? window.favoritesLibrary.length:0);
isSilent = isSilent || !!window.isRestoringHistory;
const appendProgressive = progressiveMode === 'append';
const ip = document.getElementById('ps3-ip').value;
const grid = document.getElementById('ps3-favs-grid');
const countSpan = document.getElementById('fav-count');
const globalIcon = document.getElementById('global-status-icon');
const offlineMsg = document.getElementById('fav-offline-msg');
const onlineContainer = document.getElementById('fav-online-container');
const dot = document.getElementById('fav-dot');
const favToolbar = document.getElementById('fav-toolbar');
const favLetterFilter = document.getElementById('fav-letter-filter');

if (!grid) return;
const favViewIsActive = isPsnDomSectionVisible('view-library') && isPsnDomSectionVisible('subview-favs');
if (!favViewIsActive) {
if (typeof window.refreshFavoritesSummaryUI === 'function') window.refreshFavoritesSummaryUI();
return;
}

let pendingFavoritesRevealKeys;
if (appendProgressive) {
pendingFavoritesRevealKeys = Array.isArray(window.__favoritesProgressivePendingKeys) ? window.__favoritesProgressivePendingKeys:[];
} else {
pendingFavoritesRevealKeys = (typeof window.consumeCategoryPendingReveal === 'function')
? window.consumeCategoryPendingReveal('favorites',favViewIsActive)
:[];
window.__favoritesProgressivePendingKeys = pendingFavoritesRevealKeys.slice();
}
const pendingFavoritesRevealSet = new Set((pendingFavoritesRevealKeys || []).map(String));

if (favViewIsActive && typeof window.clearCategoryDotPending === 'function') {
window.clearCategoryDotPending('favorites');
}

const shouldKeepDot = (typeof window.refreshCategoryDot === 'function') ? window.refreshCategoryDot('favorites'):(loadState('psn_fav_dot') === 'true');
const isConnected = globalIcon && (globalIcon.classList.contains('status-dot-connected') || globalIcon.style.color === "rgb(76, 175, 80)");

if (!ip) {
clearProgressiveGridObserver('favorites',grid);
delete grid.__progressiveGridSignature;
delete grid.dataset.progressiveGridRendered;
if (countSpan) {countSpan.innerText = "(Disconnected)";countSpan.style.color = "#ff4444";}
if (dot) dot.style.display = 'none';
if (favToolbar) favToolbar.style.display = 'none';
if (favLetterFilter) favLetterFilter.style.display = 'none';

if (offlineMsg) {
offlineMsg.innerHTML = `
					<i class="fas fa-star" style="font-size: 50px; margin-bottom: 20px; opacity: 0.2;"></i>
					<div style="font-size: 18px;">Console Not Connected</div>
					<p style="font-size: 13px; color: var(--text-muted);">Please enter your PS3™ IP in the top header and click the connect icon to see your favorites.</p>`;
offlineMsg.style.display = 'block';
}
if (onlineContainer) onlineContainer.style.display = 'none';
return;
}

if (!isConnected) {
clearProgressiveGridObserver('favorites',grid);
delete grid.__progressiveGridSignature;
delete grid.dataset.progressiveGridRendered;
if (countSpan) {countSpan.innerText = "(Disconnected)";countSpan.style.color = "#ff4444";}
if (dot) dot.style.display = 'none';
if (favToolbar) favToolbar.style.display = 'none';
if (favLetterFilter) favLetterFilter.style.display = 'none';

if (offlineMsg) {
offlineMsg.innerHTML = `
					<i class="fas fa-power-off" style="font-size: 50px; margin-bottom: 20px; opacity: 0.2;"></i>
					<div style="font-size: 18px;">Console Offline</div>
					<p style="font-size: 13px; color: var(--text-muted);">Please click the connect button in the header when the PS3™ is turned on.</p>`;
offlineMsg.style.display = 'block';
}
if (onlineContainer) onlineContainer.style.display = 'none';
return;
}

if (offlineMsg) offlineMsg.style.display = 'none';
if (onlineContainer) onlineContainer.style.display = 'flex';

const fastEntry = libraryCollectionFastCache.favorites;
psnMetadataDiscovery.prepareCollection('favorites',document.getElementById('fav-type-select')?.value||'ALL');
const fastInputSignature = getLibraryFilterFastSignature('favorites');
const favoritesHasPendingReveal = !!(pendingFavoritesRevealKeys && pendingFavoritesRevealKeys.length);
const retainedCount = !appendProgressive && !favoritesHasPendingReveal && fastEntry.inputSignature === fastInputSignature &&
Array.isArray(fastEntry.filtered) && fastEntry.entrySource === window.favoritesLibrary &&
fastEntry.entryLibrarySource === lastScannedGames && fastEntry.renderSignature === grid.__progressiveGridSignature
? getReusableCollectionRenderedCount(grid,fastEntry.filtered.length,fastEntry.emptyNode):-1;
if (retainedCount >= 0) {
if (retainedCount > 0) {
showPsnFilterToolbar(favToolbar);
showPsnAlphabetStrip(favLetterFilter);
}
setupProgressiveGridObserver('favorites',grid,retainedCount,fastEntry.filtered.length,() => window.updateFavoritesLibraryUI(true,'append'),null,'',grid.__progressiveGridSignature);
return;
}

const installFilter = getFavoriteInstallStatusFilter();
const favoriteInstallSources = getFavoriteLibraryInstallSources();
const activeFavs = installFilter === 'missing'
? favoriteInstallSources.missing
:(installFilter === 'all' ? favoriteInstallSources.all:favoriteInstallSources.installed);

if (favoriteInstallSources.all.length === 0) {
grid.__favoritesVisiblePrefixSignature = '';
if (typeof window.syncAlphabeticalSortButtonState === 'function') window.syncAlphabeticalSortButtonState('fav',0);
clearProgressiveGridObserver('favorites',grid);
grid.dataset.progressiveGridRendered = '0';
if (countSpan) {
countSpan.innerText = `(0 items)`;
countSpan.style.color = "var(--ps-blue)";
}
if (favToolbar) favToolbar.style.display = 'none';
if (favLetterFilter) favLetterFilter.style.display = 'none';

grid.innerHTML = `
			<div class="psn-page-empty-state" style="grid-column: 1/-1; text-align: center; color: #888; padding: 100px 50px; background: rgba(0,0,0,0.2); border-radius: 12px; border: 1px dashed rgba(255,255,255,0.05); margin-top: 10px; backdrop-filter: blur(5px);">
				<i class="far fa-star" style="font-size: 50px; margin-bottom: 20px; opacity: 0.2;"></i>
				<div style="font-size: 18px;">No Favorites</div>
				<p style="font-size: 13px; color: var(--text-muted);">Mark a game with a star to add it to Favorites.</p>
			</div>`;
if (typeof window.registerPsnPageEmptyStates === 'function') window.registerPsnPageEmptyStates(grid.firstElementChild);

if (dot) dot.style.display = 'none';
return;
}

showPsnFilterToolbar(favToolbar);
if (favLetterFilter) {
if (activeFavs.length) {
if (!ENABLE_LETTER_GRAY_OUT) renderFavoriteLibraryLetterFilter();
showPsnAlphabetStrip(favLetterFilter);
} else {
favLetterFilter.style.display = 'none';
}
}

const term = document.getElementById('search-input')?.value.toLowerCase().trim() || "";
const termNormalized = term.replace(/[^a-z0-9]/g,'');
const activeConsoles = getStaticCheckedValues(PSN_STATIC_FAVORITE_CONSOLE_FILTERS);
const activeConsoleSet = new Set(activeConsoles);
syncLibraryTypeFilterAvailability('favorites',activeFavs);
const typeFilter = document.getElementById('fav-type-select')?.value || 'ALL';
const playTogetherMatchesOnly = document.getElementById('fav-play-together-only-toggle')?.checked === true;
const favRegionSelect = document.getElementById('fav-region-select');
let regionFilter = favRegionSelect?.value || 'ALL';
const getFavoriteFilterMeta = getCachedLibraryFilterMetadata;
psnMetadataDiscovery.prepareCollection('favorites',typeFilter);

// No consoles selected: retain empty region/genre/UI updates, not a full metadata walk.
const favoriteRegionBaseItems = activeConsoleSet.size ? activeFavs.filter(game => {
const meta = getFavoriteFilterMeta(game);
if (!activeConsoleSet.has(meta.console)) return false;
if (typeFilter !== 'ALL' && meta.category !== typeFilter) return false;
if (playTogetherMatchesOnly) {
const titleId = getLibraryGameTitleId(game);
if (!titleId || typeof window.isCollectionPlayTogetherMatchTitle !== 'function' || !window.isCollectionPlayTogetherMatchTitle(titleId)) return false;
}
return true;
}):[];
if (favRegionSelect && ENABLE_REGION_GRAY_OUT) {
const restrictRegionByLetter = !term && activeFavoriteLibraryLetter !== 'ALL';
regionFilter = window.syncPsnRegionSelectAvailability(favRegionSelect,window.getPsnRegionAvailability(favoriteRegionBaseItems,game => (
!restrictRegionByLetter || matchesLibraryAlphabetFilter(game.title,activeFavoriteLibraryLetter) ? getFavoriteFilterMeta(game).region:''
)));
}

const passesFavoriteLetterSearch = game => {
if (!term && activeFavoriteLibraryLetter !== 'ALL' && !matchesLibraryAlphabetFilter(game.title,activeFavoriteLibraryLetter)) return false;
if (term && termNormalized && !matchesCachedLibrarySearch(game,term,termNormalized,false)) return false;
return true;
};

const favoriteBaseItems = regionFilter === 'ALL' ? favoriteRegionBaseItems:favoriteRegionBaseItems.filter(game => getFavoriteFilterMeta(game).region === regionFilter);
let favoriteFilterResult = psnMetadataDiscovery.filterCollection('favorites',favoriteBaseItems,getLibraryGameTitleId,game=>getFavoriteFilterMeta(game).category,passesFavoriteLetterSearch);
if (ENABLE_LETTER_GRAY_OUT) {
window.__favoriteLibraryAlphabetAvailability = window.getPsnAlphabetAvailability(favoriteFilterResult.items,game => game.title);
if (!term && activeFavoriteLibraryLetter !== 'ALL' && !window.__favoriteLibraryAlphabetAvailability.has(activeFavoriteLibraryLetter)) {
activeFavoriteLibraryLetter = 'ALL';
favoriteFilterResult = psnMetadataDiscovery.filterCollection('favorites',favoriteBaseItems,getLibraryGameTitleId,game=>getFavoriteFilterMeta(game).category,passesFavoriteLetterSearch);
}
renderLibraryAlphabetFilter('fav-letter-filter',activeFavoriteLibraryLetter,'setFavoriteLibraryLetterFilter',window.__favoriteLibraryAlphabetAvailability);
}
let filteredFavs = favoriteFilterResult.matching;

if (typeof window.syncAlphabeticalSortButtonState === 'function') window.syncAlphabeticalSortButtonState('fav',filteredFavs.length);

sortPsnContentByTitle(filteredFavs,window.sortOrders?.fav || 'asc',game => game.title,activeFavs);

if (pendingFavoritesRevealKeys && pendingFavoritesRevealKeys.length) {
prioritizePendingCollectionItems(filteredFavs,pendingFavoritesRevealKeys,getFavoriteDotKey);
}

if (!pendingFavoritesRevealKeys || !pendingFavoritesRevealKeys.length) {
fastEntry.inputSignature = getLibraryFilterFastSignature('favorites');
fastEntry.filtered = filteredFavs;
fastEntry.entrySource = window.favoritesLibrary;
fastEntry.entryLibrarySource = lastScannedGames;
fastEntry.emptyNode = null;
} else {
fastEntry.inputSignature = '';
}

if (countSpan) {
const countText = `(${window.formatUiCount ? window.formatUiCount(filteredFavs.length,'item','items'):`${filteredFavs.length} ${filteredFavs.length === 1 ? 'item':'items'}`})`;
if (countSpan.childElementCount || countSpan.textContent !== countText) countSpan.innerText = countText;
countSpan.style.color = "var(--ps-blue)";
}

const isFavTabActive = document.getElementById('subview-favs').style.display === 'block';

if (typeof window.refreshCategoryDot === 'function') {
window.refreshCategoryDot('favorites');
} else if (shouldKeepDot && !isFavTabActive) {
if (dot) dot.style.display = 'block';
} else {
if (dot) dot.style.display = 'none';
}

const favoritesPreviouslyRendered = Number(grid.dataset.progressiveGridRendered || 0);
const favoritesProgressiveSignature = getProgressiveGridSignature([
term,
typeFilter,
regionFilter,
installFilter,
activeConsoles.join(','),
playTogetherMatchesOnly ? 'playTogether':'all',
activeFavoriteLibraryLetter,
window.sortOrders?.fav || 'asc',
Number(window.__contentMetadataOverridesRevision || 0),
filteredFavs.map(game => game.__favoriteInstalled === true ? '1':'0').join(''),
getLocalLibraryDataSignature(filteredFavs)
]);
const favoritesSameSignature = grid.__progressiveGridSignature === favoritesProgressiveSignature;
const favoritesCanAppend = appendProgressive && favoritesSameSignature;
const favoritesHasRenderedCards = !!grid.querySelector(':scope > .game-card');
const favoritesVisibleCount = Math.max(0,Number(grid.dataset.progressiveGridRendered || 0));
const favoritesCanRetain = !appendProgressive && !favoritesHasPendingReveal && favoritesHasRenderedCards &&
favoritesVisibleCount > 0 &&
favoritesVisibleCount >= Math.min(filteredFavs.length,getProgressiveGridInitialLimit()) &&
filteredFavs.length >= favoritesVisibleCount &&
grid.querySelectorAll(':scope > .game-card').length === favoritesVisibleCount &&
grid.__favoritesVisiblePrefixSignature === getFavoritesVisiblePrefixSignature(filteredFavs,favoritesVisibleCount);
clearProgressiveGridObserver('favorites',grid);
if (!appendProgressive && favoritesHasRenderedCards && favoritesCanRetain && !favoritesHasPendingReveal) {
grid.__progressiveGridSignature = favoritesProgressiveSignature;
const renderedCount = Number(grid.dataset.progressiveGridRendered || grid.querySelectorAll(':scope > .game-card').length);
setupProgressiveGridObserver('favorites',grid,renderedCount,filteredFavs.length,() => window.updateFavoritesLibraryUI(true,'append'),null,'',favoritesProgressiveSignature);
fastEntry.renderSignature = favoritesProgressiveSignature;
return;
}
if (isSilent && !favoritesCanAppend && typeof window.captureGridCoverCache === 'function') window.captureGridCoverCache(grid);
if (!favoritesCanAppend) {
grid.__progressiveGridSignature = favoritesProgressiveSignature;
grid.dataset.progressiveGridRendered = '0';
}

if (filteredFavs.length === 0) {
grid.__favoritesVisiblePrefixSignature = '';
let emptyTitle = '';
let emptyDesc = '';
let emptyIcon = '';
let actionBtn = '';

if (activeFavs.length === 0 && installFilter === 'installed') {
emptyTitle = 'No Installed Favorites';
emptyDesc = 'Your favorites are still saved, but none were found in the latest console scan.';
emptyIcon = 'fas fa-hard-drive';
actionBtn = `<button class="ps5-pill-btn ps5-pill-primary ps5-pill-compact" onmouseenter="playUiHover()" onclick="playUiClick(); document.getElementById('fav-install-status-select').value = 'missing'; applyCollectionToolbarFilterChange('favorites');"><i class="fas fa-eye"></i> Show Not Detected</button>`;
} else if (activeFavs.length === 0 && installFilter === 'missing') {
emptyTitle = 'No Not Detected Favorites';
emptyDesc = 'Every saved favorite was found in the latest console scan.';
emptyIcon = 'fas fa-circle-check';
actionBtn = `<button class="ps5-pill-btn ps5-pill-primary ps5-pill-compact" onmouseenter="playUiHover()" onclick="playUiClick(); document.getElementById('fav-install-status-select').value = 'installed'; applyCollectionToolbarFilterChange('favorites');"><i class="fas fa-gamepad"></i> Show Installed</button>`;
} else if (activeConsoles.length === 0) {
emptyTitle = 'All Consoles Disabled';
emptyDesc = 'Select at least one console filter to view your favorites.';
emptyIcon = 'fas fa-gamepad';
actionBtn = `<button class="ps5-pill-btn ps5-pill-primary ps5-pill-compact" onmouseenter="playUiHover()" onclick="playUiClick(); document.querySelectorAll('#fav-console-filters input').forEach(cb => cb.checked = true); applyCollectionToolbarFilterChange('favorites');"><i class="fas fa-check-double"></i> Enable All Consoles</button>`;
} else if (playTogetherMatchesOnly) {
emptyTitle = 'No Players Looking for Your Favorites';
emptyDesc = 'None of your favorite games currently have other players who want to play.';
emptyIcon = 'fas fa-handshake';
actionBtn = `<button class="ps5-pill-btn ps5-pill-primary ps5-pill-compact" onmouseenter="playUiHover()" onclick="playUiClick(); document.getElementById('fav-play-together-only-toggle').checked = false; applyCollectionToolbarFilterChange('favorites');"><i class="fas fa-times"></i> Show All Favorites</button>`;
} else if (psnMetadataDiscovery.collectionKey('favorites')) {
emptyTitle = 'Genre Empty';
emptyDesc = 'No games match the selected genre with the current filters.';
emptyIcon = 'fas fa-tag';
actionBtn = `<button class="ps5-pill-btn ps5-pill-primary ps5-pill-compact" onmouseenter="playUiHover()" onclick="playUiClick(); psnMetadataDiscovery.setCollectionKey('favorites'); applyCollectionToolbarFilterChange('favorites');"><i class="fas fa-times"></i> Show All Genres</button>`;
} else if (regionFilter !== 'ALL') {
emptyTitle = 'Region Empty';
emptyDesc = `You don't have any favorites from ${regionFilter} with the current filters.`;
emptyIcon = 'fas fa-globe';
actionBtn = `<button class="ps5-pill-btn ps5-pill-primary ps5-pill-compact" onmouseenter="playUiHover()" onclick="playUiClick(); document.getElementById('fav-region-select').value = 'ALL'; applyCollectionToolbarFilterChange('favorites');"><i class="fas fa-globe"></i> Show All Regions</button>`;
} else if (typeFilter !== 'ALL') {
const select = document.getElementById('fav-type-select');
const typeName = select?.options?.[select.selectedIndex]?.text || 'selected type';
emptyTitle = 'Type Empty';
emptyDesc = `You don't have any "${typeName}" favorites with the current filters.`;
emptyIcon = 'fas fa-box-open';
actionBtn = `<button class="ps5-pill-btn ps5-pill-primary ps5-pill-compact" onmouseenter="playUiHover()" onclick="playUiClick(); document.getElementById('fav-type-select').value = 'ALL'; applyCollectionToolbarFilterChange('favorites');"><i class="fas fa-th-list"></i> Show All Types</button>`;
} else if (term !== "") {
emptyTitle = 'No Results Found';
emptyDesc = `We couldn't find anything matching "${term}". Try checking for typos.`;
emptyIcon = 'fas fa-search';
actionBtn = `<button class="ps5-pill-btn ps5-pill-primary ps5-pill-compact" onmouseenter="playUiHover()" onclick="playUiClick(); if (typeof clearGlobalSearch === 'function') clearGlobalSearch(); else { document.getElementById('search-input').value = ''; updateFavoritesLibraryUI(); }"><i class="fas fa-times"></i> Clear Search</button>`;
} else if (activeFavoriteLibraryLetter !== 'ALL') {
emptyTitle = `Letter '${activeFavoriteLibraryLetter}' is Empty`;
emptyDesc = `You don't have any favorites starting with '${activeFavoriteLibraryLetter}'.`;
emptyIcon = 'fas fa-font';
actionBtn = `<button class="ps5-pill-btn ps5-pill-primary ps5-pill-compact" onmouseenter="playUiHover()" onclick="playUiClick(); setFavoriteLibraryLetterFilter('ALL');"><i class="fas fa-times"></i> Show All Letters</button>`;
} else {
emptyTitle = 'Console Filter Empty';
emptyDesc = `You don't have any favorites for the selected consoles.`;
emptyIcon = 'fas fa-filter';
actionBtn = `<button class="ps5-pill-btn ps5-pill-primary ps5-pill-compact" onmouseenter="playUiHover()" onclick="playUiClick(); document.querySelectorAll('#fav-console-filters input').forEach(cb => cb.checked = true); applyCollectionToolbarFilterChange('favorites');"><i class="fas fa-check-double"></i> Reset Filters</button>`;
}

grid.innerHTML = `
			<div class="psn-page-empty-state" style="grid-column: 1/-1; text-align: center; color: #888; padding: 60px; background: rgba(0,0,0,0.2); border-radius: 12px; border: 1px dashed rgba(255,255,255,0.05); backdrop-filter: blur(5px);">
				<i class="${emptyIcon}" style="font-size: 50px; margin-bottom: 20px; opacity: 0.2;"></i>
				<div style="font-size: 18px; color: #fff;">${emptyTitle}</div>
				<p style="font-size: 13px; color: var(--text-muted); margin-bottom: 20px;">${emptyDesc}</p>
				${actionBtn}
			</div>`;
if (typeof window.registerPsnPageEmptyStates === 'function') window.registerPsnPageEmptyStates(grid.firstElementChild);
if (!favoritesHasPendingReveal) {
fastEntry.renderSignature = favoritesProgressiveSignature;
fastEntry.emptyNode = grid.firstElementChild;
}
return;
}

const currentPlaying = window.myCurrentPS3Status || {status:'idle'};
const favoritesRenderedBefore = favoritesCanAppend ? Number(grid.dataset.progressiveGridRendered || 0):0;
const favoritesResetTarget = (!favoritesCanAppend && isSilent && favoritesPreviouslyRendered > 0)
? Math.max(getProgressiveGridInitialLimit(),favoritesPreviouslyRendered)
:getProgressiveGridInitialLimit();
const favoritesRenderEnd = favoritesCanAppend
? Math.min(filteredFavs.length,favoritesRenderedBefore + getProgressiveGridLoadAmount())
:Math.min(filteredFavs.length,favoritesResetTarget);
const favoritesRenderTarget = favoritesCanAppend ? grid:document.createDocumentFragment();

for (let i = favoritesRenderedBefore;i < favoritesRenderEnd;i++) {
const game = filteredFavs[i];
const isInstalledFavorite = game.__favoriteInstalled === true;
const pathUpper = String(game.path || '').toUpperCase();
let consoleType = "PS3",tagClass = "tag-ps3",region = "HDD";

if (pathUpper.includes("/PS2ISO/")) {consoleType = "PS2";tagClass = "tag-ps2";}
else if (pathUpper.includes("/PSXISO/")) {consoleType = "PS1";tagClass = "tag-ps1";}
else if (pathUpper.includes("/PSPISO/")) {consoleType = "PSP";tagClass = "tag-psp";}
else if (pathUpper.includes("/ROMS/")) {consoleType = "RETRO";tagClass = "tag-retro";}

if (pathUpper.includes("USB")) region = "USB";
else if (pathUpper.includes("NET")) region = "NET";
if (!isInstalledFavorite) region = "MISSING";

const gameId = game.id || String(game.path || '').match(/[A-Z]{4}\d{5}/)?.[0] || null;
const cachedData = ensureLibraryCoverCache(game,gameId);

const isThisGamePlaying = (isInstalledFavorite && currentPlaying.status === 'playing' &&
(game.title === currentPlaying.title || (cachedData.id && cachedData.id === currentPlaying.titleId)));

const activeClass = isThisGamePlaying ? "is-playing":"";
const lastPlayedBadgeText = !isThisGamePlaying ? formatLibraryLastPlayedBadge(game):'';
const lastPlayedBadgeHtml = lastPlayedBadgeText ? `<div class="my-games-last-played-badge"><i class="far fa-clock"></i><span>${lastPlayedBadgeText}</span></div>`:'';
const animClass = "no-anim";

let existsInStore = false;
let targetCategory = 'games';
const searchId = cachedData.id ? cachedData.id.toUpperCase():"";
const exactStoreMatch = (typeof window.findExactLibraryStoreMatchForItem === 'function')
? window.findExactLibraryStoreMatchForItem(game,cachedData)
:null;

let storeSearchId = searchId;
if (exactStoreMatch) {
targetCategory = exactStoreMatch.category || 'games';
storeSearchId = storeSearchId || String(exactStoreMatch.item?.id || exactStoreMatch.item?.titleId || exactStoreMatch.item?.titleID || exactStoreMatch.item?.titleid || '').trim().toUpperCase();
existsInStore = !!storeSearchId;
}
const coverSearchName = exactStoreMatch?.item?.cleanName || exactStoreMatch?.item?.title || exactStoreMatch?.item?.name || game.title;
const coverConsoleTag = exactStoreMatch?.item?.cTag || consoleType;
const coverContentId = exactStoreMatch?.item?.contentId || exactStoreMatch?.item?.contentID || '';
const coverRegion = exactStoreMatch?.item?.region || '';
const resolvedFavoriteCoverId = storeSearchId || cachedData.id || '';
const resolvedFavoriteCoverIdentity = exactStoreMatch?.item || {id:resolvedFavoriteCoverId,titleId:resolvedFavoriteCoverId,contentId:coverContentId,category:targetCategory};
const resolvedFavoriteGithubCover = (exactStoreMatch && resolvedFavoriteCoverId && typeof getGithubItemCover === 'function')
? getGithubItemCover(Object.assign({},exactStoreMatch.item,{id:resolvedFavoriteCoverId,titleId:resolvedFavoriteCoverId}),targetCategory)
:(cachedData.githubCover || '');
const resolvedFavoriteEffectiveCover = typeof getItemCover === 'function' ? getItemCover(resolvedFavoriteCoverIdentity,targetCategory):resolvedFavoriteGithubCover;
const resolvedFavoriteDisplayTitle = typeof window.getEffectiveContentTitle === 'function'
? (window.getEffectiveContentTitle(resolvedFavoriteCoverIdentity,targetCategory,coverSearchName || game.title) || game.title)
:(coverSearchName || game.title);

const buttonsHtml = buildConsoleLibraryCardActions(game,{
currentPlaying,cachedData,isPlaying:isThisGamePlaying,isInstalled:isInstalledFavorite,ip,region,
existsInStore,storeSearchId,targetCategory,searchId,missingLabel:'NOT FOUND'
});

const card = document.createElement('div');
const favDotKey = (typeof getFavoriteDotKey === 'function') ? getFavoriteDotKey(game):(game.path || game.title || '');
const isPendingFavoriteReveal = pendingFavoritesRevealSet.has(String(favDotKey));
const favoriteCoverKey = (exactStoreMatch && typeof window.getStoreCardCoverKey === 'function')
? window.getStoreCardCoverKey(targetCategory,storeSearchId,coverContentId)
:((typeof window.getLibraryCardCoverKey === 'function') ? window.getLibraryCardCoverKey(game,cachedData):favDotKey);
const preferredLibraryCover = (typeof window.isContentMetadataOverrideCoverSrc === 'function' && window.isContentMetadataOverrideCoverSrc(resolvedFavoriteEffectiveCover))
? resolvedFavoriteEffectiveCover
:(resolvedFavoriteGithubCover || getLibraryPreferredCover(game,cachedData) || resolvedFavoriteEffectiveCover);
let displayCover = (typeof window.getCachedCardCoverSrc === 'function' ? window.getCachedCardCoverSrc(favoriteCoverKey,'library',preferredLibraryCover):'') || preferredLibraryCover;
if ((!displayCover || displayCover === FALLBACK_IMG || /NOCOVER00\.JPG/i.test(String(displayCover))) && game.title) {
displayCover = 'data:image/png;base64,BING';
}
const favoriteCopyId = String(resolvedFavoriteCoverId || '').trim();
const favoriteCopyIdHtml = favoriteCopyId && !/^(?:UNKNOW|UNKNOWN|NO ID)$/i.test(favoriteCopyId)
? `<button type="button" class="title-id-copy-btn" data-copy-title-id="${escapeCategoryDotAttr(favoriteCopyId)}" data-copy-game-name="${escapeCategoryDotAttr(resolvedFavoriteDisplayTitle || game.title || '')}" aria-label="Copy Game Name and Title ID" title="Copy Game Name + Title ID"><i class="far fa-copy"></i></button>`
:'';
const detailsAvailable = !!(exactStoreMatch && exactStoreMatch.item) || isPhysicalPs3TitleId(cachedData.id || gameId);
card.className = `game-card ${animClass} ${isSilent ? "no-img-fade":""} ${isPendingFavoriteReveal ? 'category-favorites-entry':''} ${activeClass} is-favorited${isInstalledFavorite ? ' is-installed-on-ps3':''}`;
card.style.setProperty('--tile-idx',i % 50);
card.setAttribute('data-category-dot-key',favDotKey);
card.dataset.liveRenderKey = `favorite:${String(favDotKey || game.path || game.title || i)}`;
card.dataset.liveRenderSignature = typeof window.getLiveRenderSignature === 'function'
? window.getLiveRenderSignature([game.path || '',game.title || '',resolvedFavoriteCoverId || '',displayCover || '',resolvedFavoriteGithubCover || '',consoleType,region,isInstalledFavorite ? 1:0,activeClass,lastPlayedBadgeText || '',existsInStore ? 1:0,targetCategory,storeSearchId || '',detailsAvailable ? 1:0,buttonsHtml,isPendingFavoriteReveal ? 1:0])
:'';
card.dataset.libraryDetails = detailsAvailable ? 'available':'unavailable';
card.setAttribute("onclick","if(!event.target.closest('.btn-mini,.btn-mini-round,.fav-btn,.wish-btn,.action-btn,button,a')) openConsoleLibraryDetails(this);");
card.setAttribute("onmouseenter","window.psnPlayCardHoverSound(this,event); this.classList.remove('anim-reveal'); this.classList.add('no-anim');");

card.innerHTML = `
				<div class="game-img-container">
					${isThisGamePlaying ? `
					${buildPlayingNowBadgeHtml()}
					<div class="my-games-playing-time-badge">
						<i class="far fa-clock"></i><span class="my-games-playing-time">${typeof getLocalPs3PlayTimeDisplayValue === 'function' ? getLocalPs3PlayTimeDisplayValue():(window.currentPs3PlayTime || "--:--:--")}</span>
					</div>`:""}
					${lastPlayedBadgeHtml}
					<img src="${escapeCategoryDotAttr(displayCover)}" class="game-img" loading="lazy" decoding="async" data-cover-key="${escapeCategoryDotAttr(favoriteCoverKey)}" data-cover-category="library" data-title-id="${escapeCategoryDotAttr(resolvedFavoriteCoverId)}" data-github-cover="${escapeCategoryDotAttr(resolvedFavoriteGithubCover || cachedData.githubCover || '')}" data-webman-cover="${escapeCategoryDotAttr(cachedData.webmanCover || '')}" data-lib-path="${game.path.replace(/"/g,'&quot;')}" data-name="${String(resolvedFavoriteDisplayTitle || coverSearchName || game.title || '').replace(/"/g,'&quot;')}" data-console="${String(coverConsoleTag || consoleType).replace(/"/g,'&quot;')}" data-content-id="${escapeCategoryDotAttr(coverContentId)}" data-region="${escapeCategoryDotAttr(coverRegion)}" onload="markCoverLoaded(this)" onerror="handleLibraryCoverError(this)">
					<div class="console-tag ${tagClass}">${consoleType}</div>
					<div class="region-tag">${region}</div>
					<div class="card-details-hint${detailsAvailable ? '':' is-unavailable'}" aria-hidden="true"><i class="fas fa-circle-info"></i><span>${detailsAvailable ? 'Details':'Details not available'}</span></div>
					<div class="fav-btn active" style="cursor: pointer;" title="Remove from Favorites" onclick="removeFromFavsOnly(event, ${i})">
						<i class="fas fa-star" style="color: #ffcc00; font-size: 14px;"></i>
					</div>
				</div>
				<div class="game-info">
					<div>
						<h3 class="game-title" title="${String(resolvedFavoriteDisplayTitle || game.title).replace(/"/g,'&quot;')}">${resolvedFavoriteDisplayTitle || game.title}</h3>
						<div class="game-meta-info" style="margin-top: 4px; display: flex; align-items: center;">
							<span class="game-id-copy-wrap"><span class="game-id${isInstalledFavorite ? ' is-installed-on-ps3':''}" title="${isInstalledFavorite ? 'Installed on PS3™':'Not detected in latest scan'}">${resolvedFavoriteCoverId || 'NO ID'}</span>${favoriteCopyIdHtml}</span>
						</div>
					</div>
					${buttonsHtml}
				</div>`;
favoritesRenderTarget.appendChild(card);
}
if (!favoritesCanAppend) {
if (typeof window.reconcileLiveRenderFragment === 'function') {
window.reconcileLiveRenderFragment(grid,favoritesRenderTarget,':scope > .game-card[data-live-render-key]',{preserveScroll:true,markReused:true});
} else {
grid.replaceChildren(favoritesRenderTarget);
}
}
grid.dataset.progressiveGridRendered = String(favoritesRenderEnd);
grid.__favoritesVisiblePrefixSignature = getFavoritesVisiblePrefixSignature(filteredFavs,favoritesRenderEnd);

if (!isSilent && !favoritesHasRenderedCards) {
setupRevealAnimations('ps3-favs-grid',{selector:'.game-card:not(.category-favorites-entry):not([data-live-render-reused="1"])'});
}
if (pendingFavoritesRevealKeys && pendingFavoritesRevealKeys.length && typeof window.revealCategoryPendingCards === 'function') {
window.revealCategoryPendingCards('favorites',pendingFavoritesRevealKeys);
}
if (typeof window.clearLiveRenderReuseMarks === 'function') window.clearLiveRenderReuseMarks(grid);
if (favoritesRenderEnd >= filteredFavs.length) window.__favoritesProgressivePendingKeys = [];
setupProgressiveGridObserver('favorites',grid,favoritesRenderEnd,filteredFavs.length,() => window.updateFavoritesLibraryUI(true,'append'),null,'',favoritesProgressiveSignature);
if (!favoritesHasPendingReveal) fastEntry.renderSignature = favoritesProgressiveSignature;
};

async function scanConsoleAndReload(isAutomatic = false) {
const ip = document.getElementById('ps3-ip').value;
const status = document.getElementById('library-status');

if (!ip) {
if (!isAutomatic) {
if (typeof showToastNotification === 'function') showToastNotification('Scan Games','Please enter PS3™ IP first.');
else alert("Please enter PS3™ IP first!");
if (typeof playUiError === 'function') playUiError();
}
return;
}

if (isAutomatic) {
const cachedGames = Array.isArray(window.lastScannedGames)
? window.lastScannedGames
:((typeof lastScannedGames !== 'undefined' && Array.isArray(lastScannedGames)) ? lastScannedGames:[]);
const hasCachedGames = cachedGames.length > 0;
if (ps3AutoScanBusy) return;
if (hasCachedGames && (Date.now() - ps3LastAutoScanAt) < PS3_AUTO_SCAN_COOLDOWN_MS) return;
ps3AutoScanBusy = true;
ps3LastAutoScanAt = Date.now();
}

ps3LibraryScanInProgress = true;
if (isAutomatic && typeof updateAutomaticLibraryScanStatus === 'function') updateAutomaticLibraryScanStatus(true,'scanning');
if (typeof playUiClick === "function") playUiClick();

if (status && !(Array.isArray(window.lastScannedGames) && window.lastScannedGames.length)) {
status.innerText = "(Scanning...)";
status.style.color = "cyan";
}

try {
if (!isAutomatic && typeof showToastNotification === 'function') showToastNotification('Scan Games','Scan command sent to PS3™. Refreshing library...');
fetch(`http://${ip}/setup.ps3@49=1;/refresh.ps3/`,{mode:'no-cors'}).catch(() => {});

setTimeout(async () => {
try {
await reloadLocalLibrary();
if (!isAutomatic) {
if (typeof showToastNotification === 'function') showToastNotification('Scan Games','Library refreshed from PS3™.');
if (typeof playUiSuccess === 'function') playUiSuccess();
}

if (typeof queueCompanionPluginLoad === 'function') {
queueCompanionPluginLoad(ip,900,'after-refresh');
}
} finally {
ps3AutoScanBusy = false;
ps3LibraryScanInProgress = false;
if (typeof updateAutomaticLibraryScanStatus === 'function') updateAutomaticLibraryScanStatus(true);
if (typeof revealMyGamesAfterPendingScan === 'function') revealMyGamesAfterPendingScan();
}

},5000);
} catch (e) {
ps3AutoScanBusy = false;
ps3LibraryScanInProgress = false;
if (typeof updateAutomaticLibraryScanStatus === 'function') updateAutomaticLibraryScanStatus(true,'error');
console.error("Scan failed",e);
if (status && !(Array.isArray(window.lastScannedGames) && window.lastScannedGames.length)) {
status.innerText = "(Scan Error)";
status.style.color = "#ff4444";
}
if (!isAutomatic && typeof showToastNotification === 'function') showToastNotification('Scan Games','Could not refresh the PS3™ library.');
if (!isAutomatic && typeof playUiError === 'function') playUiError();
}
}

function normalizeWebmanCommandPath(commandPath) {
let path = String(commandPath || '').trim();
path = path.replace(/^https?:\/\/[^/]+/i,'');
if (path && path.charAt(0) !== '/') path = '/' + path;
return path;
}

function getWebmanGameActionInfo(commandPath,region) {
const path = normalizeWebmanCommandPath(commandPath);
const upper = path.toUpperCase();
const isIsoFolder = /\/(PS3ISO|PS2ISO|PSPISO|PSXISO)\//i.test(upper);
const isGameFolder = /\/(GAME|GAMES|GAMEZ)\//i.test(upper);

if (isIsoFolder) {
return {
label:'MOUNT',
tooltip:'Open ISO content through webMAN',
message:'Command sent to the console!'
};
}

if (isGameFolder || String(region || '').toUpperCase() === 'HDD') {
return {
label:'LAUNCH',
tooltip:'Launch game through webMAN',
message:'Command sent to the console!'
};
}

return {
label:'LAUNCH',
tooltip:'Open content through webMAN',
message:'Command sent to the console!'
};
}

function buildWebmanGameCommand(commandPath) {
let path = normalizeWebmanCommandPath(commandPath);
const targetRoot = '/play.ps3';

if (/^\/(mount|play)\.ps3(?=\/|\?|$)/i.test(path)) {
path = path.replace(/^\/(mount|play)\.ps3(?=\/|\?|$)/i,targetRoot);
}

return path;
}

function mountGame(commandPath) {
const ip = document.getElementById('ps3-ip').value;
const action = getWebmanGameActionInfo(commandPath);
const finalPath = buildWebmanGameCommand(commandPath);

fetch(`http://${ip}${finalPath}`,{mode:'no-cors'});
alert(action.message);
}


const COMPANION_PLUGIN_PATH = "/dev_hdd0/game/PSNDTBASE/companion.sprx";
const COMPANION_PLUGIN_PKG_URL = "https://gh-proxy.com/github.com/PS3-Pro/PSN-Content/releases/download/Release/PlayStation_Network_Database.pkg";
const COMPANION_PS3_CANCEL_COMMAND = "/wait.ps3?3;/pad.ps3?cancel";
const PS3_4K_PRO_XML_PATH = "/dev_flash/vsh/resource/explore/xmb/pro.xml";
let companionPluginBusy = false;
let companionPluginLoadTimer = null;
let companionPluginRetryCount = 0;
let companionPluginPs3ProDetected = false;

function getCurrentPs3Ip() {
return (document.getElementById('ps3-ip')?.value || '').trim();
}

function isCompanionPluginEnabled() {
return loadState(STORAGE_KEY_COMPANION_PLUGIN) !== "0";
}

function isPs3CurrentlyConnected() {
const globalIcon = document.getElementById('global-status-icon');
return !!(_lastConnectionState === true && globalIcon && globalIcon.classList.contains('status-dot-connected') && getCurrentPs3Ip());
}

function updateCompanionPluginStatus() {
const status = document.getElementById('companion-plugin-status');
if (!status) return;
if (companionPluginPs3ProDetected) {
const html = '<i class="fas fa-tv"></i> PS3 4K PRO DETECTED';
if (status.innerHTML !== html) status.innerHTML = html;
if (status.style.color !== 'var(--ps-blue)') status.style.color = 'var(--ps-blue)';
if (status.style.display !== 'block') status.style.display = 'block';
} else {
if (status.firstChild) status.innerHTML = '';
if (status.style.display !== 'none') status.style.display = 'none';
}
}

function setCompanionPluginProDetected(isDetected) {
companionPluginPs3ProDetected = !!isDetected;
const setting = document.getElementById('companion-plugin-setting');
const toggle = document.getElementById('companion-plugin-toggle');

if (setting) setting.classList.toggle('companion-pro-detected',companionPluginPs3ProDetected);
if (toggle) {
toggle.disabled = companionPluginPs3ProDetected;
toggle.checked = companionPluginPs3ProDetected ? false:isCompanionPluginEnabled();
}

if (companionPluginPs3ProDetected) {
if (companionPluginLoadTimer) {
clearTimeout(companionPluginLoadTimer);
companionPluginLoadTimer = null;
}
companionPluginRetryCount = 0;
}
updateCompanionPluginStatus();
if (typeof updateFpsCounterStatus === 'function') updateFpsCounterStatus();
}

async function detectPs34KPro(ip) {
if (!ip) {
setCompanionPluginProDetected(false);
return false;
}

const detected = await companionFileExists(ip,PS3_4K_PRO_XML_PATH);
setCompanionPluginProDetected(detected);

if (detected) {
console.log("[Companion Plugin] PS3 4K Pro detected. Companion plugin load disabled.");
}
return detected;
}


async function companionWebmanCommand(ip,commandPath,timeoutMs = 15000) {
const controller = (typeof AbortController !== 'undefined') ? new AbortController():null;
let timeout = null;

if (controller && timeoutMs > 0) {
timeout = setTimeout(() => controller.abort(),timeoutMs);
}

try {
await fetch(`http://${ip}${commandPath}`,{
mode:'no-cors',
cache:'no-store',
signal:controller ? controller.signal:undefined
});
return true;
} catch (err) {
if (err && err.name === 'AbortError') {
console.warn(`[Companion Plugin] Command timed out: ${commandPath}`);
} else {
console.warn(`[Companion Plugin] Command failed: ${commandPath}`,err);
}
return false;
} finally {
if (timeout) clearTimeout(timeout);
}
}

async function companionCancelPs3Dialog(ip) {
if (!ip) return false;
const padPageActive = !!(document.body && document.body.classList.contains('ps3-pad-page-active'));
const command = padPageActive
? COMPANION_PS3_CANCEL_COMMAND
:`${COMPANION_PS3_CANCEL_COMMAND};/pad.ps3?off`;
return companionWebmanCommand(ip,command,7000);
}

async function companionFileExists(ip,path) {
try {
const res = await fetch(`http://${ip}${path}?_=${Date.now()}`,{cache:'no-store'});
return !!(res && res.ok);
} catch (err) {
return false;
}
}

async function companionWaitForFile(ip,path,timeoutMs = 120000) {
const startedAt = Date.now();

if (await companionFileExists(ip,path)) return true;

updateCompanionPluginStatus();

await companionWebmanCommand(ip,`/wait.ps3${path}`,Math.min(timeoutMs,120000));

if (await companionFileExists(ip,path)) {
await companionCancelPs3Dialog(ip);
return true;
}

while ((Date.now() - startedAt) < timeoutMs) {
await waitForDelay(2000);
if (await companionFileExists(ip,path)) {
await companionCancelPs3Dialog(ip);
return true;
}
}

return false;
}

async function ensureCompanionPluginInstalled(ip) {
const exists = await companionFileExists(ip,COMPANION_PLUGIN_PATH);
if (exists) return true;

updateCompanionPluginStatus();

if (typeof showToastNotification === 'function') {
showToastNotification('Companion Plugin','Required store package is missing on PS3™. Installing it now...');
} else if (typeof showNotification === 'function') {
showNotification('Required store package is missing on PS3™. Installing it now...','info');
}

await companionWebmanCommand(ip,`/install.ps3?url=${encodeURIComponent(COMPANION_PLUGIN_PKG_URL)}`);

if (typeof showToastNotification === 'function') {
showToastNotification('Companion Plugin','Installation command sent to PS3™. Waiting for the app to finish installing...');
}

const installed = await companionWaitForFile(ip,COMPANION_PLUGIN_PATH,120000);
if (installed) {
updateCompanionPluginStatus();
return true;
}

updateCompanionPluginStatus();
return false;
}

async function loadCompanionPlugin(ip,forceInstallCheck = true) {
if (!ip) return false;
if (await detectPs34KPro(ip)) return false;
if (!isCompanionPluginEnabled()) return false;
if (companionPluginBusy) return false;

const now = Date.now();
if (forceInstallCheck && companionPluginLastLoadAt && (now - companionPluginLastLoadAt) < COMPANION_PLUGIN_LOAD_COOLDOWN_MS) {
updateCompanionPluginStatus();
return true;
}

companionPluginBusy = true;

try {
updateCompanionPluginStatus();
const installed = forceInstallCheck ? await ensureCompanionPluginInstalled(ip):true;
if (!installed) {
updateCompanionPluginStatus();
return false;
}

if (!isCompanionPluginEnabled() || companionPluginPs3ProDetected) return false;

await companionWebmanCommand(ip,`/loadprx_ps3${COMPANION_PLUGIN_PATH}`);
companionPluginLastLoadAt = Date.now();
updateCompanionPluginStatus();
return true;
} catch (err) {
console.warn('[Companion Plugin] Could not load plugin:',err);
updateCompanionPluginStatus();
return false;
} finally {
companionPluginBusy = false;
}
}

async function unloadCompanionPlugin(ip = getCurrentPs3Ip()) {
if (!ip) return false;
try {
await companionWebmanCommand(ip,`/unloadprx.ps3${COMPANION_PLUGIN_PATH}`);
updateCompanionPluginStatus();
if (typeof showToastNotification === 'function') {
showToastNotification('Companion Plugin','Plugin unload command sent to PS3™.');
}
return true;
} catch (err) {
console.warn('[Companion Plugin] Could not unload plugin:',err);
updateCompanionPluginStatus();
return false;
}
}


const CONSOLE_PERFORMANCE_PRESETS = {
default:{label:'Default',subtitle:'Stock RSX profile',rsx:500,vram:650,popup:'Default%20Mode'},
balanced:{label:'Balanced',subtitle:'Safe daily profile',rsx:650,vram:850,popup:'Balanced%20Mode'},
boost:{label:'Boost',subtitle:'High performance profile',rsx:850,vram:1000,popup:'Boost%20Mode'},
power:{label:'Default',subtitle:'Stock RSX profile',rsx:500,vram:650,popup:'Default%20Mode'}
};
let consolePerformanceSelectedMode = 'balanced';
let consolePerformanceLiveClocks = null;

function clampConsoleValue(value,min,max) {
const number = Number(value);
if (!Number.isFinite(number)) return min;
return Math.min(max,Math.max(min,number));
}

function updateSystemMonitorConnectionView(isLive) {
const monitorView = document.getElementById('subview-monitor');
const dashboard = document.getElementById('console-dashboard');
const taskCard = document.querySelector('#subview-monitor .console-task-card');
const titleActions = document.querySelector('#subview-monitor .system-monitor-title-actions');
const offlineMsg = document.getElementById('monitor-offline-msg');
const ip = (typeof getCurrentPs3Ip === 'function') ? getCurrentPs3Ip():(document.getElementById('ps3-ip')?.value || '').trim();
const connected = !!isLive;

if (monitorView && monitorView.classList.contains('monitor-live') !== connected) monitorView.classList.toggle('monitor-live',connected);
const dashboardDisplay = connected ? 'grid':'none';
if (dashboard && dashboard.style.display !== dashboardDisplay) dashboard.style.display = dashboardDisplay;
const taskDisplay = connected ? '':'none';
if (taskCard && taskCard.style.display !== taskDisplay) taskCard.style.display = taskDisplay;
const actionsDisplay = connected ? 'flex':'none';
if (titleActions && titleActions.style.display !== actionsDisplay) titleActions.style.display = actionsDisplay;
if (offlineMsg) {
const offlineDisplay = connected ? 'none':'block';
if (offlineMsg.style.display !== offlineDisplay) offlineMsg.style.display = offlineDisplay;
if (!connected) {
const offlineHtml = ip ? `
					<i class="fas fa-power-off"></i>
					<div>Console Offline</div>
					<p>Please click the connect button in the header when the PS3™ is turned on.</p>`:`
					<i class="fas fa-chart-line"></i>
					<div>Console Not Connected</div>
					<p>Please enter your PS3™ IP in the top header and click the connect icon to load System Monitor.</p>`;
if (offlineMsg.__consoleOfflineHtml !== offlineHtml) {
offlineMsg.__consoleOfflineHtml = offlineHtml;
offlineMsg.innerHTML = offlineHtml;
}
}
}
}
window.updateSystemMonitorConnectionView = updateSystemMonitorConnectionView;

function setConsoleDashboardMode(isLive) {
const live = !!isLive;
const previousLive = window.__consoleDashboardLiveState;
if (!live && previousLive !== false) {
consolePerformanceLiveClocks = null;
hideConsoleSensitiveValues();
if (typeof window.resetConsoleTemperatureAlertState === 'function') window.resetConsoleTemperatureAlertState();
}
window.__consoleDashboardLiveState = live;
const mode = document.getElementById('console-dashboard-mode');
const monitorStatus = document.getElementById('system-monitor-status');
if (mode) {
const nextText = live ? 'Live':'Offline';
if (mode.textContent !== nextText) mode.textContent = nextText;
if (mode.classList.contains('connected') !== live) mode.classList.toggle('connected',live);
if (mode.classList.contains('preview')) mode.classList.remove('preview');
if (mode.classList.contains('offline') !== !live) mode.classList.toggle('offline',!live);
}
if (monitorStatus) {
const nextText = live ? '(Live)':'(Disconnected)';
if (monitorStatus.textContent !== nextText) monitorStatus.textContent = nextText;
if (monitorStatus.classList.contains('is-offline') !== !live) monitorStatus.classList.toggle('is-offline',!live);
['color','font-weight','font-size','transform'].forEach(prop => {
if (monitorStatus.style.getPropertyValue(prop)) monitorStatus.style.removeProperty(prop);
});
}
updateSystemMonitorConnectionView(live);
}

function getConsoleUsageColor(usedPct) {
if (usedPct >= 88) return '#ff4444';
if (usedPct >= 72) return '#ff8c1a';
if (usedPct >= 52) return '#7c4dff';
return 'var(--ps-blue)';
}

function getConsoleStorageIconClass(icon,id) {
const value = String(icon || '').trim();
const deviceId = String(id || '').toLowerCase();
if (value.includes('fa-usb') || deviceId.includes('usb')) return 'fab fa-usb';
if (value.includes('fa-microchip') || deviceId.includes('flash')) return 'fas fa-microchip';
if (value.includes('fa-')) return `fas ${value.replace(/^(fas|far|fab|fa-solid|fa-regular|fa-brands)\s+/i,'')}`;
return 'fas fa-hard-drive';
}

function formatConsoleStorageDeviceLabel(id,fallback = 'Storage') {
const cleanId = String(id || '').replace(/^\/+/,'').trim();
if (!cleanId) return fallback;
if (/^dev_(?:flash|usb\d{3}|hdd\d)$/i.test(cleanId)) return `/${cleanId.toLowerCase()}`;
return fallback || `/${cleanId}`;
}

function sortConsoleStorageDevices(devices = []) {
const orderOf = device => {
const id = String(device?.id || '').toLowerCase();
if (id === 'dev_flash') return 0;
if (/^dev_usb\d{3}$/.test(id)) return 10 + Number(id.replace('dev_usb',''));
return 99;
};
const hasRealSize = device => Number(device?.totalGb ?? device?.total) > 0 && Number(device?.freeGb ?? device?.free) >= 0;
const map = new Map();
(Array.isArray(devices) ? devices:[]).filter(Boolean).forEach(device => {
const id = String(device.id || '').replace(/^\/+/,'').toLowerCase();
if (!id) return;
const normalized = {...device,id,label:formatConsoleStorageDeviceLabel(id,device.label || 'Storage')};
const existing = map.get(id);
const currentHasSize = hasRealSize(normalized);
const existingHasSize = hasRealSize(existing);
if (!existing || (currentHasSize && !existingHasSize) || (currentHasSize && existingHasSize && Number(normalized.totalGb ?? normalized.total) >= Number(existing.totalGb ?? existing.total))) {
map.set(id,{...(existing || {}),...normalized});
}
});
return Array.from(map.values()).sort((a,b) => orderOf(a) - orderOf(b));
}

function renderConsoleStorageDevices(devices = []) {
const list = document.getElementById('console-storage-devices');
if (!list) return false;
const normalized = sortConsoleStorageDevices(devices);
const rows = normalized.map(device => [
Number(device.freeGb ?? device.free ?? 0),
Number(device.totalGb ?? device.total ?? 0),
String(device.icon || ''),String(device.id || ''),String(device.label || device.id || 'Storage')
]);
const previous = list.__consoleStorageDeviceRows;
if (previous && previous.length === rows.length &&
rows.every((row,index) => row.every((value,field) => Object.is(value,previous[index][field]))) &&
(rows.length || list.childNodes.length === 0)) return false;
const nextHtml = rows.length ? rows.map(([free,total,icon,id,label]) => {
const hasSize = Number.isFinite(free) && Number.isFinite(total) && total > 0;
const used = hasSize ? Math.max(0,total - free):0;
const pct = hasSize ? clampConsoleValue(Math.round((used / total) * 100),0,100):0;
const color = getConsoleUsageColor(pct);
const iconClass = getConsoleStorageIconClass(icon,id);
const sizeLabel = hasSize ? formatConsoleStorageSizeFromGb(free,'free'):'Detected';
const usedLabel = hasSize ? `${pct}% used`:'USB device';
return `
				<div class="console-storage-device-row">
					<div class="console-storage-device-icon"><i class="${iconClass}"></i></div>
					<div class="console-storage-device-info">
						<div class="console-storage-device-title"><span>${escapeConsoleHtml(label)}</span><span>${escapeConsoleHtml(usedLabel)}</span></div>
						<div class="console-storage-device-bar"><span style="width:${hasSize ? pct:100}%; background:${hasSize ? `linear-gradient(90deg, var(--ps-blue), #6c2bd9, ${color})`:'linear-gradient(90deg, rgba(255,255,255,.30), rgba(255,255,255,.12))'}"></span></div>
					</div>
					<div class="console-storage-device-size">${escapeConsoleHtml(sizeLabel)}</div>
				</div>`;
}).join(''):'';
list.__consoleStorageDeviceRows = rows;
if (list.__consoleStorageDevicesHtml === nextHtml && (nextHtml || list.childNodes.length === 0)) return false;
list.__consoleStorageDevicesHtml = nextHtml;
if (list.innerHTML !== nextHtml) list.innerHTML = nextHtml;
return true;
}

function getConsolePreviewStorageDevices(freeGb = 127.4,totalGb = 321) {
return [
{id:'dev_flash',label:'/dev_flash',freeGb:null,totalGb:null,icon:'fa-microchip'},
{id:'dev_usb000',label:'/dev_usb000',freeGb:18.4,totalGb:32,icon:'fa-usb'},
{id:'dev_usb001',label:'/dev_usb001',freeGb:41.8,totalGb:64,icon:'fa-usb'}
];
}

function detectConsoleStorageDevicesFromText(text,freeGb = 127.4,totalGb = 321) {
const raw = String(text || '');
const devices = [];
if (/dev_flash(?!\d)/i.test(raw)) {
const nearbyFlash = raw.match(/dev_flash(?!\d)[\s\S]{0,260}/i)?.[0] || raw;
const flashPair = parseConsoleStoragePairFromText(nearbyFlash);
devices.push({id:'dev_flash',label:'/dev_flash',freeGb:flashPair?.freeGb || null,totalGb:flashPair?.totalGb || null,icon:'fa-microchip'});
}
const usbMatches = [...new Set((raw.match(/dev_usb\d{3}/ig) || []).map(v => v.toLowerCase()))];
usbMatches.forEach(id => {
const safe = id.replace(/[.*+?^${}()|[\]\\]/g,'\\$&');
const nearby = raw.match(new RegExp(`${safe}[\s\S]{0,220}`,'i'))?.[0] || '';
const pair = parseConsoleStoragePairFromText(nearby);
const total = pair?.totalGb || parseConsoleNumber(nearby,/(\d+(?:[\.,]\d+)?)\s*GB/i);
const free = pair?.freeGb || parseConsoleNumber(nearby,/Free[^0-9]{0,30}(\d+(?:[\.,]\d+)?)\s*GB/i);
devices.push({id,label:`/${id}`,freeGb:free || null,totalGb:total || null,icon:'fa-usb'});
});
return sortConsoleStorageDevices(devices);
}

function parseConsoleSizeToGb(value,unit = 'GB') {
const cleanUnit = String(unit || 'GB').toUpperCase();
let rawValue = String(value ?? '').trim();
let n;
if (cleanUnit === 'B' || cleanUnit.startsWith('BYTE')) {
n = Number(rawValue.replace(/[^0-9]/g,''));
} else {
n = Number(rawValue.replace(/\s/g,'').replace(',','.'));
}
if (!Number.isFinite(n) || n <= 0) return null;
if (cleanUnit.startsWith('TB')) return n * 1024;
if (cleanUnit.startsWith('GB')) return n;
if (cleanUnit.startsWith('MB')) return n / 1024;
if (cleanUnit.startsWith('KB')) return n / (1024 * 1024);
if (cleanUnit === 'B' || cleanUnit.startsWith('BYTE')) return n / (1024 * 1024 * 1024);
return n;
}

function formatConsoleStorageSizeFromGb(gb,suffix = '') {
const value = Number(gb);
if (!Number.isFinite(value) || value <= 0) return suffix ? `0 ${suffix}`:'0';
let number = value;
let unit = 'GB';
if (value < 1) {
number = value * 1024;
unit = 'MB';
if (number < 1) {
number *= 1024;
unit = 'KB';
}
}
const digits = number >= 100 ? 0:1;
return `${number.toFixed(digits)} ${unit}${suffix ? ` ${suffix}`:''}`;
}

function parseConsoleByteCountToGb(value) {
const raw = String(value ?? '').replace(/[^0-9]/g,'');
if (!raw) return null;
const n = Number(raw);
return Number.isFinite(n) && n > 0 ? n / (1024 * 1024 * 1024):null;
}

function parseConsoleStoragePairFromText(rawText) {
const text = String(rawText || '')
.replace(/&nbsp;/gi,' ')
.replace(/&#160;/gi,' ')
.replace(/\s+/g,' ')
.trim();
if (!text) return null;

const size = '(\\d+(?:[\\.,]\\d+)?)\\s*(TB|GB|MB|KB|bytes|byte|B)';
const byteUnit = '(?:b|byte|bytes|octets?|bytes?)';
const totalWord = '(?:total|capacity|capacidade)';
const freeWord = '(?:free|available|livres?|libres?|livre|dispon[ií]ve(?:l|is)|disponivel(?:es)?)';
const isGoodPair = (freeGb,totalGb) => Number.isFinite(freeGb) && Number.isFinite(totalGb) && totalGb > 0 && freeGb >= 0 && totalGb >= freeGb;
const makePair = (freeValue,freeUnit,totalValue,totalUnit) => {
const freeGb = parseConsoleSizeToGb(freeValue,freeUnit);
const totalGb = parseConsoleSizeToGb(totalValue,totalUnit);
return isGoodPair(freeGb,totalGb) ? {freeGb,totalGb}:null;
};
const makePairFromGb = (freeGb,totalGb) => isGoodPair(freeGb,totalGb) ? {freeGb,totalGb}:null;

let match = text.match(new RegExp(`\\(([0-9][0-9\\s,\\.]*)\\s*${byteUnit}\\)\\s*/\\s*${size}\\s*\\(([0-9][0-9\\s,\\.]*)\\s*${byteUnit}\\)`,'i'));
if (match) {
const freeGb = parseConsoleByteCountToGb(match[1]);
const totalGb = parseConsoleByteCountToGb(match[4]);
const pair = makePairFromGb(freeGb,totalGb);
if (pair) return pair;
}

match = text.match(new RegExp(`\\(([0-9][0-9\\s,\\.]*)\\s*${byteUnit}\\)\\s*/\\s*\\(([0-9][0-9\\s,\\.]*)\\s*${byteUnit}\\)`,'i'));
if (match) {
const freeGb = parseConsoleByteCountToGb(match[1]);
const totalGb = parseConsoleByteCountToGb(match[2]);
const pair = makePairFromGb(freeGb,totalGb);
if (pair) return pair;
}

match = text.match(new RegExp(`${size}[^/]{0,260}/\\s*${size}`,'i'));
if (match) {
const pair = makePair(match[1],match[2],match[3],match[4]);
if (pair) return pair;
const a = parseConsoleSizeToGb(match[1],match[2]);
const b = parseConsoleSizeToGb(match[3],match[4]);
if (Number.isFinite(a) && Number.isFinite(b) && a > 0 && b > 0) return {freeGb:Math.min(a,b),totalGb:Math.max(a,b)};
}

match = text.match(new RegExp(`${size}\\s*${freeWord}\\b[\\s\\S]{0,220}?${size}\\s*${totalWord}\\b`,'i'));
if (match) {
const pair = makePair(match[1],match[2],match[3],match[4]);
if (pair) return pair;
}

match = text.match(new RegExp(`${freeWord}\\b[^0-9]{0,45}${size}[^0-9]{0,100}(?:of|/|${totalWord}|from)[^0-9]{0,35}${size}`,'i'));
if (match) {
const pair = makePair(match[1],match[2],match[3],match[4]);
if (pair) return pair;
}

const freeOnly = text.match(new RegExp(`${freeWord}\\b[^0-9]{0,45}${size}`,'i')) || text.match(new RegExp(`${size}\\s*${freeWord}\\b`,'i'));
const totalOnly = text.match(new RegExp(`${totalWord}\\b[^0-9]{0,45}${size}`,'i')) || text.match(new RegExp(`${size}\\s*${totalWord}\\b`,'i'));
if (freeOnly && totalOnly) {
const pair = makePair(freeOnly[1],freeOnly[2],totalOnly[1],totalOnly[2]);
if (pair) return pair;
}
return null;
}

function getConsoleRowTextAroundElement(element) {
if (!element) return '';
const row = element.closest('tr');
if (row) return row.textContent || '';
const parent = element.parentElement;
const siblings = parent ? [parent,parent.nextElementSibling,parent.previousElementSibling].filter(Boolean):[element];
return siblings.map(node => node.textContent || '').join(' ');
}


let consoleHtmlEntityDecoder = null;
function decodeConsoleHtmlEntities(value = '') {
if (typeof document !== 'undefined' && document.createElement) {
if (!consoleHtmlEntityDecoder) consoleHtmlEntityDecoder = document.createElement('textarea');
consoleHtmlEntityDecoder.innerHTML = String(value || '');
return consoleHtmlEntityDecoder.value;
}
return String(value || '')
.replace(/&nbsp;/gi,' ')
.replace(/&amp;/gi,'&')
.replace(/&lt;/gi,'<')
.replace(/&gt;/gi,'>')
.replace(/&quot;/gi,'"')
.replace(/&#39;/gi,"'");
}

function stripConsoleHtmlForStorage(value = '') {
return decodeConsoleHtmlEntities(String(value || '')
.replace(/<script[\s\S]*?<\/script>/gi,' ')
.replace(/<style[\s\S]*?<\/style>/gi,' ')
.replace(/<[^>]+>/g,' '))
.replace(/\s+/g,' ')
.trim();
}

function parseConsoleStoragePairFromWebmanChunk(chunk = '') {
const raw = String(chunk || '');
for (const match of raw.matchAll(/\btitle\s*=\s*(["'])([\s\S]*?)\1/ig)) {
const pair = parseConsoleStoragePairFromText(decodeConsoleHtmlEntities(match[2] || ''));
if (pair) return pair;
}
return parseConsoleStoragePairFromText(stripConsoleHtmlForStorage(raw));
}

function mergeConsoleStorageDeviceLists(...lists) {
const map = new Map();
lists.flat().filter(Boolean).forEach(device => {
const id = String(device.id || '').replace(/^\/+/,'').toLowerCase();
if (!id) return;
const normalized = {...device,id,label:formatConsoleStorageDeviceLabel(id,device.label || `/${id}`)};
const existing = map.get(id);
const hasSize = Number(normalized.totalGb) > 0 && Number(normalized.freeGb) >= 0;
const existingHasSize = existing && Number(existing.totalGb) > 0 && Number(existing.freeGb) >= 0;
if (!existing || (hasSize && !existingHasSize) || (hasSize && Number(normalized.totalGb) >= Number(existing.totalGb || 0))) {
map.set(id,{...(existing || {}),...normalized});
}
});
return sortConsoleStorageDevices(Array.from(map.values()));
}

function parseConsoleStorageRowsFromRawWebmanHtml(html = '') {
const raw = String(html || '');
const devices = [];
const seenChunks = new Set();
let hdd = null;

function consumeStorageChunk(id,chunk) {
const cleanId = String(id || '').replace(/^\/+/,'').toLowerCase();
if (!cleanId || seenChunks.has(cleanId)) return;
const pair = parseConsoleStoragePairFromWebmanChunk(chunk);
const hasRealPair = !!(pair && Number(pair.totalGb) > 0 && Number(pair.freeGb) >= 0);

if (!hasRealPair) return;

seenChunks.add(cleanId);
if (cleanId === 'dev_hdd0') {
hdd = pair;
return;
}
if (cleanId === 'dev_flash') {
devices.push({id:'dev_flash',label:'/dev_flash',freeGb:pair.freeGb,totalGb:pair.totalGb,icon:'fa-microchip'});
return;
}
if (/^dev_usb\d{3}$/.test(cleanId)) {
devices.push({id:cleanId,label:`/${cleanId}`,freeGb:pair.freeGb,totalGb:pair.totalGb,icon:'fa-usb'});
}
}

const rows = raw.match(/<tr\b[\s\S]*?(?=<tr\b|<\/table>|$)/gi) || [];
rows.forEach(row => {
const ids = Array.from(new Set((row.match(/dev_(?:hdd0|flash(?!\d)|usb\d{3})/ig) || []).map(id => id.toLowerCase())));
ids.forEach(id => consumeStorageChunk(id,row));
});

const rawLower = raw.toLowerCase();
const allIds = Array.from(new Set((raw.match(/dev_(?:hdd0|flash(?!\d)|usb\d{3})/ig) || []).map(id => id.toLowerCase())));
allIds.forEach(id => {
if (seenChunks.has(id)) return;
const idx = rawLower.indexOf(id);
if (idx < 0) return;
const nextRow = rawLower.indexOf('<tr',idx + id.length);
const end = nextRow > idx ? nextRow:idx + 1000;
consumeStorageChunk(id,raw.slice(Math.max(0,idx - 100),end));
});

return {hdd,devices:sortConsoleStorageDevices(devices)};
}


function parseConsoleStorageFromFileManagerHtml(html) {
const rawHtml = String(html || '');
const rawStorage = parseConsoleStorageRowsFromRawWebmanHtml(rawHtml);
const devices = [];
let hdd = rawStorage?.hdd || null;

function pushDeviceFromPair(id,pair,icon) {
const cleanId = String(id || '').replace(/^\/+/,'').toLowerCase();
if (!cleanId || !pair || !(Number(pair.totalGb) > 0) || !(Number(pair.freeGb) >= 0)) return;
if (cleanId === 'dev_hdd0') {
if (!hdd || Number(pair.totalGb) >= Number(hdd.totalGb || 0)) hdd = pair;
return;
}
if (cleanId === 'dev_flash') {
devices.push({id:'dev_flash',label:'/dev_flash',freeGb:pair.freeGb,totalGb:pair.totalGb,icon:icon || 'fa-microchip'});
return;
}
if (/^dev_usb\d{3}$/.test(cleanId)) {
devices.push({id:cleanId,label:`/${cleanId}`,freeGb:pair.freeGb,totalGb:pair.totalGb,icon:icon || 'fa-usb'});
}
}

const anchorRegex = /<a\b[^>]*?(?:href\s*=\s*(["'])([^"']*dev_(?:hdd0|flash(?!\d)|usb\d{3})[^"']*)\1[^>]*?|title\s*=\s*(["'])([^"']*)\3[^>]*?href\s*=\s*(["'])([^"']*dev_(?:hdd0|flash(?!\d)|usb\d{3})[^"']*)\5|href\s*=\s*(["'])([^"']*dev_(?:hdd0|flash(?!\d)|usb\d{3})[^"']*)\7[^>]*?title\s*=\s*(["'])([^"']*)\9)[^>]*>/ig;
let anchorMatch;
while ((anchorMatch = anchorRegex.exec(rawHtml))) {
const fullAnchor = anchorMatch[0] || '';
const href = anchorMatch[2] || anchorMatch[6] || anchorMatch[8] || '';
const title = anchorMatch[4] || anchorMatch[10] || (fullAnchor.match(/\btitle\s*=\s*(["'])([\s\S]*?)\1/i)?.[2] || '');
const idMatch = String(href || fullAnchor).toLowerCase().match(/dev_(?:hdd0|flash(?!\d)|usb\d{3})/i);
if (!idMatch) continue;
const pair = parseConsoleStoragePairFromText(title) || parseConsoleStoragePairFromWebmanChunk(fullAnchor);
pushDeviceFromPair(idMatch[0].toLowerCase(),pair,idMatch[0].toLowerCase() === 'dev_flash' ? 'fa-microchip':'fa-usb');
}

(rawStorage?.devices || []).forEach(device => {
pushDeviceFromPair(device.id,{freeGb:device.freeGb,totalGb:device.totalGb},device.icon);
});

try {
const doc = new DOMParser().parseFromString(rawHtml,'text/html');
const links = Array.from(doc.querySelectorAll('a'));
links.forEach(link => {
const href = link.getAttribute('href') || '';
const title = link.getAttribute('title') || '';
const attrText = `${link.textContent || ''} ${href} ${title}`;
const idMatch = attrText.toLowerCase().match(/dev_(?:hdd0|flash(?!\d)|usb\d{3})/i);
if (!idMatch) return;
const rowText = `${getConsoleRowTextAroundElement(link)} ${title}`;
const pair = parseConsoleStoragePairFromText(title) || parseConsoleStoragePairFromText(rowText) || parseConsoleStoragePairFromText(attrText);
pushDeviceFromPair(idMatch[0].toLowerCase(),pair,idMatch[0].toLowerCase() === 'dev_flash' ? 'fa-microchip':'fa-usb');
});

if (!hdd) {
const bodyText = doc.body?.textContent || rawHtml;
const idx = bodyText.toLowerCase().indexOf('dev_hdd0');
const nearby = idx >= 0 ? bodyText.slice(Math.max(0,idx - 220),idx + 520):bodyText;
hdd = parseConsoleStoragePairFromText(nearby) || parseConsoleStoragePairFromText(bodyText);
}
} catch (err) {
console.warn('[Console Dashboard] DOM storage parse fallback failed:',err);
}

const mergedDevices = mergeConsoleStorageDeviceLists(rawStorage?.devices || [],devices);
return {
freeGb:hdd?.freeGb || null,
totalGb:hdd?.totalGb || null,
devices:mergedDevices
};
}


let consoleStorageReadBusy = false;
let consoleStorageReadIp = '';
let consoleStorageReadToken = 0;
let consoleStorageLastReadAt = 0;
let consoleStorageLastReadIp = '';

async function fetchConsoleDeviceStorageInfo(path,icon = 'fa-hard-drive',ipOverride = '') {
try {
const cleanPath = String(path || '').replace(/^\/+/,'');
if (!cleanPath) return null;
const html = await fetchConsoleReadableText(`/${cleanPath}`,9000,ipOverride);
const doc = new DOMParser().parseFromString(String(html || ''),'text/html');
const text = `${doc.body?.textContent || ''} ${String(html || '')}`;
const pair = parseConsoleStoragePairFromText(text);
return {id:cleanPath.toLowerCase(),label:`/${cleanPath.toLowerCase()}`,freeGb:pair?.freeGb || null,totalGb:pair?.totalGb || null,icon};
} catch (err) {
console.warn(`[Console Dashboard] Could not read storage for ${path}:`,err);
return null;
}
}

async function refreshConsoleStorageFromFileManager(force = false) {
if (typeof isUserSessionReadyForConsole === 'function' && !isUserSessionReadyForConsole()) return false;
const ip = String(getCurrentPs3Ip() || '').trim();
if (!ip || (consoleStorageReadBusy && consoleStorageReadIp === ip)) return false;
const now = Date.now();
if (!force && consoleStorageLastReadIp === ip && (now - consoleStorageLastReadAt) < 30000) return false;
const token = ++consoleStorageReadToken;
consoleStorageReadBusy = true;
consoleStorageReadIp = ip;
const stillCurrent = () => token === consoleStorageReadToken && String(getCurrentPs3Ip() || '').trim() === ip;
try {
const html = await fetchConsoleReadableText('/',9000,ip);
if (!stillCurrent()) return false;
const storage = parseConsoleStorageFromFileManagerHtml(html);
if (storage && storage.freeGb && storage.totalGb) {
let storageDevices = sortConsoleStorageDevices(storage.devices || []);
if (!storageDevices.some(device => String(device.id || '').toLowerCase() === 'dev_flash')) {
const flashDevice = await fetchConsoleDeviceStorageInfo('/dev_flash','fa-microchip',ip);
if (!stillCurrent()) return false;
if (flashDevice) storageDevices = sortConsoleStorageDevices([flashDevice,...storageDevices]);
}
if (!stillCurrent()) return false;
updateConsoleStorageUI(storage.freeGb,storage.totalGb,storageDevices);
consoleStorageLastReadAt = Date.now();
consoleStorageLastReadIp = ip;
return true;
}
} catch (err) {
if (stillCurrent()) console.warn('[Console Dashboard] Could not read storage from File Manager:',err);
} finally {
if (token === consoleStorageReadToken) {
consoleStorageReadBusy = false;
consoleStorageReadIp = '';
}
}
return false;
}
window.refreshConsoleStorageFromFileManager = refreshConsoleStorageFromFileManager;

window.refreshConsoleStorageManual = async function(btnElement = null) {
const btn = btnElement || document.getElementById('console-storage-refresh-btn');
if (typeof playUiClick === 'function') playUiClick();
if (consoleStorageReadBusy && consoleStorageReadIp === String(getCurrentPs3Ip() || '').trim()) {
if (typeof showToastNotification === 'function') showToastNotification('Console Storage','Storage refresh already running.');
return false;
}
if (btn) {
btn.disabled = true;
btn.classList.add('is-refreshing');
btn.setAttribute('aria-busy','true');
}
try {
const refreshed = await refreshConsoleStorageFromFileManager(true);
if (refreshed) {
if (typeof showConsoleActionToast === 'function') showConsoleActionToast('Console Storage','Storage list refreshed.');
else if (typeof showToastNotification === 'function') showToastNotification('Console Storage','Storage list refreshed.');
return true;
}
if (typeof showToastNotification === 'function') showToastNotification('Console Storage','Could not refresh storage.');
if (typeof playUiError === 'function') playUiError();
return false;
} finally {
if (btn) {
btn.disabled = false;
btn.classList.remove('is-refreshing');
btn.removeAttribute('aria-busy');
}
}
};

function updateConsoleStorageUI(freeGb = 127.4,totalGb = 321,devices = null) {
freeGb = Number(freeGb) || 127.4;
totalGb = Number(totalGb) || 321;
const resolvedDevices = Array.isArray(devices) ? devices:getConsolePreviewStorageDevices(freeGb,totalGb);
const storageSignature = typeof window.getLiveRenderSignature === 'function'
? window.getLiveRenderSignature([freeGb,totalGb,resolvedDevices])
:JSON.stringify([freeGb,totalGb,resolvedDevices]);
const storageSignatureHost = document.getElementById('console-storage-devices');
if (storageSignatureHost && storageSignatureHost.dataset.consoleStorageUiSignature === storageSignature
&& storageSignatureHost.querySelectorAll(':scope > .console-storage-device-row').length === resolvedDevices.length) return false;
const usedGb = Math.max(0,totalGb - freeGb);
const usedPct = clampConsoleValue(Math.round((usedGb / totalGb) * 100),0,100);
setTextContentById('console-storage-free',freeGb.toFixed(freeGb >= 100 ? 0:1));
setTextContentById('console-storage-used',`Used: ${usedGb.toFixed(usedGb >= 100 ? 0:1)} GB`);
setTextContentById('console-storage-total',`Total: ${totalGb.toFixed(totalGb >= 100 ? 0:1)} GB`);
setTextContentById('console-storage-percent',`${usedPct}% used`);
const barEl = document.getElementById('console-storage-bar-fill');
if (barEl) {
const nextWidth = `${usedPct}%`;
const nextBackground = `linear-gradient(90deg, var(--ps-blue), #6c2bd9, ${getConsoleUsageColor(usedPct)})`;
if (barEl.style.width !== nextWidth) barEl.style.width = nextWidth;
if (barEl.__consoleStorageBackground !== nextBackground) {
barEl.__consoleStorageBackground = nextBackground;
barEl.style.background = nextBackground;
}
}
renderConsoleStorageDevices(resolvedDevices);
if (storageSignatureHost) storageSignatureHost.dataset.consoleStorageUiSignature = storageSignature;
return true;
}

function normalizeConsoleRuntimeCount(value) {
const clean = String(value || '').replace(/[^0-9]/g,'');
return clean ? Number(clean).toLocaleString('en-US'):'--';
}

function parseConsoleRuntimeFromWebmanHtml(html = '',decodedHtml = null,plainHtml = null) {
const raw = String(html || '');
const decoded = decodedHtml === null ? decodeConsoleHtmlEntities(raw):String(decodedHtml || '');
let compact;
const getCompact = () => compact ??= decoded.replace(/\s+/g,' ');
const startupPatterns = [
/time\.png[\s\S]{0,700}?(\d{1,4}:\d{2}:\d{2})/i,
/title\s*=\s*(["'])Startup\1[\s\S]{0,700}?(\d{1,4}:\d{2}:\d{2})/i,
/Startup[^0-9]{0,90}(\d{1,4}:\d{2}:\d{2})/i
];
let startup = '';
for (const regex of startupPatterns) {
const match = raw.match(regex) || getCompact().match(regex);
if (match) {
startup = match[2] || match[1] || '';
break;
}
}

const playPatterns = [
/<label[^>]*title\s*=\s*(["'])Play\1[^>]*>[\s\S]{0,180}?<\/label>\s*(\d{1,4}:\d{2}:\d{2})/i,
/title\s*=\s*(["'])Play\1[\s\S]{0,220}?(\d{1,4}:\d{2}:\d{2})/i
];
let play = '';
for (const regex of playPatterns) {
const match = raw.match(regex) || getCompact().match(regex);
if (match) {
play = match[2] || '';
break;
}
}

const powerChunk = (raw.match(/power\.png[\s\S]{0,900}?(?:<\/h1>|<hr|$)/i) || [])[0] || (getCompact().match(/\d+\s*d\s+\d{1,2}:\d{2}:\d{2}[\s\S]{0,180}?(?:ON|OFF)/i) || [])[0] || '';
const powerText = powerChunk ? stripConsoleHtmlForStorage(powerChunk):(typeof plainHtml === 'function' ? plainHtml():plainHtml === null ? stripConsoleHtmlForStorage(raw):plainHtml);
const totalMatch = powerText.match(/(\d+\s*d\s+\d{1,2}:\d{2}:\d{2})/i) || powerText.match(/Total\s*Time[^0-9]{0,60}(\d{1,4}:\d{2}:\d{2})/i);
const onMatch = powerText.match(/([0-9][0-9,\.\s]*)\s*ON\b/i);
const offMatch = powerText.match(/([0-9][0-9,\.\s]*)\s*OFF\b/i);
const deltaMatch = powerText.match(/\(([^)0-9]*[0-9][0-9,\.\s]*)\)/);

return {
startup:startup || '--:--:--',
play:play || '--:--:--',
total:totalMatch ? totalMatch[1].replace(/\s*d\s*/i,'d ').trim():'--',
on:normalizeConsoleRuntimeCount(onMatch ? onMatch[1]:''),
off:normalizeConsoleRuntimeCount(offMatch ? offMatch[1]:''),
crashed:normalizeConsoleRuntimeCount(deltaMatch ? deltaMatch[1]:'')
};
}

function updateConsoleRuntimeUI(runtime = {}) {
setTextContentById('console-system-uptime',runtime.startup || '--:--:--');
setTextContentById('console-total-time',runtime.total || '--');
setTextContentById('console-power-on-count',runtime.on || '--');
setTextContentById('console-power-off-count',runtime.off || '--');
setTextContentById('console-power-delta-count',runtime.crashed || runtime.delta || '--');
const runtimePlayTime = normalizePs3PlayTimeClient(runtime.play) || '--:--:--';
if (runtimePlayTime !== '--:--:--' && window.myCurrentPS3Status && window.myCurrentPS3Status.status === 'playing') {
syncLocalPs3PlayTimeClock(runtimePlayTime,Date.now(),window.myCurrentPS3Status.titleId || '');
} else if (window.currentPs3PlayTime !== runtimePlayTime) {
window.currentPs3PlayTime = runtimePlayTime;
}
const localPlayTime = getLocalPs3PlayTimeDisplayValue();
if (window.currentPs3PlayTime !== localPlayTime) window.currentPs3PlayTime = localPlayTime;
const pill = document.getElementById('console-uptime-pill');
if (pill) {
const hasRuntime = !!(runtime && ((runtime.startup && runtime.startup !== '--:--:--') || (runtime.total && runtime.total !== '--')));
const nextText = hasRuntime ? 'Live':'webMAN';
if (pill.textContent !== nextText) pill.textContent = nextText;
if (pill.classList.contains('connected') !== hasRuntime) pill.classList.toggle('connected',hasRuntime);
}
}

function setConsoleTextAndTitle(id,value) {
const el = document.getElementById(id);
if (!el) return;
const text = String(value || '').trim() || '--';
if (el.textContent !== text) el.textContent = text;
const infoStat = el.closest ? el.closest('.console-system-info-stat'):null;
if (text === '--') {
if (el.hasAttribute('title')) el.removeAttribute('title');
if (infoStat && infoStat.hasAttribute('title')) infoStat.removeAttribute('title');
} else {
if (el.getAttribute('title') !== text) el.title = text;
if (infoStat && infoStat.getAttribute('title') !== text) infoStat.title = text;
}
}

function maskConsoleSensitiveValue(value = '') {
const text = String(value || '').trim();
if (!text || text === '--') return '--';
const compact = text.replace(/\s+/g,'');
const masked = compact.replace(/./g,'•');
return masked.match(/.{1,8}/g)?.join(' ') || masked;
}

function syncConsoleSensitiveValue(id,value) {
const el = document.getElementById(id);
if (!el) return;
const text = String(value || '').trim() || '--';
const visible = el.dataset.sensitiveVisible === '1';
const displayedText = text === '--' ? '--':(visible ? text:maskConsoleSensitiveValue(text));
if (el.dataset.sensitiveValue !== text) el.dataset.sensitiveValue = text;
if (el.textContent !== displayedText) el.textContent = displayedText;
if (el.hasAttribute('title')) el.removeAttribute('title');
const infoStat = el.closest ? el.closest('.console-system-info-stat'):null;
if (infoStat && infoStat.hasAttribute('title')) infoStat.removeAttribute('title');
const row = el.closest ? el.closest('.console-sensitive-value-row'):null;
const button = row ? row.querySelector('.console-sensitive-toggle:not(.console-sensitive-copy)'):null;
const copyButton = row ? row.querySelector('.console-sensitive-copy'):null;
if (!button) return;
const label = button.dataset.sensitiveLabel || 'value';
const disabled = text === '--';
const buttonTitle = visible ? `Hide ${label}`:`Reveal ${label}`;
if (button.disabled !== disabled) button.disabled = disabled;
if (button.title !== buttonTitle) button.title = buttonTitle;
if (button.getAttribute('aria-label') !== buttonTitle) button.setAttribute('aria-label',buttonTitle);
const icon = button.querySelector('i');
const iconClass = visible ? 'fas fa-eye-slash':'fas fa-eye';
if (icon && icon.className !== iconClass) icon.className = iconClass;
if (copyButton) {
const copyDisabled = disabled || !visible;
const copyTitle = visible ? `Copy ${label}`:`Reveal ${label} to copy`;
if (copyButton.disabled !== copyDisabled) copyButton.disabled = copyDisabled;
if (copyButton.title !== copyTitle) copyButton.title = copyTitle;
if (copyButton.getAttribute('aria-label') !== copyTitle) copyButton.setAttribute('aria-label',copyTitle);
}
}

function toggleConsoleSensitiveValue(id,button) {
const el = document.getElementById(id);
if (!el || (el.dataset.sensitiveValue || '--') === '--') return;
el.dataset.sensitiveVisible = el.dataset.sensitiveVisible === '1' ? '0':'1';
syncConsoleSensitiveValue(id,el.dataset.sensitiveValue);
if (button && typeof button.blur === 'function') button.blur();
}

window.toggleConsoleSensitiveValue = toggleConsoleSensitiveValue;

function copyConsoleSensitiveValue(id,button) {
const el = document.getElementById(id);
const value = String(el?.dataset?.sensitiveValue || '').trim();
if (!value || value === '--') return;

const label = button?.dataset?.sensitiveLabel || 'Value';
if (typeof window.playUiClick === 'function') window.playUiClick();
if (typeof window.copyPsnTextToClipboard === 'function') {
window.copyPsnTextToClipboard(value,button,`${label} copied to the clipboard`);
}
if (button && typeof button.blur === 'function') button.blur();
}

window.copyConsoleSensitiveValue = copyConsoleSensitiveValue;

function hideConsoleSensitiveValues() {
['console-psid','console-idps'].forEach(id => {
const el = document.getElementById(id);
if (!el || el.dataset.sensitiveVisible === '0') return;
el.dataset.sensitiveVisible = '0';
syncConsoleSensitiveValue(id,el.dataset.sensitiveValue || '--');
});
}

document.addEventListener('visibilitychange',() => {
if (document.hidden) hideConsoleSensitiveValues();
});
window.addEventListener('blur',hideConsoleSensitiveValues);

function cleanConsoleSystemInfoValue(value = '') {
return stripConsoleHtmlForStorage(String(value || ''))
.replace(/\s+/g,' ')
.replace(/\s+:/g,':')
.trim();
}

function splitConsoleFirmwareAndPayload(firmwareLine = '') {
const line = cleanConsoleSystemInfoValue(firmwareLine);
if (!line) return {firmware:'--',payload:'--'};

const versionMatch = line.match(/(\d+(?:\.\d+){1,2})\s*(CEX|DEX|DECR|PEX|D-PEX|HEN|OFW|CFW)?/i);
let firmware = '--';
let payload = '--';

if (versionMatch) {
const version = versionMatch[1] || '';
const mode = versionMatch[2] ? versionMatch[2].toUpperCase():'';
firmware = `${version}${mode ? ' ' + mode:''}`.trim();

const afterFirmware = line.slice((versionMatch.index || 0) + versionMatch[0].length).replace(/^[-–—:|\s]+/,'').trim();
const payloadMatch = afterFirmware.match(/\b(Cobra\s*\d+(?:\.\d+){0,2}|Mamba\s*\d+(?:\.\d+){0,2}|HEN\s*\d+(?:\.\d+){0,2}|PS3HEN\s*\d+(?:\.\d+){0,2})\b/i);
payload = payloadMatch ? payloadMatch[1].replace(/\s+/g,' ').replace(/\b(cobra|mamba|hen|ps3hen)\b/ig,part => part.charAt(0).toUpperCase() + part.slice(1).toLowerCase()):(afterFirmware || '--');
} else {
firmware = line;
}

return {firmware,payload};
}

function parseConsoleSystemInfoFromWebmanHtml(html = '',decodedHtml = null,plainHtml = null) {
const raw = decodedHtml === null ? decodeConsoleHtmlEntities(String(html || '')):String(decodedHtml || '');
let plain;
const getPlain = () => plain ??= (typeof plainHtml === 'function' ? String(plainHtml() || ''):plainHtml === null ? stripConsoleHtmlForStorage(html):String(plainHtml || ''));

const firmwareLineMatch = raw.match(/\b(?:NOR|NAND)?\s*Firmware\s*:\s*([^<\r\n]+)/i)
|| getPlain().match(/\b(?:NOR|NAND)?\s*Firmware\s*:\s*(.*?)(?=\s*(?:PSID\s|IDPS\s|MAC\s|BD\s*info\s*:|webMAN\s|$))/i);
const firmwareParts = splitConsoleFirmwareAndPayload(firmwareLineMatch ? firmwareLineMatch[1]:'');

const bdInfo = cleanConsoleSystemInfoValue((raw.match(/\bBD\s*info\s*:\s*([^<\r\n]+)/i)
|| getPlain().match(/\bBD\s*info\s*:\s*(.*?)(?=\s*(?:NOR\s*Firmware\s*:|NAND\s*Firmware\s*:|Firmware\s*:|PSID\s|IDPS\s|MAC\s|webMAN\s|$))/i)
|| [])[1] || '');

const psid = cleanConsoleSystemInfoValue((raw.match(/\bPSID\s*(?:LV2|EID0)?\s*:\s*([0-9A-Fa-f]{16,})/i)
|| getPlain().match(/\bPSID\s*(?:LV2|EID0)?\s*:\s*([0-9A-Fa-f]{16,})/i)
|| [])[1] || '').toUpperCase();

const idps = cleanConsoleSystemInfoValue((raw.match(/\bIDPS\s*(?:LV2|EID0)?\s*:\s*([0-9A-Fa-f]{16,})/i)
|| getPlain().match(/\bIDPS\s*(?:LV2|EID0)?\s*:\s*([0-9A-Fa-f]{16,})/i)
|| [])[1] || '').toUpperCase();

const macAddress = cleanConsoleSystemInfoValue((raw.match(/\bMAC\s*Addr(?:ess)?\s*:\s*([0-9A-Fa-f]{2}(?::[0-9A-Fa-f]{2}){5})/i)
|| getPlain().match(/\bMAC\s*Addr(?:ess)?\s*:\s*([0-9A-Fa-f]{2}(?::[0-9A-Fa-f]{2}){5})/i)
|| [])[1] || '').toUpperCase();

return {
firmware:firmwareParts.firmware,
payload:firmwareParts.payload,
bdInfo:bdInfo || '--',
psid:psid || '--',
idps:idps || '--',
macAddress:macAddress || '--'
};
}

let consolePerformanceHenUnsupported = false;

function isConsoleHenPayload(info = {}) {
const payload = String(info.payload || '');
const firmware = String(info.firmware || '');
return /\b(?:PS3HEN|HEN)\b/i.test(`${payload} ${firmware}`);
}

function updateConsolePerformanceCompatibility(info = {}) {
const unsupported = isConsoleHenPayload(info);
const changed = consolePerformanceHenUnsupported !== unsupported;
consolePerformanceHenUnsupported = unsupported;

const card = document.getElementById('console-performance-card');
if (!card) return;
card.classList.toggle('is-hen-unsupported',unsupported);

card.querySelectorAll('.console-performance-actions button, .console-custom-clock-grid button, .console-custom-clock-grid input').forEach(control => {
control.disabled = unsupported;
control.setAttribute('aria-disabled',unsupported ? 'true':'false');
});

const status = document.getElementById('console-performance-status');
if (unsupported) {
if (status) {
clearTimeout(status._consolePerformanceStatusTimer);
status.textContent = 'Unavailable';
status.title = 'Overclock is not compatible with PS3HEN';
}
return;
}

if (status) {
status.title = '';
if (changed && status.textContent === 'Unavailable') {
const isLive = (typeof isPs3CurrentlyConnected === 'function') && isPs3CurrentlyConnected();
status.textContent = isLive ? 'Live':'Saved';
}
}
}

function updateConsoleSystemInfoUI(info = {}) {
setConsoleTextAndTitle('console-firmware-version',info.firmware || '--');
setConsoleTextAndTitle('console-payload-version',info.payload || '--');
setConsoleTextAndTitle('console-bd-info',info.bdInfo || '--');
syncConsoleSensitiveValue('console-psid',info.psid || '--');
syncConsoleSensitiveValue('console-idps',info.idps || '--');
setConsoleTextAndTitle('console-mac-address',info.macAddress || '--');
updateConsolePerformanceCompatibility(info);
}


function getConsoleLibraryPathCategory(game = {}) {
const path = String(game.path || '').toUpperCase();
if (path.includes('/PS2ISO/')) return 'ps2';
if (path.includes('/PSXISO/')) return 'ps1';
if (path.includes('/PSPISO/')) return 'psp';
if (path.includes('/ROMS/')) return 'roms';
const text = `${game.cleanName || ''} ${game.name || ''} ${game.title || ''} ${game.rawName || ''}`.toLowerCase();
if (/retroarch/.test(text)) return 'emulators';
if (/multiman|irisman|managunz|webman/.test(text)) return 'backup_manager';
if (/apollo|prepiso|toolbox/.test(text)) return 'tools';
if (/movian|showtime/.test(text)) return 'apps';
if (/\b(emulator|\bemu\b)\b/.test(text)) return 'emulators';
if (/\b(manager)\b/.test(text)) return 'backup_manager';
if (/\b(launcher)\b/.test(text)) return 'launchers';
if (/\b(tool|utility)\b/.test(text)) return 'tools';
if (path.includes('/PS3ISO/') || path.includes('/GAMES/') || path.includes('/GAMEZ/') || path.includes('/GAME/')) return 'games';
return 'unknown';
}

function findConsoleLibraryStoreCategory(game = {},deadline = Infinity) {
if (!window.psnStoreCache) return '';

const normalizeId = value => String(value || '').trim().toUpperCase();
// Reuse deduplicated identity keys across every cached category.
const uniqueKeys = values => Array.from(new Set(values.map(normalizeId).filter(Boolean)));
const cacheData = (game && game.path && window.libCoverCache) ? (window.libCoverCache[game.path] || {}):{};

const idCandidates = uniqueKeys([
game.id,
game.titleId,
game.titleID,
game.titleid,
cacheData.id,
cacheData.titleId,
cacheData.titleID,
cacheData.titleid
]);

const contentIdCandidates = uniqueKeys([
game.contentId,
game.contentID,
game.content_id,
cacheData.contentId,
cacheData.contentID,
cacheData.content_id
]);
const nameCandidates = !idCandidates.length && !contentIdCandidates.length ? [
cacheData.cleanName,
cacheData.name,
cacheData.title,
cacheData.rawName,
game.cleanName,
game.name,
game.title,
game.rawName
].filter(Boolean):null;
const canUseNameFallback = !!(nameCandidates && nameCandidates.length);
let nameKeys;

if (!idCandidates.length && !contentIdCandidates.length && !canUseNameFallback) return '';

const priority = (typeof window.getLibraryStoreCategoryPriority === 'function')
? window.getLibraryStoreCategoryPriority().concat(['dlcs','updates','themes','avatars'])
:['prototypes','homebrew_games','emulators','ports','legacy','no_psn','tools','dev_tools','backup_manager','launchers','apps','demos','guides','soundtracks','videos','games','dlcs','updates','themes','avatars'];

const seen = new Set();
for (const cat of priority) {
const key = String(cat || '').trim().toLowerCase();
if (!key || seen.has(key)) continue;
seen.add(key);

const bucket = window.psnStoreCache[key];
if (!Array.isArray(bucket) || !bucket.length) continue;

// Only the idle warmer passes a finite deadline. A cold index is
// resumed in bounded slices; never expose partial hits as misses.
if (Number.isFinite(deadline) && typeof window.getPsnStoreExactCategoryLookup === 'function') {
const lookup = window.getPsnStoreExactCategoryLookup(key);
if (lookup && !lookup.prepareIdentityMaps(idCandidates.length > 0,contentIdCandidates.length > 0,deadline)) return null;
if (lookup && canUseNameFallback && !lookup.prepareNameMap(deadline)) return null;
}
let found = (typeof window.findPsnStoreExactMatchInCategory === 'function')
? window.findPsnStoreExactMatchInCategory(key,idCandidates,contentIdCandidates,true)
:bucket.find(entry => {
if (contentIdCandidates.length && [entry.contentId,entry.contentID,entry.content_id]
.some(value => contentIdCandidates.includes(normalizeId(value)))) return true;

if (idCandidates.length && [entry.id,entry.titleId,entry.titleID,entry.titleid]
.some(value => idCandidates.includes(normalizeId(value)))) return true;

return false;
});

if (!found && canUseNameFallback && typeof window.findPsnStoreExactNameMatchInCategory === 'function') {
if (!nameKeys) nameKeys = window.getPsnStoreExactNameKeys(nameCandidates);
found = window.findPsnStoreExactNameMatchInCategory(key,nameKeys,true);
}

if (found) {
const blocked = (typeof window.isLibraryBlockedContentCategory === 'function')
? window.isLibraryBlockedContentCategory(key)
:['dlcs','updates','themes','avatars'].includes(key);
if (blocked) return key;

return (typeof window.resolveLibraryStoreMatchCategory === 'function')
? window.resolveLibraryStoreMatchCategory(key,found,game)
:key;
}
}

return '';
}

function resolveConsoleLibraryCategory(game = {},preparedStoreCategory) {
const excludedCategories = LIBRARY_BLOCKED_CONTENT_CATEGORY_SET;
const text = `${game.cleanName || ''} ${game.name || ''} ${game.title || ''} ${game.rawName || ''} ${game.id || game.titleId || ''}`.toLowerCase();
const id = String(game.id || game.titleId || game.titleID || '').trim().toUpperCase();
const demoRegex = /(?:\b(?:demo|trial|beta|network\s+test|test\s*ver(?:sion)?|testver|testversie)\b|体験版|체험판|демо(?:нстрационная)?(?:\s*[-–—]?\s*версия)?|пробная\s+версия|vers[aã]o\s+demo|versi[oó]n\s+demo|version\s+d[ée]mo|\bd[ée]mo(?:\s+de)?\b|demoversion)/i;
const appRegex = /\b(app|application|youtube|netflix|hulu|spotify|vidzone|qore|firstplay|life\s+with\s+playstation|music\s+unlimited|video\s+unlimited|photo\s+gallery|store)\b/i;
const appById = !!(id && typeof DICT_APPS_FILTER !== 'undefined' && DICT_APPS_FILTER[id] === 1);
const pathCategory = getConsoleLibraryPathCategory(game);
const storeCategoryRaw = preparedStoreCategory === undefined ? findConsoleLibraryStoreCategory(game):preparedStoreCategory;
let storeCategory = storeCategoryRaw || '';

if (storeCategory === 'games' || storeCategory === 'apps' || storeCategory === 'demos') {
if (demoRegex.test(text)) storeCategory = 'demos';
else if (storeCategory === 'apps' || appById || appRegex.test(text)) storeCategory = 'apps';
else storeCategory = 'games';
}

if (storeCategory && excludedCategories.has(storeCategory)) {
return {category:'unknown',matched:false,excluded:false};
}
if (storeCategory) {
return {category:storeCategory,matched:true,excluded:false};
}

if (pathCategory && pathCategory !== 'unknown' && !excludedCategories.has(pathCategory)) {
return {category:pathCategory,matched:false,excluded:false};
}

let inferred = '';
if (typeof window.inferContentCategoryKey === 'function') {
inferred = window.inferContentCategoryKey(game,'games') || '';
if (inferred === 'apps' && !appById && !appRegex.test(text)) inferred = 'games';
if (inferred === 'games' && demoRegex.test(text)) inferred = 'demos';
if (inferred && excludedCategories.has(inferred)) {
return {category:'unknown',matched:false,excluded:false};
}
}

if (inferred) {
return {category:inferred,matched:false,excluded:false};
}

return {category:'unknown',matched:false,excluded:false};
}

const CONSOLE_LIBRARY_CATEGORY_GROUPS = Object.freeze({
apps:'media',
no_psn:'media',
games:'games',
demos:'demos',
prototypes:'prototypes',
homebrew_games:'homebrew_games',
ports:'ports',
emulators:'emulators',
ps2:'retro',
ps1:'retro',
psp:'retro',
retro:'retro',
roms:'roms',
dev_tools:'tools',
tools:'tools',
backup_manager:'tools',
launchers:'tools',
legacy:'tools',
unknown:'unknown'
});

function groupConsoleLibraryCategory(category) {
const clean = String(category || '').trim().toLowerCase();
return CONSOLE_LIBRARY_CATEGORY_GROUPS[clean] || 'unknown';
}

const CONSOLE_LIBRARY_CATEGORY_LABELS = Object.freeze({
media:'Media',
games:'Games',
demos:'Demos',
prototypes:'Prototypes',
retro:'Retro',
dev:'Dev Tools',
tools:'Tools',
apps:'Apps',
unofficial_games:'Games',
homebrew_games:'Homebrew Games',
ports:'Game Ports',
emulators:'Emulators',
homebrews:'Homebrews',
roms:'Roms',
unknown:'Unknown'
});

function getConsoleLibraryCategoryLabel(category) {
return CONSOLE_LIBRARY_CATEGORY_LABELS[category] || String(category || 'Unknown').replace(/_/g,' ').replace(/\b\w/g,c => c.toUpperCase());
}


const CONSOLE_LIBRARY_CATEGORY_BAR_CLASSES = Object.freeze({
media:'is-media',
games:'is-game',
demos:'is-demo',
prototypes:'is-proto',
retro:'is-retro',
dev:'is-dev',
tools:'is-tool',
apps:'is-app',
unofficial_games:'is-homebrew',
homebrew_games:'is-homebrew',
ports:'is-port',
emulators:'is-emu',
homebrews:'is-homebrew',
roms:'is-rom',
unknown:'is-unknown'
});

function getConsoleLibraryBarClass(category) {
if (CONSOLE_LIBRARY_CATEGORY_BAR_CLASSES[category]) return CONSOLE_LIBRARY_CATEGORY_BAR_CLASSES[category];
if (typeof window.getDownloadTypeMeta === 'function') {
const meta = window.getDownloadTypeMeta(category,{category});
return meta?.cls ? `is-${meta.cls}`:'is-default';
}
return 'is-default';
}


function addConsoleLibraryStatusGame(status,game,preparedStoreCategory) {
const resolved = resolveConsoleLibraryCategory(game,preparedStoreCategory);
if (resolved.excluded) status.excluded++;
const category = groupConsoleLibraryCategory(resolved.excluded ? 'unknown':(resolved.category || 'unknown'));
if (resolved.matched) status.matched++;
if (category === 'unknown') status.unknown++;
status.counts[category] = (status.counts[category] || 0) + 1;
status.total++;
}

function newConsoleLibraryStatus() {
return {total:0,matched:0,unknown:0,excluded:0,counts:{}};
}

function buildConsoleLibraryStatus(games = []) {
const status = newConsoleLibraryStatus();
(Array.isArray(games) ? games:[]).forEach(game => addConsoleLibraryStatusGame(status,game));
return status;
}

let consoleLibraryStatusCache = null,consoleLibraryStatusWarm = null;
function captureConsoleLibraryStatusSource(games) {
return {games,length:games.length,revision:Number(window.__libraryStructureRevision || 0),
storeRevision:Number(window.__psnStoreCacheRevision || 0),
coverRevision:Number(window.__consoleLibraryCoverIdentityRevision || 0),
store:window.psnStoreCache,covers:window.libCoverCache};
}
function sameConsoleLibraryStatusSource(a,b) {
return !!a && !!b && a.games===b.games && a.length===b.length &&
a.revision===b.revision && a.storeRevision===b.storeRevision &&
a.coverRevision===b.coverRevision && a.store===b.store && a.covers===b.covers;
}
function getConsoleLibraryStatus(games) {
if (games !== window.lastScannedGames) return buildConsoleLibraryStatus(games);
const source = captureConsoleLibraryStatusSource(games);
if (sameConsoleLibraryStatusSource(consoleLibraryStatusCache,source)) return consoleLibraryStatusCache.status;
const warm = consoleLibraryStatusWarm;
consoleLibraryStatusWarm = null;
// An actual monitor visit finishes the valid partial warm immediately.
const status = sameConsoleLibraryStatusSource(warm?.source,source) ? warm.status:newConsoleLibraryStatus();
const start = sameConsoleLibraryStatusSource(warm?.source,source) ? warm.cursor:0;
for (let i=start;i<games.length;i++) addConsoleLibraryStatusGame(status,games[i]);
consoleLibraryStatusCache = {...source,status};
return status;
}

function warmPrefetchedConsoleLibraryStatus() {
const games = Array.isArray(window.lastScannedGames) ? window.lastScannedGames:[];
if (typeof window.setSidebarCountPill === 'function') window.setSidebarCountPill('games',games.length);
const library = document.getElementById('view-library');
const monitor = document.getElementById('subview-monitor');
if (!library || !monitor || ((library.style.display==='block'||library.style.display==='flex') && monitor.style.display!=='none')) {
updateConsoleLibraryStatusUI(games);
return;
}
const source = captureConsoleLibraryStatusSource(games);
if (sameConsoleLibraryStatusSource(consoleLibraryStatusCache,source) ||
sameConsoleLibraryStatusSource(consoleLibraryStatusWarm?.source,source)) return;
const warm = {source,status:newConsoleLibraryStatus(),cursor:0};
consoleLibraryStatusWarm = warm;
function warmConsoleLibraryBatch() {
if (consoleLibraryStatusWarm!==warm) return;
if (window.lastScannedGames!==games || !sameConsoleLibraryStatusSource(source,captureConsoleLibraryStatusSource(games))) {
consoleLibraryStatusWarm=null;
return;
}
if (sameConsoleLibraryStatusSource(consoleLibraryStatusCache,source)) {
consoleLibraryStatusWarm=null;
return;
}
const started=performance.now();
let processed=0;
// A single cold category index can be much larger than this
// batch. Resume that index before advancing the library cursor.
while (warm.cursor<games.length && processed<12 && (processed===0 || performance.now()-started<4)) {
const game=games[warm.cursor];
const storeCategory=findConsoleLibraryStoreCategory(game,started+4);
if (storeCategory===null) break;
addConsoleLibraryStatusGame(warm.status,game,storeCategory);
warm.cursor++;
processed++;
}
if (warm.cursor<games.length) runWhenBootVisualSettled(warmConsoleLibraryBatch,16);
else {
consoleLibraryStatusWarm=null;
consoleLibraryStatusCache={...source,status:warm.status};
// The monitor's ordinary entry path reads this same cache.
if ((library.style.display==='block'||library.style.display==='flex') && monitor.style.display!=='none') updateConsoleLibraryStatusUI(games);
}
}
runWhenBootVisualSettled(warmConsoleLibraryBatch,16);
}

function updateConsoleLibraryStatusUI(games = null) {
const sourceGames = Array.isArray(games) ? games:(Array.isArray(window.lastScannedGames) ? window.lastScannedGames:(typeof lastScannedGames !== 'undefined' && Array.isArray(lastScannedGames) ? lastScannedGames:[]));
if (typeof window.setSidebarCountPill === 'function') window.setSidebarCountPill('games',sourceGames.length);
const status = getConsoleLibraryStatus(sourceGames);
const chart = document.getElementById('console-library-chart');
const total = status.total || 0;
const officialCategories = ['games','demos','prototypes','retro','media'];
const unofficialCategories = ['homebrew_games','ports','emulators','tools','roms'];
setTextContentById('console-library-total-count',String(total));
setTextContentById('console-library-matched-count',`${status.matched.toLocaleString('en-US')} in database`);
setTextContentById('console-library-unknown-count',`${status.unknown.toLocaleString('en-US')} unknown`);
const pill = document.getElementById('console-library-pill');
if (pill) {
const nextText = total ? 'Mapped':'Local';
if (pill.textContent !== nextText) pill.textContent = nextText;
if (pill.classList.contains('connected') !== (total > 0)) pill.classList.toggle('connected',total > 0);
}
const note = document.getElementById('console-library-note');
if (note && note.textContent) note.textContent = '';
if (!chart) return;
const renderRow = category => {
const value = Number(status.counts?.[category] || 0);
const label = getConsoleLibraryCategoryLabel(category);
const barClass = getConsoleLibraryBarClass(category);
const pct = total && value > 0 ? Math.max(3,Math.round((value / total) * 100)):0;
return `<div class="console-library-bar-row"><span class="console-library-bar-label ${barClass}">${label}</span><span class="console-library-bar-track"><span class="console-library-bar-fill ${barClass}" style="width:${pct}%"></span></span><span class="console-library-bar-count ${barClass}">${value}</span></div>`;
};
const officialHtml = `<div class="console-library-chart-col">${officialCategories.map(renderRow).join('')}</div>`;
const unofficialHtml = `<div class="console-library-chart-col">${unofficialCategories.map(renderRow).join('')}</div>`;
const nextHtml = `${officialHtml}<div class="console-library-chart-divider" aria-hidden="true"></div>${unofficialHtml}`;
if (chart.__consoleLibraryChartHtml === nextHtml && chart.childNodes.length > 0) return;
chart.__consoleLibraryChartHtml = nextHtml;
if (chart.innerHTML !== nextHtml) chart.innerHTML = nextHtml;
}
window.updateConsoleLibraryStatusUI = updateConsoleLibraryStatusUI;

const CONSOLE_TEMP_COOL_MAX_C = 59;
const CONSOLE_TEMP_HIGH_C = 75;
const CONSOLE_TEMP_CRITICAL_C = 80;
let consoleTemperatureToastState = 'normal';

function resetConsoleTemperatureAlertState() {
consoleTemperatureToastState = 'normal';
}
window.resetConsoleTemperatureAlertState = resetConsoleTemperatureAlertState;

function isConsoleSystemMonitorVisible() {
const library = document.getElementById('view-library');
const monitor = document.getElementById('subview-monitor');
const navMonitor = document.getElementById('nav-lib-monitor');
if (!library || !monitor) return false;
const libraryStyle = window.getComputedStyle(library);
const monitorStyle = window.getComputedStyle(monitor);
return libraryStyle.display !== 'none' &&
libraryStyle.visibility !== 'hidden' &&
monitorStyle.display !== 'none' &&
monitorStyle.visibility !== 'hidden' &&
(!navMonitor || navMonitor.classList.contains('active'));
}

function dismissConsoleTemperatureAlertToast() {
const toast = document.getElementById('android-toast');
if (!toast || toast.dataset.consoleTempAlert !== '1') return;
toast.removeAttribute('data-console-temp-alert');
toast.style.pointerEvents = 'none';
toast.style.opacity = '0';
toast.style.transform = 'translateX(-50%) translateY(10px)';
setTimeout(() => {if (toast.parentNode && toast.style.opacity === '0') toast.remove();},260);
}
window.dismissConsoleTemperatureAlertToast = dismissConsoleTemperatureAlertToast;

function getConsoleThermalState(temp = 0) {
const value = Number(temp) || 0;
if (value >= CONSOLE_TEMP_CRITICAL_C) return 'critical';
if (value >= CONSOLE_TEMP_HIGH_C) return 'high';
if (value <= CONSOLE_TEMP_COOL_MAX_C) return 'cool';
return 'normal';
}

function getConsoleThermalVisual(state = 'normal') {
if (state === 'critical') return {icon:'fa-triangle-exclamation',focus:'#ff4b4b',bg:'rgba(255,68,68,.14)',glow:'rgba(255,68,68,.52)'};
if (state === 'high') return {icon:'fa-temperature-high',focus:'#ff9b32',bg:'rgba(255,140,26,.13)',glow:'rgba(255,140,26,.48)'};
if (state === 'cool') return {icon:'fa-snowflake',focus:'#00d4ff',bg:'rgba(0,212,255,.11)',glow:'rgba(0,212,255,.42)'};
return {icon:'fa-circle-check',focus:'#62d368',bg:'rgba(76,175,80,.11)',glow:'rgba(76,175,80,.40)'};
}

function focusConsoleTemperatureAlert(source = 'CPU') {
const targetId = String(source).toUpperCase() === 'RSX' ? 'console-rsx-temp-box':'console-cpu-temp-box';
const runFocus = () => {
const card = document.getElementById('console-cooling-card');
const target = document.getElementById(targetId);
if (!card || !target || !isConsoleSystemMonitorVisible()) return false;

const targetState = Array.from(target.classList).find(name => /^temp-(cool|normal|high|critical)$/.test(name))?.replace('temp-','') || 'high';
const visual = getConsoleThermalVisual(targetState);
target.style.setProperty('--console-temp-focus-color',visual.focus);
target.style.setProperty('--console-temp-focus-bg',visual.bg);
target.style.setProperty('--console-temp-focus-glow',visual.glow);
target.style.setProperty('--console-temp-focus-text',visual.focus);

try {card.scrollIntoView({behavior:'smooth',block:'center'});} catch (e) {try {card.scrollIntoView(false);} catch (ignore) {}}
window.highlightPsnItem(target,'console-temp-alert-focus',3600);
return true;
};

if (!isConsoleSystemMonitorVisible() && typeof showLibrarySection === 'function') {
showLibrarySection('monitor');
}

let attempts = 0;
const tryFocus = () => {
if (runFocus()) return;
attempts += 1;
if (attempts < 24) setTimeout(tryFocus,90);
};
setTimeout(tryFocus,isConsoleSystemMonitorVisible() ? 0:140);
}
window.focusConsoleTemperatureAlert = focusConsoleTemperatureAlert;

function showConsoleTemperatureAlertToast(cpuTemp,rsxTemp,state) {
if (isConsoleSystemMonitorVisible() || typeof showToastNotification !== 'function') return false;
const hottestName = cpuTemp >= rsxTemp ? 'CPU':'RSX';
const hottest = Math.max(cpuTemp,rsxTemp);
const isCritical = state === 'critical';
const title = isCritical ? 'Critical Temperature':'System Running Hot';
const description = `${hottestName} is at ${Math.round(hottest)}°C. Click to open System Monitor.`;
showToastNotification(title,description);

const toast = document.getElementById('android-toast');
if (!toast) return true;
toast.dataset.consoleTempAlert = '1';
toast.style.pointerEvents = 'auto';
toast.style.cursor = 'pointer';
toast.style.borderColor = isCritical ? 'rgba(255,55,55,.78)':'rgba(255,140,26,.68)';
toast.style.boxShadow = isCritical
? '0 8px 32px rgba(0,0,0,.5),0 0 24px rgba(255,45,45,.28)'
:'0 8px 32px rgba(0,0,0,.5),0 0 20px rgba(255,140,26,.24)';
const toastTitle = toast.firstElementChild;
if (toastTitle) toastTitle.style.color = isCritical ? '#ff4d4d':'#ff9b32';
toast.setAttribute('role','button');
toast.setAttribute('tabindex','0');
toast.setAttribute('aria-label',`${title}. ${description}`);

let opened = false;
const openMonitor = () => {
if (opened) return;
opened = true;
if (typeof playUiClick === 'function') playUiClick();
focusConsoleTemperatureAlert(hottestName);
toast.style.opacity = '0';
toast.style.transform = 'translateX(-50%) translateY(10px)';
setTimeout(() => {if (toast.parentNode) toast.remove();},260);
};
toast.addEventListener('click',openMonitor,{once:true});
toast.addEventListener('keydown',(event) => {
if (event.key !== 'Enter' && event.key !== ' ') return;
event.preventDefault();
openMonitor();
});
return true;
}
window.showConsoleTemperatureAlertToast = showConsoleTemperatureAlertToast;

function updateConsoleTemperatureWarning(cpu = 0,rsx = 0) {
const cpuTemp = Number(cpu) || 0;
const rsxTemp = Number(rsx) || 0;
const hottest = Math.max(cpuTemp,rsxTemp);
const hottestName = cpuTemp >= rsxTemp ? 'CPU':'RSX';
const state = getConsoleThermalState(hottest);
const cpuState = getConsoleThermalState(cpuTemp);
const rsxState = getConsoleThermalState(rsxTemp);
const card = document.getElementById('console-cooling-card');
const warning = document.getElementById('console-temp-warning');
const warningText = document.getElementById('console-temp-warning-text');
const warningIcon = document.getElementById('console-temp-status-icon');
const cpuBox = document.getElementById('console-cpu-temp-box');
const rsxBox = document.getElementById('console-rsx-temp-box');
const stateClasses = ['temp-cool','temp-normal','temp-high','temp-critical'];
const warningClasses = ['is-cool','is-normal','is-high','is-critical'];
const syncExclusiveStateClass = (el,prefix,nextState,classes) => {
if (!el) return;
const wanted = `${prefix}${nextState}`;
if (el.classList.contains(wanted)) return;
el.classList.remove(...classes);
el.classList.add(wanted);
};
syncExclusiveStateClass(card,'temp-',state,stateClasses);
syncExclusiveStateClass(cpuBox,'temp-',cpuState,stateClasses);
syncExclusiveStateClass(rsxBox,'temp-',rsxState,stateClasses);
syncExclusiveStateClass(warning,'is-',state,warningClasses);
const visual = getConsoleThermalVisual(state);
const nextIconClass = `fas ${visual.icon}`;
if (warningIcon && warningIcon.className !== nextIconClass) warningIcon.className = nextIconClass;
if (warningText) {
let nextWarningText = '';
if (state === 'cool') nextWarningText = `System temperature is cool — CPU ${Math.round(cpuTemp)}°C • RSX ${Math.round(rsxTemp)}°C.`;
else if (state === 'normal') nextWarningText = `System temperature is normal — CPU ${Math.round(cpuTemp)}°C • RSX ${Math.round(rsxTemp)}°C.`;
else if (state === 'high') nextWarningText = `System temperature is high — ${hottestName} is at ${Math.round(hottest)}°C.`;
else nextWarningText = `Critical temperature detected — ${hottestName} is at ${Math.round(hottest)}°C.`;
if (warningText.textContent !== nextWarningText) warningText.textContent = nextWarningText;
}
if (state === 'cool' || state === 'normal') {
if (consoleTemperatureToastState !== 'normal') consoleTemperatureToastState = 'normal';
return;
}
if (isConsoleSystemMonitorVisible()) {
dismissConsoleTemperatureAlertToast();
return;
}
const shouldNotify = consoleTemperatureToastState === 'normal' || (consoleTemperatureToastState === 'high' && state === 'critical');
if (shouldNotify && showConsoleTemperatureAlertToast(cpuTemp,rsxTemp,state)) consoleTemperatureToastState = state;
}
window.updateConsoleTemperatureWarning = updateConsoleTemperatureWarning;

function updateConsoleTempsUI(cpu = 64,rsx = 61) {
const cpuEl = document.getElementById('console-cpu-temp');
const rsxEl = document.getElementById('console-rsx-temp');
const cpuText = `${Math.round(cpu)}°C`;
const rsxText = `${Math.round(rsx)}°C`;
if (cpuEl && cpuEl.textContent !== cpuText) cpuEl.textContent = cpuText;
if (rsxEl && rsxEl.textContent !== rsxText) rsxEl.textContent = rsxText;
updateConsoleTemperatureWarning(cpu,rsx);
}
window.updateConsoleTempsUI = updateConsoleTempsUI;

function getConsoleFanVisual(speed = 35) {
const clean = clampConsoleValue(speed,20,95);
if (clean >= 80) return {color:'#ff4444',glow:'rgba(255,68,68,.34)'};
if (clean >= 65) return {color:'#ff8c1a',glow:'rgba(255,140,26,.30)'};
if (clean >= 50) return {color:'#00d4ff',glow:'rgba(0,212,255,.26)'};
return {color:'#4caf50',glow:'rgba(76,175,80,.24)'};
}

function updateConsoleFanSliderGradient(speed = 35,mode = 'manual') {
const slider = document.getElementById('console-fan-slider');
const label = document.getElementById('console-fan-label');
const wrap = document.getElementById('console-fan-wrap');
const clean = clampConsoleValue(speed,20,95);
const pct = clampConsoleValue(((clean - 20) / 75) * 100,0,100);
const visual = mode === 'syscon' ? {color:'#8b96a8',glow:'rgba(139,150,168,.16)'}:getConsoleFanVisual(clean);
let filledGradient = '#4caf50';
if (pct <= 42) filledGradient = `linear-gradient(90deg, #4caf50 0%, #4caf50 ${pct}%)`;
else if (pct <= 68) filledGradient = `linear-gradient(90deg, #4caf50 0%, #00d4ff ${pct}%)`;
else if (pct <= 84) filledGradient = `linear-gradient(90deg, #4caf50 0%, #00d4ff 42%, #ffcc00 ${pct}%)`;
else filledGradient = `linear-gradient(90deg, #4caf50 0%, #00d4ff 42%, #ffcc00 68%, #ff4444 ${pct}%)`;
if (slider) {
slider.style.setProperty('--fan-label-color',visual.color);
slider.style.background = `${filledGradient} 0 / ${pct}% 100% no-repeat, rgba(255,255,255,.12)`;
}
if (label) {
label.style.color = visual.color;
label.style.textShadow = mode === 'syscon' ? 'none':`0 0 10px ${visual.glow}`;
}
if (wrap) wrap.style.setProperty('--fan-glow',visual.glow);
}


function getConsoleFanTargetTemp(value = null) {
return clampConsoleValue(value ?? loadState(STORAGE_KEY_CONSOLE_FAN_TARGET) ?? 68,50,90);
}

function getConsoleActiveFanMode(fallback = null) {
const stored = fallback || loadState(STORAGE_KEY_CONSOLE_FAN_MODE) || 'dynamic';
return ['dynamic','auto','manual','syscon'].includes(stored) ? stored:'dynamic';
}
function getConsoleSelectedFanMode(fallback = null) {
const active = document.querySelector('#console-fan-dynamic.active, #console-fan-auto.active, #console-fan-syscon.active, #console-fan-manual.active');
if (active && active.id) return active.id.replace('console-fan-','');
return getConsoleActiveFanMode(fallback);
}

let consoleCoolingUiHoldUntil = 0;
let consoleCoolingCommandBusy = false;

function holdConsoleCoolingUi(ms = 6500) {
consoleCoolingUiHoldUntil = Math.max(consoleCoolingUiHoldUntil,Date.now() + Number(ms || 0));
}

function isConsoleCoolingUiHeld() {
return consoleCoolingCommandBusy || Date.now() < consoleCoolingUiHoldUntil;
}

function refreshConsoleCoolingAfterHold(delayMs = 7200) {
setTimeout(async () => {
if (!isPs3CurrentlyConnected() || isConsoleCoolingUiHeld()) return;
try {
const html = await fetchConsoleReadableText('/cpursx.ps3',7000);
updateConsoleDashboardFromWebmanHtml(html,true);
} catch (err) {
console.warn('[Console Dashboard] Cooling refresh after apply failed:',err);
}
},delayMs);
}

function updateConsoleCoolingControlsState(mode = null) {
const cleanMode = getConsoleActiveFanMode(mode);
const slider = document.getElementById('console-fan-slider');
const targetInput = document.getElementById('console-fan-target-temp');
const targetStepper = document.getElementById('console-target-temp-stepper') || targetInput?.parentElement;
const manualEnabled = cleanMode === 'manual';
const targetEnabled = cleanMode === 'dynamic';
if (slider) {
if (slider.disabled !== !manualEnabled) slider.disabled = !manualEnabled;
if (slider.classList.contains('is-disabled') !== !manualEnabled) slider.classList.toggle('is-disabled',!manualEnabled);
const title = manualEnabled ? 'Manual fan speed':'Fan slider is available only in Manual mode';
if (slider.title !== title) slider.title = title;
}
if (targetInput) {
if (targetInput.disabled !== !targetEnabled) targetInput.disabled = !targetEnabled;
const title = targetEnabled ? 'Dynamic target temperature °C':'Target temperature is available only in Dynamic mode';
if (targetInput.title !== title) targetInput.title = title;
}
if (targetStepper) {
if (targetStepper.classList.contains('is-disabled') !== !targetEnabled) targetStepper.classList.toggle('is-disabled',!targetEnabled);
targetStepper.querySelectorAll('button').forEach(btn => {if (btn.disabled !== !targetEnabled) btn.disabled = !targetEnabled;});
}
}

function updateConsoleCoolingModeText(mode,speed,target) {
const label = document.getElementById('console-cooling-main-label');
const subtitle = document.getElementById('console-cooling-subtitle');
const modeEl = document.getElementById('console-cooling-mode');
const titleMap = {
dynamic:['Dynamic',`Target ${Math.round(target)}°C`],
auto:['Auto #2','webMAN automatic profile'],
manual:['Manual',`Fixed fan ${Math.round(speed)}%`],
syscon:['Syscon','Sony firmware control']
};
const [main,sub] = titleMap[mode] || titleMap.dynamic;
if (label && label.textContent !== main) label.textContent = main;
if (subtitle && subtitle.textContent !== sub) subtitle.textContent = sub;
if (modeEl && modeEl.textContent !== main) modeEl.textContent = main;
}

function updateConsoleFanUI(speed = null,mode = null,target = null) {
const savedMode = getConsoleActiveFanMode(mode);
const savedSpeed = clampConsoleValue(speed ?? loadState(STORAGE_KEY_CONSOLE_FAN_SPEED) ?? 35,20,95);
const savedTarget = getConsoleFanTargetTemp(target);
const roundedSpeed = Math.round(savedSpeed);
const roundedTarget = Math.round(savedTarget);
const label = document.getElementById('console-fan-label');
const slider = document.getElementById('console-fan-slider');
const targetInput = document.getElementById('console-fan-target-temp');
const targetLabel = document.getElementById('console-target-temp-label');
const wrap = document.getElementById('console-fan-wrap');
const signature = `${savedMode}|${roundedSpeed}|${roundedTarget}`;
const expectedLabelText = savedMode === 'syscon' ? 'SYS':`${roundedSpeed}%`;
const fanDomMatches = (!label || label.textContent === expectedLabelText)
&& (!slider || String(slider.value) === String(roundedSpeed))
&& (!targetInput || String(targetInput.value) === String(roundedTarget))
&& (!wrap || String(wrap.dataset.mode || '') === savedMode);
if (wrap && wrap.dataset.consoleFanUiSignature === signature && fanDomMatches) return false;
const duration = Math.max(0.28,2.35 - (savedSpeed / 50));
if (label && label.textContent !== expectedLabelText) label.textContent = expectedLabelText;
if (slider && String(slider.value) !== String(roundedSpeed)) slider.value = roundedSpeed;
if (targetInput && String(targetInput.value) !== String(roundedTarget)) targetInput.value = roundedTarget;
const targetText = `${roundedTarget}°C`;
if (targetLabel && targetLabel.textContent !== targetText) targetLabel.textContent = targetText;
if (wrap) {
const durationValue = savedMode === 'syscon' ? '0s':`${duration.toFixed(2)}s`;
if (wrap.style.getPropertyValue('--console-fan-duration') !== durationValue) wrap.style.setProperty('--console-fan-duration',durationValue);
if (wrap.dataset.mode !== savedMode) wrap.dataset.mode = savedMode;
}
updateConsoleFanSliderGradient(roundedSpeed,savedMode);
updateConsoleCoolingModeText(savedMode,roundedSpeed,roundedTarget);
document.querySelectorAll('#console-fan-dynamic, #console-fan-auto, #console-fan-syscon, #console-fan-manual').forEach(btn => {
const shouldBeActive = btn.id === `console-fan-${savedMode}`;
if (btn.classList.contains('active') !== shouldBeActive) btn.classList.toggle('active',shouldBeActive);
});
updateConsoleCoolingControlsState(savedMode);
if (wrap) wrap.dataset.consoleFanUiSignature = signature;
return true;
}

window.previewConsoleFanSpeed = function(speed) {
const finalSpeed = clampConsoleValue(speed ?? 35,20,95);
const currentMode = getConsoleSelectedFanMode('manual');
const target = getConsoleFanTargetTemp(document.getElementById('console-fan-target-temp')?.value || loadState(STORAGE_KEY_CONSOLE_FAN_TARGET) || 68);
holdConsoleCoolingUi(8000);
saveState(STORAGE_KEY_CONSOLE_FAN_SPEED,String(finalSpeed));
if (currentMode === 'manual') saveState(STORAGE_KEY_CONSOLE_FAN_MODE,'manual');
updateConsoleFanUI(finalSpeed,currentMode,target);
};

window.previewConsoleCoolingSettings = function() {
const currentMode = getConsoleSelectedFanMode();
const speed = clampConsoleValue(document.getElementById('console-fan-slider')?.value || loadState(STORAGE_KEY_CONSOLE_FAN_SPEED) || 35,20,95);
const target = getConsoleFanTargetTemp(document.getElementById('console-fan-target-temp')?.value || loadState(STORAGE_KEY_CONSOLE_FAN_TARGET) || 68);
holdConsoleCoolingUi(8000);
if (currentMode === 'dynamic') saveState(STORAGE_KEY_CONSOLE_FAN_TARGET,String(Math.round(target)));
updateConsoleFanUI(speed,currentMode,target);
};

window.adjustConsoleCoolingInput = function(inputId,delta) {
const input = document.getElementById(inputId);
if (!input || input.disabled) return;
const min = Number(input.min || 0);
const max = Number(input.max || 100);
const step = Number(input.step || 1);
const current = clampConsoleValue(input.value || input.defaultValue || min,min,max);
const next = clampConsoleValue(Math.round((current + Number(delta || 0)) / step) * step,min,max);
input.value = next;
if (typeof playUiArrow === 'function') playUiArrow();
previewConsoleCoolingSettings();
};


async function sendConsoleFanModeCommand(cleanMode,finalSpeed,finalTarget) {
if (cleanMode === 'dynamic') {
await sendConsoleDashboardCommand('/cpursx.ps3?dyn');
await sendConsoleDashboardCommand(`/cpursx.ps3?max=${Math.round(finalTarget)}`);
return `Dynamic ${Math.round(finalTarget)}C`;
}
if (cleanMode === 'auto') {
await sendConsoleDashboardCommand('/cpursx.ps3?auto');
return 'Auto #2';
}
if (cleanMode === 'syscon') {
await sendConsoleDashboardCommand('/cpursx.ps3?fan=0');
return 'SYSCON';
}
await sendConsoleDashboardCommand('/cpursx.ps3?man');
await sendConsoleDashboardCommand(`/cpursx.ps3?fan=${Math.round(finalSpeed)}`);
return `Manual ${Math.round(finalSpeed)}%`;
}

window.setConsoleFanMode = function(mode = 'dynamic',speed = null,target = null) {
const cleanMode = ['dynamic','auto','manual','syscon'].includes(mode) ? mode:'dynamic';
const finalSpeed = clampConsoleValue(speed ?? document.getElementById('console-fan-slider')?.value ?? loadState(STORAGE_KEY_CONSOLE_FAN_SPEED) ?? 35,20,95);
const finalTarget = getConsoleFanTargetTemp(target ?? document.getElementById('console-fan-target-temp')?.value ?? loadState(STORAGE_KEY_CONSOLE_FAN_TARGET) ?? 68);

holdConsoleCoolingUi(8000);
saveState(STORAGE_KEY_CONSOLE_FAN_MODE,cleanMode);
saveState(STORAGE_KEY_CONSOLE_FAN_SPEED,String(finalSpeed));
saveState(STORAGE_KEY_CONSOLE_FAN_TARGET,String(finalTarget));
if (typeof markProfileSettingsChanged === 'function') markProfileSettingsChanged();
updateConsoleFanUI(finalSpeed,cleanMode,finalTarget);
if (typeof syncRuntimePluginPreferencesToServer === 'function') syncRuntimePluginPreferencesToServer();
if (typeof playUiSwitchOn === 'function') playUiSwitchOn();
};


function showConsoleActionToast(title,description,sound = true) {
if (typeof showToastNotification === 'function') showToastNotification(title,description);
else if (typeof showNotification === 'function') showNotification(description,'info');
if (sound && typeof playUiSuccess === 'function') playUiSuccess();
}

function flashConsoleApplyButton(btnElement,successText = 'Sent') {
const btn = btnElement || (typeof event !== 'undefined' ? event?.currentTarget:null);
if (!btn || !btn.classList) return;
const original = btn.innerHTML;
btn.classList.add('is-sent-feedback');
btn.innerHTML = `<i class="fas fa-check"></i> ${successText}`;
clearTimeout(btn._consoleApplyTimer);
btn._consoleApplyTimer = setTimeout(() => {
btn.classList.remove('is-sent-feedback');
btn.innerHTML = original;
},1400);
}

window.applyConsoleCoolingSettings = async function(btnElement = null) {
const mode = getConsoleSelectedFanMode();
const speed = clampConsoleValue(document.getElementById('console-fan-slider')?.value || loadState(STORAGE_KEY_CONSOLE_FAN_SPEED) || 35,20,95);
const target = getConsoleFanTargetTemp(document.getElementById('console-fan-target-temp')?.value || loadState(STORAGE_KEY_CONSOLE_FAN_TARGET) || 68);

holdConsoleCoolingUi(12000);
saveState(STORAGE_KEY_CONSOLE_FAN_MODE,mode);
saveState(STORAGE_KEY_CONSOLE_FAN_SPEED,String(speed));
saveState(STORAGE_KEY_CONSOLE_FAN_TARGET,String(target));
if (typeof markProfileSettingsChanged === 'function') markProfileSettingsChanged();
updateConsoleFanUI(speed,mode,target);
if (typeof syncRuntimePluginPreferencesToServer === 'function') syncRuntimePluginPreferencesToServer();
if (typeof playUiSwitchOn === 'function') playUiSwitchOn();

consoleCoolingCommandBusy = true;
try {
const sentLabel = await sendConsoleFanModeCommand(mode,speed,target);
await sendConsoleDashboardCommand(`/popup.ps3?Fan%20${encodeURIComponent(sentLabel).replace(/%20/g,'%20')}&icon=0&snd=8`,5000);
showConsoleActionToast('Fan Control',`Applied ${sentLabel} on PS3™.`);
flashConsoleApplyButton(btnElement,'Sent');
} catch (err) {
console.warn('[Console Dashboard] Fan apply command failed:',err);
if (typeof playUiError === 'function') playUiError();
} finally {
consoleCoolingCommandBusy = false;
holdConsoleCoolingUi(6500);
refreshConsoleCoolingAfterHold(7200);
}
};


function getConsolePerformancePreset(mode = null) {
let cleanMode = mode || consolePerformanceSelectedMode || 'balanced';
if (cleanMode === 'power') cleanMode = 'default';
if (cleanMode === 'custom') {
const rsx = clampConsoleValue(loadState(STORAGE_KEY_PERFORMANCE_RSX) || 500,300,1200);
const vram = clampConsoleValue(loadState(STORAGE_KEY_PERFORMANCE_VRAM) || 650,300,1200);
return {label:'Custom',subtitle:'User defined clocks',rsx,vram,popup:'Custom%20Performance',mode:'custom'};
}
const preset = CONSOLE_PERFORMANCE_PRESETS[cleanMode] || CONSOLE_PERFORMANCE_PRESETS.balanced;
return {...preset,mode:cleanMode};
}


function hexToConsoleRgb(hex) {
const clean = String(hex || '#ffffff').replace('#','').trim();
const full = clean.length === 3 ? clean.split('').map(ch => ch + ch).join(''):clean.padEnd(6,'f').slice(0,6);
return {r:parseInt(full.slice(0,2),16),g:parseInt(full.slice(2,4),16),b:parseInt(full.slice(4,6),16)};
}

function consoleRgbToHex(rgb) {
const toHex = value => clampConsoleValue(Math.round(value),0,255).toString(16).padStart(2,'0');
return `#${toHex(rgb.r)}${toHex(rgb.g)}${toHex(rgb.b)}`;
}

function lerpConsoleColor(colorA,colorB,amount = 0) {
const a = hexToConsoleRgb(colorA);
const b = hexToConsoleRgb(colorB);
const t = clampConsoleValue(amount,0,1);
return consoleRgbToHex({
r:a.r + ((b.r - a.r) * t),
g:a.g + ((b.g - a.g) * t),
b:a.b + ((b.b - a.b) * t)
});
}

function rgbaFromConsoleHex(hex,alpha = .3) {
const rgb = hexToConsoleRgb(hex);
return `rgba(${rgb.r},${rgb.g},${rgb.b},${clampConsoleValue(alpha,0,1)})`;
}

function getConsoleColorFromStops(value,stops) {
const cleanValue = clampConsoleValue(value,0,1);
for (let i = 1;i < stops.length;i++) {
const prev = stops[i - 1];
const next = stops[i];
if (cleanValue <= next.at) {
const local = (cleanValue - prev.at) / Math.max(.0001,next.at - prev.at);
return lerpConsoleColor(prev.color,next.color,local);
}
}
return stops[stops.length - 1].color;
}

function buildConsoleGradientStopList(fillPct,stops) {
const fill = clampConsoleValue(fillPct,0,100);
const activeStops = stops
.map(stop => ({pos:clampConsoleValue(stop.at * 100,0,100),color:stop.color}))
.filter(stop => stop.pos <= fill);
if (!activeStops.length || activeStops[0].pos > 0) activeStops.unshift({pos:0,color:stops[0].color});
const edgeColor = getConsoleColorFromStops(fill / 100,stops);
if (activeStops[activeStops.length - 1].pos < fill) activeStops.push({pos:fill,color:edgeColor});
return {edgeColor,css:activeStops.map(stop => `${stop.color} ${stop.pos.toFixed(1)}%`).join(', ')};
}

const CONSOLE_PERFORMANCE_COLOR_STOPS = [
{at:0.00,color:'#4caf50'},// stock / safe start
{at:0.32,color:'#00d4ff'},// current green-to-blue behavior
{at:0.58,color:'#2d7dff'},// stronger blue while the ring is still safe
{at:0.72,color:'#ffcc00'},// high clocks start warning
{at:0.86,color:'#ff8c1a'},// near limit
{at:1.00,color:'#ff3434'} // limit / danger edge
];

function getConsolePerformanceIntensity(preset) {
const rsx = Number(preset.rsx) || 500;
const vram = Number(preset.vram) || 650;
const rsxScore = clampConsoleValue((rsx - 500) / 500,0,1);
const vramScore = clampConsoleValue((vram - 650) / 400,0,1);
const linearScore = (rsxScore * 0.58) + (vramScore * 0.42);
return clampConsoleValue(Math.pow(linearScore,0.88),0,1);
}

function getConsolePerformanceFill(score) {
const cleanScore = clampConsoleValue(score,0,1);
return clampConsoleValue(Math.round(8 + (cleanScore * 92)),8,100);
}

function updateConsolePerformanceRing(ring,preset) {
if (!ring || !preset) return false;
const signature = `${Math.round(Number(preset.rsx) || 0)}|${Math.round(Number(preset.vram) || 0)}`;
if (ring.dataset.consolePerformanceRingSignature === signature) return false;
const score = getConsolePerformanceIntensity(preset);
const fill = getConsolePerformanceFill(score);
const track = 'rgba(255,255,255,.12)';
const gradientStops = buildConsoleGradientStopList(fill,CONSOLE_PERFORMANCE_COLOR_STOPS);
const glow = rgbaFromConsoleHex(gradientStops.edgeColor,.24 + (score * .26));
const gradient = `conic-gradient(from -90deg, ${gradientStops.css}, ${track} ${fill}%, ${track} 100%)`;
ring.style.setProperty('--perf-fill',`${fill}%`);
ring.style.setProperty('--perf-edge-color',gradientStops.edgeColor);
ring.style.setProperty('--perf-glow-color',glow);
ring.style.setProperty('--perf-gradient',gradient);
ring.style.setProperty('background',gradient,'important');
ring.style.boxShadow = `inset 0 0 18px rgba(0,0,0,.35), 0 0 ${Math.round(20 + (score * 16))}px ${glow}`;
ring.title = `${fill}% clock load • RSX ${Math.round(preset.rsx)} / VRAM ${Math.round(preset.vram)} MHz`;
const icon = ring.querySelector('i');
if (icon) icon.style.filter = `drop-shadow(0 0 9px ${glow})`;
ring.dataset.consolePerformanceRingSignature = signature;
return true;
}

function hydrateConsoleCustomPerformanceInputs() {
const rsxInput = document.getElementById('console-custom-rsx');
const vramInput = document.getElementById('console-custom-vram');
const nextRsx = String(clampConsoleValue(loadState(STORAGE_KEY_PERFORMANCE_RSX) || 500,300,1200));
const nextVram = String(clampConsoleValue(loadState(STORAGE_KEY_PERFORMANCE_VRAM) || 650,300,1200));
if (rsxInput && document.activeElement !== rsxInput && String(rsxInput.value) !== nextRsx) rsxInput.value = nextRsx;
if (vramInput && document.activeElement !== vramInput && String(vramInput.value) !== nextVram) vramInput.value = nextVram;
}

function getConsolePerformanceModeFromClocks(clocks) {
if (!clocks) return 'custom';
for (const mode of ['default','balanced','boost']) {
const preset = CONSOLE_PERFORMANCE_PRESETS[mode];
if (Math.round(clocks.rsx) === Math.round(preset.rsx) && Math.round(clocks.vram) === Math.round(preset.vram)) return mode;
}
return 'custom';
}

function renderConsolePerformanceLive(clocks,statusText = 'Live') {
if (!clocks) return false;
const nextClocks = {rsx:Math.round(clocks.rsx),vram:Math.round(clocks.vram)};
consolePerformanceLiveClocks = nextClocks;
const mode = getConsolePerformanceModeFromClocks(nextClocks);
const base = mode === 'custom' ? {label:'Custom',subtitle:'Live PS3™ clocks',popup:'Custom%20Performance',mode:'custom'}:{...CONSOLE_PERFORMANCE_PRESETS[mode],mode};
const livePreset = {...base,...nextClocks};
const label = document.getElementById('console-performance-mode-label');
const subtitle = document.getElementById('console-performance-subtitle');
const rsx = document.getElementById('console-rsx-clock');
const vram = document.getElementById('console-vram-clock');
const status = document.getElementById('console-performance-status');
const ring = document.getElementById('console-performance-ring');
const subtitleText = mode === 'custom' ? 'Live PS3™ clocks':livePreset.subtitle;
const rsxText = `${livePreset.rsx} MHz`;
const vramText = `${livePreset.vram} MHz`;
const expectedRingSignature = `${Math.round(Number(livePreset.rsx) || 0)}|${Math.round(Number(livePreset.vram) || 0)}`;
const activePerformanceButton = document.querySelector('.console-performance-actions .console-performance-btn.active');
const expectedPerformanceButton = document.getElementById(`perf-mode-${mode}`);
const visibleStateCurrent = (!label || label.textContent === livePreset.label)
&& (!subtitle || subtitle.textContent === subtitleText)
&& (!rsx || rsx.textContent === rsxText)
&& (!vram || vram.textContent === vramText)
&& (!status || status.textContent === statusText)
&& (!ring || ring.dataset.consolePerformanceRingSignature === expectedRingSignature)
&& (!expectedPerformanceButton || activePerformanceButton === expectedPerformanceButton);
if (visibleStateCurrent) {
if (mode === 'custom') hydrateConsoleCustomPerformanceInputs();
return false;
}
if (label && label.textContent !== livePreset.label) label.textContent = livePreset.label;
if (subtitle && subtitle.textContent !== subtitleText) subtitle.textContent = subtitleText;
if (rsx && rsx.textContent !== rsxText) rsx.textContent = rsxText;
if (vram && vram.textContent !== vramText) vram.textContent = vramText;
if (status && status.textContent !== statusText) status.textContent = statusText;
document.querySelectorAll('.console-performance-actions .console-performance-btn').forEach(btn => {
const shouldBeActive = btn.id === `perf-mode-${mode}`;
if (btn.classList.contains('active') !== shouldBeActive) btn.classList.toggle('active',shouldBeActive);
});
if (ring) updateConsolePerformanceRing(ring,livePreset);
hydrateConsoleCustomPerformanceInputs();
return true;
}

function updateConsolePerformanceUI(mode = null) {
const currentMode = mode || consolePerformanceSelectedMode || 'balanced';
consolePerformanceSelectedMode = currentMode === 'power' ? 'default':currentMode;
const preset = getConsolePerformancePreset(consolePerformanceSelectedMode);
const label = document.getElementById('console-performance-mode-label');
const subtitle = document.getElementById('console-performance-subtitle');
const rsx = document.getElementById('console-rsx-clock');
const vram = document.getElementById('console-vram-clock');
const ring = document.getElementById('console-performance-ring');
if (label) label.textContent = preset.label;
if (subtitle) subtitle.textContent = preset.subtitle;
if (rsx) rsx.textContent = `${preset.rsx} MHz`;
if (vram) vram.textContent = `${preset.vram} MHz`;
document.querySelectorAll('.console-performance-actions .console-performance-btn').forEach(btn => btn.classList.remove('active'));
const activeBtn = document.getElementById(`perf-mode-${preset.mode}`);
if (activeBtn) activeBtn.classList.add('active');
if (ring) updateConsolePerformanceRing(ring,preset);
if (preset.mode === 'custom') hydrateConsoleCustomPerformanceInputs();
}


function parseConsolePerformanceClocksFromText(raw) {
const text = String(raw || '')
.replace(/<[^>]+>/g,' ')
.replace(/&(?:bull|middot|nbsp);/gi,' ')
.replace(/\s+/g,' ');
const gpuMatch = text.match(/\bGPU\s*[:=]?\s*(\d{3,4})\s*MHz\b/i);
const vramMatch = text.match(/\bVRAM\s*[:=]?\s*(\d{3,4})\s*MHz\b/i);
if (!gpuMatch || !vramMatch) return null;
const rsx = Number(gpuMatch[1]);
const vram = Number(vramMatch[1]);
if (!Number.isFinite(rsx) || !Number.isFinite(vram)) return null;
return {rsx:clampConsoleValue(rsx,300,1200),vram:clampConsoleValue(vram,300,1200)};
}


async function sendConsolePerformanceClocks(preset) {
if (consolePerformanceHenUnsupported) return false;
const status = document.getElementById('console-performance-status');
if (status) {
clearTimeout(status._consolePerformanceStatusTimer);
status.textContent = 'Queued';
}
await sendConsoleDashboardCommand(`/gpuclock.ps3?${Math.round(preset.rsx)}|${Math.round(preset.vram)}`);
if (status) {
status.textContent = 'Sent';
clearTimeout(status._consolePerformanceStatusTimer);
status._consolePerformanceStatusTimer = setTimeout(() => {
if (status.textContent !== 'Sent') return;
const isLive = (typeof isPs3CurrentlyConnected === 'function') && isPs3CurrentlyConnected();
status.textContent = isLive ? 'Live':'Saved';
},1400);
}
}

window.setConsolePerformanceMode = function(mode = 'balanced') {
if (consolePerformanceHenUnsupported) return;
consolePerformanceSelectedMode = mode === 'power' ? 'default':mode;
const rsxInput = document.getElementById('console-custom-rsx');
const vramInput = document.getElementById('console-custom-vram');
if (consolePerformanceSelectedMode === 'custom') {
hydrateConsoleCustomPerformanceInputs();
} else {
const preset = getConsolePerformancePreset(consolePerformanceSelectedMode);
if (rsxInput) rsxInput.value = Math.round(preset.rsx);
if (vramInput) vramInput.value = Math.round(preset.vram);
}
updateConsolePerformanceUI(consolePerformanceSelectedMode);
const status = document.getElementById('console-performance-status');
if (status) status.textContent = 'Pending';
if (typeof playUiArrow === 'function') playUiArrow();
};


window.previewConsoleCustomPerformance = function() {
if (consolePerformanceHenUnsupported) return;
const rsxInput = document.getElementById('console-custom-rsx');
const vramInput = document.getElementById('console-custom-vram');
const rsx = clampConsoleValue(rsxInput?.value || 500,300,1200);
const vram = clampConsoleValue(vramInput?.value || 650,300,1200);
const status = document.getElementById('console-performance-status');
const rsxLabel = document.getElementById('console-rsx-clock');
const vramLabel = document.getElementById('console-vram-clock');
const ring = document.getElementById('console-performance-ring');
const modeLabel = document.getElementById('console-performance-mode-label');
const subtitle = document.getElementById('console-performance-subtitle');
if (status) status.textContent = 'Pending';
if (rsxLabel) rsxLabel.textContent = `${Math.round(rsx)} MHz`;
if (vramLabel) vramLabel.textContent = `${Math.round(vram)} MHz`;
if (modeLabel) modeLabel.textContent = 'Custom';
if (subtitle) subtitle.textContent = 'User defined clocks';
document.querySelectorAll('.console-performance-actions .console-performance-btn').forEach(btn => btn.classList.remove('active'));
document.getElementById('perf-mode-custom')?.classList.add('active');
consolePerformanceSelectedMode = 'custom';
if (ring) {
updateConsolePerformanceRing(ring,{rsx,vram,mode:'custom'});
ring.classList.add('is-live-preview');
clearTimeout(ring._previewPulseTimer);
ring._previewPulseTimer = setTimeout(() => ring.classList.remove('is-live-preview'),240);
}
const applyBtn = document.querySelector('.console-custom-clock-grid .console-custom-apply');
if (applyBtn) applyBtn.title = `Apply ${Math.round(rsx)}/${Math.round(vram)} MHz`;
};

window.adjustConsoleClockInput = function(inputId,delta) {
if (consolePerformanceHenUnsupported) return;
const input = document.getElementById(inputId);
if (!input) return;
const min = Number(input.min || 300);
const max = Number(input.max || 1200);
const step = Number(input.step || 25);
const current = clampConsoleValue(input.value || input.defaultValue || min,min,max);
const next = clampConsoleValue(Math.round((current + Number(delta || 0)) / step) * step,min,max);
input.value = next;
if (typeof playUiArrow === 'function') playUiArrow();
previewConsoleCustomPerformance();
};

window.applyConsolePerformanceSettings = async function(btnElement = null) {
if (consolePerformanceHenUnsupported) return;
const rsxInput = document.getElementById('console-custom-rsx');
const vramInput = document.getElementById('console-custom-vram');
const rsx = clampConsoleValue(rsxInput?.value || loadState(STORAGE_KEY_PERFORMANCE_RSX) || 500,300,1200);
const vram = clampConsoleValue(vramInput?.value || loadState(STORAGE_KEY_PERFORMANCE_VRAM) || 650,300,1200);
const preset = {label:'Custom',subtitle:'User defined clocks',rsx,vram,mode:'custom'};

const appliedMode = consolePerformanceSelectedMode || 'custom';
if (appliedMode === 'custom') {
saveState(STORAGE_KEY_PERFORMANCE_RSX,String(rsx));
saveState(STORAGE_KEY_PERFORMANCE_VRAM,String(vram));
if (typeof markProfileSettingsChanged === 'function') markProfileSettingsChanged();
if (typeof syncRuntimePluginPreferencesToServer === 'function') syncRuntimePluginPreferencesToServer();
}
updateConsolePerformanceUI(appliedMode);
if (typeof playUiSwitchOn === 'function') playUiSwitchOn();

try {
await sendConsolePerformanceClocks(preset);
const sentLabel = appliedMode === 'custom' ? 'Custom':getConsolePerformancePreset(appliedMode).label;
showConsoleActionToast('Performance',`${sentLabel} ${Math.round(rsx)}/${Math.round(vram)} MHz sent to PS3™.`);
flashConsoleApplyButton(btnElement,'Sent');
} catch (err) {
console.warn('[Console Dashboard] Performance command failed:',err);
const status = document.getElementById('console-performance-status');
if (status) status.textContent = 'Error';
if (typeof playUiError === 'function') playUiError();
}
};


const STORAGE_KEY_CONSOLE_SYSCALLS_DISABLED = 'psn_console_syscalls_disabled';

function readConsoleSyscallsDisabled() {
try {
const value = (typeof loadState === 'function') ? loadState(STORAGE_KEY_CONSOLE_SYSCALLS_DISABLED):localStorage.getItem(STORAGE_KEY_CONSOLE_SYSCALLS_DISABLED);
return value === '1';
} catch (err) {
return false;
}
}

function writeConsoleSyscallsDisabled(disabled) {
try {
if (typeof saveState === 'function') saveState(STORAGE_KEY_CONSOLE_SYSCALLS_DISABLED,disabled ? '1':'0');
else safeLocalStorageSet(STORAGE_KEY_CONSOLE_SYSCALLS_DISABLED,disabled ? '1':'0');
} catch (err) {}
updateConsoleSyscallsToggleButton();
}

function getConsoleSyscallsToggleAction() {
return readConsoleSyscallsDisabled() ? 'enableSyscalls':'disableSyscalls';
}

function updateConsoleSyscallsToggleButton() {
const btn = document.getElementById('console-syscalls-toggle-btn');
if (!btn) return;
const disabled = readConsoleSyscallsDisabled();
const label = disabled ? 'Enable Syscalls':'Disable Syscalls';
btn.title = label;
btn.setAttribute('aria-label',label);
btn.classList.toggle('syscalls-disabled',disabled);
btn.innerHTML = disabled ? '<i class="fas fa-toggle-on"></i>':'<i class="fas fa-user-shield"></i>';
}
window.updateConsoleSyscallsToggleButton = updateConsoleSyscallsToggleButton;
setTimeout(updateConsoleSyscallsToggleButton,0);


function ensureConsoleWebmanModal() {
let modal = document.getElementById('console-webman-modal');
if (modal) return modal;
const wrapper = document.createElement('div');
wrapper.id = 'console-webman-modal';
wrapper.className = 'console-webman-modal';
wrapper.innerHTML = `
			<div class="console-webman-modal-panel">
				<div class="console-webman-modal-head">
					<div class="console-webman-modal-title"><i class="fas fa-sliders"></i><span>webMAN MOD Setup</span></div>
					<button class="sys-modal-close console-webman-modal-close" onmouseenter="if(typeof playUiHover === 'function') playUiHover()" onclick="closeConsoleWebmanModal()" aria-label="Close webMAN Setup"><i class="fas fa-times"></i></button>
				</div>
				<div id="console-webman-modal-body" class="console-webman-modal-body"></div>
			</div>`;
document.body.appendChild(wrapper);
return wrapper;
}

window.openConsoleWebmanSetupModal = function(path = '/setup.ps3') {
const ip = getCurrentPs3Ip();
const modal = ensureConsoleWebmanModal();
const body = document.getElementById('console-webman-modal-body');
const cleanPath = String(path || '/setup.ps3').startsWith('/') ? String(path || '/setup.ps3'):`/${path}`;
if (body) {
body.innerHTML = '';
const iframe = document.createElement('iframe');
iframe.id = 'console-webman-modal-iframe';
iframe.className = 'console-webman-modal-iframe';
iframe.setAttribute('frameborder','0');
iframe.setAttribute('scrolling','auto');
iframe.style.background = '#303030';
iframe.style.backgroundColor = '#303030';
iframe.src = `http://${ip}${cleanPath}`;
body.appendChild(iframe);
}
modal.classList.add('show');
if (typeof playUiClick === 'function') playUiClick();
return true;
};

window.closeConsoleWebmanModal = function() {
const modal = document.getElementById('console-webman-modal');
const body = document.getElementById('console-webman-modal-body');
if (modal) modal.classList.remove('show');
if (body) body.innerHTML = '';
if (typeof playUiBack === 'function') playUiBack();
};

window.sendConsoleQuickAction = async function(action) {
if (action === 'toggleSyscalls') action = getConsoleSyscallsToggleAction();
const ip = getCurrentPs3Ip();

const actions = {
refresh:{path:'/refresh.ps3',label:'Refresh command sent',confirm:null,toast:['System Monitor','Refresh command sent to PS3™.']},
setup:{modal:'/setup.ps3',label:'',confirm:null},
disableSyscalls:{path:'/xmb.ps3$disable_syscalls',label:'Disable syscalls command sent',confirm:'Disable CFW syscalls on the PS3™?',popup:'CFW%20syscalls%20disabled',toast:['Syscalls Disabled','Disable syscalls command sent to PS3™.'],syscallsDisabled:true},
enableSyscalls:{path:'/syscall.ps3mapi?sce=1',label:'Enable syscalls command sent',confirm:'Re-enable CFW syscalls on the PS3™ if webMAN allows it?',popup:'CFW%20syscalls%20enabled',toast:['Syscalls Enabled','Enable syscalls command sent to PS3™.'],syscallsDisabled:false},
clearHistory:{path:'/delete.ps3?history',label:'History cleanup command sent',confirm:'Clear webMAN history files on the PS3™?',popup:'History%20cleared',toast:['History Cleared','webMAN history cleanup command sent to PS3™.']},
restart:{path:'/restart.ps3',label:'Restart command sent',confirm:'Restart the PS3™ now?',toast:['System Monitor','Restart command sent to PS3™.']},
shutdown:{path:'/shutdown.ps3',label:'Shutdown command sent',confirm:'Turn off the PS3™?',toast:['System Monitor','Shutdown command sent to PS3™.']},
};
const cfg = actions[action];
if (!cfg) return;
if (cfg.confirm && !confirm(cfg.confirm)) {
if (typeof playUiBack === 'function') playUiBack();
return;
}
try {
if (cfg.modal) {
openConsoleWebmanSetupModal(cfg.modal);
} else if (cfg.open) {
window.open(`http://${ip}${cfg.open}`,'_blank');
} else {
await sendConsoleDashboardCommand(cfg.path,15000);
if (cfg.popup) {
setTimeout(() => sendConsoleDashboardCommand(`/popup.ps3?${cfg.popup}&icon=0&snd=8`,5000).catch(() => {}),350);
}
}
if (typeof cfg.syscallsDisabled === 'boolean') writeConsoleSyscallsDisabled(cfg.syscallsDisabled);
if (typeof playUiSuccess === 'function') playUiSuccess();
if (cfg.toast && typeof showToastNotification === 'function') showToastNotification(cfg.toast[0],cfg.toast[1]);
if (action === 'shutdown' || action === 'restart') {
setTimeout(() => {
ps3ConnectionMisses = (typeof PS3_OFFLINE_MISSES_REQUIRED !== 'undefined') ? PS3_OFFLINE_MISSES_REQUIRED:3;
_lastConnectionState = false;
window.myCurrentPS3Status = null;
window.psnRefreshChatPlaying?.();
const globalIcon = document.getElementById('global-status-icon');
if (globalIcon) {
globalIcon.className = "fas fa-circle status-dot-base status-dot-disconnected";
globalIcon.style.color = "#ff4444";
}
if (typeof onConnectionChanged === 'function') onConnectionChanged(false);
else if (typeof updateConsoleDashboardUI === 'function') updateConsoleDashboardUI();
},1800);
}
} catch (err) {
console.warn('[Console Dashboard] Quick action failed:',err);
if (typeof playUiError === 'function') playUiError();
}
};


const CONSOLE_VSH_PLUGIN_SLOTS = [0,1,2,3,4,5,6];

function escapeConsoleHtml(value) {
return String(value ?? '').replace(/[&<>"']/g,ch => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[ch]));
}

function setConsoleTaskStatus(text,color = null,icon = 'fa-circle-info') {
const status = document.getElementById('console-task-status');
if (!status) return;
status.innerHTML = `<i class="fas ${icon}"></i><span>${escapeConsoleHtml(text)}</span>`;
status.style.color = color || 'var(--text-muted)';
}

function setConsoleTaskPill(text,live = false) {
const pill = document.getElementById('console-task-pill');
if (!pill) return;
pill.textContent = text;
pill.classList.toggle('connected',!!live);
pill.classList.toggle('preview',!live && text.toLowerCase().includes('preview'));
}


function parseConsolePluginInfo(raw,slot) {
let payload = raw;
try {payload = JSON.parse(raw);} catch (_) {}
const flat = typeof payload === 'string' ? payload:JSON.stringify(payload);
const pathMatch = flat.match(/\/dev_[^\"'<>\s,;]+?\.sprx/ig);
const path = pathMatch ? pathMatch[pathMatch.length - 1].replace(/\\/g,'/'):'';
const lower = flat.toLowerCase();
const inactive = !path || lower.includes('empty') || lower.includes('not loaded') || lower.includes('unused') || lower.includes('null');
const name = path ? path.split('/').pop().replace(/\.sprx$/i,''):`Empty slot ${slot}`;
return {slot,name,path,active:!inactive,raw:flat};
}


function parseConsolePluginListFromWebmanHtml(html) {
const source = String(html || '');
const slotRows = new Map();
const sectionMatch = source.match(/<b>\s*VSH Plugins\s*<\/b>[\s\S]*?(?=<b>\s*Kernel Plugins\s*<\/b>|<b>\s*Set IDPS|$)/i);
const section = sectionMatch ? sectionMatch[0]:source;
section.split(/<tr\b/i).forEach(part => {
const row = '<tr' + part;
const slotMatch = row.match(/<td\b[^>]*>\s*([0-6])\s*(?=<td\b|<\/td>|$)/i);
if (!slotMatch) return;
const slot = Number(slotMatch[1]);
const nameMatch = row.match(/<td\b[^>]*>\s*[0-6]\s*<td\b[^>]*>\s*([^<]+)/i);
let name = (nameMatch ? nameMatch[1]:'').replace(/&nbsp;/gi,' ').replace(/\s+/g,' ').trim();
const loadHrefMatch = row.match(/href=["']\/loadprx\.ps3([^"']+?\.sprx)["']/i);
const anyPathMatch = row.match(/\/dev_[^"'<>\s,;]+?\.sprx/ig);
let path = loadHrefMatch ? loadHrefMatch[1]:(anyPathMatch ? anyPathMatch[anyPathMatch.length - 1]:'');
path = String(path || '').replace(/^\/loadprx\.ps3/i,'').replace(/\/+/g,'/');
const isReserved = /Reserved/i.test(row);
const isNull = !name || /^NULL$/i.test(name);
const active = !!path && !isNull;
if (!name || isNull) name = active ? path.split('/').pop().replace(/\.sprx$/i,''):(isReserved ? `Reserved slot ${slot}`:`Empty slot ${slot}`);
slotRows.set(slot,{
slot,
name,
path:active ? path:'Available VSH plugin slot',
active,
raw:row.replace(/<[^>]+>/g,' ').replace(/\s+/g,' ').trim()
});
});

if (slotRows.size) {
return CONSOLE_VSH_PLUGIN_SLOTS.map(slot => slotRows.get(slot) || {slot,name:`Empty slot ${slot}`,path:'Available VSH plugin slot',active:false});
}

const doc = new DOMParser().parseFromString(source,'text/html');
const found = new Map();
Array.from(doc.querySelectorAll('tr')).forEach(row => {
const rowHtml = row.innerHTML || '';
if (!/vshplugin\.ps3mapi|loadprx\.ps3|unload_slot|load_slot/i.test(rowHtml)) return;
const rowText = (row.textContent || '').replace(/\s+/g,' ').trim();
const slotMatch = rowText.match(/^([0-6])\b/);
if (!slotMatch) return;
const slot = Number(slotMatch[1]);
const hrefs = Array.from(row.querySelectorAll('a')).map(a => `${a.getAttribute('href') || ''} ${a.textContent || ''}`).join(' ');
const pathMatch = `${hrefs} ${rowHtml}`.match(/\/dev_[^"'<>\s,;]+?\.sprx/ig);
const path = pathMatch ? pathMatch[pathMatch.length - 1].replace(/^\/loadprx\.ps3/i,'').replace(/\/+/g,'/'):'';
let name = rowText.replace(/^\d\s+/,'').split(/\s+\/dev_|\s+Load\b|\s+Unload\b|\s+Reserved\b/i)[0].trim();
if (!name || /^NULL$/i.test(name)) name = path ? path.split('/').pop().replace(/\.sprx$/i,''):`Empty slot ${slot}`;
const active = !!path && !/^NULL$/i.test(rowText.replace(/^\d\s+/,'').split(/\s+\/dev_|\s+Load\b|\s+Unload\b|\s+Reserved\b/i)[0].trim());
found.set(slot,{slot,name,path:path || 'Available VSH plugin slot',active,raw:rowText});
});
if (!found.size) return [];
return CONSOLE_VSH_PLUGIN_SLOTS.map(slot => found.get(slot) || {slot,name:`Empty slot ${slot}`,path:'Available VSH plugin slot',active:false});
}

function renderConsolePluginList(plugins = [],preview = false) {
const list = document.getElementById('console-plugin-list');
if (!list) return false;
const normalizedPlugins = Array.isArray(plugins) ? plugins:[];
const signatureData = normalizedPlugins.map(plugin => [Number(plugin && plugin.slot) || 0,String(plugin && plugin.name || ''),String(plugin && plugin.path || ''),plugin && plugin.active === true ? 1:0]);
const signature = typeof window.getLiveRenderSignature === 'function' ? window.getLiveRenderSignature([preview ? 1:0,signatureData]):JSON.stringify([preview ? 1:0,signatureData]);
const expectedRows = Math.max(1,normalizedPlugins.length);
if (list.dataset.consolePluginListSignature === signature && list.querySelectorAll(':scope > .console-plugin-row').length === expectedRows) return false;
if (!normalizedPlugins.length) {
list.innerHTML = `<div class="console-plugin-row"><div class="console-plugin-slot"><i class="fas fa-plug-circle-xmark"></i></div><div class="console-plugin-name">No plugin data</div><div class="console-plugin-path">Check webMAN MOD / PS3MAPI plugin access.</div><button class="console-plugin-kill" disabled>Kill</button></div>`;
list.dataset.consolePluginListSignature = signature;
return true;
}
list.innerHTML = normalizedPlugins.map(plugin => `
			<div class="console-plugin-row ${plugin.active ? 'active':''}">
				<div class="console-plugin-slot">${plugin.active ? escapeConsoleHtml(plugin.slot):'<i class="fas fa-minus"></i>'}</div>
				<div class="console-plugin-name console-plugin-runtime-name" data-no-translate="true" translate="no">${escapeConsoleHtml(plugin.name)}</div>
				<div class="console-plugin-path ${plugin.path ? 'console-plugin-runtime-path':''}" ${plugin.path ? 'data-no-translate="true" translate="no"':''}>${escapeConsoleHtml(plugin.path || 'Available VSH plugin slot')}</div>
				<button class="console-plugin-kill" ${plugin.active && !preview ? '':'disabled'} onclick="unloadConsolePluginSlot(${Number(plugin.slot)})">Kill</button>
			</div>
		`).join('');
list.dataset.consolePluginListSignature = signature;
return true;
}


async function fetchConsoleReadableText(path,timeoutMs = 12000,ipOverride = '') {
const ip = String(ipOverride || getCurrentPs3Ip() || '').trim();
if (!ip) throw new Error('PS3 IP is empty.');
const cleanPath = String(path || '/').startsWith('/') ? String(path || '/'):`/${path}`;
const controller = (typeof AbortController !== 'undefined') ? new AbortController():null;
let timeout = null;
if (controller) timeout = setTimeout(() => controller.abort(),timeoutMs);
try {
const isWebmanFileManagerPath = cleanPath === '/' || /^\/dev_(?:hdd|usb|flash|blind|bdvd|ms|sd|cf)\d*/i.test(cleanPath);
const canCacheBust = !isWebmanFileManagerPath && !/\.(?:ps3|ps3mapi|html)(?:[/?#]|$)/i.test(cleanPath);
const separator = cleanPath.includes('?') ? '&':'?';
const url = `http://${ip}${cleanPath}${canCacheBust ? `${separator}_=${Date.now()}`:''}`;
const res = await fetch(url,{cache:'no-store',signal:controller ? controller.signal:undefined});
return await res.text();
} finally {
if (timeout) clearTimeout(timeout);
}
}

async function sendConsoleDashboardCommand(commandPath,timeoutMs = 15000) {
const ip = getCurrentPs3Ip();
if (!ip) throw new Error('PS3 IP is empty.');
const cleanPath = String(commandPath || '').startsWith('/') ? String(commandPath || ''):`/${commandPath || ''}`;
if (typeof companionWebmanCommand === 'function') {
const ok = await companionWebmanCommand(ip,cleanPath,timeoutMs);
if (!ok) throw new Error(`webMAN command failed: ${cleanPath}`);
return true;
}
const controller = (typeof AbortController !== 'undefined') ? new AbortController():null;
let timeout = null;
if (controller && timeoutMs > 0) timeout = setTimeout(() => controller.abort(),timeoutMs);
try {
await fetch(`http://${ip}${cleanPath}`,{mode:'no-cors',cache:'no-store',signal:controller ? controller.signal:undefined});
return true;
} finally {
if (timeout) clearTimeout(timeout);
}
}
window.sendConsoleDashboardCommand = sendConsoleDashboardCommand;

function buildPs3MapiCommand(command) {
return `/ps3mapi.ps3?${encodeURIComponent(command)}`;
}


let consoleTaskManagerReadBusy = false;
let consoleTaskManagerReadIp = '';
let consoleTaskManagerReadToken = 0;
let consoleTaskManagerLastReadAt = 0;
let consoleTaskManagerLastReadIp = '';
let consolePluginPreferredPage = null;

window.refreshConsoleTaskManager = async function(force = false) {
if (typeof isUserSessionReadyForConsole === 'function' && !isUserSessionReadyForConsole()) {
renderConsolePluginList([],false);
setConsoleTaskPill('Offline',false);
setConsoleTaskStatus('Log in to read PS3™ VSH plugins.','#ffcc00');
return false;
}
const readIp = String(getCurrentPs3Ip() || '').trim();
if (!readIp || (consoleTaskManagerReadBusy && consoleTaskManagerReadIp === readIp)) return false;
if (!force && consoleTaskManagerLastReadIp === readIp && consoleTaskManagerLastReadAt > 0 && (Date.now() - consoleTaskManagerLastReadAt) < 30000) return false;
const token = ++consoleTaskManagerReadToken;
const stillCurrent = () => token === consoleTaskManagerReadToken && String(getCurrentPs3Ip() || '').trim() === readIp;
consoleTaskManagerReadBusy = true;
consoleTaskManagerReadIp = readIp;
try {
setConsoleTaskPill('webMAN',true);
setConsoleTaskStatus('Reading VSH plugin table from webMAN...','#ffcc00','fa-circle-notch fa-spin');
const pluginPages = ['/home.ps3mapi/sman.ps3','/home.ps3mapi','/sman.ps3?','/ps3mapi.ps3'];
if (consolePluginPreferredPage?.ip === readIp && pluginPages.includes(consolePluginPreferredPage.page)) {
pluginPages.splice(pluginPages.indexOf(consolePluginPreferredPage.page),1);
pluginPages.unshift(consolePluginPreferredPage.page);
}
let plugins = [];
let lastHtml = '';
let workingPage = '';
for (const page of pluginPages) {
try {
lastHtml = await fetchConsoleReadableText(page,12000,readIp);
if (!stillCurrent()) return false;
plugins = parseConsolePluginListFromWebmanHtml(lastHtml);
if (plugins.length) {workingPage = page;break;}
} catch (pageErr) {
console.warn(`[Console Plugins Manager] Plugin page failed: ${page}`,pageErr);
}
}
if (!stillCurrent()) return false;
if (!plugins.length) throw new Error(`No VSH plugin rows found in webMAN table. HTML length: ${lastHtml.length}`);
consolePluginPreferredPage = {ip:readIp,page:workingPage};
renderConsolePluginList(plugins,false);
if (typeof syncFpsCounterFromPluginList === 'function') syncFpsCounterFromPluginList(plugins,(typeof fpsCounterDetectionChecked !== 'undefined' && fpsCounterDetectionChecked) ? fpsCounterPluginDetected:null);
consoleTaskManagerLastReadAt = Date.now();
consoleTaskManagerLastReadIp = readIp;
setConsoleTaskStatus('VSH plugin list updated from webMAN.','#4caf50','fa-circle-check');
} catch (err) {
if (!stillCurrent()) return false;
console.warn('[Console Plugins Manager] webMAN table read failed, trying PS3MAPI commands:',err);
try {
setConsoleTaskPill('PS3MAPI',true);
const plugins = [];
for (const slot of CONSOLE_VSH_PLUGIN_SLOTS) {
try {
const raw = await fetchConsoleReadableText(buildPs3MapiCommand(`MODULE GETVSHPLUGINFO ${slot}`),7000,readIp);
if (!stillCurrent()) return false;
plugins.push(parseConsolePluginInfo(raw,slot));
} catch (_) {
plugins.push({slot,name:`Empty slot ${slot}`,path:'Could not read this slot',active:false});
}
}
if (!stillCurrent()) return false;
renderConsolePluginList(plugins,false);
if (typeof syncFpsCounterFromPluginList === 'function') syncFpsCounterFromPluginList(plugins,(typeof fpsCounterDetectionChecked !== 'undefined' && fpsCounterDetectionChecked) ? fpsCounterPluginDetected:null);
consoleTaskManagerLastReadAt = Date.now();
consoleTaskManagerLastReadIp = readIp;
setConsoleTaskStatus('VSH plugin list updated.','#4caf50','fa-circle-check');
} catch (fallbackErr) {
console.warn('[Console Plugins Manager] Could not read plugins:',fallbackErr);
renderConsolePluginList([],false);
setConsoleTaskStatus('Could not read plugins. Check webMAN MOD / PS3MAPI.','#ff7777','fa-triangle-exclamation');
}
} finally {
if (token === consoleTaskManagerReadToken) {
consoleTaskManagerReadBusy = false;
consoleTaskManagerReadIp = '';
}
}
return true;
};

window.unloadConsolePluginSlot = async function(slot) {
if (!confirm(`Unload VSH plugin slot ${slot}?`)) return;
try {
setConsoleTaskStatus(`Unloading slot ${slot}...`,'#ffcc00','fa-circle-notch fa-spin');
await sendConsoleDashboardCommand(`/vshplugin.ps3mapi?unload_slot=${Number(slot)}`,12000);
await sendConsoleDashboardCommand(`/popup.ps3?Plugin%20slot%20${Number(slot)}%20unloaded&icon=0&snd=8`,5000);
setConsoleTaskStatus(`Slot ${slot} unload command sent.`,'#4caf50','fa-circle-check');
setTimeout(() => refreshConsoleTaskManager(true),900);
} catch (err) {
console.warn('[Console Plugins Manager] Unload failed:',err);
setConsoleTaskStatus('Unload failed.','#ff7777','fa-triangle-exclamation');
if (typeof playUiError === 'function') playUiError();
}
};

window.setConsolePluginQuickPath = function(type) {
const input = document.getElementById('console-plugin-path-input');
if (!input) return;
if (type === 'companion') input.value = (typeof COMPANION_PLUGIN_PATH !== 'undefined') ? COMPANION_PLUGIN_PATH:'/dev_hdd0/game/PSNDTBASE/companion.sprx';
else input.value = (typeof getFpsCounterPluginPath === 'function') ? getFpsCounterPluginPath():'/dev_hdd0/tmp/wm_res/VshFpsCounter.sprx';
input.dispatchEvent(new Event('input',{bubbles:true}));
if (typeof playUiClick === 'function') playUiClick();
};

window.clearConsolePluginPathInput = function() {
const input = document.getElementById('console-plugin-path-input');
if (!input) return;
input.value = '';
input.dispatchEvent(new Event('input',{bubbles:true}));
input.focus();
if (typeof playUiBackspace === 'function') playUiBackspace();
};

window.loadConsolePluginFromManager = async function() {
const slot = Number(document.getElementById('console-plugin-slot-select')?.value || 0);
const path = (document.getElementById('console-plugin-path-input')?.value || '').trim();
if (!path || !path.startsWith('/')) {
setConsoleTaskStatus('Enter a valid /dev_hdd0/... .sprx path.','#ff7777','fa-triangle-exclamation');
if (typeof playUiError === 'function') playUiError();
return;
}
try {
setConsoleTaskStatus(`Loading plugin into slot ${slot}...`,'#ffcc00','fa-circle-notch fa-spin');
await sendConsoleDashboardCommand(`/vshplugin.ps3mapi?prx=${encodeURIComponent(path)}&load_slot=${slot}`,12000);
await sendConsoleDashboardCommand(`/popup.ps3?Plugin%20loaded%20slot%20${slot}&icon=0&snd=8`,5000);
setConsoleTaskStatus(`Load command sent to slot ${slot}.`,'#4caf50','fa-circle-check');
setTimeout(() => refreshConsoleTaskManager(true),900);
} catch (err) {
console.warn('[Console Plugins Manager] Load failed:',err);
setConsoleTaskStatus('Load failed.','#ff7777','fa-triangle-exclamation');
if (typeof playUiError === 'function') playUiError();
}
};


function parseConsoleNumber(text,regex) {
const match = String(text || '').match(regex);
return match ? Number(match[1].replace(',','.')):null;
}


function parseConsoleFanModeFromText(rawText,fallback = null,alreadyCompact = false) {
const raw = String(rawText || '');
const text = alreadyCompact ? raw:raw.replace(/\s+/g,' ');
const modeHint = text.match(/Fan\s*(?:Control(?:ler)?|Mode)?[^A-Za-z0-9]{0,30}(SYSCON|AUTO\s*#?\s*2|AUTO2|MANUAL|MAN|DYNAMIC|DYN)\b/i)
|| text.match(/\b(SYSCON|AUTO\s*#?\s*2|AUTO2|MANUAL|MAN|DYNAMIC|DYN)\b[^A-Za-z0-9]{0,30}Fan\s*(?:Control(?:ler)?|Mode)?/i);
const hint = modeHint ? modeHint[1]:'';
if (/^SYSCON$/i.test(hint)) return 'syscon';
if (/^AUTO\s*#?\s*2$|^AUTO2$/i.test(hint)) return 'auto';
if (/^MANUAL$|^MAN$/i.test(hint)) return 'manual';
if (/^DYNAMIC$|^DYN$/i.test(hint)) return 'dynamic';
return getConsoleActiveFanMode(fallback);
}

function updateConsoleDashboardFromWebmanHtml(html,live = true) {
const rawHtml = String(html || '');
const text = rawHtml.replace(/\s+/g,' ');
const decodedHtml = decodeConsoleHtmlEntities(rawHtml);
let plainHtml;
const getPlainHtml = () => plainHtml ??= stripConsoleHtmlForStorage(rawHtml);
const cpu = parseConsoleNumber(text,/CPU[^0-9]{0,20}(\d{1,3})\s*°?C/i) ?? parseConsoleNumber(text,/(\d{1,3})\s*°?C[^A-Z]{0,20}CPU/i);
const rsx = parseConsoleNumber(text,/RSX[^0-9]{0,20}(\d{1,3})\s*°?C/i) ?? parseConsoleNumber(text,/(\d{1,3})\s*°?C[^A-Z]{0,20}RSX/i);
const fan = parseConsoleNumber(text,/Fan[^0-9]{0,24}(\d{1,3})\s*%/i) ?? parseConsoleNumber(text,/(\d{1,3})\s*%[^A-Z]{0,24}Fan/i);
const target = parseConsoleNumber(text,/(?:Target|Max(?:imum)?)[^0-9]{0,30}(\d{1,3})\s*°?C/i);
const free = parseConsoleNumber(text,/Free[^0-9]{0,30}(\d+(?:[\.,]\d+)?)\s*GB/i);
const total = parseConsoleNumber(text,/Total[^0-9]{0,30}(\d+(?:[\.,]\d+)?)\s*GB/i);
const livePerformanceClocks = parseConsolePerformanceClocksFromText(text);
const nextRuntime = parseConsoleRuntimeFromWebmanHtml(rawHtml,decodedHtml,getPlainHtml);
const nextRuntimeSignature = typeof window.getLiveRenderSignature === 'function' ? window.getLiveRenderSignature(nextRuntime):JSON.stringify(nextRuntime);
if (window.__consoleRuntimeLiveSignature !== nextRuntimeSignature) {
window.__consoleRuntimeLiveSignature = nextRuntimeSignature;
updateConsoleRuntimeUI(nextRuntime);
}
const nextSystemInfo = parseConsoleSystemInfoFromWebmanHtml(rawHtml,decodedHtml,getPlainHtml);
const nextSystemInfoSignature = typeof window.getLiveRenderSignature === 'function' ? window.getLiveRenderSignature(nextSystemInfo):JSON.stringify(nextSystemInfo);
if (window.__consoleSystemInfoLiveSignature !== nextSystemInfoSignature) {
window.__consoleSystemInfoLiveSignature = nextSystemInfoSignature;
updateConsoleSystemInfoUI(nextSystemInfo);
}
if (cpu || rsx) {
const nextTempState = [cpu || 64,rsx || 61];
const nextTempSignature = typeof window.getLiveRenderSignature === 'function' ? window.getLiveRenderSignature(nextTempState):JSON.stringify(nextTempState);
if (window.__consoleTempsLiveSignature !== nextTempSignature) {
window.__consoleTempsLiveSignature = nextTempSignature;
updateConsoleTempsUI(nextTempState[0],nextTempState[1]);
}
}
if (!isConsoleCoolingUiHeld()) {
if (target && String(loadState(STORAGE_KEY_CONSOLE_FAN_TARGET) || '') !== String(target)) saveState(STORAGE_KEY_CONSOLE_FAN_TARGET,String(target));
if (fan || target) {
const liveMode = parseConsoleFanModeFromText(text,loadState(STORAGE_KEY_CONSOLE_FAN_MODE) || 'dynamic',true);
updateConsoleFanUI(fan || loadState(STORAGE_KEY_CONSOLE_FAN_SPEED) || 35,liveMode,target || null);
}
}
const perfStatus = document.getElementById('console-performance-status');
if (livePerformanceClocks && (!perfStatus || perfStatus.textContent !== 'Pending')) renderConsolePerformanceLive(livePerformanceClocks,'Live');
if (free && total) {
updateConsoleStorageUI(free,total,detectConsoleStorageDevicesFromText(text,free,total));
} else if (live && typeof refreshConsoleStorageFromFileManager === 'function') {
refreshConsoleStorageFromFileManager(false);
}
setConsoleDashboardMode(!!live);
}
window.updateConsoleDashboardFromWebmanHtml = updateConsoleDashboardFromWebmanHtml;


function updateConsoleDashboardUI() {
if (typeof isUserSessionReadyForConsole === 'function' && !isUserSessionReadyForConsole()) {
setConsoleDashboardMode(false);
return;
}
const isLive = isPs3CurrentlyConnected && isPs3CurrentlyConnected();
setConsoleDashboardMode(isLive);
if (typeof updateConsoleSyscallsToggleButton === 'function') updateConsoleSyscallsToggleButton();
updateConsoleLibraryStatusUI();
if (!isLive) return;
updateConsoleFanUI();
hydrateConsoleCustomPerformanceInputs();
const perfStatus = document.getElementById('console-performance-status');
if (consolePerformanceLiveClocks && (!perfStatus || perfStatus.textContent !== 'Pending')) {
renderConsolePerformanceLive(consolePerformanceLiveClocks,'Live');
} else if (!consolePerformanceLiveClocks && (!perfStatus || perfStatus.textContent !== 'Pending')) {
const rsxClock = document.getElementById('console-rsx-clock');
const vramClock = document.getElementById('console-vram-clock');
const perfLabel = document.getElementById('console-performance-mode-label');
const perfSubtitle = document.getElementById('console-performance-subtitle');
if (perfStatus && perfStatus.textContent !== 'Reading') perfStatus.textContent = 'Reading';
if (rsxClock && rsxClock.textContent !== '-- MHz') rsxClock.textContent = '-- MHz';
if (vramClock && vramClock.textContent !== '-- MHz') vramClock.textContent = '-- MHz';
if (perfLabel && perfLabel.textContent !== 'Reading') perfLabel.textContent = 'Reading';
if (perfSubtitle && perfSubtitle.textContent !== 'Reading live clocks from PS3™') perfSubtitle.textContent = 'Reading live clocks from PS3™';
}
const libraryView = document.getElementById('view-library');
const monitorView = document.getElementById('subview-monitor');
const monitorVisible = !!(libraryView && monitorView && window.getComputedStyle(libraryView).display !== 'none' && window.getComputedStyle(monitorView).display !== 'none');
if (!monitorVisible) return;
if (typeof refreshConsoleStorageFromFileManager === 'function') refreshConsoleStorageFromFileManager(false);
if (typeof refreshConsoleTaskManager === 'function') refreshConsoleTaskManager(false);
}

window.updateConsoleDashboardUI = updateConsoleDashboardUI;

setTimeout(() => {
if (typeof updateConsoleDashboardUI === 'function') updateConsoleDashboardUI();
},900);


const FPS_COUNTER_PLUGIN_PATH = "/dev_hdd0/tmp/wm_res/VshFpsCounter.sprx";
const FPS_COUNTER_PRO_PLUGIN_PATH = "/dev_hdd0/plugins/fps_counter.sprx";
let fpsCounterBusy = false;
let fpsCounterPluginDetected = false;
let fpsCounterDetectionChecked = false;
let fpsCounterPluginLoaded = false;
let fpsCounterPluginStateChecked = false;
let fpsCounterPluginSlot = null;
let fpsCounterResolvedPluginPath = '';
let fpsCounterConnectSyncPromise = null;

function normalizeConsolePluginPath(path) {
return String(path || '')
.replace(/\\/g,'/')
.replace(/^https?:\/\/[^/]+/i,'')
.replace(/^\/loadprx(?:_ps3|\.ps3)?/i,'')
.replace(/[?#].*$/g,'')
.replace(/\/+/g,'/')
.toLowerCase()
.trim();
}

function getFpsCounterPluginPath() {
return companionPluginPs3ProDetected ? FPS_COUNTER_PRO_PLUGIN_PATH:FPS_COUNTER_PLUGIN_PATH;
}

function getFpsCounterPluginCandidatePaths() {
return Array.from(new Set([
getFpsCounterPluginPath(),
FPS_COUNTER_PRO_PLUGIN_PATH,
FPS_COUNTER_PLUGIN_PATH
].filter(Boolean)));
}

function getResolvedFpsCounterPluginPath() {
return fpsCounterResolvedPluginPath || getFpsCounterPluginPath();
}

function getFpsCounterPluginName() {
return getResolvedFpsCounterPluginPath().split('/').pop() || 'VshFpsCounter.sprx';
}

function findFpsCounterPluginInList(plugins = []) {
const targetPath = normalizeConsolePluginPath(getFpsCounterPluginPath());
const defaultPath = normalizeConsolePluginPath(FPS_COUNTER_PLUGIN_PATH);
const proPath = normalizeConsolePluginPath(FPS_COUNTER_PRO_PLUGIN_PATH);
return (plugins || []).find(plugin => {
const pluginPath = normalizeConsolePluginPath(plugin?.path || '');
const raw = normalizeConsolePluginPath(plugin?.raw || '');
const name = String(plugin?.name || '').toLowerCase();
const haystack = `${plugin?.name || ''} ${plugin?.path || ''} ${plugin?.raw || ''}`;
return pluginPath === targetPath
|| raw.includes(targetPath)
|| pluginPath === defaultPath
|| raw.includes(defaultPath)
|| pluginPath === proPath
|| raw.includes(proPath)
|| name === 'fps counter'
|| name === 'fps_counter'
|| name === 'vshfpscounter'
|| /\b(?:fps_counter|vshfpscounter)(?:\.sprx)?\b/i.test(haystack);
}) || null;
}

function setFpsCounterRuntimeState({detected = false,loaded = false,slot = null,stateChecked = false,path = ''} = {}) {
const nextDetected = !!detected;
const nextLoaded = !!loaded;
const nextSlot = (Number.isFinite(Number(slot)) && Number(slot) >= 0) ? Number(slot):null;
const nextStateChecked = !!stateChecked;
const nextPath = path ? String(path).replace(/\\/g,'/'):fpsCounterResolvedPluginPath;
const changed = fpsCounterPluginDetected !== nextDetected || fpsCounterPluginLoaded !== nextLoaded || fpsCounterPluginSlot !== nextSlot || fpsCounterDetectionChecked !== true || fpsCounterPluginStateChecked !== nextStateChecked || fpsCounterResolvedPluginPath !== nextPath;
fpsCounterPluginDetected = nextDetected;
fpsCounterPluginLoaded = nextLoaded;
fpsCounterPluginSlot = nextSlot;
fpsCounterDetectionChecked = true;
fpsCounterPluginStateChecked = nextStateChecked;
if (fpsCounterResolvedPluginPath !== nextPath) fpsCounterResolvedPluginPath = nextPath;

if (changed) updateFpsCounterStatus();
return changed;
}

function syncFpsCounterFromPluginList(plugins = [],detectedOverride = null,detectedPath = '') {
const plugin = findFpsCounterPluginInList(plugins);
const detected = (detectedOverride === null || typeof detectedOverride === 'undefined') ? !!plugin:(!!detectedOverride || !!plugin);
const loaded = !!(plugin && plugin.active);
const slot = plugin ? plugin.slot:null;
const path = (plugin && plugin.path) ? plugin.path:(detectedPath || (detected ? fpsCounterResolvedPluginPath:''));

setFpsCounterRuntimeState({
detected,
loaded,
slot,
stateChecked:Array.isArray(plugins) && plugins.length > 0,
path
});

return {detected:fpsCounterPluginDetected,loaded:fpsCounterPluginLoaded,slot:fpsCounterPluginSlot,path:fpsCounterResolvedPluginPath};
}
window.syncFpsCounterFromPluginList = syncFpsCounterFromPluginList;

function isFpsCounterDesiredEnabled() {
if (typeof ensureFpsCounterDefaultOff === 'function') ensureFpsCounterDefaultOff();
return loadState(STORAGE_KEY_FPS_COUNTER) === "1";
}

function isFpsCounterEnabled() {
if (typeof isPs3CurrentlyConnected === 'function' && isPs3CurrentlyConnected() && fpsCounterDetectionChecked && fpsCounterPluginStateChecked) {
return !!fpsCounterPluginLoaded;
}

return isFpsCounterDesiredEnabled();
}

function isFpsCounterMissingOnConnected() {
return !!(isPs3CurrentlyConnected() && fpsCounterDetectionChecked && !fpsCounterPluginDetected);
}

function isFpsCounterStateUnknownOnConnected() {
return !!(isPs3CurrentlyConnected() && fpsCounterDetectionChecked && fpsCounterPluginDetected && !fpsCounterPluginStateChecked);
}

function updateFpsCounterStatus(text = null,color = null,busy = false) {
const toggle = document.getElementById('fps-counter-toggle');
const control = document.getElementById('fps-counter-control');
const status = document.getElementById('fps-counter-status');
// All four status decisions share the same synchronous connection/preference snapshot.
const connected = isPs3CurrentlyConnected();
const desired = isFpsCounterDesiredEnabled();
const enabled = connected && fpsCounterDetectionChecked && fpsCounterPluginStateChecked ? !!fpsCounterPluginLoaded:desired;
const missing = !!(connected && fpsCounterDetectionChecked && !fpsCounterPluginDetected);
const unknown = !!(connected && fpsCounterDetectionChecked && fpsCounterPluginDetected && !fpsCounterPluginStateChecked);

if (toggle) {
const nextChecked = missing ? desired:enabled;
const nextDisabled = !!busy;
if (toggle.checked !== nextChecked) toggle.checked = nextChecked;
if (toggle.disabled !== nextDisabled) toggle.disabled = nextDisabled;
}

if (control) {
const nextOn = !missing && enabled;
if (control.classList.contains('is-on') !== nextOn) control.classList.toggle('is-on',nextOn);
if (control.classList.contains('is-busy') !== !!busy) control.classList.toggle('is-busy',!!busy);
if (control.classList.contains('is-missing') !== missing) control.classList.toggle('is-missing',missing);
let nextTitle = '';
if (missing) nextTitle = `FPS Counter plugin was not found. Saved preference: ${desired ? 'ON':'OFF'}.`;
else if (unknown) nextTitle = `${getFpsCounterPluginName()} exists, but the active state could not be read from Plugin Manager.`;
else nextTitle = enabled
? `FPS Counter is loaded in VSH${fpsCounterPluginSlot !== null ? ` slot ${fpsCounterPluginSlot}`:''}. Click to unload ${getFpsCounterPluginName()}.`
:`FPS Counter is installed but not loaded. Click to load ${getFpsCounterPluginName()}.`;
if (control.title !== nextTitle) control.title = nextTitle;
}

if (status) {
const nextHtml = text || (missing ? 'MISSING':(unknown ? 'READY':(enabled ? 'ON':'OFF')));
const nextColor = color || (missing ? '#ff7777':(unknown ? '#ffcc00':(enabled ? '#4caf50':'var(--text-muted)')));
if (status.innerHTML !== nextHtml) status.innerHTML = nextHtml;
if (status.dataset.fpsStatusColor !== nextColor) {status.dataset.fpsStatusColor = nextColor;status.style.color = nextColor;}
}
}

async function readFpsCounterPluginStateFromManager(ip = getCurrentPs3Ip()) {
if (!ip) return {read:false,plugins:[]};

const pluginPages = ['/home.ps3mapi/sman.ps3','/home.ps3mapi','/sman.ps3?','/ps3mapi.ps3'];
let bestPlugins = [];
let pageRead = false;

for (const page of pluginPages) {
try {
const html = await fetchConsoleReadableText(page,9000,ip);
const plugins = parseConsolePluginListFromWebmanHtml(html);
if (!plugins || !plugins.length) continue;
pageRead = true;
if (!bestPlugins.length) bestPlugins = plugins;
const fpsPlugin = findFpsCounterPluginInList(plugins);
if (fpsPlugin) {
bestPlugins = plugins;
if (fpsPlugin.active) return {read:true,plugins};
}
} catch (err) {
console.warn(`[FPS Counter] Plugin Manager page failed: ${page}`,err);
}
}

if (pageRead) return {read:true,plugins:bestPlugins};

try {
const plugins = [];
let successfulReads = 0;
for (const slot of CONSOLE_VSH_PLUGIN_SLOTS) {
try {
const raw = await fetchConsoleReadableText(buildPs3MapiCommand(`MODULE GETVSHPLUGINFO ${slot}`),6000,ip);
plugins.push(parseConsolePluginInfo(raw,slot));
successfulReads++;
} catch (_) {
plugins.push({slot,name:`Empty slot ${slot}`,path:'Available VSH plugin slot',active:false});
}
}
return {read:successfulReads > 0,plugins};
} catch (err) {
console.warn('[FPS Counter] Could not read Plugin Manager state:',err);
return {read:false,plugins:[]};
}
}

async function refreshFpsCounterRuntimeState(ip = getCurrentPs3Ip(),silent = false) {
if (!ip) {
fpsCounterPluginDetected = false;
fpsCounterDetectionChecked = false;
fpsCounterPluginLoaded = false;
fpsCounterPluginStateChecked = false;
fpsCounterPluginSlot = null;
fpsCounterResolvedPluginPath = '';
updateFpsCounterStatus();
return {detected:false,loaded:false,stateChecked:false,slot:null,path:''};
}

if (!silent) updateFpsCounterStatus('<i class="fas fa-circle-notch fa-spin"></i>','#ffcc00',true);

let detected = false;
let detectedPath = '';
for (const candidatePath of getFpsCounterPluginCandidatePaths()) {
try {
if (await companionFileExists(ip,candidatePath)) {
detected = true;
detectedPath = candidatePath;
break;
}
} catch (_) {}
}

const managerState = await readFpsCounterPluginStateFromManager(ip);
const synced = syncFpsCounterFromPluginList(managerState.plugins || [],detected,detectedPath);
fpsCounterPluginStateChecked = !!managerState.read;

if (!detected && !synced.loaded) {
fpsCounterResolvedPluginPath = '';
console.warn(`[FPS Counter] Plugin not found at known FPS Counter paths.`);
}

updateFpsCounterStatus();
return {
detected:fpsCounterPluginDetected,
loaded:fpsCounterPluginLoaded,
stateChecked:fpsCounterPluginStateChecked,
slot:fpsCounterPluginSlot,
path:fpsCounterResolvedPluginPath
};
}


async function sendFpsCounterCommand(commandPath) {
const ip = getCurrentPs3Ip();
if (!ip) throw new Error('PS3 IP is empty.');

if (typeof companionWebmanCommand === 'function') {
return companionWebmanCommand(ip,commandPath,15000);
}

await fetch(`http://${ip}${commandPath}`,{mode:'no-cors',cache:'no-store'});
return true;
}

window.toggleFpsCounter = async function(forceState = null,options = {}) {
const toggle = document.getElementById('fps-counter-toggle');
const enabled = (typeof forceState === 'boolean') ? forceState:!!(toggle && toggle.checked);
const persistPreference = options.persistPreference !== false;
const playSound = options.playSound !== false;
const notify = options.notify !== false;

if (persistPreference) {
saveState(STORAGE_KEY_FPS_COUNTER_DEFAULT_OFF_MIGRATION,"1");
saveState(STORAGE_KEY_FPS_COUNTER,enabled ? "1":"0");
if (typeof markProfileSettingsChanged === 'function') markProfileSettingsChanged();
if (typeof syncRuntimePluginPreferencesToServer === 'function') syncRuntimePluginPreferencesToServer();
}

if (fpsCounterBusy) {
updateFpsCounterStatus();
return false;
}

if (playSound) {
if (enabled) {
if (typeof playUiSwitchOn === 'function') playUiSwitchOn();
} else if (typeof playUiSwitchOff === 'function') {
playUiSwitchOff();
}
}

const ip = getCurrentPs3Ip();
if (!ip) {
updateFpsCounterStatus();
return enabled;
}

fpsCounterBusy = true;
updateFpsCounterStatus('<i class="fas fa-circle-notch fa-spin"></i>','#ffcc00',true);

try {
const before = await refreshFpsCounterRuntimeState(ip,true);
if (!before.detected) {
if (toggle) toggle.checked = isFpsCounterDesiredEnabled();
updateFpsCounterStatus('MISSING','#ff7777',false);
if (playSound && typeof playUiError === 'function') playUiError();
if (notify && typeof showToastNotification === 'function') {
showToastNotification('FPS Counter',`FPS Counter plugin was not found on the PS3™. Preference ${enabled ? 'ON':'OFF'} was saved.`);
}
return false;
}

if (before.stateChecked && before.loaded === enabled) {
updateFpsCounterStatus(enabled ? 'ON':'OFF',enabled ? '#4caf50':'var(--text-muted)',false);
return true;
}

const commandPath = before.path || getResolvedFpsCounterPluginPath();
if (enabled) {
await sendFpsCounterCommand(`/loadprx_ps3${commandPath}`);
await sendFpsCounterCommand('/popup.ps3?FPS%20Counter%20ON&icon=0&snd=8');

setFpsCounterRuntimeState({
detected:true,
loaded:true,
slot:before.slot,
stateChecked:before.stateChecked,
path:commandPath
});
updateFpsCounterStatus('ON','#4caf50',false);
if (notify && typeof showToastNotification === 'function') {
showToastNotification('FPS Counter',`${getFpsCounterPluginName()} load command sent to PS3™.`);
}
} else {
await sendFpsCounterCommand(`/unloadprx.ps3${commandPath}`);
await sendFpsCounterCommand('/popup.ps3?FPS%20Counter%20OFF&icon=0&snd=8');

setFpsCounterRuntimeState({
detected:true,
loaded:false,
slot:null,
stateChecked:before.stateChecked,
path:commandPath
});
updateFpsCounterStatus('OFF','var(--text-muted)',false);
if (notify && typeof showToastNotification === 'function') {
showToastNotification('FPS Counter',`${getFpsCounterPluginName()} unload command sent to PS3™.`);
}
}

setTimeout(async () => {
try {
await refreshFpsCounterRuntimeState(getCurrentPs3Ip(),true);
if (typeof refreshConsoleTaskManager === 'function') refreshConsoleTaskManager(false);
} catch (verifyErr) {
console.warn('[FPS Counter] Delayed state verification failed:',verifyErr);
}
},enabled ? 2600:1400);
return true;
} catch (err) {
console.warn('[FPS Counter] Command failed:',err);
await refreshFpsCounterRuntimeState(getCurrentPs3Ip(),true).catch(() => {});
updateFpsCounterStatus('ERROR','#ff7777',false);
if (toggle) toggle.checked = isFpsCounterEnabled();
if (playSound && typeof playUiError === 'function') playUiError();
if (notify && typeof showToastNotification === 'function') {
showToastNotification('FPS Counter','Could not send or verify the FPS Counter command.');
} else if (notify && typeof showNotification === 'function') {
showNotification('Could not send or verify the FPS Counter command.','error');
}
return false;
} finally {
fpsCounterBusy = false;
updateFpsCounterStatus();
}
};

window.syncFpsCounterOnConnect = function(ip = getCurrentPs3Ip()) {
if (fpsCounterConnectSyncPromise) return fpsCounterConnectSyncPromise;

fpsCounterConnectSyncPromise = (async () => {
updateFpsCounterStatus();
ip = String(ip || getCurrentPs3Ip() || '').trim();
if (!ip) return false;

const desired = isFpsCounterDesiredEnabled();
try {
updateFpsCounterStatus('<i class="fas fa-circle-notch fa-spin"></i>','#ffcc00',true);

let state = null;
const retryDelays = [450,1100,1900];
for (let attempt = 0;attempt < retryDelays.length;attempt++) {
await waitForDelay(retryDelays[attempt]);
state = await refreshFpsCounterRuntimeState(ip,true);
if (state.stateChecked) break;
}

if (!state) return false;

if (!state.detected) {
updateFpsCounterStatus('MISSING','#ff7777',false);
return false;
}

if (!state.stateChecked) {
updateFpsCounterStatus('READY','#ffcc00',false);
return !!state.loaded;
}

if (state.loaded !== desired) {
await window.toggleFpsCounter(desired,{
persistPreference:false,
playSound:false,
notify:false
});
return desired;
}

updateFpsCounterStatus(state.loaded ? 'ON':'OFF',state.loaded ? '#4caf50':'var(--text-muted)',false);
return !!state.loaded;
} catch (err) {
console.warn('[FPS Counter] Could not reconcile saved preference with Plugin Manager state on connect:',err);
updateFpsCounterStatus('ERROR','#ff7777',false);
return false;
} finally {
fpsCounterConnectSyncPromise = null;
}
})();

return fpsCounterConnectSyncPromise;
};

window.refreshFpsCounterRuntimeState = refreshFpsCounterRuntimeState;

function queueCompanionPluginLoad(ip = getCurrentPs3Ip(),delay = 0,reason = 'auto') {
if (!ip) return false;
if (!isCompanionPluginEnabled()) {
updateCompanionPluginStatus();
return false;
}

if (companionPluginLoadTimer) clearTimeout(companionPluginLoadTimer);

if (delay > 0) {
updateCompanionPluginStatus();
}

companionPluginLoadTimer = setTimeout(async () => {
companionPluginLoadTimer = null;
const ok = await loadCompanionPlugin(ip,true);

if (!ok && !companionPluginPs3ProDetected && isCompanionPluginEnabled() && companionPluginRetryCount < 3) {
companionPluginRetryCount++;
updateCompanionPluginStatus();
queueCompanionPluginLoad(ip,3500,'retry');
return;
}

companionPluginRetryCount = 0;
},Math.max(0,delay || 0));

return true;
}

async function syncCompanionPluginOnConnect(ip) {
if (await detectPs34KPro(ip)) return;

if (!isCompanionPluginEnabled()) {
updateCompanionPluginStatus();
return;
}

queueCompanionPluginLoad(ip,7000,'connect');
}

window.toggleCompanionPlugin = async function() {
const toggle = document.getElementById('companion-plugin-toggle');

if (companionPluginPs3ProDetected) {
if (toggle) toggle.checked = false;
updateCompanionPluginStatus();
if (typeof showToastNotification === 'function') {
showToastNotification('Companion Plugin','PS3 4K Pro detected. Companion Plugin is not required.');
}
return;
}

const enabled = !!(toggle && toggle.checked);
saveState(STORAGE_KEY_COMPANION_PLUGIN,enabled ? "1":"0");
if (typeof markProfileSettingsChanged === 'function') markProfileSettingsChanged();
if (typeof syncRuntimePluginPreferencesToServer === 'function') syncRuntimePluginPreferencesToServer();
if (typeof playUiToggle === 'function') playUiToggle();

if (!isPs3CurrentlyConnected()) {
updateCompanionPluginStatus();
return;
}

if (enabled) {
companionPluginRetryCount = 0;
companionPluginLastLoadAt = 0;
if (companionPluginLoadTimer) {
clearTimeout(companionPluginLoadTimer);
companionPluginLoadTimer = null;
}
await loadCompanionPlugin(getCurrentPs3Ip(),true);
} else {
companionPluginRetryCount = 0;
if (companionPluginLoadTimer) {
clearTimeout(companionPluginLoadTimer);
companionPluginLoadTimer = null;
}
await unloadCompanionPlugin(getCurrentPs3Ip());
}
};

let pendingLibrarySubviewSwitch = null;
let libraryScrollResetToken = 0;
window.showLibrarySection = function(type,noScrollToTop = false,isSilent = false,_skipSubviewExit = false) {
if (type !== 'monitor' && typeof hideConsoleSensitiveValues === 'function') hideConsoleSensitiveValues();
const libraryRoot = PSN_STATIC_NAV_DOM.libraryView;
const isLibraryVisible = libraryRoot && (libraryRoot.style.display === 'block' || libraryRoot.style.display === 'flex');

if (!isLibraryVisible) {
switchView('view-library',false,true,() => showLibrarySection(type,noScrollToTop,isSilent,true));
return;
}

const monitorView = PSN_STATIC_NAV_DOM.libraryMonitor;
const gamesView = PSN_STATIC_NAV_DOM.libraryGames;
const filesView = PSN_STATIC_NAV_DOM.libraryFiles;
const favsView = PSN_STATIC_NAV_DOM.libraryFavs;
const navMonitor = PSN_STATIC_NAV_DOM.navLibraryMonitor;
const navFiles = PSN_STATIC_NAV_DOM.navLibraryFiles;
const navGames = PSN_STATIC_NAV_DOM.navLibraryGames;
const navFavs = PSN_STATIC_NAV_DOM.navLibraryFavs;

const targetNavItem = (type === 'monitor') ? navMonitor:(type === 'files') ? navFiles:(type === 'favorites') ? navFavs:navGames;
const targetView = (type === 'monitor') ? monitorView:(type === 'files') ? filesView:(type === 'favorites') ? favsView:gamesView;

const targetAlreadyVisible = !!targetView && targetView.style.display !== 'none';
const targetAlreadyActive = !!targetNavItem && targetNavItem.classList.contains('active');
const libraryViewWasAlreadyOpen = window.__lastSwitchViewWasNoop === 'view-library';
window.__lastSwitchViewWasNoop = null;

if (!_skipSubviewExit && !window.isRestoringHistory && !isSilent && targetAlreadyVisible && targetAlreadyActive) {
if (typeof updateSidebarLight === 'function') scheduleNavigationLightsUpdate({sidebar:true});
return;
}

if (libraryViewWasAlreadyOpen && targetAlreadyVisible && targetAlreadyActive) {
if (typeof updateSidebarLight === 'function') {
scheduleNavigationLightsUpdate({sidebar:true});
}
return;
}

const currentSubview = PSN_LIBRARY_SUBVIEWS.find(el => el !== targetView && el.style.display !== 'none');
if (currentSubview && typeof window.cancelStoreCardEvidence === 'function') window.cancelStoreCardEvidence();
const reduceLibraryMotion = !!PSN_REDUCED_MOTION_QUERY?.matches;
if (!_skipSubviewExit && !window.isRestoringHistory && !isSilent && !reduceLibraryMotion && currentSubview) {
if (currentSubview.classList.contains('anim-out')) {
pendingLibrarySubviewSwitch = {type,noScrollToTop,isSilent};
return;
}
pendingLibrarySubviewSwitch = null;
const releaseScrollChrome = beginPsnNavigationScrollChromeExit();
currentSubview.classList.remove('anim-up','anim-out','view-entry-prep');
void currentSubview.offsetWidth;
currentSubview.classList.add('anim-out');

let exitFinished = false;
let exitFallbackTimer = null;
const finishSubviewExit = () => {
if (exitFinished) return;
exitFinished = true;
if (exitFallbackTimer) clearTimeout(exitFallbackTimer);
currentSubview.removeEventListener('animationend',handleSubviewExitEnd);
try {
if (!currentSubview.isConnected) return;
currentSubview.classList.remove('anim-out');
currentSubview.style.display = 'none';
const pending = pendingLibrarySubviewSwitch;
pendingLibrarySubviewSwitch = null;
if (!libraryRoot || libraryRoot.style.display === 'none') return;
if (pending) showLibrarySection(pending.type,pending.noScrollToTop,pending.isSilent,true);
else showLibrarySection(type,noScrollToTop,isSilent,true);
} finally {releaseScrollChrome();}
};
const handleSubviewExitEnd = event => {
if (event.target !== currentSubview) return;
finishSubviewExit();
};
currentSubview.addEventListener('animationend',handleSubviewExitEnd);
exitFallbackTimer = setTimeout(finishSubviewExit,220);
return;
}

if (currentSubview === gamesView) resetLetterFilterScroll('library-letter-filter');
else if (currentSubview === favsView) resetLetterFilterScroll('fav-letter-filter');

const searchInput = PSN_STATIC_NAV_DOM.searchInput;
const searchBar = PSN_STATIC_NAV_DOM.searchBar;

const isConnected = (typeof _lastConnectionState !== 'undefined' && _lastConnectionState === true);

PSN_LIBRARY_NAV_ITEMS.forEach(el => {if (el.classList.contains('active')) el.classList.remove('active');});

PSN_LIBRARY_SUBVIEWS.forEach(el => {
if (!el) return;
if (el.style.display !== 'none') el.style.display = 'none';
cancelPendingRevealBatchesWithin(el);
if (el.classList.contains('anim-up') || el.classList.contains('collection-entry-reveal-prep')) el.classList.remove('anim-up','collection-entry-reveal-prep');
});

if (!window.isRestoringHistory && searchInput && searchInput.value !== "") {
const currentSearchScope = (typeof window.getStoreSearchFilterScope === 'function') ? window.getStoreSearchFilterScope():'';
searchInput.value = "";
if (currentSearchScope && typeof window.restoreStoreSearchFilterOverride === 'function') {
window.restoreStoreSearchFilterOverride(currentSearchScope);
}
}

let nextView = null;
let libraryOpenWork = null;

if (type === 'monitor') {
nextView = monitorView;
navMonitor?.classList.add('active');

setPsnStyleIfChanged(searchBar,'display','none');
libraryOpenWork = () => {
if (window.__latestWebmanHealthHtml && typeof updateConsoleDashboardFromWebmanHtml === 'function') updateConsoleDashboardFromWebmanHtml(window.__latestWebmanHealthHtml,true);
if (typeof updateConsoleDashboardUI === 'function') updateConsoleDashboardUI();
};
}
else if (type === 'files') {
nextView = filesView;
navFiles?.classList.add('active');

setPsnStyleIfChanged(searchBar,'display','none');
libraryOpenWork = () => {
const fileList = PSN_STATIC_NAV_DOM.fileBrowserList;
const currentIp = String(PSN_STATIC_NAV_DOM.ps3Ip?.value || '').trim();
const targetPath = currentPath || '/';
const canReuseFiles = !!(fileList && fileList.children.length) && fileManagerLastReadPath === targetPath && fileManagerLastReadIp === currentIp && (Date.now() - fileManagerLastReadAt) < FILE_MANAGER_REENTRY_CACHE_MS;
if (!canReuseFiles && typeof explorePath === 'function') explorePath(targetPath);
if (fileManagerDualPaneEnabled && typeof explorePath === 'function') {
const rightList = document.getElementById('file-browser-list-right');
const rightPath = fileManagerRightPath || '/dev_hdd0';
const canReuseRight = !!(rightList && rightList.children.length)
&& fileManagerRightLastReadPath === rightPath
&& fileManagerRightLastReadIp === currentIp
&& (Date.now() - fileManagerRightLastReadAt) < FILE_MANAGER_REENTRY_CACHE_MS;
if (!canReuseRight) explorePath(rightPath,'right');
}
};
}
else if (type === 'favorites') {
nextView = favsView;
navFavs?.classList.add('active');
if (isConnected && typeof renderFavoriteLibraryLetterFilter === 'function') renderFavoriteLibraryLetterFilter();

setPsnStyleIfChanged(searchBar,'display',isConnected ? 'flex':'none');

if (typeof window.captureCategoryPendingReveal === 'function') {
window.captureCategoryPendingReveal('favorites');
}

if (typeof window.clearCategoryDotPending === 'function') {
window.clearCategoryDotPending('favorites');
} else {
const favDot = document.getElementById('fav-dot');
if (favDot) favDot.style.display = 'none';
saveState('psn_fav_dot','false');
}
}
else {
nextView = gamesView;
navGames?.classList.add('active');
if (isConnected && typeof renderLocalLibraryLetterFilter === 'function') renderLocalLibraryLetterFilter();
if (typeof updateAutomaticLibraryScanStatus === 'function') updateAutomaticLibraryScanStatus(isConnected);

setPsnStyleIfChanged(searchBar,'display',isConnected ? 'flex':'none');

if (!isConnected && typeof renderPS3LibraryOfflineState === 'function') {
const hasPs3Ip = !!String(PSN_STATIC_NAV_DOM.ps3Ip?.value || '').trim();
renderPS3LibraryOfflineState(!hasPs3Ip);
}

const existingLibraryCards = PSN_STATIC_NAV_DOM.localGrid?.querySelector('.game-card') || null;
const hasExistingLibraryCards = !!existingLibraryCards;
const hasCachedLibraryGames = Array.isArray(window.lastScannedGames) && window.lastScannedGames.length > 0;
const libraryStatusText = String(PSN_STATIC_NAV_DOM.libraryStatus?.textContent || '');
const enteringDuringLibraryScan = ps3LibraryScanInProgress || /\b(?:Scanning|Refreshing)\b/i.test(libraryStatusText);
if (!window.isRestoringHistory) window.__pendingMyGamesScanReveal = enteringDuringLibraryScan && !hasExistingLibraryCards && !hasCachedLibraryGames;
libraryOpenWork = isConnected ? () => {
const canReuseRecentLibrary = !!existingLibraryCards && hasCachedLibraryGames && ps3LibraryLastRefreshAt > 0 && (Date.now() - ps3LibraryLastRefreshAt) < PS3_LIBRARY_REENTRY_CACHE_MS;
if ((window.isRestoringHistory || isSilent || canReuseRecentLibrary) && existingLibraryCards && typeof applyLibraryFilters === 'function') applyLibraryFilters(true);
else if (typeof refreshPS3Library === 'function') refreshPS3Library();
}:null;
}

if (type === 'favorites') {
const priorWork = libraryOpenWork;
libraryOpenWork = () => {
if (typeof priorWork === 'function') priorWork();
if (typeof updateFavoritesLibraryUI === 'function') updateFavoritesLibraryUI(!!window.isRestoringHistory || !!isSilent);
};
}

const collectionEntryGrid = type === 'favorites' ? PSN_STATIC_NAV_DOM.favsGrid:(type === 'games' ? PSN_STATIC_NAV_DOM.localGrid:null);
const hasCachedMyGamesForFirstEntry = type === 'games'
&& Array.isArray(window.lastScannedGames)
&& window.lastScannedGames.length > 0;
const shouldReplayCachedCollectionReveal = !!(
collectionEntryGrid
&& (collectionEntryGrid.querySelector(':scope > .game-card') || hasCachedMyGamesForFirstEntry)
&& !window.isRestoringHistory
&& !isSilent
);

if (nextView) {
if (shouldReplayCachedCollectionReveal) nextView.classList.add('collection-entry-reveal-prep');
if (nextView.style.display !== 'block') nextView.style.display = 'block';
if (type === 'monitor') {
if (typeof syncRevealVisibilityClass === 'function') syncRevealVisibilityClass(nextView,'.console-dash-card','monitor-entry-visible',24);
}
restartEntryAnimationWithoutReflow(nextView);
if (typeof window.refreshPsnPageEmptyStates === 'function') window.refreshPsnPageEmptyStates();
if (typeof window.syncCollectionMemoryActiveContext === 'function') window.syncCollectionMemoryActiveContext();
if (typeof window.syncCollectionSurpriseObserverContext === 'function') window.syncCollectionSurpriseObserverContext();
if (typeof window.updateScrollButtonsVisibility === 'function') window.updateScrollButtonsVisibility(true);
}

const finalLibraryOpenWork = libraryOpenWork;
const runLibraryContentWork = () => {
if (!nextView || nextView.style.display === 'none') return;
if (type === 'games' && typeof window.refreshViewerPlayTogetherTitles === 'function') window.refreshViewerPlayTogetherTitles(false);
if ((type === 'games' || type === 'favorites') && typeof window.refreshCollectionPlayTogetherMatches === 'function') window.refreshCollectionPlayTogetherMatches(false);
if (typeof finalLibraryOpenWork === 'function') finalLibraryOpenWork();
if ((type === 'games' || type === 'favorites') && typeof window.refreshVisibleFavoriteCardsFromProfileSync === 'function') window.refreshVisibleFavoriteCardsFromProfileSync();
if (typeof window.refreshLocalPs3PlayTimeTickerState === 'function') window.refreshLocalPs3PlayTimeTickerState();

if (shouldReplayCachedCollectionReveal && nextView.classList.contains('collection-entry-reveal-prep')) {
const liveGrid = type === 'favorites' ? PSN_STATIC_NAV_DOM.favsGrid:PSN_STATIC_NAV_DOM.localGrid;
if (liveGrid && liveGrid.querySelector(':scope > .game-card') && typeof window.setupRevealAnimations === 'function') {
const selector = type === 'favorites' ? '.game-card:not(.category-favorites-entry)':'.game-card';
window.setupRevealAnimations(liveGrid,{selector});
}
nextView.classList.remove('collection-entry-reveal-prep');
}
};
if (window.isRestoringHistory || isSilent) runLibraryContentWork();
else runViewOpenWork('view-library',runLibraryContentWork);

const libraryScrollToken = ++libraryScrollResetToken;
const shouldSkipLibraryScrollReset = !!noScrollToTop || !!window.isRestoringHistory || !!window.__preserveLibraryScrollOnce;
if (!shouldSkipLibraryScrollReset) {
const scrollArea = PSN_STATIC_NAV_DOM.scrollArea;

if (scrollArea && scrollArea.scrollTop !== 0) {
const scrollLibraryToTop = () => {
if (libraryScrollToken !== libraryScrollResetToken) return;
if (!libraryRoot || libraryRoot.style.display === 'none' || !nextView || nextView.style.display === 'none') return;
if (!scrollArea.isConnected) return;
if (scrollArea.style.scrollBehavior !== 'auto') scrollArea.style.scrollBehavior = 'auto';
if (scrollArea.scrollTop !== 0) scrollArea.scrollTop = 0;
};

scrollLibraryToTop();
requestAnimationFrame(scrollLibraryToTop);
setTimeout(scrollLibraryToTop,80);
setTimeout(scrollLibraryToTop,250);

setTimeout(() => {
if (libraryScrollToken !== libraryScrollResetToken) return;
if (!libraryRoot || libraryRoot.style.display === 'none' || !nextView || nextView.style.display === 'none') return;
if (scrollArea.isConnected && scrollArea.style.scrollBehavior !== 'smooth') scrollArea.style.scrollBehavior = 'smooth';
},300);
}
}

if (window.__preserveLibraryScrollOnce) window.__preserveLibraryScrollOnce = false;
finishPsnNavigationScrollChrome();

if (typeof updateSidebarLight === 'function') {
scheduleNavigationLightsUpdate({sidebar:true});
}
};

async function connectAndRefresh(options = {}) {
const silent = !!(options && options.silent);
const suppressSuccess = !!(options && options.suppressSuccess);
if (typeof isUserSessionReadyForConsole === 'function' && !isUserSessionReadyForConsole()) return;
if (window.ps3ConnectInProgress) return;
window.ps3ConnectInProgress = true;
window.__ps3ConnectedIdentity = null;
window.__ps3ConsoleIdentityRevision = (window.__ps3ConsoleIdentityRevision || 0) + 1;
const ip = document.getElementById('ps3-ip').value;
if (!ip) {
window.ps3ConnectInProgress = false;
if (!silent) alert("Please enter the PS3™ IP address first!");
return;
}
if (!isValidIP(ip)) {
window.ps3ConnectInProgress = false;
if (!silent) alert("Invalid IP format. Please enter a valid IP (e.g. 192.168.1.100).");
return;
}
const consolesBeforeConnect = getSavedPs3ConsolesForUser();
window.__ps3ConsoleIdentityCheck = true;
if (!readSavedPs3ConsoleStorage(null,STORAGE_KEY_SAVED_PS3_CONSOLES)) writeSavedPs3ConsolesForUser(null,consolesBeforeConnect);

const globalIcon = document.getElementById('global-status-icon');
if (globalIcon) {
globalIcon.className = "fas fa-circle-notch fa-spin status-dot-base status-dot-connecting";
globalIcon.style.color = "orange";
}

try {
const controller = new AbortController();
const timeoutId = setTimeout(() => controller.abort(),3000);

await fetch(`http://${ip}/`,{mode:'no-cors',signal:controller.signal});
clearTimeout(timeoutId);

saveState('ps3_ip',ip);
try {
const activeUserForIpSync = localStorage.getItem('psn_username');
if (activeUserForIpSync) safeLocalStorageSet(`${activeUserForIpSync}_ps3_ip`,ip);
safeLocalStorageSet('ps3_ip',ip);
if (typeof markProfileSettingsChanged === 'function') markProfileSettingsChanged();
} catch (ipSyncErr) {console.warn('[PS3 IP Sync] Could not sync connected IP:',ipSyncErr);}
_lastConnectionState = true;
window.psnRefreshChatPlaying?.();

if (globalIcon) {
globalIcon.className = "fas fa-circle status-dot-base status-dot-connected";
globalIcon.style.color = "#4caf50";
}
syncBrowseRemoteDownloadStatusFromIpDot();

playUiSuccess();
sendConnectionPopup(ip);

if (!suppressSuccess) {
showToastNotification(
"Console Linked",
"You can now download content directly to your console by clicking the download icon in the Store."
);
}

checkTrophyProgress('connect_ps3',1);
scheduleAutomaticPs3ScanAfterConnect(ip);
if (typeof updateConsoleDashboardUI === 'function') updateConsoleDashboardUI();

if (typeof syncCompanionPluginOnConnect === 'function') {
syncCompanionPluginOnConnect(ip);
}
if (typeof syncFpsCounterOnConnect === 'function') {
syncFpsCounterOnConnect(ip);
}

if (typeof window.refreshCategoryDot === 'function') {
window.refreshCategoryDot('favorites');
} else if (favoritesLibrary.length > 0) {
const favDot = document.getElementById('fav-dot');
if (favDot) favDot.style.display = 'block';
}

if (typeof onConnectionChanged === 'function') {
onConnectionChanged(true);
} else {
if (typeof updateFavoritesLibraryUI === 'function') updateFavoritesLibraryUI(true);
if (document.getElementById('subview-files')?.style.display === 'block' && typeof explorePath === 'function') explorePath('/');
}

startConnectionMonitor();
void reconcileConnectedPs3Console(ip,{promptIfNew:true})
.catch(error => console.warn('[PS3 Console Identity]',error))
.finally(() => {window.__ps3ConsoleIdentityCheck = false;});

} catch (err) {
window.__ps3ConsoleIdentityCheck = false;
if (!silent) console.warn("Connection failed:",err);
if (globalIcon) {
globalIcon.className = "fas fa-circle status-dot-base status-dot-disconnected";
globalIcon.style.color = "#ff4444";
}
syncBrowseRemoteDownloadStatusFromIpDot();
_lastConnectionState = false;

const favDot = document.getElementById('fav-dot');
if (favDot) favDot.style.display = 'none';

if (typeof onConnectionChanged === 'function') {
onConnectionChanged(false);
} else {
refreshPS3Library();
updateFavoritesLibraryUI();
if (typeof updateConsoleDashboardUI === 'function') updateConsoleDashboardUI();
}

const isFirefox = navigator.userAgent.toLowerCase().includes('firefox');
if (!silent) {
if (isFirefox) {
alert(`Failed to connect to ${ip}!\n\nFirefox is blocking the connection to the PS3™ due to security rules (Mixed Content).`);
} else {
alert(`Failed to connect to ${ip}!\nPlease verify that the PS3™ is turned on and webMAN is running.`);
}
}
} finally {
window.ps3ConnectInProgress = false;
}
}

function getSavedPs3IpForCurrentUser(username = null) {
const activeConsole = getActiveSavedPs3Console(username);
if (activeConsole?.ip) return activeConsole.ip;
return getLegacyPs3IpForUser(username);
}

function escapePs3ConsoleHtml(value) {
return String(value == null ? '':value).replace(/[&<>"']/g,char => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[char]));
}

function getUniquePs3ConsoleId(list,ip = '') {
const used = new Set((Array.isArray(list) ? list:[]).map(item => item.id));
let base = normalizeSavedPs3ConsoleId('',ip,0);
if (!used.has(base)) return base;
let index = 2;
while (used.has(`${base}-${index}`) && index < 100) index++;
return `${base}-${index}`.slice(0,72);
}

function persistCurrentPs3ConsoleSelection(consoleId,ip,options = {}) {
const user = String(localStorage.getItem('psn_username') || '').trim();
writeActivePs3ConsoleIdForUser(user,consoleId || '');
const cleanIp = normalizeSavedPs3ConsoleIp(ip);
if (cleanIp) {
if (user) setPs3ConsoleStorageValue(`${user}_ps3_ip`,cleanIp);
setPs3ConsoleStorageValue('ps3_ip',cleanIp);
if (typeof saveState === 'function') saveState('ps3_ip',cleanIp);
}
if (options.sync !== false && typeof markProfileSettingsChanged === 'function') markProfileSettingsChanged();
return cleanIp;
}

function updatePs3ConsoleHeaderUi() {
const input = document.getElementById('ps3-ip');
const button = document.getElementById('ps3-console-menu-btn');
const bar = input?.closest('.ip-bar');
if (!button) return;
const active = getActiveSavedPs3Console();
const currentIp = normalizeSavedPs3ConsoleIp(input?.value || '');
const matchesActive = !!(active && currentIp && active.ip === currentIp);
button.classList.toggle('ps3-console-has-active',matchesActive);
button.classList.toggle('ps3-console-ip-different',!!(active && currentIp && active.ip !== currentIp));
button.title = active ? `${active.name} • ${active.ip}`:'Saved PS3™ Consoles';
button.setAttribute('aria-label',active ? `Saved PS3 Consoles. Active: ${active.name}`:'Saved PS3 Consoles');
if (bar) {
if (active && matchesActive) bar.dataset.ps3ConsoleName = active.name;
else delete bar.dataset.ps3ConsoleName;
}
const popover = document.getElementById('ps3-console-popover');
if (popover && !popover.hidden) renderPs3ConsolePopover();
}
window.updatePs3ConsoleHeaderUi = updatePs3ConsoleHeaderUi;

window.handlePs3IpInputChanged = function() {
updatePs3ConsoleHeaderUi();
window.refreshRevivedInstalledFilter?.();
};

function ensurePs3ConsolePopover() {
let popover = document.getElementById('ps3-console-popover');
if (popover) return popover;
popover = document.createElement('div');
popover.id = 'ps3-console-popover';
popover.className = 'ps3-console-popover';
popover.hidden = true;
popover.setAttribute('role','dialog');
popover.setAttribute('aria-label','Saved PS3 Consoles');
document.body.appendChild(popover);
return popover;
}

function positionPs3ConsolePopover() {
const popover = document.getElementById('ps3-console-popover');
if (!popover || popover.hidden) return;
const anchor = document.querySelector('.ip-bar');
if (!anchor) return;
const rect = anchor.getBoundingClientRect();
const width = Math.min(330,Math.max(240,window.innerWidth - 20));
const left = Math.max(8,Math.min(window.innerWidth - width - 8,rect.right - width));
popover.style.width = `${width}px`;
popover.style.left = `${left}px`;
popover.style.top = `${Math.min(window.innerHeight - 12,rect.bottom + 8)}px`;
requestAnimationFrame(() => {
if (popover.hidden) return;
const height = popover.getBoundingClientRect().height;
if (rect.bottom + 8 + height > window.innerHeight - 8 && rect.top - height - 8 > 8) popover.style.top = `${rect.top - height - 8}px`;
});
}

function renderPs3ConsolePopover() {
const popover = ensurePs3ConsolePopover();
const consoles = getSavedPs3ConsolesForUser();
const activeId = getActivePs3ConsoleIdForUser(null,consoles);
const currentIp = normalizeSavedPs3ConsoleIp(document.getElementById('ps3-ip')?.value || '');
const connected = _lastConnectionState === true && document.getElementById('global-status-icon')?.classList.contains('status-dot-connected');
const currentSaved = currentIp ? consoles.find(item => item.ip === currentIp):null;
const rows = consoles.map(item => {
const active = item.id === activeId;
const live = connected && active && currentIp === item.ip;
return `<div class="ps3-console-row${active ? ' is-active':''}${live ? ' is-connected':''}" role="button" tabindex="0" data-console-id="${escapePs3ConsoleHtml(item.id)}" onmouseenter="if(typeof playUiHover === 'function') playUiHover()" onclick="selectSavedPs3Console(this.dataset.consoleId)" onkeydown="if(event.key==='Enter'||event.key===' '){event.preventDefault();selectSavedPs3Console(this.dataset.consoleId);}">
				<span class="ps3-console-state"></span>
				<div class="ps3-console-row-main" data-no-translate="true" translate="no"><div class="ps3-console-row-name"><span>${escapePs3ConsoleHtml(item.name)}</span>${active ? '<span class="ps3-console-active-pill">Active</span>':''}</div><div class="ps3-console-row-ip">${escapePs3ConsoleHtml(item.ip)}</div></div>
				<div class="ps3-console-row-actions">
					<button type="button" class="ps3-console-row-action" title="Edit" aria-label="Edit console" onmouseenter="if(typeof playUiArrow === 'function') playUiArrow()" onclick="event.stopPropagation(); openPs3ConsoleEditor('${escapePs3ConsoleHtml(item.id)}')"><i class="fas fa-pen"></i></button>
					<button type="button" class="ps3-console-row-action delete" title="Delete" aria-label="Delete console" onmouseenter="if(typeof playUiArrow === 'function') playUiArrow()" onclick="event.stopPropagation(); deleteSavedPs3Console('${escapePs3ConsoleHtml(item.id)}')"><i class="fas fa-trash"></i></button>
				</div>
			</div>`;
}).join('');
const canSaveCurrent = !!(currentIp && !currentSaved && consoles.length < PS3_SAVED_CONSOLES_MAX);
const previousCount = Number(popover.dataset.consoleCount);
popover.dataset.consoleCount = String(consoles.length);
popover.innerHTML = `<div class="ps3-console-popover-header"><div class="ps3-console-popover-title"><i class="fas fa-gamepad"></i><span>Saved Consoles</span></div><span class="ps3-console-popover-count" title="${consoles.length} saved console${consoles.length === 1 ? '':'s'}" onmouseenter="if(typeof playUiHover === 'function') playUiHover()">${consoles.length}</span></div>
			<div class="ps3-console-popover-list psn-scrollbar-polished">${rows || '<div class="ps3-console-empty">Save your PS3™ consoles here to switch between them without retyping the IP.</div>'}</div>
			<div class="ps3-console-popover-footer">${canSaveCurrent ? '<button type="button" onmouseenter="if(window.playUiHover) playUiHover()" onclick="openPs3ConsoleEditor(\'\', { useCurrentIp:true })"><i class="fas fa-bookmark"></i><span>Save Current</span></button>':''}<button type="button" class="ps3-console-add-btn" onmouseenter="if(typeof playUiHover === 'function') playUiHover()" onclick="openPs3ConsoleEditor()"><i class="fas fa-plus"></i><span>Add Console</span></button></div>`;
if (Number.isFinite(previousCount) && previousCount !== consoles.length) {
const countPill = popover.querySelector('.ps3-console-popover-count');
if (countPill) {
countPill.classList.add('count-bump');
setTimeout(() => countPill.classList.remove('count-bump'),380);
}
}
if (typeof window.scheduleInterfaceTranslationScan === 'function') window.scheduleInterfaceTranslationScan(popover);
positionPs3ConsolePopover();
}

window.closePs3ConsoleMenu = function() {
const popover = document.getElementById('ps3-console-popover');
const button = document.getElementById('ps3-console-menu-btn');
if (button) {button.classList.remove('ps3-console-menu-open');button.setAttribute('aria-expanded','false');}
if (!popover || popover.hidden) return;
popover.classList.remove('show');
clearTimeout(popover._hideTimer);
popover._hideTimer = setTimeout(() => {
if (popover.classList.contains('show')) return;
popover.hidden = true;
window.removeEventListener('resize',positionPs3ConsolePopover);
window.removeEventListener('scroll',positionPs3ConsolePopover,true);
},150);
};

window.togglePs3ConsoleMenu = function(event) {
if (event) {event.preventDefault();event.stopPropagation();}
const popover = ensurePs3ConsolePopover();
const button = document.getElementById('ps3-console-menu-btn');
if (!popover.hidden && popover.classList.contains('show')) {closePs3ConsoleMenu();return;}
clearTimeout(popover._hideTimer);
renderPs3ConsolePopover();
popover.style.visibility = 'hidden';
popover.hidden = false;
window.addEventListener('resize',positionPs3ConsolePopover,{passive:true});
window.addEventListener('scroll',positionPs3ConsolePopover,{passive:true,capture:true});
positionPs3ConsolePopover();
requestAnimationFrame(() => {
popover.style.visibility = '';
popover.classList.add('show');
button?.classList.add('ps3-console-menu-open');
button?.setAttribute('aria-expanded','true');
positionPs3ConsolePopover();
});
};

function persistPs3ConsoleRosterOnServer(consoles,activeId) {
return new Promise(resolve => {
if (!window.isProfileLoaded || typeof socketChat === 'undefined' || !socketChat || !socketChat.connected) {
resolve({ok:false,error:'Connect to the server to save your console.'});
return;
}
const payload = {consoles:normalizeSavedPs3Consoles(consoles),activeId:String(activeId || '')};
let settled = false;
let timer = null;
const finish = response => {
if (settled) return;
settled = true;
clearTimeout(timer);
resolve(response && typeof response === 'object' ? response:{ok:false,error:'The server did not confirm the save.'});
};
try {
if (typeof socketChat.timeout === 'function') {
socketChat.timeout(9000).emit('ps3_consoles_save',payload,(err,response) => finish(err ? {ok:false,error:'Server response timed out. Try again.'}:response));
} else {
timer = setTimeout(() => finish({ok:false,error:'Server response timed out. Try again.'}),9000);
socketChat.emit('ps3_consoles_save',payload,finish);
}
} catch (err) {finish({ok:false,error:'Could not send the console list to the server.'});}
});
}

function ensurePs3ConsoleEditorModal() {
let overlay = document.getElementById('ps3-console-editor-modal');
if (overlay) return overlay;
overlay = document.createElement('div');
overlay.id = 'ps3-console-editor-modal';
overlay.className = 'sys-modal-overlay ps3-console-editor-modal';
overlay.setAttribute('role','dialog');
overlay.setAttribute('aria-modal','true');
overlay.setAttribute('aria-labelledby','ps3-console-editor-title');
overlay.innerHTML = `<div class="sys-modal-content"><div class="sys-modal-header"><h2><i class="fas fa-gamepad"></i><span id="ps3-console-editor-title">Add Console</span></h2><button type="button" class="sys-modal-close ps3-console-editor-dismiss" onmouseenter="if(typeof playUiHover === 'function') playUiHover()" onclick="closePs3ConsoleEditor()" aria-label="Close"><i class="fas fa-times"></i></button></div><div class="sys-modal-body"><div class="ps3-console-editor-form"><div class="ps3-console-editor-field"><label for="ps3-console-name-input">Console name</label><input id="ps3-console-name-input" type="text" maxlength="32" autocomplete="off" placeholder="e.g. Living Room PS3" data-no-translate="true" translate="no" onmouseenter="if(typeof playUiTextField === 'function') playUiTextField()"></div><div class="ps3-console-editor-field"><label for="ps3-console-ip-input">PS3™ IP</label><input id="ps3-console-ip-input" type="text" inputmode="decimal" pattern="[0-9\.]*" maxlength="15" autocomplete="off" placeholder="192.168.1.100" data-no-translate="true" translate="no" onmouseenter="if(typeof playUiTextField === 'function') playUiTextField()" oninput="formatIPInput(this)"></div><div class="ps3-console-editor-hint">The selected console becomes the active target for Library, File Manager and console controls.</div><div id="ps3-console-editor-feedback" class="ps3-console-editor-feedback" role="status" aria-live="polite" hidden></div><div class="ps3-console-editor-actions ps5-btn-group"><button type="button" class="ps5-pill-btn ps5-pill-secondary ps3-console-editor-dismiss" onmouseenter="if(typeof playUiHover === 'function') playUiHover()" onclick="closePs3ConsoleEditor()">Cancel</button><button type="button" class="ps5-pill-btn ps5-pill-primary ps3-console-editor-save" onmouseenter="if(typeof playUiHover === 'function') playUiHover()" onclick="savePs3ConsoleEditor()">Save</button></div></div></div></div>`;
overlay.addEventListener('click',event => {if (event.target === overlay) closePs3ConsoleEditor();});
overlay.addEventListener('keydown',event => {
if (event.key === 'Enter' && event.target?.matches('#ps3-console-name-input, #ps3-console-ip-input')) {
event.preventDefault();
savePs3ConsoleEditor();
}
});
document.body.appendChild(overlay);
if (typeof window.scheduleInterfaceTranslationScan === 'function') window.scheduleInterfaceTranslationScan(overlay);
return overlay;
}

window.openPs3ConsoleEditor = function(consoleId = '',options = {}) {
const pending = document.getElementById('ps3-console-editor-modal');
if (pending?.classList.contains('show') && pending.dataset.required === '1') return;
closePs3ConsoleMenu();
const consoles = getSavedPs3ConsolesForUser();
const existing = consoles.find(item => item.id === String(consoleId || '')) || null;
if (!existing && consoles.length >= PS3_SAVED_CONSOLES_MAX) {
alert(`You can save up to ${PS3_SAVED_CONSOLES_MAX} consoles.`);
return;
}
const overlay = ensurePs3ConsoleEditorModal();
overlay.dataset.required = options.required === true ? '1':'0';
overlay.dataset.saving = '0';
overlay.dataset.consoleId = existing?.id || '';
overlay.dataset.owner = String(localStorage.getItem('psn_username') || '');
overlay.dataset.psidHash = normalizePs3IdentityHash(options.psidHash || '');
overlay.dataset.identityIp = normalizeSavedPs3ConsoleIp(document.getElementById('ps3-ip')?.value || '');
const title = document.getElementById('ps3-console-editor-title');
const nameInput = document.getElementById('ps3-console-name-input');
const ipInput = document.getElementById('ps3-console-ip-input');
const feedback = document.getElementById('ps3-console-editor-feedback');
const saveButton = overlay.querySelector('.ps3-console-editor-save');
if (title) title.textContent = existing ? 'Edit Console':(options.required ? 'Name Your PS3':'Add Console');
if (nameInput) nameInput.value = existing?.name || '';
if (ipInput) ipInput.value = existing?.ip || (options.useCurrentIp ? normalizeSavedPs3ConsoleIp(document.getElementById('ps3-ip')?.value || ''):'');
if (feedback) {feedback.textContent = '';feedback.hidden = true;}
if (saveButton) {saveButton.disabled = false;saveButton.textContent = 'Save';}
overlay.classList.add('show');
requestAnimationFrame(() => {if (overlay.classList.contains('show')) nameInput?.focus({preventScroll:true});});
};

window.closePs3ConsoleEditor = function(force = false) {
const overlay = document.getElementById('ps3-console-editor-modal');
if (!overlay || (overlay.dataset.required === '1' && force !== true) || overlay.dataset.saving === '1') return false;
overlay.classList.remove('show');
overlay.dataset.required = '0';
return true;
};

window.savePs3ConsoleEditor = async function() {
const overlay = document.getElementById('ps3-console-editor-modal');
if (!overlay || overlay.dataset.saving === '1') return false;
const consoles = getSavedPs3ConsolesForUser();
const editingId = String(overlay.dataset.consoleId || '');
const existingIndex = editingId ? consoles.findIndex(item => item.id === editingId):-1;
const name = normalizeSavedPs3ConsoleName(document.getElementById('ps3-console-name-input')?.value || '','');
const ip = normalizeSavedPs3ConsoleIp(document.getElementById('ps3-console-ip-input')?.value || '');
const feedback = document.getElementById('ps3-console-editor-feedback');
const showError = message => {
if (feedback) {feedback.textContent = message;feedback.hidden = false;}
return false;
};
if (!name) return showError('Enter a name for this console.');
if (!ip) return showError('Enter a valid PS3™ IP address.');
const duplicate = consoles.find((item,index) => item.ip === ip && index !== existingIndex);
if (duplicate) return showError(`This IP is already saved as ${duplicate.name}.`);
if (existingIndex < 0 && consoles.length >= PS3_SAVED_CONSOLES_MAX) return showError(`You can save up to ${PS3_SAVED_CONSOLES_MAX} consoles.`);
const previous = existingIndex >= 0 ? {...consoles[existingIndex]}:null;
const id = previous?.id || getUniquePs3ConsoleId(consoles,ip);
const connectedIdentity = window.__ps3ConnectedIdentity;
const connectedHash = _lastConnectionState === true && connectedIdentity?.ip === ip && connectedIdentity?.username === String(localStorage.getItem('psn_username') || '') ? normalizePs3IdentityHash(connectedIdentity.psidHash):'';
const oldHash = previous?.ip === ip ? normalizePs3IdentityHash(previous.psidHash):'';
const psidHash = connectedHash || (overlay.dataset.identityIp === ip ? normalizePs3IdentityHash(overlay.dataset.psidHash):'') || oldHash;
if (psidHash && consoles.some((item,index) => index !== existingIndex && item.psidHash === psidHash)) return showError('This PS3 is already in your saved consoles.');
const nextEntry = {id,name,ip,...(psidHash ? {psidHash}:{})};
if (existingIndex >= 0) consoles[existingIndex] = nextEntry;
else consoles.push(nextEntry);
const activeId = getActivePs3ConsoleIdForUser(null,getSavedPs3ConsolesForUser());
const shouldSelect = existingIndex < 0 || activeId === id;
const nextActiveId = shouldSelect ? id:activeId;
const saveButton = overlay.querySelector('.ps3-console-editor-save');
overlay.dataset.saving = '1';
if (feedback) {feedback.textContent = '';feedback.hidden = true;}
if (saveButton) {saveButton.disabled = true;saveButton.innerHTML = '<i class="fas fa-spinner fa-spin"></i> Saving';}
let result;
try {result = await persistPs3ConsoleRosterOnServer(consoles,nextActiveId);}
finally {
overlay.dataset.saving = '0';
if (saveButton) {saveButton.disabled = false;saveButton.textContent = 'Save';}
}
if (!result?.ok) return showError(result?.error || 'Could not save your PS3 on the server. Try again.');
const owner = String(localStorage.getItem('psn_username') || '');
if (!owner || owner !== overlay.dataset.owner) return showError('Your session changed. Please sign in again.');
const savedConsoles = writeSavedPs3ConsolesForUser(owner,result.consoles || consoles);
if (typeof setProfileSettingsUpdatedAtForUser === 'function') setProfileSettingsUpdatedAtForUser(localStorage.getItem('psn_username'),result.settingsUpdatedAt);
if (shouldSelect) writeActivePs3ConsoleIdForUser(null,nextActiveId);
closePs3ConsoleEditor(true);
if (shouldSelect) {
const inputIp = normalizeSavedPs3ConsoleIp(document.getElementById('ps3-ip')?.value || '');
const connected = _lastConnectionState === true && inputIp === ip;
if (connected) {
persistCurrentPs3ConsoleSelection(id,ip,{sync:false});
updatePs3ConsoleHeaderUi();
if (typeof showToastNotification === 'function') showToastNotification('Console Saved',`${name} was saved to your account.`);
} else {
selectSavedPs3Console(id,{forceReconnect:!!(previous && previous.ip !== ip) || existingIndex < 0});
}
} else {
updatePs3ConsoleHeaderUi();
renderPs3ConsolePopover();
if (typeof showToastNotification === 'function') showToastNotification('Console Saved',`${name} was updated on the server.`);
}
return savedConsoles.some(item => item.id === id);
};

window.deleteSavedPs3Console = async function(consoleId) {
const consoles = getSavedPs3ConsolesForUser();
const target = consoles.find(item => item.id === String(consoleId || ''));
if (!target) return false;
if (!confirm(`Remove ${target.name} from saved consoles?\n\n${target.ip}`)) return false;

const popover = document.getElementById('ps3-console-popover');
const row = popover ? Array.from(popover.querySelectorAll('.ps3-console-row[data-console-id]')).find(node => String(node.dataset.consoleId || '') === String(target.id || '')) || null:null;
if (row && !row.classList.contains('is-deleting')) {
if (typeof playUiBack === 'function') playUiBack();
row.style.height = `${Math.ceil(row.getBoundingClientRect().height)}px`;
row.style.minHeight = '0';
void row.offsetHeight;
row.classList.add('is-deleting');
await new Promise(resolve => setTimeout(resolve,230));
}

const activeId = getActivePs3ConsoleIdForUser(null,consoles);
const next = consoles.filter(item => item.id !== target.id);
const nextActiveId = activeId === target.id ? '':activeId;
const result = await persistPs3ConsoleRosterOnServer(next,nextActiveId);
if (!result?.ok) {
if (row) {row.classList.remove('is-deleting');row.style.height = '';row.style.minHeight = '';}
if (typeof showToastNotification === 'function') showToastNotification('Save Failed',result?.error || 'Could not remove console on the server.');
return false;
}
writeSavedPs3ConsolesForUser(null,result.consoles || next);
if (typeof setProfileSettingsUpdatedAtForUser === 'function') setProfileSettingsUpdatedAtForUser(localStorage.getItem('psn_username'),result.settingsUpdatedAt);
if (activeId === target.id) {
clearIPMemory({preserveSavedConsoles:true,skipProfileSync:true,clearActiveSelection:true,silent:true});
} else {
writeActivePs3ConsoleIdForUser(null,activeId);
}
updatePs3ConsoleHeaderUi();
renderPs3ConsolePopover();
if (typeof showToastNotification === 'function') showToastNotification('Console Removed',`${target.name} was removed from saved consoles.`);
return true;
};

window.selectSavedPs3Console = async function(consoleId,options = {}) {
const consoles = getSavedPs3ConsolesForUser();
const target = consoles.find(item => item.id === String(consoleId || ''));
if (!target || window.ps3ConnectInProgress) return false;
closePs3ConsoleMenu();
const input = document.getElementById('ps3-ip');
const globalIcon = document.getElementById('global-status-icon');
const alreadyActive = getActivePs3ConsoleIdForUser(null,consoles) === target.id;
const alreadyConnected = !!(alreadyActive && input?.value === target.ip && _lastConnectionState === true && globalIcon?.classList.contains('status-dot-connected'));
if (alreadyConnected && options.forceReconnect !== true) {
if (typeof playUiClick === 'function') playUiClick();
updatePs3ConsoleHeaderUi();
return true;
}

if (_lastConnectionState === true || (input?.value && input.value !== target.ip)) {
clearIPMemory({preserveSavedConsoles:true,skipProfileSync:true,clearActiveSelection:false,silent:true});
}
writeActivePs3ConsoleIdForUser(null,target.id);
if (input) input.value = target.ip;
persistCurrentPs3ConsoleSelection(target.id,target.ip,{sync:true});
updatePs3ConsoleHeaderUi();
if (typeof showToastNotification === 'function') showToastNotification('Console Selected',`${target.name} • ${target.ip}`);
await connectAndRefresh({silent:!!options.silent,suppressSuccess:true});
return _lastConnectionState === true;
};

async function getConnectedPs3IdentityHash(ip) {
if (!window.crypto?.subtle || typeof TextEncoder === 'undefined') return '';
try {
const html = await fetchConsoleReadableText('/cpursx.ps3',4000,ip);
const psid = String(parseConsoleSystemInfoFromWebmanHtml(html).psid || '').replace(/\s+/g,'').toUpperCase();
if (!/^[0-9A-F]{32}$/.test(psid) || /^0{32}$/.test(psid) || /^F{32}$/.test(psid)) return '';
const user = String(localStorage.getItem('psn_username') || '');
const bytes = new TextEncoder().encode(`psn-console:${user}:${psid}`);
const digest = await window.crypto.subtle.digest('SHA-256',bytes);
return Array.from(new Uint8Array(digest),byte => byte.toString(16).padStart(2,'0')).join('');
} catch (error) {return '';}
}

async function reconcileConnectedPs3Console(ip,options = {}) {
const username = String(localStorage.getItem('psn_username') || '');
const revision = (window.__ps3ConsoleIdentityRevision || 0) + 1;
window.__ps3ConsoleIdentityRevision = revision;
const psidHash = await getConnectedPs3IdentityHash(ip);
if (revision !== window.__ps3ConsoleIdentityRevision ||
String(localStorage.getItem('psn_username') || '') !== username ||
normalizeSavedPs3ConsoleIp(document.getElementById('ps3-ip')?.value || '') !== ip ||
_lastConnectionState !== true) return;
window.__ps3ConnectedIdentity = {ip,psidHash,username};
const consoles = getSavedPs3ConsolesForUser(null,{migrateLegacy:false});
const byIdentity = psidHash ? consoles.find(item => item.psidHash === psidHash):null;
const byIp = consoles.find(item => item.ip === ip) || null;
const match = byIdentity || (byIp && (!psidHash || !byIp.psidHash || byIp.psidHash === psidHash) ? byIp:null);
if (match) {
const conflict = byIdentity && byIp && byIdentity.id !== byIp.id;
if (conflict) {
if (options.promptIfNew && typeof showToastNotification === 'function') showToastNotification('Console IP Conflict','This IP belongs to another saved console. Please review the saved consoles.');
return;
}
const changed = match.ip !== ip || (!!psidHash && match.psidHash !== psidHash);
if (changed) {
const index = consoles.findIndex(item => item.id === match.id);
consoles[index] = {...match,ip,...(psidHash ? {psidHash}:{})};
writeSavedPs3ConsolesForUser(null,consoles);
if (typeof markProfileSettingsChanged === 'function') markProfileSettingsChanged();
}
const active = getActivePs3ConsoleIdForUser(null,consoles);
if (active !== match.id || changed) {
persistCurrentPs3ConsoleSelection(match.id,ip,{sync:false});
if (typeof markProfileSettingsChanged === 'function') markProfileSettingsChanged();
}
updatePs3ConsoleHeaderUi();
return;
}
if (byIp && psidHash && byIp.psidHash && byIp.psidHash !== psidHash) {
if (options.promptIfNew && typeof showToastNotification === 'function') showToastNotification('Different Console Detected','This IP is saved to another PS3. Review your saved consoles before making changes.');
return;
}
if (options.promptIfNew && typeof openPs3ConsoleEditor === 'function') {
openPs3ConsoleEditor('',{useCurrentIp:true,psidHash,required:true});
}
}

function initializePs3ConsoleSelector() {
getSavedPs3ConsolesForUser();
getActivePs3ConsoleIdForUser();
updatePs3ConsoleHeaderUi();
if (window.__ps3ConsoleSelectorEventsBound) return;
window.__ps3ConsoleSelectorEventsBound = true;
document.addEventListener('click',event => {
const popover = document.getElementById('ps3-console-popover');
if (!popover || popover.hidden) return;
if (popover.contains(event.target) || event.target.closest?.('.ip-bar')) return;
closePs3ConsoleMenu();
},true);
document.addEventListener('keydown',event => {
if (event.key !== 'Escape') return;
const editor = document.getElementById('ps3-console-editor-modal');
if (editor?.classList.contains('show')) {event.preventDefault();event.stopImmediatePropagation();if (editor.dataset.required !== '1') closePs3ConsoleEditor();return;}
const popover = document.getElementById('ps3-console-popover');
if (popover && !popover.hidden) {
event.preventDefault();
event.stopImmediatePropagation();
closePs3ConsoleMenu();
}
},true);
}
window.initializePs3ConsoleSelector = initializePs3ConsoleSelector;

function scheduleSavedPs3Reconnect(username = null,delayMs = 900,attempt = 0) {
clearTimeout(window.ps3SavedReconnectTimer);
window.ps3SavedReconnectTimer = setTimeout(() => {
const savedIp = getSavedPs3IpForCurrentUser(username);
const ipInput = document.getElementById('ps3-ip');
if (!savedIp || !ipInput || !isValidIP(savedIp)) return;
ipInput.value = savedIp;

if (typeof isUserSessionReadyForConsole === 'function' && !isUserSessionReadyForConsole()) {
if (attempt < 8) scheduleSavedPs3Reconnect(username,700,attempt + 1);
return;
}

const globalIcon = document.getElementById('global-status-icon');
const alreadyConnected = !!(_lastConnectionState === true && globalIcon && globalIcon.classList.contains('status-dot-connected'));
if (alreadyConnected || window.ps3ConnectInProgress) return;
connectAndRefresh({silent:true,suppressSuccess:true});
},Number(delayMs) || 900);
}
window.scheduleSavedPs3Reconnect = scheduleSavedPs3Reconnect;

window.showToastNotification = function(title,description,options = {}) {
const opts = options && typeof options === 'object' ? options:{};
if (typeof opts.isCurrent === 'function' && !opts.isCurrent()) return null;
const activeUndo = window.__psnPendingUndoAction;
const request = () => ({title:String(title || ''),description:String(description || ''),options:{...opts}});
if (activeUndo && opts.undoToken !== activeUndo.token) {
window.__psnQueuedToast = request();
return document.getElementById('android-toast');
}

const oldToast = document.getElementById('android-toast');
if (oldToast) {
if (typeof oldToast.__psnClose === 'function') oldToast.__psnClose(true);
else oldToast.remove();
}

const toast = document.createElement('div');
toast.id = 'android-toast';
const duration = Math.max(1200,Math.min(12000,Number(opts.duration) || 6000));
const hasAction = !!String(opts.actionLabel || '').trim() && typeof opts.onAction === 'function';
const linkText = String(opts.linkText || '');
const linkIndex = linkText && typeof opts.onLink === 'function' ? String(description || '').indexOf(linkText):-1;
toast.style.cssText = `
			position: fixed;
			bottom: 35px;
			left: 50%;
			transform: translateX(-50%) translateY(20px);
			background: rgba(20, 20, 25, 0.7);
			backdrop-filter: blur(calc(20px * var(--psn-ui-blur-scale,1)));
			-webkit-backdrop-filter: blur(calc(20px * var(--psn-ui-blur-scale,1)));
			color: #fff;
			padding: ${hasAction ? '11px 18px 13px':'12px 30px'};
			border-radius: 50px;
			z-index: 999999;
			pointer-events: ${hasAction || linkIndex >= 0 ? 'auto':'none'};
			border: 1px solid rgba(255, 255, 255, 0.1);
			box-shadow: 0 8px 32px rgba(0, 0, 0, 0.5);
			display: flex;
			align-items: center;
			justify-content: center;
			gap: ${hasAction ? '14px':'0'};
			max-width: min(92vw, 640px);
			width: fit-content;
			opacity: 0;
			overflow: hidden;
			transition: opacity 0.3s ease, transform 0.4s cubic-bezier(0.175, 0.885, 0.32, 1.275);
		`;

const textWrap = document.createElement('div');
textWrap.style.cssText = 'min-width:0; display:flex; flex-direction:column; align-items:center; text-align:center;';
if (description) {
const titleEl = document.createElement('div');
titleEl.style.cssText = 'font-weight:800; color:var(--ps-blue); font-size:11px; text-transform:uppercase; letter-spacing:1px; margin-bottom:2px;';
titleEl.textContent = String(title || '');
const descriptionEl = document.createElement('div');
descriptionEl.style.cssText = 'font-size:12px; color:rgba(255,255,255,.9); font-weight:500; line-height:1.3;';
const detail = String(description || '');
if (linkIndex >= 0) {
const link = document.createElement('button');
link.type = 'button';
link.className = 'toast-reward-link';
link.textContent = linkText;
link.setAttribute('translate','no');
link.onmouseenter = () => {if (typeof playUiArrow === 'function') playUiArrow();};
link.onclick = event => {
event.stopPropagation();
if (typeof playUiClick === 'function') playUiClick();
toast.__psnClose?.(false);
opts.onLink();
};
descriptionEl.append(detail.slice(0,linkIndex),link,detail.slice(linkIndex + linkText.length));
} else descriptionEl.textContent = detail;
textWrap.append(titleEl,descriptionEl);
} else {
const titleEl = document.createElement('div');
titleEl.style.cssText = 'font-size:13px; font-weight:500;';
titleEl.textContent = String(title || '');
textWrap.appendChild(titleEl);
}
toast.appendChild(textWrap);

if (hasAction) {
const action = document.createElement('button');
action.type = 'button';
action.className = 'ps5-pill-btn ps5-pill-secondary';
action.textContent = String(opts.actionLabel || 'UNDO');
action.style.cssText = 'flex:0 0 auto; min-width:auto; min-height:28px; height:28px; padding:0 11px; font-size:9px; letter-spacing:.7px; text-transform:uppercase; border-color:rgba(255,255,255,.24); background:rgba(255,255,255,.09);';
action.onmouseenter = () => {if (typeof playUiArrow === 'function') playUiArrow();};
action.addEventListener('click',event => {
event.preventDefault();
event.stopPropagation();
if (action.disabled) return;
action.disabled = true;
if (typeof playUiBack === 'function') playUiBack();
try {opts.onAction();} catch (err) {console.warn('[UNDO TOAST]',err);}
if (typeof toast.__psnClose === 'function') toast.__psnClose(false);
},{once:true});
toast.appendChild(action);
}

let progressAnimation = null;
if (opts.progress === true) {
const track = document.createElement('div');
track.style.cssText = 'position:absolute; left:14px; right:14px; bottom:3px; height:2px; border-radius:999px; overflow:hidden; background:rgba(255,255,255,.08); pointer-events:none;';
const progress = document.createElement('div');
progress.style.cssText = 'width:100%; height:100%; border-radius:inherit; background:rgba(255,255,255,.72); transform-origin:left center;';
track.appendChild(progress);
toast.appendChild(track);
if (typeof progress.animate === 'function') {
progressAnimation = progress.animate([{transform:'scaleX(1)'},{transform:'scaleX(0)'}],{duration,easing:'linear',fill:'forwards'});
}
}

let closed = false;
let hideTimer = 0,enterFrame = 0,removeTimer = 0;
toast.__psnClose = function(immediate = false) {
if (closed) {
if (immediate) {clearTimeout(removeTimer);if (toast.parentNode) toast.remove();}
return;
}
closed = true;
toast.__psnClosed = true;
toast.style.pointerEvents = 'none';
clearTimeout(hideTimer);
if (enterFrame) {cancelAnimationFrame(enterFrame);enterFrame=0;}
if (progressAnimation) {try {progressAnimation.cancel();} catch (e) {}}
if (immediate) {
if (toast.parentNode) toast.remove();
return;
}
toast.style.opacity = '0';
toast.style.transform = 'translateX(-50%) translateY(10px)';
removeTimer = setTimeout(() => {
removeTimer = 0;
if (toast.parentNode) toast.remove();
},400);
};

document.body.appendChild(toast);
if (typeof window.scheduleInterfaceTranslationAfterUiChange === 'function') window.scheduleInterfaceTranslationAfterUiChange(toast);
enterFrame = requestAnimationFrame(() => {
enterFrame=0;
if(closed||!toast.isConnected)return;
toast.style.opacity = '1';
toast.style.transform = 'translateX(-50%) translateY(0)';
});
hideTimer = setTimeout(() => toast.__psnClose(false),duration);
return toast;
};

window.__psnPendingUndoAction = window.__psnPendingUndoAction || null;
window.__psnUndoSequence = Number(window.__psnUndoSequence || 0);
window.__psnQueuedToast = window.__psnQueuedToast || null;

window.finalizePsnUndoAction = function(mode = 'commit',token = '') {
const pending = window.__psnPendingUndoAction;
if (!pending || pending.settled || (token && pending.token !== token)) return false;
pending.settled = true;
clearTimeout(pending.timer);
window.__psnPendingUndoAction = null;
const callback = mode === 'undo' ? pending.undo:pending.commit;
try {
const result = typeof callback === 'function' ? callback():null;
if (result && typeof result.catch === 'function') result.catch(err => console.warn('[UNDO DELETE]',err));
} catch (err) {
console.warn('[UNDO DELETE]',err);
}
const queuedToast = window.__psnQueuedToast;
window.__psnQueuedToast = null;
if (queuedToast) {
setTimeout(() => {
if (typeof window.showToastNotification === 'function') window.showToastNotification(queuedToast.title,queuedToast.description,queuedToast.options);
},430);
}
return true;
};

window.schedulePsnUndoAction = function(options = {}) {
const opts = options && typeof options === 'object' ? options:{};
if (window.__psnPendingUndoAction) window.finalizePsnUndoAction('commit',window.__psnPendingUndoAction.token);
const token = `undo-${Date.now()}-${++window.__psnUndoSequence}`;
const duration = Math.max(3000,Math.min(10000,Number(opts.duration) || 5200));
let staged = null;
try {staged = typeof opts.stage === 'function' ? opts.stage():null;}
catch (err) {console.warn('[UNDO DELETE] Could not stage action:',err);return false;}
const pending = {
token,
settled:false,
timer:0,
commit:() => typeof opts.commit === 'function' ? opts.commit(staged):null,
undo:() => typeof opts.undo === 'function' ? opts.undo(staged):null
};
window.__psnPendingUndoAction = pending;
pending.timer = setTimeout(() => window.finalizePsnUndoAction('commit',token),duration);
window.showToastNotification(String(opts.title || 'Deleted'),String(opts.description || 'You can undo this action for a few seconds.'),{
duration,
actionLabel:String(opts.actionLabel || 'UNDO'),
progress:true,
undoToken:token,
onAction:() => window.finalizePsnUndoAction('undo',token)
});
return token;
};

if (!window.__psnUndoPageHideBound) {
window.__psnUndoPageHideBound = true;
window.addEventListener('pagehide',() => {
if (window.__psnPendingUndoAction) window.finalizePsnUndoAction('commit',window.__psnPendingUndoAction.token);
},{capture:true});
}

function snapshotPsnUndoRowStyle(row) {
if (!row || !row.style) return null;
const computed = window.getComputedStyle ? window.getComputedStyle(row):null;
const parent = row.parentElement;
const parentComputed = parent && window.getComputedStyle ? window.getComputedStyle(parent):null;
const layoutGap = parentComputed ? Math.max(0,parseFloat(parentComputed.rowGap || parentComputed.gap) || 0):0;
let previousVisible = row.previousElementSibling;
while (previousVisible && window.getComputedStyle && window.getComputedStyle(previousVisible).display === 'none') previousVisible = previousVisible.previousElementSibling;
let nextVisible = row.nextElementSibling;
while (nextVisible && window.getComputedStyle && window.getComputedStyle(nextVisible).display === 'none') nextVisible = nextVisible.nextElementSibling;
return {
row,
height:row.style.height,
opacity:row.style.opacity,
marginTop:row.style.marginTop,
marginBottom:row.style.marginBottom,
transform:row.style.transform,
filter:row.style.filter,
overflow:row.style.overflow,
pointerEvents:row.style.pointerEvents,
transition:row.style.transition,
transitionPriority:row.style.getPropertyPriority('transition'),
minHeight:row.style.minHeight,
flexShrink:row.style.flexShrink,
expandedHeight:Math.max(0,row.getBoundingClientRect().height),
computedOpacity:computed ? computed.opacity:'1',
computedMarginTop:computed ? computed.marginTop:'0px',
computedMarginBottom:computed ? computed.marginBottom:'0px',
layoutGap,
gapSide:layoutGap > 0 ? (previousVisible ? 'top':(nextVisible ? 'bottom':'')):''
};
}

window.stagePsnUndoRowCollapse = function(row) {
const snapshot = snapshotPsnUndoRowStyle(row);
if (!snapshot || !row.isConnected) return snapshot;
const height = Math.max(0,row.getBoundingClientRect().height);
const collapsedMarginTop = snapshot.gapSide === 'top' ? `-${snapshot.layoutGap}px`:'0px';
const collapsedMarginBottom = snapshot.gapSide === 'bottom' ? `-${snapshot.layoutGap}px`:'0px';
row.classList.add('psn-undo-delete-pending');
row.style.height = `${height}px`;
row.style.overflow = 'hidden';
row.style.minHeight = '0px';
row.style.flexShrink = '0';
row.style.pointerEvents = 'none';
row.style.transition = 'height .22s cubic-bezier(.2,.8,.2,1), opacity .18s ease, margin .22s cubic-bezier(.2,.8,.2,1), transform .18s ease, filter .18s ease';
void row.offsetHeight;
requestAnimationFrame(() => {
if (!row.isConnected || !row.classList.contains('psn-undo-delete-pending')) return;
row.style.height = '0px';
row.style.opacity = '0';
row.style.marginTop = collapsedMarginTop;
row.style.marginBottom = collapsedMarginBottom;
row.style.transform = snapshot.chatMotion ? 'scale(0.8) translateX(30px)':'scale(.985)';
row.style.filter = snapshot.chatMotion ? '':'brightness(.86)';
});
return snapshot;
};

window.flashPsnChatMessageAction = function(targetOrResolver,kind = 'edit',identity = '') {
const variant = kind === 'pin' ? 'pin':'edit';
const key = String(identity || '');
const now = Date.now();
const recent = window.__psnChatActionFlashAt || (window.__psnChatActionFlashAt = new Map());
if (key && now - (recent.get(key + ':' + variant) || 0) < 500) return false;
if (key) {recent.set(key + ':' + variant,now);if (recent.size > 100) recent.delete(recent.keys().next().value);}
requestAnimationFrame(() => {
const target = typeof targetOrResolver === 'function' ? targetOrResolver():targetOrResolver;
const bubble = target?.matches?.('.msg-bubble,.direct-message-bubble') ? target:target?.querySelector?.('.msg-bubble,.direct-message-bubble');
if (!bubble || !bubble.isConnected || window.matchMedia('(prefers-reduced-motion: reduce)').matches) return;
const computed = getComputedStyle(bubble);
bubble.style.setProperty('--psn-chat-feedback-base-border',computed.borderColor);
bubble.style.setProperty('--psn-chat-feedback-base-shadow',computed.boxShadow);
const cls = variant === 'pin' ? 'psn-chat-pinned-pulse':'psn-chat-edited-pulse';
bubble.classList.remove('psn-chat-pinned-pulse','psn-chat-edited-pulse');
void bubble.offsetWidth;
bubble.classList.add(cls);
const cleanup = () => {bubble.classList.remove(cls);bubble.style.removeProperty('--psn-chat-feedback-base-border');bubble.style.removeProperty('--psn-chat-feedback-base-shadow');};
bubble.addEventListener('animationend',event => {if (event.target === bubble && event.animationName === (variant === 'pin' ? 'psnChatPinConfirm':'psnChatEditConfirm')) cleanup();},{once:true});
setTimeout(() => {if (bubble.classList.contains(cls)) cleanup();},1100);
});
return true;
};

window.animatePsnUndoRestore = function(targetOrResolver,variant = 'row') {
const className = variant === 'card' ? 'psn-undo-restore-card':(variant === 'surface' ? 'psn-undo-restore-surface':'psn-undo-restore-row');
let attempts = 0;
const apply = () => {
let target = null;
try {target = typeof targetOrResolver === 'function' ? targetOrResolver():targetOrResolver;} catch (e) {target = null;}
if (!target || !target.classList || !target.isConnected) {
if (++attempts < 10) requestAnimationFrame(apply);
return;
}
target.classList.remove('psn-undo-restore-card','psn-undo-restore-row','psn-undo-restore-surface');
void target.offsetWidth;
target.classList.add(className);
let cleaned = false;
const cleanup = event => {
if (cleaned || (event && event.target !== target)) return;
cleaned = true;
target.classList.remove(className);
};
target.addEventListener('animationend',cleanup,{once:true});
setTimeout(cleanup,variant === 'card' ? 700:560);
};
requestAnimationFrame(apply);
return true;
};

window.restorePsnUndoRow = function(snapshot) {
const row = snapshot && snapshot.row;
if (!row || !row.style || !row.isConnected) return false;
if (snapshot.chatMotion === true) return restorePsnUndoChatRow(snapshot);
const restoreToken = (Number(row.__psnUndoRestoreToken) || 0) + 1;
row.__psnUndoRestoreToken = restoreToken;
row.classList.remove('psn-undo-delete-pending');
row.style.transition = 'none';
row.style.height = '0px';
row.style.opacity = '0';
row.style.marginTop = snapshot.gapSide === 'top' ? `-${Math.max(0,Number(snapshot.layoutGap) || 0)}px`:'0px';
row.style.marginBottom = snapshot.gapSide === 'bottom' ? `-${Math.max(0,Number(snapshot.layoutGap) || 0)}px`:'0px';
row.style.transform = 'scale(.985)';
row.style.filter = 'brightness(.86)';
row.style.overflow = 'hidden';
row.style.minHeight = '0px';
row.style.flexShrink = '0';
row.style.pointerEvents = 'none';
void row.offsetHeight;
row.style.transition = 'height .28s cubic-bezier(.2,.8,.2,1), opacity .24s ease, margin .28s cubic-bezier(.2,.8,.2,1), transform .26s cubic-bezier(.2,.8,.2,1), filter .26s ease';
requestAnimationFrame(() => {
if (!row.isConnected || row.__psnUndoRestoreToken !== restoreToken) return;
row.style.height = `${Math.max(0,Number(snapshot.expandedHeight) || row.scrollHeight)}px`;
row.style.opacity = snapshot.opacity || snapshot.computedOpacity || '1';
row.style.marginTop = snapshot.marginTop || snapshot.computedMarginTop || '0px';
row.style.marginBottom = snapshot.marginBottom || snapshot.computedMarginBottom || '0px';
row.style.transform = snapshot.transform || 'scale(1)';
row.style.filter = snapshot.filter || '';
});
setTimeout(() => {
if (!row.isConnected || row.__psnUndoRestoreToken !== restoreToken) return;
row.style.height = snapshot.height || '';
row.style.opacity = snapshot.opacity || '';
row.style.marginTop = snapshot.marginTop || '';
row.style.marginBottom = snapshot.marginBottom || '';
row.style.transform = snapshot.transform || '';
row.style.filter = snapshot.filter || '';
row.style.overflow = snapshot.overflow || '';
row.style.pointerEvents = snapshot.pointerEvents || '';
row.style.setProperty('transition',snapshot.transition || '',snapshot.transitionPriority || '');
row.style.minHeight = snapshot.minHeight || '';
row.style.flexShrink = snapshot.flexShrink || '';
},310);
return true;
};

function restorePsnUndoChatRowStyles(snapshot) {
const row = snapshot.row;
if (!row || !row.isConnected) return;
row.classList.remove('psn-undo-delete-pending');
row.style.height = snapshot.height;
row.style.opacity = snapshot.opacity;
row.style.marginTop = snapshot.marginTop;
row.style.marginBottom = snapshot.marginBottom;
row.style.transform = snapshot.transform;
row.style.filter = snapshot.filter;
row.style.overflow = snapshot.overflow;
row.style.pointerEvents = snapshot.pointerEvents;
row.style.setProperty('transition',snapshot.transition,snapshot.transitionPriority);
row.style.minHeight = snapshot.minHeight;
row.style.flexShrink = snapshot.flexShrink;
}

function getPsnUndoChatExitTransform(row) {
const own = row?.hasAttribute('data-chat-author')
? row.getAttribute('data-chat-author') === '1'
:row?.hasAttribute('data-direct-own')
? row.getAttribute('data-direct-own') === '1'
:!!row?.classList.contains('own');
return `scale(0.8) translateX(${own ? 30:-30}px)`;
}

function stagePsnUndoChatRow(row) {
if (!row || !row.isConnected) return null;
const snapshot = snapshotPsnUndoRowStyle(row);
snapshot.chatMotion = true;
snapshot.phase = 'exit';
snapshot.exitTimer = 0;
snapshot.collapseTimer = 0;
snapshot.restoreTimer = 0;
const token = (Number(row.__psnUndoMotionToken) || 0) + 1;
row.__psnUndoMotionToken = token;
row.classList.add('psn-undo-delete-pending');
row.classList.remove('msg-anim','chat-no-entry-anim');
row.style.pointerEvents = 'none';
row.style.setProperty('transition','opacity .4s ease, transform .4s ease','important');
void row.offsetWidth;
requestAnimationFrame(() => {
if (!row.isConnected || row.__psnUndoMotionToken !== token || snapshot.phase !== 'exit') return;
row.style.opacity = '0';
row.style.transform = getPsnUndoChatExitTransform(row);
});
snapshot.exitTimer = setTimeout(() => {
if (!row.isConnected || row.__psnUndoMotionToken !== token || snapshot.phase !== 'exit') return;
snapshot.phase = 'collapse';
row.style.height = `${snapshot.expandedHeight}px`;
row.style.overflow = 'hidden';
row.style.minHeight = '0px';
row.style.flexShrink = '0';
row.style.setProperty('transition','height .22s cubic-bezier(.2,.8,.2,1), margin .22s cubic-bezier(.2,.8,.2,1)','important');
void row.offsetHeight;
requestAnimationFrame(() => {
if (!row.isConnected || row.__psnUndoMotionToken !== token || snapshot.phase !== 'collapse') return;
row.style.height = '0px';
row.style.marginTop = snapshot.gapSide === 'top' ? `-${snapshot.layoutGap}px`:'0px';
row.style.marginBottom = snapshot.gapSide === 'bottom' ? `-${snapshot.layoutGap}px`:'0px';
});
snapshot.collapseTimer = setTimeout(() => {
if (row.__psnUndoMotionToken === token && snapshot.phase === 'collapse') snapshot.phase = 'collapsed';
},240);
},410);
return snapshot;
}

function restorePsnUndoChatRow(snapshot) {
const row = snapshot && snapshot.row;
if (!row || !row.isConnected) return false;
clearTimeout(snapshot.exitTimer);
clearTimeout(snapshot.collapseTimer);
clearTimeout(snapshot.restoreTimer);
const token = (Number(row.__psnUndoMotionToken) || 0) + 1;
row.__psnUndoMotionToken = token;
const wasCollapsing = snapshot.phase === 'collapse' || snapshot.phase === 'collapsed';
snapshot.phase = 'restore';
row.classList.remove('psn-undo-delete-pending');
if (!wasCollapsing) {
row.style.setProperty('transition','opacity .4s ease, transform .4s ease','important');
row.style.opacity = snapshot.opacity || snapshot.computedOpacity || '1';
row.style.transform = snapshot.transform || 'none';
snapshot.restoreTimer = setTimeout(() => {
if (row.__psnUndoMotionToken === token) restorePsnUndoChatRowStyles(snapshot);
},420);
return true;
}
const current = window.getComputedStyle(row);
row.style.setProperty('transition','none','important');
row.style.height = current.height;
row.style.marginTop = current.marginTop;
row.style.marginBottom = current.marginBottom;
row.style.opacity = '0';
row.style.transform = snapshot.transform || 'none';
void row.offsetHeight;
row.style.setProperty('transition','height .24s cubic-bezier(.2,.8,.2,1), margin .24s cubic-bezier(.2,.8,.2,1)','important');
requestAnimationFrame(() => {
if (!row.isConnected || row.__psnUndoMotionToken !== token) return;
row.style.height = `${snapshot.expandedHeight}px`;
row.style.marginTop = snapshot.marginTop || snapshot.computedMarginTop || '0px';
row.style.marginBottom = snapshot.marginBottom || snapshot.computedMarginBottom || '0px';
});
snapshot.restoreTimer = setTimeout(() => {
if (!row.isConnected || row.__psnUndoMotionToken !== token) return;
row.style.setProperty('transition','none','important');
row.style.overflow = snapshot.overflow || 'visible';
row.style.opacity = '0';
row.style.transform = getPsnUndoChatExitTransform(row);
void row.offsetHeight;
row.style.setProperty('transition','opacity .4s ease, transform .4s ease','important');
requestAnimationFrame(() => {
if (!row.isConnected || row.__psnUndoMotionToken !== token) return;
row.style.opacity = snapshot.opacity || snapshot.computedOpacity || '1';
row.style.transform = snapshot.transform || 'none';
});
snapshot.restoreTimer = setTimeout(() => {
if (row.__psnUndoMotionToken === token) restorePsnUndoChatRowStyles(snapshot);
},430);
},265);
return true;
}

window.stagePsnUndoChatMessageCollapse = function(row) {
if (!row || !row.isConnected) return {row:null,divider:null};
let divider = null;
if (!row.nextElementSibling) {
let cursor = row.previousElementSibling;
while (cursor) {
const isMessageRow = (cursor.id && String(cursor.id).indexOf('msg-row-') === 0) || cursor.classList.contains('direct-message-row');
if (isMessageRow) break;
if (cursor.classList.contains('date-divider')) {divider = cursor;break;}
cursor = cursor.previousElementSibling;
}
}
return {row:stagePsnUndoChatRow(row),divider:divider ? window.stagePsnUndoRowCollapse(divider):null};
};

window.restorePsnUndoChatMessageCollapse = function(snapshot) {
if (!snapshot) return false;
let restored = false;
if (snapshot.divider) restored = window.restorePsnUndoRow(snapshot.divider) || restored;
if (snapshot.row) restored = restorePsnUndoChatRow(snapshot.row) || restored;
return restored;
};

function clearIPMemory(options = {}) {
const preserveSavedConsoles = options.preserveSavedConsoles !== false;
const clearActiveSelection = options.clearActiveSelection !== false;
const skipProfileSync = options.skipProfileSync === true;
if (!options.silent && typeof playUiBack === 'function') playUiBack();

const ipInput = document.getElementById('ps3-ip');
const activeUser = localStorage.getItem('psn_username');

const searchBar = document.querySelector('.search-bar');
const isLibraryActive = document.getElementById('view-library')?.style.display === 'block';
const isGamesSubActive = document.getElementById('subview-games')?.style.display === 'block' ||
document.getElementById('subview-games')?.style.display === 'flex';

if (ipInput) ipInput.value = '';

if (isLibraryActive && isGamesSubActive && searchBar) {
searchBar.style.display = 'none';
}

stopConnectionMonitorRuntime();
ps3ConnectionMisses = 0;
ps3AutoScanBusy = false;
companionPluginLastLoadAt = 0;
_lastConnectionState = false;
window.myCurrentPS3Status = null;
window.psnRefreshChatPlaying?.();
ps3NoIpUiStable = true;

const globalIcon = document.getElementById('global-status-icon');
if (globalIcon) {
globalIcon.className = "fas fa-circle status-dot-base status-dot-disconnected";
globalIcon.style.color = "#ff4444";
}
syncBrowseRemoteDownloadStatusFromIpDot();
if (typeof window.refreshVisibleFavoriteCardsFromProfileSync === 'function') window.refreshVisibleFavoriteCardsFromProfileSync();

if (typeof setConsoleDashboardMode === 'function') {
setConsoleDashboardMode(false);
} else if (typeof updateSystemMonitorConnectionView === 'function') {
updateSystemMonitorConnectionView(false);
}

const btnConnect = document.getElementById('btn-connect-ps3');
const btnShutdown = document.getElementById('btn-shutdown-ps3');
if (btnConnect) btnConnect.style.display = 'flex';
if (btnShutdown) btnShutdown.style.display = 'none';

localStorage.removeItem('ps3_ip');
if (activeUser) {
localStorage.removeItem(`${activeUser}_ps3_ip`);
}
document.cookie = "ps3_ip=; expires=Thu, 01 Jan 1970 00:00:00 UTC; path=/;";
if (!preserveSavedConsoles) writeSavedPs3ConsolesForUser(activeUser,[]);
if (clearActiveSelection) writeActivePs3ConsoleIdForUser(activeUser,'');
if (typeof updatePs3ConsoleHeaderUi === 'function') updatePs3ConsoleHeaderUi();

if (!skipProfileSync) {
if (typeof markProfileSettingsChanged === 'function') markProfileSettingsChanged();
if (typeof broadcastProfileUpdate === 'function') broadcastProfileUpdate();
}

if (typeof updateGlobalOnlineStatus === 'function') updateGlobalOnlineStatus('online');

const favDot = document.getElementById('fav-dot');
if (favDot) {
favDot.style.display = 'none';
}

refreshPS3Library();
updateFavoritesLibraryUI();

if (document.getElementById('subview-files').style.display === 'block') {
explorePath('/');
}
}

function shutdownPS3() {
const ip = document.getElementById('ps3-ip').value;
if (!ip) return;

if (confirm("Turn off the PS3™?")) {
if (typeof playUiClick === 'function') playUiClick();

fetch(`http://${ip}/shutdown.ps3`,{mode:'no-cors'}).catch(e => console.log("Shutdown sent"));

setTimeout(() => {
stopConnectionMonitorRuntime();
ps3ConnectionMisses = (typeof PS3_OFFLINE_MISSES_REQUIRED !== 'undefined') ? PS3_OFFLINE_MISSES_REQUIRED:3;
const wasConnectedBeforeOffline = _lastConnectionState === true;
_lastConnectionState = false;
window.myCurrentPS3Status = null;
window.psnRefreshChatPlaying?.();

const globalIcon = document.getElementById('global-status-icon');
if (globalIcon) {
globalIcon.className = "fas fa-circle status-dot-base status-dot-disconnected";
globalIcon.style.color = "#ff4444";
}
syncBrowseRemoteDownloadStatusFromIpDot();

const btnConnect = document.getElementById('btn-connect-ps3');
const btnShutdown = document.getElementById('btn-shutdown-ps3');
if (btnConnect) btnConnect.style.display = 'flex';
if (btnShutdown) btnShutdown.style.display = 'none';

const favDot = document.getElementById('fav-dot');
if (favDot) favDot.style.display = 'none';

if (wasConnectedBeforeOffline && typeof playPs3OfflineSound === 'function') playPs3OfflineSound();

if (typeof onConnectionChanged === 'function') {
onConnectionChanged(false);
} else {
if (typeof refreshPS3Library === 'function') refreshPS3Library();
if (typeof updateFavoritesLibraryUI === 'function') updateFavoritesLibraryUI();
if (typeof updateConsoleDashboardUI === 'function') updateConsoleDashboardUI();
}

if (typeof broadcastProfileUpdate === 'function') broadcastProfileUpdate();
if (typeof updateGlobalOnlineStatus === 'function') updateGlobalOnlineStatus('online');

},2000);
} else {
if (typeof playUiBack === 'function') playUiBack();
}
}

function isValidIP(ip) {
const regex = /^(25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?)\.(25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?)\.(25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?)\.(25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?)$/;
return regex.test(ip);
}

let currentPath = "/";
let fileManagerRightPath = "/dev_hdd0";
const FILE_MANAGER_REENTRY_CACHE_MS = 15000;
let fileManagerLastReadAt = 0;
let fileManagerLastReadPath = '';
let fileManagerLastReadIp = '';
let fileManagerRightLastReadAt = 0;
let fileManagerRightLastReadPath = '';
let fileManagerRightLastReadIp = '';
const fileManagerPaneRequests = {
left:{token:0,controller:null,inFlight:null},
right:{token:0,controller:null,inFlight:null}
};
window.__psnFileManagerImageLists = {left:[],right:[]};
let fileManagerDualPaneEnabled = false;
let fileManagerMobilePane = 'left';
let fileManagerSelection = null;
let fileManagerTransferBusy = false;
let fileManagerTransferPreparing = false;
let fileManagerTransferActiveIp = '';
let fileManagerTransferActiveTarget = null;
let fileManagerTransferOperation = '';
let fileManagerTransferCancelRequested = false;
let fileManagerTransferCancelPending = false;
let fileManagerContextTarget = null;
let fileManagerContextLongPressTimer = 0;
let fileManagerContextPointerStart = null;
let fileManagerSuppressClickUntil = 0;
let fileManagerContextCloseTimer = 0;
let fileManagerDualPaneOpenedForTransfer = false;
let fileManagerResetPendingOnLibraryExit = false;

function normalizeFileManagerPath(path) {
let value = String(path || '/').trim() || '/';
if (!value.startsWith('/')) value = '/' + value;
value = value.replace(/^\/(dev_ntfs\d+)(?=\/|$)/i,'/$1:');
if (value.length > 1) value = value.replace(/\/+$/,'');
return value || '/';
}

function resolveFileManagerEntryPath(link,basePath = '/',entryName = '') {
const base = normalizeFileManagerPath(basePath || '/');
const href = String(link?.getAttribute?.('href') || '').trim();
if (href && !/^(?:javascript:|data:|#)/i.test(href)) {
if (href.startsWith('/')) return normalizeFileManagerPath(href);
const relative = href.replace(/^(?:\.\/)+/,'');
if (relative && relative !== '.' && relative !== '..') {
return normalizeFileManagerPath(`${base === '/' ? '':base}/${relative}`);
}
}

const name = String(entryName || '').trim();
return name ? normalizeFileManagerPath(`${base === '/' ? '':base}/${name}`):base;
}

function isFileManagerConsoleConnected() {
try {
if (typeof isPs3CurrentlyConnected === 'function' && isPs3CurrentlyConnected()) return true;
} catch (e) {}
try {
if (typeof _lastConnectionState !== 'undefined' && _lastConnectionState === true) return true;
} catch (e) {}
const globalIcon = document.getElementById('global-status-icon');
return !!(globalIcon && (globalIcon.classList.contains('status-dot-connected') || globalIcon.style.color === 'rgb(76, 175, 80)'));
}

window.resetFileManagerSessionState = function(options = {}) {
if ((fileManagerTransferBusy || fileManagerTransferPreparing) && options.force !== true) {
fileManagerResetPendingOnLibraryExit = true;
if (typeof closeFileManagerContextMenu === 'function') closeFileManagerContextMenu({immediate:true});
if (typeof closeFileManagerInfoModal === 'function') closeFileManagerInfoModal({immediate:true});
return false;
}

fileManagerResetPendingOnLibraryExit = false;
if (fileManagerContextLongPressTimer) {clearTimeout(fileManagerContextLongPressTimer);fileManagerContextLongPressTimer = 0;}
if (fileManagerContextCloseTimer) {clearTimeout(fileManagerContextCloseTimer);fileManagerContextCloseTimer = 0;}
fileManagerContextPointerStart = null;
fileManagerSuppressClickUntil = 0;

Object.values(fileManagerPaneRequests).forEach(request => {
if (request.controller) {try {request.controller.abort();} catch (e) {}}
request.controller = null;
request.inFlight = null;
request.token++;
});

if (typeof closeFileManagerContextMenu === 'function') closeFileManagerContextMenu({immediate:true});
if (typeof closeFileManagerInfoModal === 'function') closeFileManagerInfoModal({immediate:true});

currentPath = '/';
fileManagerRightPath = '/dev_hdd0';
fileManagerLastReadAt = 0;
fileManagerLastReadPath = '';
fileManagerLastReadIp = '';
fileManagerRightLastReadAt = 0;
fileManagerRightLastReadPath = '';
fileManagerRightLastReadIp = '';
fileManagerSelection = null;
fileManagerTransferBusy = false;
fileManagerTransferPreparing = false;
fileManagerTransferActiveIp = '';
fileManagerTransferActiveTarget = null;
fileManagerTransferOperation = '';
fileManagerTransferCancelRequested = false;
fileManagerTransferCancelPending = false;
fileManagerDualPaneOpenedForTransfer = false;
fileManagerDualPaneEnabled = false;
fileManagerMobilePane = 'left';
window.__psnFileManagerImageLists.left = [];
window.__psnFileManagerImageLists.right = [];

const left = getFileManagerPaneElements('left');
const right = getFileManagerPaneElements('right');
if (left.list) {left.list.replaceChildren();left.list.scrollTop = 0;}
if (right.list) {right.list.replaceChildren();right.list.scrollTop = 0;}
if (left.path) left.path.innerHTML = `<span onclick="openFileManagerPath('/')"><i class="fas fa-hdd"></i> Root</span>`;
if (right.path) right.path.innerHTML = `<span onclick="openFileManagerPathForPane('right','/dev_hdd0')"><i class="fas fa-hdd"></i> dev_hdd0</span>`;
if (left.status) {left.status.textContent = '';left.status.style.color = '';}
if (right.status) {right.status.textContent = '';right.status.style.color = '';}

const online = document.getElementById('fm-online-container');
const rightPane = document.getElementById('fm-pane-right');
const toggle = document.getElementById('fm-dual-pane-toggle');
if (online) online.classList.remove('fm-dual-enabled');
if (rightPane) rightPane.hidden = true;
if (toggle) {
toggle.classList.remove('is-active');
toggle.setAttribute('aria-pressed','false');
toggle.title = 'Dual Pane';
}
setFileManagerMobilePane('left');
applyFileManagerSelectionHighlight();
syncFileManagerTransferUi();
return true;
};

function getFileManagerPanePath(pane = 'left') {
return pane === 'right' ? fileManagerRightPath:currentPath;
}

function setFileManagerPanePath(pane,path) {
const clean = normalizeFileManagerPath(path);
if (pane === 'right') fileManagerRightPath = clean;
else currentPath = clean;
return clean;
}

function getFileManagerParentPath(path) {
const clean = normalizeFileManagerPath(path);
if (clean === '/') return '/';
const parts = clean.split('/').filter(Boolean);
parts.pop();
return parts.length ? '/' + parts.join('/'):'/';
}

function getFileManagerPaneElements(pane = 'left') {
const right = pane === 'right';
return {
pane:right ? 'right':'left',
container:document.getElementById(right ? 'fm-pane-right':'fm-pane-left'),
list:document.getElementById(right ? 'file-browser-list-right':'file-browser-list'),
path:document.getElementById(right ? 'current-path-right':'current-path'),
status:right ? document.getElementById('fm-right-status'):document.getElementById('files-status')
};
}

function refreshFiles() {
return refreshFileManagerPane('left');
}

window.refreshFileManagerPane = function(pane = 'left') {
if (typeof playUiClick === 'function') playUiClick();
return explorePath(getFileManagerPanePath(pane),pane,{forceReload:true});
};

function openFileManagerPath(path) {
return openFileManagerPathForPane('left',path);
}

window.openFileManagerPathForPane = function(pane = 'left',path = '/') {
if (typeof playUiClick === 'function') playUiClick();
return explorePath(path,pane);
};

window.openFileManagerEncodedPath = function(pane = 'left',encodedPath = '') {
let path = '/';
try {path = decodeURIComponent(String(encodedPath || ''));} catch (e) {path = String(encodedPath || '/');}
return openFileManagerPathForPane(pane,path);
};

window.deleteFileManagerEncodedPath = function(encodedPath,pane = 'left') {
let path = '/';
try {path = decodeURIComponent(String(encodedPath || ''));} catch (e) {path = String(encodedPath || '/');}
return deleteFile(path,pane);
};

window.startRenameFileManagerEncodedPath = function(button,encodedPath,pane = 'left') {
let path = '/';
try {path = decodeURIComponent(String(encodedPath || ''));} catch (e) {path = String(encodedPath || '/');}
return startRename(button,path,pane);
};

function goBack() {
return goBackFileManagerPane('left');
}

window.goBackFileManagerPane = function(pane = 'left') {
if (typeof playUiBack === 'function') playUiBack();
return explorePath(getFileManagerParentPath(getFileManagerPanePath(pane)),pane);
};

window.setFileManagerMobilePane = function(pane = 'left') {
fileManagerMobilePane = pane === 'right' ? 'right':'left';
const leftPane = document.getElementById('fm-pane-left');
const rightPane = document.getElementById('fm-pane-right');
const leftTab = document.getElementById('fm-mobile-pane-left');
const rightTab = document.getElementById('fm-mobile-pane-right');
leftPane?.classList.toggle('is-mobile-active',fileManagerMobilePane === 'left');
rightPane?.classList.toggle('is-mobile-active',fileManagerMobilePane === 'right');
leftTab?.classList.toggle('active',fileManagerMobilePane === 'left');
rightTab?.classList.toggle('active',fileManagerMobilePane === 'right');
};

function syncFileManagerDualPaneUi() {
const online = document.getElementById('fm-online-container');
const rightPane = document.getElementById('fm-pane-right');
const toggle = document.getElementById('fm-dual-pane-toggle');
if (!online || !rightPane || !toggle) return;
online.classList.toggle('fm-dual-enabled',fileManagerDualPaneEnabled);
rightPane.hidden = !fileManagerDualPaneEnabled;
toggle.classList.toggle('is-active',fileManagerDualPaneEnabled);
toggle.setAttribute('aria-pressed',fileManagerDualPaneEnabled ? 'true':'false');
toggle.title = fileManagerDualPaneEnabled ? 'Close Dual Pane':'Dual Pane';
if (!fileManagerDualPaneEnabled) {
setFileManagerMobilePane('left');
clearFileManagerSelection({silent:true});
} else {
setFileManagerMobilePane(fileManagerMobilePane);
syncFileManagerTransferUi();
}
}

window.toggleFileManagerDualPane = function(force,options = {}) {
if (fileManagerTransferBusy || fileManagerTransferPreparing) return false;
const next = typeof force === 'boolean' ? force:!fileManagerDualPaneEnabled;
if (next === fileManagerDualPaneEnabled) return next;
if (!options.silent && typeof playUiClick === 'function') playUiClick();
fileManagerDualPaneEnabled = next;
if (!next) fileManagerDualPaneOpenedForTransfer = false;
if (next) {
if (!fileManagerRightPath || fileManagerRightPath === currentPath) {
const parent = getFileManagerParentPath(currentPath);
fileManagerRightPath = parent !== currentPath ? parent:'/dev_hdd0';
}
syncFileManagerDualPaneUi();
explorePath(fileManagerRightPath,'right');
} else {
const rightRequest = fileManagerPaneRequests.right;
if (rightRequest.controller) {try {rightRequest.controller.abort();} catch (e) {}}
rightRequest.controller = null;
rightRequest.token++;
syncFileManagerDualPaneUi();
}
return fileManagerDualPaneEnabled;
};

function encodeFileManagerInlineValue(value) {
return encodeURIComponent(String(value || '')).replace(/'/g,'%27');
}

let fileManagerHighlightedRow = null;
function applyFileManagerSelectionHighlight() {
const selected = fileManagerSelection ? getFileManagerRowByPath(fileManagerSelection.path,fileManagerSelection.pane):null;
if (fileManagerHighlightedRow && fileManagerHighlightedRow !== selected) fileManagerHighlightedRow.classList.remove('fm-selected');
if (selected && !selected.classList.contains('fm-selected')) selected.classList.add('fm-selected');
fileManagerHighlightedRow = selected;
}

window.clearFileManagerSelection = function(options = {}) {
const closeTemporaryPane = options.keepDualPane !== true
&& fileManagerDualPaneOpenedForTransfer
&& fileManagerDualPaneEnabled
&& !fileManagerTransferBusy;
fileManagerSelection = null;
applyFileManagerSelectionHighlight();
syncFileManagerTransferUi();
if (closeTemporaryPane) window.toggleFileManagerDualPane(false,{silent:true});
if (!options.silent && typeof playUiBack === 'function') playUiBack();
};

window.handleFileManagerTransferClearAction = function() {
if (fileManagerTransferBusy && fileManagerTransferOperation === 'copy') return window.cancelFileManagerCopy();
return window.clearFileManagerSelection();
};

window.cancelFileManagerCopy = async function() {
if (!fileManagerTransferBusy || fileManagerTransferOperation !== 'copy' || fileManagerTransferCancelPending || fileManagerTransferCancelRequested) return false;
const ip = fileManagerTransferActiveIp;
if (!ip) return false;
const target = fileManagerTransferActiveTarget;
if (!confirm(`Cancel the current copy${target?.name ? ` of ${target.name}`:''}?`)) return false;

fileManagerTransferCancelRequested = true;
fileManagerTransferCancelPending = true;
syncFileManagerTransferUi(`Cancelling ${target?.name || 'copy'}…`);
try {
const response = await fetch(`http://${ip}/copy.ps3$abort`,{cache:'no-store'});
if (!response.ok) throw new Error(`HTTP ${response.status}`);
if (typeof playUiBack === 'function') playUiBack();
if (typeof showToastNotification === 'function') showToastNotification('File Manager','Copy cancellation requested.');
return true;
} catch (error) {
console.error('[File Manager] Cancel copy failed:',error);
fileManagerTransferCancelRequested = false;
if (typeof playUiError === 'function') playUiError();
if (typeof showToastNotification === 'function') showToastNotification('File Manager','Could not cancel the current copy.');
else alert('Could not cancel the current copy.');
return false;
} finally {
fileManagerTransferCancelPending = false;
if (fileManagerTransferBusy) syncFileManagerTransferUi(fileManagerTransferCancelRequested ? `Cancelling ${target?.name || 'copy'}…`:`Copying ${target?.name || ''}…`);
}
};

function getFileManagerTransferTarget() {
if (!fileManagerSelection) return null;
const destinationPane = fileManagerSelection.pane === 'right' ? 'left':'right';
const destinationDirectory = getFileManagerPanePath(destinationPane);
const name = String(fileManagerSelection.name || fileManagerSelection.path.split('/').filter(Boolean).pop() || '').trim();
if (!name) return null;
const destinationPath = normalizeFileManagerPath((destinationDirectory === '/' ? '':destinationDirectory) + '/' + name);
const recursiveDirectoryTarget = fileManagerSelection.isDirectory === true
&& (destinationDirectory === fileManagerSelection.path || destinationDirectory.startsWith(fileManagerSelection.path + '/'));
return {
sourcePane:fileManagerSelection.pane,
destinationPane,
sourcePath:fileManagerSelection.path,
destinationDirectory,
destinationPath,
name,
isDirectory:fileManagerSelection.isDirectory === true,
sizeBytes:Math.max(0,Number(fileManagerSelection.sizeBytes) || 0),
recursiveDirectoryTarget
};
}

function syncFileManagerTransferUi(message = '') {
const bar = document.getElementById('fm-transfer-bar');
if (!bar) return;
const target = getFileManagerTransferTarget();
const copyButton = document.getElementById('fm-copy-btn');
const moveButton = document.getElementById('fm-move-btn');
const clearButton = document.getElementById('fm-clear-selection-btn');
const nameEl = document.getElementById('fm-transfer-name');
const routeEl = document.getElementById('fm-transfer-route');
const icon = document.getElementById('fm-transfer-icon');
const copyText = copyButton?.querySelector('span');
const moveText = moveButton?.querySelector('span');
const leftToRight = target?.sourcePane !== 'right';

bar.classList.toggle('has-selection',!!target);
bar.classList.toggle('is-busy',fileManagerTransferBusy);
const nameText = message || (target ? target.name:'');
const routeText = target ? `${target.sourcePath}  →  ${target.destinationDirectory}`:'';
const iconClass = target?.isDirectory ? 'fas fa-folder':'far fa-file';
const copyLabel = leftToRight ? 'COPY →':'← COPY';
const moveLabel = leftToRight ? 'MOVE →':'← MOVE';
if (nameEl && nameEl.textContent !== nameText) nameEl.textContent = nameText;
if (routeEl && routeEl.textContent !== routeText) routeEl.textContent = routeText;
if (icon && icon.className !== iconClass) icon.className = iconClass;
if (copyText && copyText.textContent !== copyLabel) copyText.textContent = copyLabel;
if (moveText && moveText.textContent !== moveLabel) moveText.textContent = moveLabel;
const invalid = !target || target.sourcePath === target.destinationPath || target.recursiveDirectoryTarget === true;
const canCancelCopy = fileManagerTransferBusy && fileManagerTransferOperation === 'copy';
const transferDisabled = !!(fileManagerTransferBusy || fileManagerTransferPreparing || invalid);
if (copyButton && copyButton.disabled !== transferDisabled) copyButton.disabled = transferDisabled;
if (moveButton && moveButton.disabled !== transferDisabled) moveButton.disabled = transferDisabled;
if (clearButton) {
const clearDisabled = !!(fileManagerTransferBusy ? (!canCancelCopy || fileManagerTransferCancelPending || fileManagerTransferCancelRequested):(fileManagerTransferPreparing || !target));
if (clearButton.disabled !== clearDisabled) clearButton.disabled = clearDisabled;
clearButton.classList.toggle('is-cancel-copy',canCancelCopy);
const clearTitle = canCancelCopy ? ((fileManagerTransferCancelPending || fileManagerTransferCancelRequested) ? 'Cancelling copy…':'Cancel Copy'):'Clear selection';
if (clearButton.title !== clearTitle) clearButton.title = clearTitle;
if (clearButton.getAttribute('aria-label') !== clearTitle) clearButton.setAttribute('aria-label',clearTitle);
const clearIcon = clearButton.querySelector('i');
const clearIconClass = canCancelCopy
? ((fileManagerTransferCancelPending || fileManagerTransferCancelRequested) ? 'fas fa-spinner fa-spin':'fas fa-stop')
:'fas fa-times';
if (clearIcon && clearIcon.className !== clearIconClass) clearIcon.className = clearIconClass;
}
}

function encodeWebmanFilePath(path) {
const clean = normalizeFileManagerPath(path);
return clean.split('/').map((part,index) => index === 0 ? '':encodeURIComponent(part)).join('/');
}


function getFileManagerContextMenu() {
let menu = document.getElementById('fm-context-menu');
if (menu) return menu;
menu = document.createElement('div');
menu.id = 'fm-context-menu';
menu.className = 'fm-context-menu';
menu.setAttribute('role','menu');
menu.setAttribute('aria-hidden','true');
document.body.appendChild(menu);
return menu;
}

function handleFileManagerContextScroll(event) {
const menu = document.getElementById('fm-context-menu');
if (!menu?.classList.contains('is-open') || event.target === menu) return;
closeFileManagerContextMenu();
}

function closeFileManagerContextMenu(options = {}) {
window.removeEventListener('scroll',handleFileManagerContextScroll,true);
window.removeEventListener('resize',closeFileManagerContextMenu);
const menu = document.getElementById('fm-context-menu');
if (fileManagerContextCloseTimer) {
clearTimeout(fileManagerContextCloseTimer);
fileManagerContextCloseTimer = 0;
}
const finish = () => {
if (menu) {
menu.classList.remove('is-open','is-closing');
menu.setAttribute('aria-hidden','true');
menu.replaceChildren();
}
document.querySelectorAll('#fm-online-container .file-row.fm-context-target').forEach(row => row.classList.remove('fm-context-target'));
};
fileManagerContextTarget = null;
if (!menu || !menu.classList.contains('is-open') || options.immediate === true || window.matchMedia?.('(prefers-reduced-motion: reduce)').matches) {
finish();
return;
}
menu.classList.remove('is-open');
menu.classList.add('is-closing');
menu.setAttribute('aria-hidden','true');
fileManagerContextCloseTimer = setTimeout(() => {
fileManagerContextCloseTimer = 0;
finish();
},110);
}

function fileManagerContextDivider() {
return '<div class="fm-context-menu-divider" role="separator"></div>';
}

function getFileManagerNativeIconByKey(key,ip) {
const cleanKey = String(key || '').toLowerCase();
const cleanIp = String(ip || '').trim();
const fileMap = {
dvd:'dvd.png',
psx:'psx.png',
ps2:'ps2.png',
ps3:'ps3.png',
psp:'psp.png',
pkg:'pkg.png',
rom:'retro.png',
cfg:'settings.png',
vid:'video.png',
pic:'photo.png',
snd:'music.png'
};
const fallbackMap = {
dvd:['fas fa-compact-disc','#bdb4ff'],
psx:['fas fa-compact-disc','#8ac5ff'],
ps2:['fas fa-compact-disc','#9e9bff'],
ps3:['fas fa-gamepad','#66b7ff'],
psp:['fas fa-mobile-screen-button','#8fd7ff'],
pkg:['fas fa-box-open','#ffb45a'],
rom:['fas fa-gamepad','#8cd46c'],
cfg:['fas fa-gear','#c8c8c8'],
vid:['fas fa-video','#5fd0ff'],
pic:['fas fa-image','#7ccf8a'],
snd:['fas fa-music','#ff7db6']
};
const filename = fileMap[cleanKey];
const fallback = fallbackMap[cleanKey];
if (!filename || !cleanIp || !fallback) return '';
return `<img src="http://${cleanIp}/dev_hdd0/tmp/wm_icons/${filename}" class="fm-webman-native-icon" alt="" aria-hidden="true" onerror="this.style.display='none';this.nextElementSibling&&(this.nextElementSibling.style.display='inline-flex')"><i class="${fallback[0]} fm-webman-native-fallback" style="display:none;color:${fallback[1]}" aria-hidden="true"></i>`;
}

function getFileManagerWebmanNativeIcon(link,ip) {
if (!link || !link.classList) return '';
const classMap = ['dvd','psx','ps2','ps3','psp','pkg','rom','cfg','vid','pic','snd'];
const key = classMap.find(className => link.classList.contains(className));
return key ? getFileManagerNativeIconByKey(key,ip):'';
}

function getFileManagerFolderIconHtml(name,fullPath,link = null,ip = '') {
const cleanName = String(name || '').toLowerCase().trim();
const cleanPath = normalizeFileManagerPath(fullPath || '').toLowerCase();
const nativeIcon = getFileManagerWebmanNativeIcon(link,ip);
if (nativeIcon) return nativeIcon;

let mappedKey = '';
if (cleanName === 'packages' || cleanName === 'host_root' || /(?:^|\/)packages$/i.test(cleanPath)) mappedKey = 'pkg';
else if (/(?:^|\/)(?:ps3iso|games|game)$/.test(cleanPath)) mappedKey = 'ps3';
else if (/(?:^|\/)(?:ps2iso|ps2classic)$/.test(cleanPath)) mappedKey = 'ps2';
else if (/(?:^|\/)(?:psxiso|psxgames|psoneiso)$/.test(cleanPath)) mappedKey = 'psx';
else if (/(?:^|\/)(?:pspiso)$/.test(cleanPath)) mappedKey = 'psp';
else if (/(?:^|\/)(?:bdiso|dvdiso)$/.test(cleanPath)) mappedKey = 'dvd';
else if (/(?:^|\/)(?:rom|roms|retro)$/.test(cleanPath)) mappedKey = 'rom';
else if (/(?:^|\/)(?:video|videos|movie|movies)$/.test(cleanPath)) mappedKey = 'vid';
else if (/(?:^|\/)(?:music|audio|sounds?)$/.test(cleanPath)) mappedKey = 'snd';
else if (/(?:^|\/)(?:photo|photos|picture|pictures|images?)$/.test(cleanPath)) mappedKey = 'pic';
else if (/(?:^|\/)(?:config|configs|settings|setup)$/.test(cleanPath)) mappedKey = 'cfg';
if (mappedKey) {
const mappedIcon = getFileManagerNativeIconByKey(mappedKey,ip);
if (mappedIcon) return mappedIcon;
}

if (cleanName === 'root') return '<i class="fas fa-hard-drive fm-root-device-icon is-storage"></i>';
if (cleanName === 'app_home') return '<i class="fas fa-house fm-root-device-icon"></i>';
if (cleanName === 'host_root') return '<i class="fas fa-box-open fm-root-device-icon is-package"></i>';
if (cleanName === 'dev_bdvd') return '<i class="fas fa-compact-disc fm-root-device-icon is-disc"></i>';
if (/^dev_hdd/.test(cleanName) || /^dev_ntfs/.test(cleanName)) return '<i class="fas fa-hard-drive fm-root-device-icon is-storage"></i>';
if (/^dev_usb/.test(cleanName)) return '<i class="fab fa-usb fm-root-device-icon is-storage"></i>';
if (/^dev_flash/.test(cleanName) || cleanName === 'dev_blind') return '<i class="fas fa-microchip fm-root-device-icon is-flash"></i>';
if (/^(net|dev_net)/.test(cleanName)) return '<i class="fas fa-network-wired fm-root-device-icon is-network"></i>';
if (mappedKey === 'pkg') return '<i class="fas fa-box-open fm-root-device-icon is-package"></i>';
if (mappedKey === 'ps3') return '<i class="fas fa-gamepad folder-type" style="color:#66b7ff"></i>';
if (mappedKey === 'ps2') return '<i class="fas fa-compact-disc folder-type" style="color:#9e9bff"></i>';
if (mappedKey === 'psx') return '<i class="fas fa-compact-disc folder-type" style="color:#8ac5ff"></i>';
if (mappedKey === 'psp') return '<i class="fas fa-mobile-screen-button folder-type" style="color:#8fd7ff"></i>';
if (mappedKey === 'dvd') return '<i class="fas fa-compact-disc folder-type" style="color:#bdb4ff"></i>';
if (mappedKey === 'rom') return '<i class="fas fa-gamepad folder-type" style="color:#8cd46c"></i>';
if (mappedKey === 'vid') return '<i class="fas fa-video folder-type" style="color:#5fd0ff"></i>';
if (mappedKey === 'snd') return '<i class="fas fa-music folder-type" style="color:#ff7db6"></i>';
if (mappedKey === 'pic') return '<i class="fas fa-image folder-type" style="color:#7ccf8a"></i>';
if (mappedKey === 'cfg') return '<i class="fas fa-gear folder-type" style="color:#c8c8c8"></i>';
return '<i class="fas fa-folder folder-type"></i>';
}

function escapeFileManagerHtml(value) {
return String(value ?? '').replace(/[&<>"']/g,ch => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[ch]));
}

function fileManagerContextActionHtml(action,icon,label,extraClass = '') {
return `<button type="button" class="fm-context-menu-item ${extraClass}" role="menuitem" data-fm-context-action="${action}"><i class="${icon}"></i><span>${label}</span></button>`;
}

function parseFileManagerSizeBytes(value) {
const text = String(value || '').trim();
const match = text.match(/([\d,.]+)\s*(bytes?|b|kb|mb|gb|tb)\b/i);
if (!match) return 0;
let raw = String(match[1] || '').trim();
if (raw.includes(',') && raw.includes('.')) raw = raw.replace(/,/g,'');
else if (raw.includes(',') && !raw.includes('.')) {
const parts = raw.split(',');
raw = parts.length === 2 && parts[1].length <= 2 ? `${parts[0]}.${parts[1]}`:parts.join('');
}
const number = Number(raw);
if (!Number.isFinite(number) || number < 0) return 0;
const unit = String(match[2] || 'b').toLowerCase();
const multiplier = unit === 'tb' ? 1024 ** 4
:unit === 'gb' ? 1024 ** 3
:unit === 'mb' ? 1024 ** 2
:unit === 'kb' ? 1024
:1;
return Math.max(0,Math.round(number * multiplier));
}

function getFileManagerContextItemFromRow(row) {
if (!row) return null;
const paneElement = row.closest('.fm-pane');
const pane = paneElement?.dataset?.fmPane === 'right' ? 'right':'left';
const path = normalizeFileManagerPath(row.dataset.fmPath || '');
const name = String(row.dataset.fmName || row.querySelector('.name-text')?.textContent || '').trim();
const isDirectory = row.dataset.fmDirectory === '1';
const sizeBytes = isDirectory ? 0:parseFileManagerSizeBytes(row.querySelector('.file-size')?.textContent || '');
if (!path || !name) return null;
const lower = name.toLowerCase();
return {
row,
pane,
path,
name,
isDirectory,
sizeBytes,
isPkg:!isDirectory && lower.endsWith('.pkg'),
isIso:!isDirectory && lower.endsWith('.iso'),
isArchive:!isDirectory && /\.(zip|rar|7z|bz2|tar|tgz)$/i.test(name),
isEditable:!isDirectory && /\.(txt|ini|log|ncl|sfx|xml|cfg|cnf|his|hip|bup|js|css|htm|html|bat|yaml|yml|conf|json|lua|py|sh)$/i.test(name),
isPreviewable:!isDirectory && /\.(png|jpg|jpeg|gif|webp|bmp|txt|ini|cfg|log|json|lua|py|sh|xml|bat|html|htm|mp3|wav|ogg|flac|m4a|mp4|mkv|avi|mov|wmv|webm|pkg)$/i.test(name),
protectedRoot:isDirectory && getFileManagerPanePath(pane) === '/'
};
}

function isFileManagerMountable(item) {
if (!item || item.isPkg) return false;
if (item.isIso) return true;
if (item.isDirectory) return true;
const p = item.path.toUpperCase();
return p.includes('/GAME') || p.includes('/ISO/') || p.includes('/ISO_') || p.includes('/ROMS');
}

function positionFileManagerContextMenu(menu,clientX,clientY) {
const gap = 8;
menu.style.left = `${Math.max(gap,Number(clientX || 0) + 8)}px`;
menu.style.top = `${Math.max(gap,Number(clientY || 0) + 8)}px`;
requestAnimationFrame(() => {
const rect = menu.getBoundingClientRect();
let left = rect.left;
let top = rect.top;
if (rect.right > window.innerWidth - gap) left = Math.max(gap,window.innerWidth - rect.width - gap);
if (rect.bottom > window.innerHeight - gap) top = Math.max(gap,window.innerHeight - rect.height - gap);
menu.style.left = `${Math.round(left)}px`;
menu.style.top = `${Math.round(top)}px`;
});
}

function renderFileManagerContextMenu(target,clientX,clientY) {
const menu = getFileManagerContextMenu();
closeFileManagerContextMenu({immediate:true});
fileManagerContextTarget = target;
let html = '';
if (target.type === 'pane') {
html += `<div class="fm-context-menu-title">${target.pane === 'right' ? 'RIGHT PANE':'LEFT PANE'}</div>`;
html += fileManagerContextActionHtml('new-folder','fas fa-folder-plus','New Folder');
html += fileManagerContextActionHtml('refresh','fas fa-sync-alt','Refresh');
} else {
const item = target.item;
item.row.classList.add('fm-context-target');
html += `<div class="fm-context-menu-title" data-no-translate="true" translate="no">${escapeFileManagerHtml(item.name)}</div>`;
if (item.isDirectory || item.isPreviewable) html += fileManagerContextActionHtml('open',item.isDirectory ? 'fas fa-folder-open':'fas fa-arrow-up-right-from-square','Open');
if (!item.isDirectory) html += fileManagerContextActionHtml('download','fas fa-download','Download');
if (item.isPkg) html += fileManagerContextActionHtml('install-pkg','fas fa-box-open','Install PKG');
if (isFileManagerMountable(item)) html += fileManagerContextActionHtml('mount','fas fa-compact-disc','Mount');
if (!item.isDirectory) html += fileManagerContextActionHtml(item.isEditable ? 'edit':'hex-view',item.isEditable ? 'fas fa-pen-to-square':'fas fa-code',item.isEditable ? 'Edit':'Hex View');
html += fileManagerContextDivider();
if (!item.protectedRoot) {
html += fileManagerContextActionHtml('rename','fas fa-pen','Rename');
html += fileManagerContextActionHtml('delete','fas fa-trash','Delete','fm-danger');
}
html += fileManagerContextActionHtml('new-folder','fas fa-folder-plus','New Folder');
html += fileManagerContextActionHtml(item.isDirectory ? 'folder-size':'md5',item.isDirectory ? 'fas fa-ruler-combined':'fas fa-fingerprint',item.isDirectory ? 'Folder Size':'MD5 Hash');
if (!item.protectedRoot) {
if (item.isDirectory && !item.path.toUpperCase().includes('/USRDIR/')) html += fileManagerContextActionHtml('fix-permissions','fas fa-screwdriver-wrench','Fix Permissions','fm-warning');
if (!item.isDirectory) html += fileManagerContextActionHtml('truncate','fas fa-eraser','Truncate File','fm-warning');
}
html += fileManagerContextDivider();
if (fileManagerDualPaneEnabled) {
const arrow = item.pane === 'right' ? '←':'→';
html += fileManagerContextActionHtml('copy-other-pane','fas fa-copy',`Copy ${arrow} Other Pane`);
html += fileManagerContextActionHtml('move-other-pane','fas fa-right-left',`Move ${arrow} Other Pane`);
} else {
html += fileManagerContextActionHtml('select-transfer','fas fa-columns','Select for Copy / Move');
}
if (!item.protectedRoot) {
html += fileManagerContextDivider();
html += fileManagerContextActionHtml(item.isDirectory ? 'zip':'unzip',item.isDirectory ? 'fas fa-file-zipper':'fas fa-box-open',item.isDirectory ? 'Zip Folder':'Unzip',item.isDirectory || item.isArchive ? '':'fm-context-hidden');
}
}
menu.innerHTML = html;
menu.querySelectorAll('.fm-context-hidden').forEach(el => el.remove());
menu.classList.add('is-open');
menu.setAttribute('aria-hidden','false');
window.addEventListener('scroll',handleFileManagerContextScroll,{passive:true,capture:true});
window.addEventListener('resize',closeFileManagerContextMenu,{passive:true});
positionFileManagerContextMenu(menu,clientX,clientY);
if (typeof window.scheduleInterfaceTranslationScan === 'function') window.scheduleInterfaceTranslationScan(menu);
}


function closeFileManagerInfoModal(options = {}) {
const overlay = document.getElementById('fm-info-modal');
if (!overlay) return;
if (overlay._fmAbortController) {
try {overlay._fmAbortController.abort();} catch (e) {}
}
if (overlay._fmKeyHandler) document.removeEventListener('keydown',overlay._fmKeyHandler,true);
if (options.immediate === true) {
overlay.remove();
return;
}
if (overlay.classList.contains('closing')) return;
overlay.classList.add('closing');
overlay.classList.remove('show');
setTimeout(() => overlay.remove(),190);
}

function formatFileManagerByteCount(bytes) {
const value = Number(bytes);
if (!Number.isFinite(value) || value < 0) return '';
return `${Math.trunc(value)} bytes`;
}

const FILE_MANAGER_MD5_SHIFTS = [7,12,17,22,7,12,17,22,7,12,17,22,7,12,17,22,5,9,14,20,5,9,14,20,5,9,14,20,5,9,14,20,4,11,16,23,4,11,16,23,4,11,16,23,4,11,16,23,6,10,15,21,6,10,15,21,6,10,15,21,6,10,15,21];
const FILE_MANAGER_MD5_CONSTANTS = Uint32Array.from({length:64},(_,i) => Math.floor(Math.abs(Math.sin(i + 1)) * 0x100000000) >>> 0);

function createFileManagerMd5() {
const words = new Uint32Array(16);
const rotateLeft = (value,shift) => ((value << shift) | (value >>> (32 - shift))) >>> 0;
let a0 = 0x67452301,b0 = 0xefcdab89,c0 = 0x98badcfe,d0 = 0x10325476;

const tail = new Uint8Array(128);
let tailLength = 0,totalBytes = 0;
function compressBlock(data,offset) {
for (let j = 0;j < 16;j++) {
const pos = offset + j * 4;
words[j] = (data[pos] | (data[pos + 1] << 8) | (data[pos + 2] << 16) | (data[pos + 3] << 24)) >>> 0;
}
let A = a0,B = b0,C = c0,D = d0;
for (let i = 0;i < 64;i++) {
let F,g;
if (i < 16) {F = ((B & C) | (~B & D)) >>> 0;g = i;}
else if (i < 32) {F = ((D & B) | (~D & C)) >>> 0;g = (5 * i + 1) & 15;}
else if (i < 48) {F = (B ^ C ^ D) >>> 0;g = (3 * i + 5) & 15;}
else {F = (C ^ (B | ~D)) >>> 0;g = (7 * i) & 15;}
const sum = (A + F + FILE_MANAGER_MD5_CONSTANTS[i] + words[g]) >>> 0;
A = D;D = C;C = B;
B = (B + rotateLeft(sum,FILE_MANAGER_MD5_SHIFTS[i])) >>> 0;
}
a0 = (a0 + A) >>> 0;
b0 = (b0 + B) >>> 0;
c0 = (c0 + C) >>> 0;
d0 = (d0 + D) >>> 0;
}
return {
update(buffer) {
const bytes = buffer instanceof Uint8Array ? buffer:new Uint8Array(buffer);
totalBytes += bytes.length;
let offset = 0;
if (tailLength) {
const take = Math.min(64 - tailLength,bytes.length);
tail.set(bytes.subarray(0,take),tailLength);
tailLength += take;
if (tailLength !== 64) return;
compressBlock(tail,0);
tailLength = 0;
offset = take;
}
for (;offset + 64 <= bytes.length;offset += 64) compressBlock(bytes,offset);
tailLength = bytes.length - offset;
if (tailLength) tail.set(bytes.subarray(offset),0);
},
digest() {
const end = tailLength < 56 ? 64:128;
tail.fill(0,tailLength);
tail[tailLength] = 0x80;
const view = new DataView(tail.buffer);
view.setUint32(end - 8,(totalBytes << 3) >>> 0,true);
view.setUint32(end - 4,Math.floor(totalBytes / 0x20000000) >>> 0,true);
compressBlock(tail,0);
if (end === 128) compressBlock(tail,64);
const wordHex = value => [value & 255,(value >>> 8) & 255,(value >>> 16) & 255,(value >>> 24) & 255]
.map(byte => byte.toString(16).padStart(2,'0')).join('');
return wordHex(a0) + wordHex(b0) + wordHex(c0) + wordHex(d0);
}
};
}

function fileManagerMd5TooLarge() {
const error = new Error('File is too large for browser-side MD5.');
error.code = 'FM_MD5_TOO_LARGE';
return error;
}

async function calculateFileManagerMd5FromFile(ip,path,signal,resultHost) {
const fileUrl = `http://${ip}${encodeWebmanFilePath(path)}`;
if (resultHost) resultHost.innerHTML = '<div class="fm-info-loading"><i class="fas fa-spinner fa-spin"></i><span>Reading file to calculate MD5…</span></div>';
const response = await fetch(fileUrl,{signal,cache:'no-store'});
const contentLength = Number(response.headers.get('content-length') || 0);
const maxLocalBytes = 16 * 1024 * 1024;
if (contentLength > maxLocalBytes) {
response.body?.cancel?.().catch(() => {});
throw fileManagerMd5TooLarge();
}
const md5 = createFileManagerMd5();
let size = 0;
if (response.body && typeof response.body.getReader === 'function') {
const reader = response.body.getReader();
try {
while (true) {
const {done,value} = await reader.read();
if (done) break;
size += value.byteLength;
if (size > maxLocalBytes) {
await reader.cancel().catch(() => {});
throw fileManagerMd5TooLarge();
}
md5.update(value);
}
} finally {
reader.releaseLock();
}
} else {
const buffer = await response.arrayBuffer();
size = buffer.byteLength;
if (size > maxLocalBytes) throw fileManagerMd5TooLarge();
md5.update(buffer);
}
return {
file:normalizeFileManagerPath(path),
size:formatFileManagerByteCount(size),
hash:md5.digest(),
valid:true,
local:true
};
}

function parseFileManagerWebmanInfoHtml(html,kind,requestedPath = '') {
const raw = String(html || '');
const doc = new DOMParser().parseFromString(raw,'text/html');
const bodyText = String(doc.body?.innerText || doc.body?.textContent || raw)
.replace(/\u00a0/g,' ')
.replace(/[ \t]+\n/g,'\n')
.replace(/\n[ \t]+/g,'\n')
.replace(/\n{3,}/g,'\n\n')
.trim();

if (kind === 'md5') {
const headingText = String(doc.querySelector('h2')?.textContent || '').replace(/\s+/g,' ').trim();
const paragraphs = Array.from(doc.querySelectorAll('p'))
.map(node => String(node.textContent || '').replace(/\s+/g,' ').trim())
.filter(Boolean);
const fileFromHeading = headingText.match(/^File:\s*(.+)$/i)?.[1]?.trim() || '';
const fileFromText = bodyText.match(/(?:^|\n)File:\s*([^\n]+)/i)?.[1]?.trim() || '';
const sizeLine = paragraphs.find(value => /^Size:\s*/i.test(value)) || bodyText.match(/(?:^|\n)Size:\s*([^\n]+)/i)?.[0] || '';
const md5Line = paragraphs.find(value => /^MD5:\s*/i.test(value)) || bodyText.match(/(?:^|\n)MD5:\s*([a-fA-F0-9]{32})/i)?.[0] || '';
const hash = (md5Line.match(/\b[a-fA-F0-9]{32}\b/) || bodyText.match(/\b[a-fA-F0-9]{32}\b/))?.[0]?.toLowerCase() || '';
const size = String(sizeLine).replace(/^Size:\s*/i,'').trim();
const file = fileFromHeading || fileFromText || normalizeFileManagerPath(requestedPath);
return {file,size,hash,valid:!!hash};
}

const usefulNodes = Array.from(doc.querySelectorAll('h1,h2,h3,p,td,pre,code,tt'))
.map(node => String(node.textContent || '').replace(/\s+/g,' ').trim())
.filter(value => value && value.length > 2 && !/^webman\b/i.test(value));
let value = usefulNodes.find(value => /(?:bytes?|kb|mb|gb|tb|files?|folders?|directories|dirs?)/i.test(value));
if (!value) value = bodyText;
if (value.length > 1400) value = value.slice(0,1400).trim() + '…';
return {value:value || 'No result returned by webMAN MOD.',valid:!!value};
}

function renderFileManagerInfoResult(resultHost,copyButton,kind,result,requestedPath) {
if (kind === 'md5') {
if (!result?.valid || !result.hash) return false;
const exactFile = result.file || requestedPath;
resultHost.innerHTML = `
				<div class="fm-info-value-wrap fm-info-md5-result">
					<div class="fm-info-detail-row">
						<span class="fm-info-detail-label">File</span>
						<strong class="fm-info-detail-value" data-no-translate="true" translate="no">${escapeFileManagerHtml(exactFile)}</strong>
					</div>
					${result.size ? `<div class="fm-info-detail-row"><span class="fm-info-detail-label">Size</span><strong class="fm-info-detail-value" data-no-translate="true" translate="no">${escapeFileManagerHtml(result.size)}</strong></div>`:''}
					<div class="fm-info-hash-card">
						<span class="fm-info-label">MD5</span>
						<div class="fm-info-value is-hash" data-no-translate="true" translate="no">${escapeFileManagerHtml(result.hash)}</div>
					</div>
				</div>`;
copyButton.hidden = false;
copyButton.onclick = () => copyFileManagerInfoValue(copyButton,result.hash);
return true;
}

if (!result?.valid || !result.value) return false;
resultHost.innerHTML = `<div class="fm-info-value-wrap"><div class="fm-info-label">Statistics</div><div class="fm-info-value" data-no-translate="true" translate="no"></div></div>`;
resultHost.querySelector('.fm-info-value').textContent = result.value;
copyButton.hidden = false;
copyButton.onclick = () => copyFileManagerInfoValue(copyButton,result.value);
return true;
}

async function copyFileManagerInfoValue(button,value) {
try {
await navigator.clipboard.writeText(String(value || ''));
if (typeof playUiSuccess === 'function') playUiSuccess();
const span = button.querySelector('span');
const iconElement = button.querySelector('i');
button.classList.remove('is-copied');
void button.offsetWidth;
button.classList.add('is-copied');
if (span) span.textContent = 'Copied';
if (iconElement) iconElement.className = 'fas fa-check';
setTimeout(() => {
if (!document.body.contains(button)) return;
button.classList.remove('is-copied');
if (span) span.textContent = 'Copy';
if (iconElement) iconElement.className = 'fas fa-copy';
},1250);
} catch (error) {
console.error('[File Manager] Copy result failed:',error);
}
}

async function openFileManagerInfoModal(kind,path) {
const ip = String(document.getElementById('ps3-ip')?.value || '').trim();
if (!ip) {alert('Please enter the PS3™ IP address first!');return false;}
closeFileManagerInfoModal({immediate:true});

const isFolderSize = kind === 'folder-size';
const title = isFolderSize ? 'Folder Size':'MD5 Hash';
const icon = isFolderSize ? 'fas fa-ruler-combined':'fas fa-fingerprint';
const endpoint = isFolderSize ? '/stat.ps3':'/md5.ps3';
const overlay = document.createElement('div');
overlay.id = 'fm-info-modal';
overlay.className = 'sys-modal-overlay fm-info-modal';
overlay.setAttribute('role','dialog');
overlay.setAttribute('aria-modal','true');
overlay.innerHTML = `
			<div class="sys-modal-content">
				<div class="sys-modal-header">
					<h2><i class="${icon}"></i>${title}</h2>
					<button type="button" class="sys-modal-close fm-info-close" aria-label="Close"><i class="fas fa-times"></i></button>
				</div>
				<div class="sys-modal-body">
					<div class="fm-info-path" data-no-translate="true" translate="no" title="${escapeFileManagerHtml(path)}">${escapeFileManagerHtml(path)}</div>
					<div class="fm-info-result">
						<div class="fm-info-loading"><i class="fas fa-spinner fa-spin"></i><span>${isFolderSize ? 'Reading folder statistics…':'Calculating MD5…'}</span></div>
					</div>
					<div class="fm-info-actions">
						<button type="button" class="action-btn fm-info-copy" hidden><i class="fas fa-copy"></i><span>Copy</span></button>
					</div>
				</div>
			</div>`;
document.body.appendChild(overlay);
requestAnimationFrame(() => overlay.classList.add('show'));
if (typeof window.scheduleInterfaceTranslationScan === 'function') window.scheduleInterfaceTranslationScan(overlay);

const close = () => {if (typeof playUiBack === 'function') playUiBack();closeFileManagerInfoModal();};
overlay.querySelector('.fm-info-close')?.addEventListener('click',close);
overlay.addEventListener('click',event => {if (event.target === overlay) close();});
overlay._fmKeyHandler = event => {
if (event.key !== 'Escape' || !document.getElementById('fm-info-modal')) return;
event.preventDefault();
event.stopImmediatePropagation();
close();
};
document.addEventListener('keydown',overlay._fmKeyHandler,true);

const controller = new AbortController();
overlay._fmAbortController = controller;
const resultHost = overlay.querySelector('.fm-info-result');
const copyButton = overlay.querySelector('.fm-info-copy');
const directUrl = `http://${ip}${endpoint}${encodeWebmanFilePath(path)}`;

try {
const response = await fetch(directUrl,{signal:controller.signal,cache:'no-store'});
const html = await response.text();
if (!document.body.contains(overlay)) return false;
const result = parseFileManagerWebmanInfoHtml(html,kind,path);
if (!renderFileManagerInfoResult(resultHost,copyButton,kind,result,path)) throw new Error('webMAN result was not readable.');
return true;
} catch (error) {
if (error?.name === 'AbortError') return false;

if (kind === 'md5') {
try {
const localResult = await calculateFileManagerMd5FromFile(ip,path,controller.signal,resultHost);
if (!document.body.contains(overlay)) return false;
if (renderFileManagerInfoResult(resultHost,copyButton,kind,localResult,path)) return true;
} catch (localError) {
if (localError?.name === 'AbortError') return false;
console.warn('[File Manager] Browser-side MD5 fallback failed:',localError);
}
}

console.warn(`[File Manager] ${title} could not be read directly:`,error);
if (!document.body.contains(overlay)) return false;
copyButton.hidden = true;
if (kind === 'md5') {
resultHost.innerHTML = `<div class="fm-info-webman-fallback"><iframe src="${escapeFileManagerHtml(directUrl)}" title="webMAN MD5 result" scrolling="no" frameborder="0"></iframe></div>`;
return true;
}
resultHost.innerHTML = `
				<div class="fm-info-error">
					<i class="fas fa-triangle-exclamation"></i>
					<span>This browser could not read the webMAN result.</span>
					<button type="button" class="action-btn fm-info-open-webman"><i class="fas fa-arrow-up-right-from-square"></i><span>Open webMAN Result</span></button>
				</div>`;
resultHost.querySelector('.fm-info-open-webman')?.addEventListener('click',() => window.open(directUrl,'_blank','noopener'));
return false;
}

}

function openFileManagerWebmanPage(endpoint,path) {
const ip = String(document.getElementById('ps3-ip')?.value || '').trim();
if (!ip) return false;
const url = `http://${ip}${endpoint}${encodeWebmanFilePath(path)}`;
window.open(url,'_blank','noopener');
return true;
}

async function sendFileManagerWebmanCommand(endpoint,path,options = {}) {
const ip = String(document.getElementById('ps3-ip')?.value || '').trim();
if (!ip) {alert('Please enter the PS3™ IP address first!');return false;}
const label = String(options.label || 'Command');
try {
await fetch(`http://${ip}${endpoint}${encodeWebmanFilePath(path)}`,{mode:'no-cors',cache:'no-store'});
if (typeof playUiSuccess === 'function') playUiSuccess();
if (typeof showToastNotification === 'function') showToastNotification('File Manager',`${label} command sent.`);
if (options.refresh === true) {
const refreshPane = options.pane === 'right' ? 'right':'left';
const refreshOptions = options.refreshOptions && typeof options.refreshOptions === 'object' ? options.refreshOptions:{};
setTimeout(() => explorePath(getFileManagerPanePath(refreshPane),refreshPane,refreshOptions),Number(options.refreshDelay || 650));
}
return true;
} catch (error) {
console.error(`[File Manager] ${label} failed:`,error);
if (typeof playUiError === 'function') playUiError();
if (typeof showToastNotification === 'function') showToastNotification('File Manager',`${label} failed.`);
return false;
}
}

async function createFileManagerFolder(pane = 'left') {
const cleanPane = pane === 'right' ? 'right':'left';
const parent = getFileManagerPanePath(cleanPane);
const name = String(prompt('New folder name:','') || '').trim();
if (!name) return false;
if (/[\\/:*?"<>|]/.test(name)) {alert('Folder name contains invalid characters.');return false;}
const fullPath = normalizeFileManagerPath((parent === '/' ? '':parent) + '/' + name);
if (getFileManagerRowByPath(fullPath,cleanPane)) {
alert('A file or folder with this name already exists.');
return false;
}

const previousRects = captureFileManagerRowRects(cleanPane);
return sendFileManagerWebmanCommand('/mkdir.ps3',fullPath,{
label:'New folder',
refresh:true,
pane:cleanPane,
refreshOptions:{
reveal:false,
preserveScroll:true,
quiet:true,
revealPaths:[fullPath],
operationRevealStyle:'new-folder',
reconcileRows:true,
flipFromRects:previousRects
}
});
}

function focusFileManagerTransferWorkspace() {
const online = document.getElementById('fm-online-container');
if (!online) return;
const reducedMotion = !!window.matchMedia?.('(prefers-reduced-motion: reduce)').matches;
requestAnimationFrame(() => {
try {online.scrollIntoView({behavior:reducedMotion ? 'auto':'smooth',block:'start'});}
catch (e) {online.scrollIntoView(true);}
const destinationPane = fileManagerSelection?.pane === 'right' ? 'left':'right';
const destinationList = getFileManagerPaneElements(destinationPane)?.list;
if (destinationList) destinationList.scrollTop = 0;
});
}

function selectFileManagerContextTransfer(item) {
if (!item) return false;
fileManagerSelection = {pane:item.pane,path:item.path,name:item.name,isDirectory:item.isDirectory,sizeBytes:Math.max(0,Number(item.sizeBytes) || 0)};
applyFileManagerSelectionHighlight();
syncFileManagerTransferUi();
return true;
}

async function handleFileManagerContextAction(action) {
const target = fileManagerContextTarget;
if (!target) return;
const pane = target.type === 'pane' ? target.pane:target.item.pane;
const item = target.type === 'item' ? target.item:null;
closeFileManagerContextMenu();
if (typeof playUiClick === 'function') playUiClick();
switch (action) {
case 'refresh':return explorePath(getFileManagerPanePath(pane),pane,{forceReload:true});
case 'new-folder':return createFileManagerFolder(pane);
case 'open':return item?.row?.querySelector('.file-name')?.click();
case 'download':{
const ip = String(document.getElementById('ps3-ip')?.value || '').trim();
if (item && ip) return downloadPS3File(`http://${ip}${item.path}`,item.name);
return;
}
case 'install-pkg':{
const ip = String(document.getElementById('ps3-ip')?.value || '').trim();
if (item && ip) return openPkgModal(`http://${ip}${item.path}`,item.name,item.path);
return;
}
case 'mount':if (item) return sendFileManagerWebmanCommand('/mount.ps3',item.path,{label:'Mount',pane});return;
case 'edit':return item?.row?.querySelector('.file-name')?.click();
case 'hex-view':if (item) return openFileManagerWebmanPage('/view.ps3',item.path);return;
case 'rename':if (item) return startRename(item.row,item.path,pane);
case 'delete':if (item) return deleteFile(item.path,pane);
case 'folder-size':if (item) return openFileManagerInfoModal('folder-size',item.path);
case 'md5':if (item) return openFileManagerInfoModal('md5',item.path);
case 'fix-permissions':
if (item && confirm(`Fix permissions for this folder?\n\n${item.path}`)) return sendFileManagerWebmanCommand('/chmod.ps3',item.path,{label:'Fix permissions',pane});
return;
case 'truncate':
if (item && confirm(`Truncate this file to 0 bytes?\n\n${item.path}`)) return sendFileManagerWebmanCommand('/trunc.ps3',item.path,{label:'Truncate',refresh:true,pane});
return;
case 'zip':
if (item && confirm(`Zip this folder?\n\n${item.path}`)) return sendFileManagerWebmanCommand('/dozip.ps3',item.path,{label:'Zip',refresh:true,refreshDelay:1200,pane});
return;
case 'unzip':
if (item && confirm(`Unzip this archive?\n\n${item.path}`)) return sendFileManagerWebmanCommand('/unzip.ps3',item.path,{label:'Unzip',refresh:true,refreshDelay:1200,pane});
return;
case 'select-transfer':
if (!item) return;
selectFileManagerContextTransfer(item);
if (!fileManagerDualPaneEnabled) {
fileManagerDualPaneOpenedForTransfer = true;
toggleFileManagerDualPane(true,{silent:true});
}
focusFileManagerTransferWorkspace();
return;
case 'copy-other-pane':
if (!item || !selectFileManagerContextTransfer(item)) return;
return runFileManagerTransfer('copy');
case 'move-other-pane':
if (!item || !selectFileManagerContextTransfer(item)) return;
return runFileManagerTransfer('move');
}
}

function bindFileManagerContextMenu() {
const online = document.getElementById('fm-online-container');
if (!online || online.dataset.contextMenuBound === '1') return;
online.dataset.contextMenuBound = '1';
getFileManagerContextMenu();

online.addEventListener('contextmenu',event => {
const row = event.target.closest('.file-row');
const paneElement = event.target.closest('.fm-pane');
if (!paneElement) return;
event.preventDefault();
event.stopPropagation();
const pane = paneElement.dataset.fmPane === 'right' ? 'right':'left';
const item = getFileManagerContextItemFromRow(row);
renderFileManagerContextMenu(item ? {type:'item',item}:{type:'pane',pane},event.clientX,event.clientY);
});

online.addEventListener('pointerdown',event => {
if (event.pointerType !== 'touch' || event.target.closest('button,input,textarea,select,a')) return;
const row = event.target.closest('.file-row');
const paneElement = event.target.closest('.fm-pane');
if (!paneElement) return;
clearTimeout(fileManagerContextLongPressTimer);
fileManagerContextPointerStart = {x:event.clientX,y:event.clientY,pointerId:event.pointerId};
fileManagerContextLongPressTimer = setTimeout(() => {
const pane = paneElement.dataset.fmPane === 'right' ? 'right':'left';
const item = getFileManagerContextItemFromRow(row);
fileManagerSuppressClickUntil = Date.now() + 500;
renderFileManagerContextMenu(item ? {type:'item',item}:{type:'pane',pane},event.clientX,event.clientY);
if (navigator.vibrate) {try {navigator.vibrate(18);} catch (e) {}}
},700);
},{passive:true});

online.addEventListener('pointermove',event => {
const start = fileManagerContextPointerStart;
if (!start || start.pointerId !== event.pointerId) return;
if (Math.abs(event.clientX - start.x) > 9 || Math.abs(event.clientY - start.y) > 9) {
clearTimeout(fileManagerContextLongPressTimer);
fileManagerContextLongPressTimer = 0;
fileManagerContextPointerStart = null;
}
},{passive:true});

['pointerup','pointercancel'].forEach(type => online.addEventListener(type,() => {
clearTimeout(fileManagerContextLongPressTimer);
fileManagerContextLongPressTimer = 0;
fileManagerContextPointerStart = null;
},{passive:true}));

online.addEventListener('click',event => {
if (Date.now() < fileManagerSuppressClickUntil) {
event.preventDefault();
event.stopImmediatePropagation();
}
},true);

document.addEventListener('click',event => {
const menu = document.getElementById('fm-context-menu');
const actionButton = event.target.closest('[data-fm-context-action]');
if (actionButton && menu?.contains(actionButton)) {
event.preventDefault();
event.stopPropagation();
handleFileManagerContextAction(actionButton.dataset.fmContextAction);
return;
}
if (menu?.classList.contains('is-open') && !menu.contains(event.target)) closeFileManagerContextMenu();
},true);
document.addEventListener('keydown',event => {
if (event.key === 'Escape' && document.getElementById('fm-context-menu')?.classList.contains('is-open')) {
event.preventDefault();
event.stopImmediatePropagation();
closeFileManagerContextMenu();
}
},true);
}

function getFileManagerDeviceRoot(path) {
const match = normalizeFileManagerPath(path || '').match(/^\/(dev_(?:hdd\d+|usb\d{3}|ntfs\d*:?|ms|sd|cf))(?=\/|$)/i);
return match ? `/${String(match[1] || '').toLowerCase()}`:'';
}

async function getFileManagerTransferSizeBytes(target,ip) {
if (!target) return 0;
const known = Math.max(0,Number(target.sizeBytes) || 0);
if (!target.isDirectory) return known;
try {
const response = await fetch(`http://${ip}/stat.ps3${encodeWebmanFilePath(target.sourcePath)}`,{cache:'no-store'});
if (!response.ok) return 0;
const html = await response.text();
const result = parseFileManagerWebmanInfoHtml(html,'folder-size',target.sourcePath);
return parseFileManagerSizeBytes(result?.value || '');
} catch (error) {
console.warn('[File Manager] Could not read source size for transfer preflight:',error);
return 0;
}
}

async function getFileManagerDestinationFreeBytes(target) {
const root = getFileManagerDeviceRoot(target?.destinationDirectory || target?.destinationPath || '');
if (!root || typeof fetchConsoleDeviceStorageInfo !== 'function') return 0;
try {
const info = await fetchConsoleDeviceStorageInfo(root);
const freeGb = Number(info?.freeGb);
return Number.isFinite(freeGb) && freeGb >= 0 ? Math.floor(freeGb * (1024 ** 3)):0;
} catch (error) {
console.warn('[File Manager] Could not read destination free space for transfer preflight:',error);
return 0;
}
}

async function validateFileManagerTransferSpace(operation,target,ip) {
const sourceRoot = getFileManagerDeviceRoot(target?.sourcePath || '');
const destinationRoot = getFileManagerDeviceRoot(target?.destinationDirectory || '');
if (!sourceRoot || !destinationRoot) return true;
if (operation === 'move' && sourceRoot === destinationRoot) return true;
if (operation === 'copy' && sourceRoot === '/dev_hdd0' && destinationRoot === '/dev_hdd0') return true;

const [requiredBytes,freeBytes] = await Promise.all([
getFileManagerTransferSizeBytes(target,ip),
getFileManagerDestinationFreeBytes(target)
]);
if (!requiredBytes || !freeBytes || requiredBytes <= freeBytes) return true;

const requiredText = formatSizeFromBytes(requiredBytes);
const freeText = formatSizeFromBytes(freeBytes);
if (typeof playUiError === 'function') playUiError();
if (typeof showToastNotification === 'function') {
showToastNotification('File Manager',`Not enough space. ${requiredText} required, ${freeText} available.`);
} else {
alert(`Not enough space.\n\n${requiredText} required\n${freeText} available`);
}
return false;
}



function captureFileManagerRowRects(pane = 'left') {
const paneKey = pane === 'right' ? 'right':'left';
const list = getFileManagerPaneElements(paneKey).list;
const rects = new Map();
if (!list) return rects;
list.querySelectorAll(':scope > .file-row').forEach(row => {
const path = normalizeFileManagerPath(row.dataset.fmPath || '');
if (!path || row.offsetParent === null) return;
const rect = row.getBoundingClientRect();
if (rect.width < 2 || rect.height < 2) return;
rects.set(path,{left:rect.left,top:rect.top,width:rect.width,height:rect.height});
});
return rects;
}

function animateFileManagerRowFlip(list,previousRects,options = {}) {
if (
!list ||
!(previousRects instanceof Map) ||
!previousRects.size ||
isPsnSharedMotionReduced()
) return 0;

const remap = options.remap instanceof Map ? options.remap:null;
let animated = 0;
const moves = [];
list.querySelectorAll(':scope > .file-row').forEach(row => {
const currentPath = normalizeFileManagerPath(row.dataset.fmPath || '');
const previousPath = remap?.get(currentPath) || currentPath;
const before = previousRects.get(previousPath);
if (!before || row.offsetParent === null) return;

const after = row.getBoundingClientRect();
const dx = before.left - after.left;
const dy = before.top - after.top;
if (Math.abs(dx) < .75 && Math.abs(dy) < .75) return;
moves.push({row,dx,dy});
});
for (const {row,dx,dy} of moves) {
try {
const animation = row.animate([
{transform:`translate3d(${dx}px,${dy}px,0)`},
{transform:'translate3d(0,0,0)'}
],{
duration:300,
easing:'cubic-bezier(.22,1,.36,1)'
});
row.style.willChange = 'transform';
animation.finished.catch(() => {}).then(() => {
if (row.isConnected) row.style.willChange = '';
});
animated++;
} catch (e) {}
}
return animated;
}

function pulseFileManagerOperationRow(path,pane = 'left',kind = 'rename') {
const row = getFileManagerRowByPath(path,pane);
if (!row?.isConnected) return false;
const className = kind === 'new-folder' ? 'fm-transfer-arrival-hit':'fm-rename-hit';
row.classList.remove(className);
void row.offsetWidth;
row.classList.add(className);
if (typeof schedulePsnMotionClassCleanup === 'function') {
schedulePsnMotionClassCleanup(row,className,kind === 'new-folder' ? 390:430);
} else {
setTimeout(() => row.classList.remove(className),kind === 'new-folder' ? 390:430);
}
return true;
}

function getFileManagerRowByPath(path,pane = 'left') {
const list = getFileManagerPaneElements(pane === 'right' ? 'right':'left').list;
if (!list) return null;
return list.querySelector(`:scope > .file-row[data-fm-path="${CSS.escape(normalizeFileManagerPath(path))}"]`);
}

function isFileManagerTransferPaneVisible(pane = 'left') {
const elements = getFileManagerPaneElements(pane === 'right' ? 'right':'left');
const container = elements.container;
if (!container?.isConnected || container.hidden || container.offsetParent === null) return false;
const style = window.getComputedStyle(container);
if (style.display === 'none' || style.visibility === 'hidden') return false;
const rect = container.getBoundingClientRect();
return rect.width > 20 && rect.height > 20
&& rect.right > 0 && rect.bottom > 0
&& rect.left < window.innerWidth && rect.top < window.innerHeight;
}

function getFileManagerTransferVisual(row) {
if (!row?.isConnected) return null;
return row.querySelector('.file-name') || row;
}

function captureFileManagerTransferSource(target) {
if (!target || typeof window.capturePsnSharedElementSnapshot !== 'function') return null;
if (!isFileManagerTransferPaneVisible(target.sourcePane)) return null;
const row = getFileManagerRowByPath(target.sourcePath,target.sourcePane);
const visual = getFileManagerTransferVisual(row);
if (!row || !visual || visual.offsetParent === null) return null;
const rect = visual.getBoundingClientRect();
if (
rect.width < 8 || rect.height < 8 ||
rect.right <= 0 || rect.bottom <= 0 ||
rect.left >= window.innerWidth || rect.top >= window.innerHeight
) return null;
const snapshot = window.capturePsnSharedElementSnapshot(visual);
return snapshot ? {row,visual,snapshot}:null;
}

function getFileManagerTransferDestination(target) {
if (!target || !isFileManagerTransferPaneVisible(target.destinationPane)) return null;
const row = getFileManagerRowByPath(target.destinationPath,target.destinationPane);
const visual = getFileManagerTransferVisual(row);
if (!row || !visual || row.offsetParent === null) return null;
const rect = visual.getBoundingClientRect();
if (
rect.width < 8 || rect.height < 8 ||
rect.right <= 0 || rect.bottom <= 0 ||
rect.left >= window.innerWidth || rect.top >= window.innerHeight
) return null;
return {row,visual,rect};
}

function revealFileManagerTransferArrival(target,options = {}) {
const destination = getFileManagerTransferDestination(target);
const row = destination?.row || getFileManagerRowByPath(target?.destinationPath,target?.destinationPane);
if (!row) return false;

row.classList.remove('fm-transfer-arrival-hold');
row.classList.remove('anim-reveal');
row.style.removeProperty('--fm-row-idx');

if (options.motion === true && !isPsnSharedMotionReduced()) {
row.classList.remove('fm-transfer-arrival-hit');
void row.offsetWidth;
row.classList.add('fm-transfer-arrival-hit');
if (typeof schedulePsnMotionClassCleanup === 'function') {
schedulePsnMotionClassCleanup(row,'fm-transfer-arrival-hit',390);
} else {
setTimeout(() => row.classList.remove('fm-transfer-arrival-hit'),390);
}
} else {
void row.offsetWidth;
row.classList.add('anim-reveal');
row.addEventListener('animationend',() => row.classList.remove('anim-reveal'),{once:true});
}
return true;
}

async function animateFileManagerTransferSharedElement(source,target,operation) {
if (
!source?.snapshot ||
typeof window.animatePsnSharedElementSnapshot !== 'function' ||
isPsnSharedMotionReduced() ||
document.hidden
) return false;

const destination = getFileManagerTransferDestination(target);
if (!destination) return false;

let sourceVisualHidden = false;
let arrivalReleased = false;
const duration = 360;

if (operation === 'move' && source.visual?.isConnected) {
source.visual.style.visibility = 'hidden';
sourceVisualHidden = true;
}

const releaseTimer = setTimeout(() => {
arrivalReleased = revealFileManagerTransferArrival(target,{motion:true});
},Math.round(duration * .84));

try {
const ok = await window.animatePsnSharedElementSnapshot(source.snapshot,destination.visual,{
kind:'file-transfer',
className:'fm-transfer-flight',
duration,
arc:false,
borderRadius:'7px',
easing:'cubic-bezier(.22,1,.36,1)'
});
return ok;
} finally {
clearTimeout(releaseTimer);
if (!arrivalReleased) revealFileManagerTransferArrival(target,{motion:true});
if (sourceVisualHidden && source.visual?.isConnected) source.visual.style.visibility = '';
}
}

window.runFileManagerTransfer = async function(mode) {
const operation = mode === 'move' ? 'move':'copy';
if (!fileManagerDualPaneEnabled || fileManagerTransferBusy || fileManagerTransferPreparing) return false;
const target = getFileManagerTransferTarget();
if (!target || target.sourcePath === target.destinationPath || target.recursiveDirectoryTarget === true) return false;
const ip = String(document.getElementById('ps3-ip')?.value || '').trim();
if (!ip) {alert("Please enter the PS3™ IP address first!");return false;}

const verb = operation === 'move' ? 'Move':'Copy';
const stillSameTransfer = () => {
const current = getFileManagerTransferTarget();
return !fileManagerResetPendingOnLibraryExit && fileManagerDualPaneEnabled
&& String(document.getElementById('ps3-ip')?.value || '').trim() === ip
&& current?.sourcePath === target.sourcePath
&& current?.destinationPath === target.destinationPath
&& current?.sourcePane === target.sourcePane;
};
fileManagerTransferPreparing = true;
syncFileManagerTransferUi();
try {
if (!(await validateFileManagerTransferSpace(operation,target,ip)) || !stillSameTransfer()) return false;
if (!confirm(`${verb} this ${target.isDirectory ? 'folder':'file'}?\n\n${target.sourcePath}\n→\n${target.destinationPath}`)) {
clearFileManagerSelection();
return false;
}
if (!stillSameTransfer()) return false;
} finally {
fileManagerTransferPreparing = false;
if (fileManagerResetPendingOnLibraryExit) window.resetFileManagerSessionState({force:true});
else syncFileManagerTransferUi();
}

fileManagerTransferBusy = true;
fileManagerTransferActiveIp = ip;
fileManagerTransferActiveTarget = target;
fileManagerTransferOperation = operation;
fileManagerTransferCancelRequested = false;
fileManagerTransferCancelPending = false;
syncFileManagerTransferUi(`${verb}ing ${target.name}…`);
const endpoint = operation === 'move' ? '/move.ps3':'/copy.ps3';
const commandUrl = `http://${ip}${endpoint}${encodeWebmanFilePath(target.sourcePath)}&to=${encodeWebmanFilePath(target.destinationPath)}`;

const sourcePane = target.sourcePane;
const destinationPane = target.destinationPane;
const sourceDirectory = getFileManagerPanePath(sourcePane);
const destinationDirectory = getFileManagerPanePath(destinationPane);

const finishCancelledCopy = async () => {
fileManagerTransferBusy = false;
fileManagerTransferActiveIp = '';
fileManagerTransferActiveTarget = null;
fileManagerTransferOperation = '';
fileManagerTransferCancelRequested = false;
fileManagerTransferCancelPending = false;
applyFileManagerSelectionHighlight();
syncFileManagerTransferUi();
if (fileManagerResetPendingOnLibraryExit) {
window.resetFileManagerSessionState({force:true});
} else if (String(document.getElementById('ps3-ip')?.value || '').trim() === ip && getFileManagerPanePath(destinationPane) === destinationDirectory) {
await explorePath(destinationDirectory,destinationPane,{reveal:false,preserveScroll:true,quiet:true,reuseEquivalentDom:true});
}
if (typeof showToastNotification === 'function') showToastNotification('File Manager',`Copy cancelled: ${target.name}`);
return false;
};

try {
const response = await fetch(commandUrl,{cache:'no-store'});
if (!response.ok) throw new Error(`HTTP ${response.status}`);
if (operation === 'copy' && fileManagerTransferCancelRequested) return await finishCancelledCopy();
if (typeof playUiSuccess === 'function') playUiSuccess();
const transferMotionSource = captureFileManagerTransferSource(target);
fileManagerSelection = null;
fileManagerTransferBusy = false;
fileManagerTransferActiveIp = '';
fileManagerTransferActiveTarget = null;
fileManagerTransferOperation = '';
fileManagerTransferCancelRequested = false;
fileManagerTransferCancelPending = false;
fileManagerDualPaneOpenedForTransfer = false;
applyFileManagerSelectionHighlight();
syncFileManagerTransferUi();
if (fileManagerResetPendingOnLibraryExit) {
window.resetFileManagerSessionState({force:true});
if (typeof showToastNotification === 'function') showToastNotification('File Manager',`${verb} complete: ${target.name}`);
return true;
}
if (String(document.getElementById('ps3-ip')?.value || '').trim() !== ip || getFileManagerPanePath(destinationPane) !== destinationDirectory) {
if (typeof showToastNotification === 'function') showToastNotification('File Manager',`${verb} complete: ${target.name}`);
return true;
}
await explorePath(destinationDirectory,destinationPane,{
reveal:false,
preserveScroll:true,
quiet:true,
revealPaths:[target.destinationPath],
holdRevealPaths:true,
reconcileRows:true
});

const transferDestination = getFileManagerTransferDestination(target);
const canAnimateTransfer = !!(
transferMotionSource?.snapshot &&
transferDestination &&
!isPsnSharedMotionReduced()
);

let sourceCollapsePromise = null;
if (operation === 'move') {
sourceCollapsePromise = animateFileManagerRemovedRow(target.sourcePath,sourcePane);
}

if (canAnimateTransfer) {
await animateFileManagerTransferSharedElement(transferMotionSource,target,operation);
} else {
revealFileManagerTransferArrival(target,{motion:false});
}

if (sourceCollapsePromise) await sourceCollapsePromise;

if (operation === 'move' && getFileManagerPanePath(sourcePane) === sourceDirectory) {
await explorePath(sourceDirectory,sourcePane,{reveal:false,preserveScroll:true,quiet:true,reuseEquivalentDom:true});
}
if (typeof showToastNotification === 'function') showToastNotification('File Manager',`${verb} complete: ${target.name}`);
return true;
} catch (error) {
if (operation === 'copy' && fileManagerTransferCancelRequested) return await finishCancelledCopy();
console.error(`[File Manager] ${verb} failed:`,error);
fileManagerTransferBusy = false;
fileManagerTransferActiveIp = '';
fileManagerTransferActiveTarget = null;
fileManagerTransferOperation = '';
fileManagerTransferCancelRequested = false;
fileManagerTransferCancelPending = false;
if (fileManagerResetPendingOnLibraryExit) window.resetFileManagerSessionState({force:true});
else syncFileManagerTransferUi();
if (typeof playUiError === 'function') playUiError();
if (typeof showToastNotification === 'function') showToastNotification('File Manager',`${verb} failed. Check the console connection.`);
else alert(`${verb} failed.`);
return false;
}
};

function animateFileManagerRemovedRow(path,pane = 'left') {
const row = getFileManagerRowByPath(path,pane);
if (!row) return Promise.resolve(false);
row.classList.remove('anim-reveal','fm-context-target','fm-selected');
row.style.animation = 'none';
row.style.height = `${row.getBoundingClientRect().height}px`;
row.style.boxSizing = 'border-box';
void row.offsetHeight;
return new Promise(resolve => {
requestAnimationFrame(() => row.classList.add('fm-row-collapse'));
setTimeout(() => {
if (row.isConnected) row.remove();
resolve(true);
},250);
});
}

window.__psnPendingFileManagerDelete = window.__psnPendingFileManagerDelete || null;

function getFileManagerDeleteName(path,row = null) {
const fromRow = String(row?.dataset?.fmName || '').trim();
if (fromRow) return fromRow;
const clean = normalizeFileManagerPath(path);
const parts = clean.split('/').filter(Boolean);
return parts[parts.length - 1] || clean || 'Item';
}

function stageFileManagerPendingDeleteVisual(state,pane = '') {
if (!state || state.settled === true) return false;
const panes = pane ? [pane === 'right' ? 'right':'left']:['left','right'];
let stagedAny = false;
for (const paneKey of panes) {
if (normalizeFileManagerPath(getFileManagerPanePath(paneKey)) !== state.directory) continue;
const row = getFileManagerRowByPath(state.path,paneKey);
if (!row?.isConnected) continue;
if (row.classList.contains('psn-undo-delete-pending')) {
stagedAny = true;
continue;
}
const snapshot = typeof window.stagePsnUndoRowCollapse === 'function'
? window.stagePsnUndoRowCollapse(row)
:null;
if (!snapshot) continue;
state.snapshots[paneKey] = snapshot;
row.dataset.fmDeletePending = '1';
stagedAny = true;
}
return stagedAny;
}

function clearFileManagerPendingDeleteVisual(state,restore = false) {
if (!state) return false;
let changed = false;
for (const paneKey of ['left','right']) {
const snapshot = state.snapshots?.[paneKey] || null;
const row = snapshot?.row;
if (restore && snapshot && typeof window.restorePsnUndoRow === 'function' && row?.isConnected) {
changed = window.restorePsnUndoRow(snapshot) || changed;
delete row.dataset.fmDeletePending;
continue;
}
if (row?.isConnected) {
delete row.dataset.fmDeletePending;
row.classList.remove('psn-undo-delete-pending');
if (!restore) row.remove();
changed = true;
}
}
return changed;
}

async function refreshFileManagerDeleteDirectory(state,options = {}) {
if (!state) return;
const jobs = [];
for (const paneKey of ['left','right']) {
if (normalizeFileManagerPath(getFileManagerPanePath(paneKey)) !== state.directory) continue;
jobs.push(explorePath(state.directory,paneKey,{
reveal:false,
preserveScroll:true,
quiet:true,
reconcileRows:true,
reuseEquivalentDom:options.reuseEquivalentDom === true
}));
}
if (jobs.length) await Promise.allSettled(jobs);
}

async function commitFileManagerDelete(state) {
if (!state || state.settled === true) return false;
state.settled = true;
if (window.__psnPendingFileManagerDelete === state) window.__psnPendingFileManagerDelete = null;

try {
const response = await fetch(state.url,{cache:'no-store',keepalive:true});
if (!response.ok) throw new Error(`HTTP ${response.status}`);
clearFileManagerPendingDeleteVisual(state,false);
await refreshFileManagerDeleteDirectory(state,{reuseEquivalentDom:true});
return true;
} catch (error) {
console.error('[File Manager] Delete failed:',error);
state.settled = false;
clearFileManagerPendingDeleteVisual(state,true);
await refreshFileManagerDeleteDirectory(state);
if (typeof playUiError === 'function') playUiError();
if (typeof showToastNotification === 'function') {
showToastNotification('File Manager',`Delete failed: ${state.name}`);
} else {
alert(`Delete failed: ${error.message}`);
}
return false;
}
}

async function undoFileManagerDelete(state) {
if (!state || state.settled === true) return false;
state.settled = true;
if (window.__psnPendingFileManagerDelete === state) window.__psnPendingFileManagerDelete = null;

let restored = clearFileManagerPendingDeleteVisual(state,true);
for (const paneKey of ['left','right']) {
if (normalizeFileManagerPath(getFileManagerPanePath(paneKey)) !== state.directory) continue;
const row = getFileManagerRowByPath(state.path,paneKey);
if (row?.isConnected) {
delete row.dataset.fmDeletePending;
if (!restored && typeof window.animatePsnUndoRestore === 'function') {
window.animatePsnUndoRestore(row,'row');
}
restored = true;
}
}

if (!restored) {
await refreshFileManagerDeleteDirectory(state);
for (const paneKey of ['left','right']) {
if (normalizeFileManagerPath(getFileManagerPanePath(paneKey)) !== state.directory) continue;
if (typeof window.animatePsnUndoRestore === 'function') {
window.animatePsnUndoRestore(() => getFileManagerRowByPath(state.path,paneKey),'row');
}
}
}

if (typeof showToastNotification === 'function') {
showToastNotification('File Manager',`Restored: ${state.name}`);
}
return true;
}

function syncPendingFileManagerDeleteVisual(pane = 'left') {
const state = window.__psnPendingFileManagerDelete;
if (!state || state.settled === true) return false;
return stageFileManagerPendingDeleteVisual(state,pane);
}

async function deleteFile(path,pane = 'left') {
const ip = String(document.getElementById('ps3-ip')?.value || '').trim();
if (!ip) {alert("Please enter the PS3™ IP address first!");return false;}

const paneKey = pane === 'right' ? 'right':'left';
const cleanPath = normalizeFileManagerPath(path.startsWith('/') ? path:`/${path}`);
const row = getFileManagerRowByPath(cleanPath,paneKey);
const name = getFileManagerDeleteName(cleanPath,row);
if (!confirm(`Delete this file/folder?\n\n${cleanPath}`)) return false;

if (fileManagerSelection?.path === cleanPath) clearFileManagerSelection({silent:true});

if (typeof window.schedulePsnUndoAction !== 'function') {
try {
const response = await fetch(`http://${ip}/delete.ps3${encodeURI(cleanPath)}`,{cache:'no-store'});
if (!response.ok) throw new Error(`HTTP ${response.status}`);
await animateFileManagerRemovedRow(cleanPath,paneKey);
await explorePath(getFileManagerPanePath(paneKey),paneKey,{
reveal:false,
preserveScroll:true,
quiet:true,
reuseEquivalentDom:true
});
return true;
} catch (error) {
console.error('[File Manager] Delete failed:',error);
if (typeof playUiError === 'function') playUiError();
alert(`Delete failed: ${error.message}`);
return false;
}
}

const state = {
path:cleanPath,
name,
pane:paneKey,
directory:normalizeFileManagerPath(getFileManagerPanePath(paneKey)),
url:`http://${ip}/delete.ps3${encodeURI(cleanPath)}`,
snapshots:Object.create(null),
settled:false
};

const token = window.schedulePsnUndoAction({
title:'File Manager',
description:`Deleted: ${name}`,
actionLabel:'UNDO',
duration:5200,
stage:() => {
window.__psnPendingFileManagerDelete = state;
stageFileManagerPendingDeleteVisual(state);
return state;
},
undo:undoFileManagerDelete,
commit:commitFileManagerDelete
});
return !!token;
}

const FILE_MANAGER_EXTENSION_TYPES = new Map([
['png','image'],['jpg','image'],['jpeg','image'],['gif','image'],['webp','image'],['bmp','image'],
['pkg','pkg'],['txt','text'],['ini','text'],['cfg','text'],['log','text'],['json','text'],['lua','text'],
['py','text'],['sh','text'],['xml','text'],['bat','text'],['html','html'],['htm','html'],
['mp3','audio'],['wav','audio'],['ogg','audio'],['flac','audio'],['m4a','audio'],
['mp4','video'],['mkv','video'],['avi','video'],['mov','video'],['wmv','video'],['webm','video']
]);
function getFileManagerFileType(name) {
const extension = name.match(/\.([a-z0-9]+)$/i)?.[1].toLowerCase() || '';
return {type:FILE_MANAGER_EXTENSION_TYPES.get(extension) || '',extension};
}

const fileManagerRowMarkup = new WeakMap();
function createFileManagerPaneRow(spec,pane,revealClass,index) {
const row = document.createElement('div');
row.className = `file-row${revealClass}`;
row.dataset.fmPane = pane;
row.dataset.fmPath = spec.path;
row.dataset.fmName = spec.name;
row.dataset.fmDirectory = spec.directory ? '1':'0';
if (spec.pkg) row.dataset.fmPkg = '1';
row.innerHTML = spec.html;
if (revealClass) row.style.setProperty('--fm-row-idx',String(Math.min(index,10)));
return row;
}

function reconcileFileManagerPaneRows(list,existingRows,rowSpecs,pane,revealClass) {
const focused = list.contains(document.activeElement) ? document.activeElement:null;
const existingByPath = new Map();
for (const row of existingRows) {
const path = normalizeFileManagerPath(row.dataset.fmPath || '');
if (path && !existingByPath.has(path)) existingByPath.set(path,row);
}
const retained = new Set();
const orderedRows = rowSpecs.map((spec,index) => {
const path = normalizeFileManagerPath(spec.path || '');
const current = existingByPath.get(path);
const comparable = current && !retained.has(current)
&& current.dataset.fmName === String(spec.name)
&& current.dataset.fmDirectory === (spec.directory ? '1':'0');
const currentHtml = comparable ? current.innerHTML:null;
let row = current;
const markup = comparable ? fileManagerRowMarkup.get(current):null;
if (!comparable || (currentHtml !== spec.html &&
!(markup && markup.source === spec.html && markup.serialized === currentHtml))) {
const nextRow = createFileManagerPaneRow(spec,pane,revealClass,index);
if (!comparable) row = nextRow;
else {
const nextMarkup = {source:spec.html,serialized:nextRow.innerHTML};
if (currentHtml !== nextMarkup.serialized) row = nextRow;
fileManagerRowMarkup.set(row,nextMarkup);
}
}
retained.add(row);
return row;
});
for (const child of Array.from(list.children)) {
if (!retained.has(child)) child.remove();
}
let cursor = list.firstElementChild;
for (const row of orderedRows) {
if (row === cursor) cursor = cursor.nextElementSibling;
else list.insertBefore(row,cursor);
}
if (focused?.isConnected && document.activeElement !== focused) focused.focus({preventScroll:true});
}

function explorePath(path,pane = 'left',options = {}) {
const paneKey = pane === 'right' ? 'right':'left';
const cleanPath = normalizeFileManagerPath(path);
const ip = String(document.getElementById('ps3-ip')?.value || '').trim();
const requestState = fileManagerPaneRequests[paneKey];
const shareable = !options || Object.keys(options).length === 0;
const active = requestState.inFlight;
if (shareable && active && active.shareable && active.ip === ip && active.path === cleanPath) return active.promise;
const promise = exploreFileManagerPath(cleanPath,paneKey,options);
const entry = {ip,path:cleanPath,shareable,promise};
requestState.inFlight = entry;
promise.finally(() => {
if (requestState.inFlight === entry) requestState.inFlight = null;
}).catch(() => {});
return promise;
}

async function exploreFileManagerPath(path,pane = 'left',options = {}) {
const paneKey = pane === 'right' ? 'right':'left';
path = normalizeFileManagerPath(path);
const previousPanePath = getFileManagerPanePath(paneKey);
if (fileManagerSelection?.pane === paneKey && previousPanePath !== path) clearFileManagerSelection({silent:true});
const requestState = fileManagerPaneRequests[paneKey];
const requestToken = ++requestState.token;
if (requestState.controller) {try {requestState.controller.abort();} catch (e) {}}
requestState.controller = null;
const ip = document.getElementById('ps3-ip').value;
const requestStillCurrent = () => requestToken === requestState.token
&& String(document.getElementById('ps3-ip')?.value || '') === String(ip || '')
&& isPsnDomSectionVisible('view-library')
&& (PSN_STATIC_NAV_DOM.libraryFiles?.style.display === 'block' || PSN_STATIC_NAV_DOM.libraryFiles?.style.display === 'flex');
const paneElements = getFileManagerPaneElements(paneKey);
const status = paneElements.status;
const listContainer = paneElements.list;
const preservedScrollTop = options.preserveScroll === true && listContainer ? listContainer.scrollTop:null;
const revealRows = options.reveal !== false;
const operationRevealPaths = new Set((Array.isArray(options.revealPaths) ? options.revealPaths:[])
.map(value => normalizeFileManagerPath(value))
.filter(Boolean));
const offlineMsg = document.getElementById('fm-offline-msg');
const onlineContainer = document.getElementById('fm-online-container');
const pathContainer = paneElements.path;

if (!ip) {
if (status) {status.innerText = "(Disconnected)";status.style.color = "#ff4444";}
if (offlineMsg) {
offlineMsg.innerHTML = `
					<i class="fas fa-folder-open" style="font-size: 50px; margin-bottom: 20px; opacity: 0.2;"></i>
					<div style="font-size: 18px;">Console Not Connected</div>
					<p style="font-size: 13px; color: var(--text-muted);">Please enter your PS3™ IP in the top header and click the connect icon to browse files.</p>`;
offlineMsg.style.display = 'block';
}
if (onlineContainer) onlineContainer.style.display = 'none';
return;
}

const isConnected = isFileManagerConsoleConnected();

if (!isConnected) {
if (status) {status.innerText = "(Disconnected)";status.style.color = "#ff4444";}
if (offlineMsg) {
offlineMsg.innerHTML = `
					<i class="fas fa-power-off" style="font-size: 50px; margin-bottom: 20px; opacity: 0.2;"></i>
					<div style="font-size: 18px;">Console Offline</div>
					<p style="font-size: 13px; color: var(--text-muted);">Please click the connect button in the header when the PS3™ is turned on.</p>`;
offlineMsg.style.display = 'block';
}
if (onlineContainer) onlineContainer.style.display = 'none';
return;
}

if (offlineMsg) offlineMsg.style.display = 'none';
if (onlineContainer) onlineContainer.style.display = 'flex';
if (status && options.quiet !== true) {status.innerText = "(Reading files...)";status.style.color = "orange";}

const controller = new AbortController();
requestState.controller = controller;
const timeoutId = setTimeout(() => controller.abort(),5000);

try {
const response = await fetch(`http://${ip}${path}`,{signal:controller.signal,cache:'no-store'});
clearTimeout(timeoutId);
if (!response.ok) throw new Error(`HTTP ${response.status}`);
const html = await response.text();
if (!requestStillCurrent()) return;
setFileManagerPanePath(paneKey,path);
if (paneKey === 'left') {
fileManagerLastReadAt = Date.now();
fileManagerLastReadPath = path;
fileManagerLastReadIp = ip;
} else {
fileManagerRightLastReadAt = Date.now();
fileManagerRightLastReadPath = path;
fileManagerRightLastReadIp = ip;
}

const parser = new DOMParser();
const doc = parser.parseFromString(html,'text/html');
const basePath = path === '/' ? '':path.replace(/\/$/,'');

let breadcrumbHtml = `<span data-fm-path="/" style="cursor:pointer" onclick="openFileManagerEncodedPath('${paneKey}','%2F')"><i class="fas fa-hdd"></i> Root</span>`;
path.split('/').filter(p => p).reduce((acc,part) => {
acc += '/' + part;
const encodedAcc = encodeFileManagerInlineValue(acc);
breadcrumbHtml += ` <i class="fas fa-chevron-right" style="font-size:10px;opacity:0.3"></i> <span data-fm-path="${acc}" data-no-translate="true" translate="no" style="cursor:pointer" onclick="openFileManagerEncodedPath('${paneKey}','${encodedAcc}')">${part}</span>`;
return acc;
},'');
if (pathContainer.innerHTML !== breadcrumbHtml) pathContainer.innerHTML = breadcrumbHtml;

const rowSpecs = [];
const revealClass = revealRows ? ' anim-reveal':'';
if (status) {status.innerText = `(${path})`;status.style.color = "var(--ps-blue)";}

const fileTable = doc.querySelector('table#files');
const fileListScope = fileTable || doc;
const allFileLinks = fileListScope.querySelectorAll('a.w');
const folderImages = [];
const folderImageIndexes = new Map();

fileListScope.querySelectorAll('a.d').forEach(link => {
const name = link.innerText.trim();
if (!name || name === '..' || name === 'Parent Directory') return;
const fullPath = resolveFileManagerEntryPath(link,basePath || '/',name);
const rowTd = link.closest('td');
let sizeText = "--";
let nextTd = rowTd?.nextElementSibling;
if (nextTd) {
let rawContent = nextTd.textContent.trim();
if (rawContent === "-" && nextTd.nextElementSibling) rawContent = nextTd.nextElementSibling.textContent.trim();
sizeText = rawContent.toLowerCase().includes('<dir>') ? "&lt;dir&gt;":(rawContent.match(/([\d,.]+\s*(?:KB|MB|GB|bytes|b))/i)?.[1].trim() || "--");
}
const encodedFolderPath = encodeFileManagerInlineValue(fullPath);
const folderIconHtml = getFileManagerFolderIconHtml(name,fullPath,link,ip);
const rowHtml = `<div class="file-name" style="cursor:pointer; display: flex; align-items: center; gap: 10px;" onclick="openFileManagerEncodedPath('${paneKey}','${encodedFolderPath}')">${folderIconHtml} <span class="name-text" data-no-translate="true" translate="no" style="font-size: 13px;">${name}</span></div><div class="file-size" data-no-translate="true" translate="no" style="white-space: nowrap; font-size: 11px; color: #aaa;">${sizeText}</div>`;
rowSpecs.push({path:fullPath,name,directory:true,pkg:false,html:rowHtml});
});

allFileLinks.forEach(link => {
const name = link.innerText.trim();
if (!name) return;
const fullPath = resolveFileManagerEntryPath(link,basePath || '/',name);
const fileUrl = `http://${ip}${fullPath}`;
const rowTd = link.closest('td');

let sizeText = "--",extraInfo = "";
let nextTd = rowTd?.nextElementSibling;
if (nextTd) {
let rawContent = nextTd.textContent.trim();
if (rawContent === "-" && nextTd.nextElementSibling) rawContent = nextTd.nextElementSibling.textContent.trim();
const match = rawContent.match(/^([\d,.]+\s*(?:KB|MB|GB|bytes|b))(.*)$/i);
if (match) {sizeText = match[1].trim();extraInfo = match[2].trim().split('<')[0].replace(/\s*\[[A-Z0-9-]+\]$/i,'').trim();}
else {sizeText = rawContent.split('<')[0].trim() || "--";}
}

const {type,extension} = getFileManagerFileType(name);
const isImage = type === 'image';
const isBmp = extension === 'bmp';
const isPkg = type === 'pkg';
const isText = type === 'text';
const isHtml = type === 'html';
const isAudio = type === 'audio';
const isVideo = type === 'video';
const upperName = name.toUpperCase();
const isSfo = upperName === 'PARAM.SFO';
const isEboot = upperName === 'EBOOT.BIN';
let clickAction;
if (isImage) {
let imgIndex = folderImageIndexes.get(fileUrl);
if (imgIndex === undefined) {
imgIndex = folderImages.length;
folderImageIndexes.set(fileUrl,imgIndex);
}
folderImages.push(fileUrl);
clickAction = `openImageModal(${imgIndex}, window.__psnFileManagerImageLists.${paneKey})`;
} else if (isText) {
clickAction = `openTextEditor('${fileUrl}', '${name.replace(/'/g,"\\'")}', '${fullPath}')`;
} else if (isHtml) {
clickAction = `openHtmlModal('${fileUrl}', '${name.replace(/'/g,"\\'")}', '${fullPath}')`;
} else if (isAudio) {
clickAction = `openAudioModal('${fileUrl}', '${name.replace(/'/g,"\\'")}', '${fullPath}')`;
} else if (isVideo) {
clickAction = `openVideoModal('${fileUrl}', '${name.replace(/'/g,"\\'")}', '${fullPath}')`;
} else if (isPkg) {
clickAction = `openPkgModal('${fileUrl}', '${name.replace(/'/g,"\\'")}', '${fullPath}')`;
} else {
clickAction = `downloadPS3File('${fileUrl}', '${name}')`;
}

let iconHtml = `<i class="far fa-file file-type"></i>`;
if (isImage && !isBmp) iconHtml = `<img src="${fileUrl}" class="file-thumb" loading="lazy" decoding="async" onerror="this.onerror=null; this.outerHTML='<i class=\\'far fa-file file-type\\'></i>';">`;
else if (isBmp) iconHtml = `<i class="fas fa-image file-type" style="color: #4caf50;"></i>`;
else if (isPkg) iconHtml = `<i class="fas fa-box file-type" style="color: #ff9800;"></i>`;
else if (isHtml) iconHtml = `<i class="fas fa-code file-type" style="color: #ff9800;"></i>`;
else if (isText) iconHtml = `<i class="fas fa-file-code file-type" style="color: #4caf50;"></i>`;
else if (isAudio) iconHtml = `<i class="fas fa-music file-type" style="color: #e91e63;"></i>`;
else if (isVideo) iconHtml = `<i class="fas fa-video file-type" style="color: #00bcd4;"></i>`;
else if (isSfo) iconHtml = `<i class="fas fa-file-invoice file-type" style="color: #00a2ff;"></i>`;
else if (isEboot) iconHtml = `<i class="fas fa-bolt file-type" style="color: #ff4444;"></i>`;
if (!(isImage && !isBmp)) {
const webmanNativeIcon = getFileManagerWebmanNativeIcon(link,ip);
if (webmanNativeIcon) iconHtml = webmanNativeIcon;
}
if (isPkg) iconHtml = `<span class="fm-pkg-icon-wrap">${iconHtml}</span>`;

const nameColor = isSfo ? '#00a2ff':(isEboot ? '#ff4444':'');

const rowHtml = `
					<div class="file-name" style="cursor:pointer; display: flex; align-items: center; gap: 10px; flex-wrap: wrap;" onclick="${clickAction}">
						${iconHtml}
						<span class="name-text" data-no-translate="true" translate="no" style="font-size: 11px; ${nameColor ? `color: ${nameColor}; font-weight: bold;`:''}">${name}</span>
						${isPkg ? '<span class="fm-pkg-status-label" aria-live="polite"></span>':''}
						${extraInfo ? `<span class="file-extra-info" data-no-translate="true" translate="no" style="font-size: 9px; color: #aaa; background: rgba(255,255,255,0.05); padding: 2px 6px; border-radius: 4px; margin-left: 5px;">${extraInfo}</span>`:''}
						${((isSfo || isEboot) && !extraInfo) ? `<span style="font-size: 9px; opacity: 0.5; margin-left: 5px; color: ${nameColor}">[SYSTEM]</span>`:''}
					</div>
					<div class="file-size" data-no-translate="true" translate="no" style="white-space: nowrap; font-size: 11px; color: #aaa;">${sizeText}</div>`;
rowSpecs.push({path:fullPath,name,directory:false,pkg:isPkg,html:rowHtml});
});
if (!requestStillCurrent()) return;
window.__psnFileManagerImageLists[paneKey] = folderImages;
const currentRows = rowSpecs.length && (options.reuseEquivalentDom === true || options.reconcileRows === true)
? listContainer.querySelectorAll(':scope > .file-row')
:null;
const equivalentRows = options.reuseEquivalentDom === true
&& currentRows !== null
&& rowSpecs.length === currentRows.length
&& rowSpecs.every((spec,index) => spec.path === normalizeFileManagerPath(currentRows[index].dataset.fmPath || ''));
if (!equivalentRows) {
if (options.reconcileRows === true && rowSpecs.length && currentRows?.length) {
reconcileFileManagerPaneRows(listContainer,currentRows,rowSpecs,paneKey,revealClass);
} else {
const listFragment = document.createDocumentFragment();
rowSpecs.forEach((spec,index) => listFragment.appendChild(createFileManagerPaneRow(spec,paneKey,revealClass,index)));
if (!rowSpecs.length) {
const emptyState = document.createElement('div');
emptyState.className = `fm-empty-state${revealClass}`;
emptyState.innerHTML = `
							<div class="fm-empty-icon"><i class="far fa-folder-open"></i></div>
							<div class="fm-empty-title">This folder is empty</div>
							<p class="fm-empty-desc">There are no files or folders in this location.</p>`;
listFragment.appendChild(emptyState);
}
listContainer.replaceChildren(listFragment);
}
}
if (preservedScrollTop !== null) listContainer.scrollTop = preservedScrollTop;
else if (previousPanePath !== path) listContainer.scrollTop = 0;

if (options.flipFromRects instanceof Map) {
const flipRemap = new Map();
if (options.renameFromPath && options.renameToPath) {
flipRemap.set(
normalizeFileManagerPath(options.renameToPath),
normalizeFileManagerPath(options.renameFromPath)
);
}
animateFileManagerRowFlip(listContainer,options.flipFromRects,{remap:flipRemap});
}

if (operationRevealPaths.size) {
for (const rowPath of operationRevealPaths) {
const row = getFileManagerRowByPath(rowPath,paneKey);
if (!row) continue;
row.classList.remove('anim-reveal');
row.style.setProperty('--fm-row-idx','0');
if (options.holdRevealPaths === true) {
row.classList.add('fm-transfer-arrival-hold');
continue;
}
if (options.operationRevealStyle === 'new-folder') {
pulseFileManagerOperationRow(rowPath,paneKey,'new-folder');
continue;
}
void row.offsetWidth;
row.classList.add('anim-reveal');
row.addEventListener('animationend',() => row.classList.remove('anim-reveal'),{once:true});
}
}
if (options.focusOperationPath) {
pulseFileManagerOperationRow(
normalizeFileManagerPath(options.focusOperationPath),
paneKey,
String(options.focusOperationKind || 'rename')
);
}
syncPendingFileManagerDeleteVisual(paneKey);
renderFileManagerPkgInstall();
applyFileManagerSelectionHighlight();
if (fileManagerDualPaneEnabled) syncFileManagerTransferUi();

} catch (e) {
clearTimeout(timeoutId);
if (e && e.name === 'AbortError') return;
if (!requestStillCurrent()) return;
if (status) {status.innerText = `(Erro: Access Denied)`;status.style.color = "#ff4444";}
} finally {
if (requestState.controller === controller) requestState.controller = null;
}
}

window.openTextEditor = async function(url,filename,fullPath) {
if (typeof playUiClick === 'function') playUiClick();
const ip = document.getElementById('ps3-ip').value;

const overlay = document.createElement('div');
overlay.id = 'psn-text-modal';
overlay.style.cssText = `position:fixed; top:0; left:0; width:100vw; height:100vh; background:rgba(0,0,0,0.4); z-index:100000; display:flex; align-items:center; justify-content:center; backdrop-filter:blur(8px); -webkit-backdrop-filter:blur(8px); animation:fadeIn 0.3s ease-out; padding:20px; box-sizing:border-box;`;

const scrollStyle = document.createElement('style');
scrollStyle.innerHTML = `
			#text-editor-area::-webkit-scrollbar { width: 8px; }
			#text-editor-area::-webkit-scrollbar-track { background: rgba(8, 18, 33, 0.5); border-radius: 4px; }
			#text-editor-area::-webkit-scrollbar-thumb { background: #fff; border-radius: 4px; border: 1px solid rgba(255, 255, 255, 0.05); }
			#text-editor-area::-webkit-scrollbar-thumb:hover { background: var(--ps-blue); }
		`;
document.head.appendChild(scrollStyle);

overlay.innerHTML = `
			<div class="sys-modal-content" style="width:100%; max-width:1000px; height:85vh; display:flex; flex-direction:column;">
				<div class="sys-modal-header" style="background: rgba(255,255,255,0.03);">
					<h2 style="font-size:16px; margin:0;"><i class="fas fa-edit" style="color:var(--ps-blue); margin-right:10px;"></i> EDITOR: <span data-no-translate="true" translate="no">${decodeURIComponent(filename)}</span></h2>
					
					<div style="display:flex; gap:10px; align-items:center;">
						<button class="action-btn" onclick="downloadPS3File('${url}', '${filename}')" 
								style="margin:0; padding:8px 18px; font-size:11px; background:#fff; color:#000; border:none; font-weight:900;">
							<i class="fas fa-download"></i> DOWNLOAD
						</button>
						<button id="btn-save-file" class="action-btn" style="margin:0; padding:8px 18px; font-size:11px; opacity:0.5; pointer-events:none;">
							<i class="fas fa-save"></i> SAVE TO PS3™
						</button>
						<button id="close-text-modal" class="sys-modal-close" style="margin-left:10px;"><i class="fas fa-times"></i></button>
					</div>
				</div>
	
				<textarea id="text-editor-area" spellcheck="false" 
					style="flex-grow:1; margin:0; padding:25px; background:rgba(0,0,0,0.4); color:#fff; font-family:'Consolas', monospace; font-size:14px; line-height:1.6; border:none; outline:none; resize:none;"></textarea>
	
				<div style="padding: 10px; background: var(--bg-dark); text-align: center; font-size: 10px; color: var(--text-muted); border-top: 1px solid rgba(255,255,255,0.05); font-weight:bold; letter-spacing:1px; text-transform: uppercase;">
					<span id="byte-counter" style="color: var(--ps-blue);">BYTES: 0 / 1300</span>
					<span style="margin: 0 10px; opacity: 0.3;">|</span> 
					PATH: <span data-no-translate="true" translate="no" style="color: #fff;">${fullPath}</span>
				</div>
			</div>`;
document.body.appendChild(overlay);

const textarea = document.getElementById('text-editor-area');
const saveBtn = document.getElementById('btn-save-file');
const byteCounter = document.getElementById('byte-counter');

const updateCounter = () => {
const bytes = new Blob([textarea.value]).size;
byteCounter.innerText = `BYTES: ${bytes} / 1300`;
if (bytes > 1300) {
byteCounter.style.color = "#ff4444";
saveBtn.style.opacity = "0.3";
saveBtn.style.pointerEvents = "none";
} else {
byteCounter.style.color = "var(--ps-blue)";
saveBtn.style.opacity = "1";
saveBtn.style.pointerEvents = "auto";
}
};

textarea.addEventListener('input',updateCounter);

try {
const res = await fetch(url);
textarea.value = await res.text();
updateCounter();
} catch (e) {textarea.value = "Error loading file...";}

saveBtn.onclick = async () => {
if (typeof playUiClick === 'function') playUiClick();
const content = encodeURIComponent(textarea.value);
const saveUrl = `http://${ip}/edit.ps3?f=${fullPath}&t=${content}`;
saveBtn.innerHTML = '<i class="fas fa-spinner fa-spin"></i> SAVING...';
saveBtn.disabled = true;
try {
await fetch(saveUrl,{mode:'no-cors'});
if (typeof playUiSuccess === 'function') playUiSuccess();
saveBtn.innerHTML = '<i class="fas fa-check"></i> SAVED!';
setTimeout(() => {saveBtn.innerHTML = '<i class="fas fa-save"></i> SAVE TO PS3™';saveBtn.disabled = false;},2000);
} catch (err) {saveBtn.disabled = false;}
};

document.getElementById('close-text-modal').onclick = () => {
if (typeof playUiBack === 'function') playUiBack();
scrollStyle.remove();
overlay.remove();
};
};

window.openHtmlModal = function(url,filename,fullPath) {
if (typeof playUiClick === 'function') playUiClick();
const ip = document.getElementById('ps3-ip').value;

const overlay = document.createElement('div');
overlay.id = 'psn-html-modal';
overlay.style.cssText = `position:fixed; top:0; left:0; width:100vw; height:100vh; background:rgba(0,0,0,0.4); z-index:100000; display:flex; align-items:center; justify-content:center; backdrop-filter:blur(8px); -webkit-backdrop-filter:blur(8px); animation:fadeIn 0.3s ease-out; padding:20px; box-sizing:border-box;`;

overlay.innerHTML = `
			<div class="sys-modal-content" style="width:100%; max-width:1100px; height:85vh; display:flex; flex-direction:column;">
				<div class="sys-modal-header" style="background: rgba(255,255,255,0.03);">
					<h2 style="font-size:16px; margin:0;"><i class="fas fa-globe" style="color:var(--ps-blue); margin-right:10px;"></i> WEBSITE: <span data-no-translate="true" translate="no">${decodeURIComponent(filename)}</span></h2>
					
					<div style="display:flex; gap:10px; align-items:center;">
						<button class="action-btn" onclick="downloadPS3File('${url}', '${filename}')" 
								style="margin:0; padding:8px 18px; font-size:11px; background:#fff; color:#000; border:none; font-weight:900;">
							<i class="fas fa-download"></i> DOWNLOAD
						</button>
	
						<button class="action-btn" onclick="fetch('http://${ip}/browser.ps3${fullPath}', {mode:'no-cors'}); if(typeof playUiSuccess === 'function') playUiSuccess();" 
								style="margin:0; padding:8px 18px; font-size:11px; font-weight:bold;"
								title="Open on PS3 Browser">
							<i class="fab fa-playstation"></i> OPEN ON PS3
						</button>
						
						<button onclick="this.parentElement.parentElement.parentElement.parentElement.remove(); if(typeof playUiBack === 'function') playUiBack();" class="sys-modal-close" style="margin-left:10px;">
							<i class="fas fa-times"></i>
						</button>
					</div>
				</div>
				<div style="flex-grow:1; background: #fff; position: relative;">
					<iframe src="${(String(url || '').startsWith('file:') ? 'about:blank':url)}" style="width:100%; height:100%; border:none;"></iframe>
				</div>
				<div style="padding: 10px; background: var(--bg-dark); text-align: center; font-size: 10px; color: var(--text-muted); border-top: 1px solid rgba(255,255,255,0.05); font-weight:bold; letter-spacing:1px; text-transform: uppercase;">
					LIVE RENDER FROM PS3™ <span style="margin: 0 10px; opacity: 0.3;">|</span> PATH: <span data-no-translate="true" translate="no" style="color: #fff;">${fullPath}</span>
				</div>
			</div>`;
document.body.appendChild(overlay);
};

window.openAudioModal = function(url,filename,fullPath) {
if (typeof playUiClick === 'function') playUiClick();

const bgMusic = document.getElementById('background_music');
if (bgMusic && (!bgMusic.paused || psnSeasonalBackgroundMusic.hasPendingStart())) {
musicWasPlaying = true;
bgMusic.pause();
} else {
musicWasPlaying = false;
}

const overlay = document.createElement('div');
overlay.id = 'psn-audio-modal';
overlay.style.cssText = `position:fixed; top:0; left:0; width:100vw; height:100vh; background:rgba(0,0,0,0.4); z-index:100000; display:flex; align-items:center; justify-content:center; backdrop-filter:blur(8px); -webkit-backdrop-filter:blur(8px); animation:fadeIn 0.3s ease-out; padding:20px; box-sizing:border-box;`;

overlay.innerHTML = `
			<div class="sys-modal-content" style="width:100%; max-width:700px; display:flex; flex-direction:column;">
				<div class="sys-modal-header" style="background: rgba(255,255,255,0.03);">
					<h2 style="font-size:16px; margin:0;"><i class="fas fa-music" style="color:var(--ps-blue); margin-right:10px;"></i> PLAYER: <span data-no-translate="true" translate="no">${decodeURIComponent(filename)}</span></h2>
					
					<div style="display:flex; gap:10px; align-items:center;">
						<button class="action-btn" onclick="downloadPS3File('${url}', '${filename}')" 
								style="margin:0; padding:8px 18px; font-size:11px; background:#fff; color:#000; border:none; font-weight:900;">
							<i class="fas fa-download"></i> DOWNLOAD
						</button>
						<button id="close-audio-modal" class="sys-modal-close" style="margin-left:10px;"><i class="fas fa-times"></i></button>
					</div>
				</div>
				
				<div style="background: #000; position: relative; overflow: hidden; display: flex; flex-direction: column; align-items: center;">
					<video autoplay loop muted playsinline style="width: 100%; height: 250px; object-fit: cover; opacity: 0.5;">
						<source src="https://gh-proxy.com/github.com/PS3-Pro/ScreenSavers/releases/download/Winamp/Winamp_Visualization.mp4" type="video/mp4">
					</video>
	
					<div style="width: 100%; padding: 20px; background: rgba(0,0,0,0.8); position: relative; z-index: 2;">
						<audio id="main-audio-player" controls autoplay style="width: 100%; filter: invert(1) hue-rotate(180deg) brightness(1.5);">
							<source src="${url}" type="audio/mpeg">
						</audio>
					</div>
				</div>
	
				<div style="padding: 10px; background: var(--bg-dark); text-align: center; font-size: 10px; color: var(--text-muted); border-top: 1px solid rgba(255,255,255,0.05); font-weight:bold; letter-spacing:1px; text-transform: uppercase;">
					LIVE STREAMING FROM PS3™ <span style="margin: 0 10px; opacity: 0.3;">|</span> PATH: <span data-no-translate="true" translate="no" style="color: #fff;">${fullPath}</span>
				</div>
			</div>`;
document.body.appendChild(overlay);

document.getElementById('close-audio-modal').onclick = () => {
if (typeof playUiBack === 'function') playUiBack();
overlay.remove();

const audioToggle = document.getElementById('audio-toggle');
if (musicWasPlaying && audioToggle && audioToggle.checked) {
if (bgMusic && !psnSeasonalBackgroundMusic.deferStartup()) bgMusic.play().catch(e => {});
}
};
};

window.openVideoModal = function(url,filename,fullPath) {
if (typeof playUiClick === 'function') playUiClick();

const bgMusic = document.getElementById('background_music');
if (bgMusic && (!bgMusic.paused || psnSeasonalBackgroundMusic.hasPendingStart())) {
musicWasPlaying = true;
bgMusic.pause();
} else {
musicWasPlaying = false;
}

const overlay = document.createElement('div');
overlay.id = 'psn-video-modal';
overlay.style.cssText = `position:fixed; top:0; left:0; width:100vw; height:100vh; background:rgba(0,0,0,0.4); z-index:100000; display:flex; align-items:center; justify-content:center; backdrop-filter:blur(8px); -webkit-backdrop-filter:blur(8px); animation:fadeIn 0.3s ease-out; padding:20px; box-sizing:border-box;`;

overlay.innerHTML = `
			<div class="sys-modal-content" style="width:100%; max-width:1100px; overflow:hidden;">
				<div class="sys-modal-header" style="background: rgba(255,255,255,0.03);">
					<h2 style="font-size:16px; margin:0;"><i class="fas fa-video" style="color:var(--ps-blue); margin-right:10px;"></i> CINEMA: <span data-no-translate="true" translate="no">${decodeURIComponent(filename)}</span></h2>
					
					<div style="display:flex; gap:10px; align-items:center;">
						<button class="action-btn" onclick="downloadPS3File('${url}', '${filename}')" 
								style="margin:0; padding:8px 18px; font-size:11px; background:#fff; color:#000; border:none; font-weight:900;">
							<i class="fas fa-download"></i> DOWNLOAD
						</button>
						<button id="close-video-modal" class="sys-modal-close" style="margin-left:10px;"><i class="fas fa-times"></i></button>
					</div>
				</div>
				
				<div style="background: #000; line-height: 0; display: flex; justify-content: center;">
					<video controls autoplay style="width: 100%; max-height: 70vh;">
						<source src="${url}" type="video/mp4">
						<source src="${url}" type="video/webm">
					</video>
				</div>
	
				<div style="padding: 10px; background: var(--bg-dark); text-align: center; font-size: 10px; color: var(--text-muted); border-top: 1px solid rgba(255,255,255,0.05); font-weight:bold; letter-spacing:1px; text-transform: uppercase;">
					LIVE STREAMING FROM PS3™ STORAGE <span style="margin: 0 10px; opacity: 0.3;">|</span> PATH: <span data-no-translate="true" translate="no" style="color: #fff;">${fullPath}</span>
				</div>
			</div>`;
document.body.appendChild(overlay);

document.getElementById('close-video-modal').onclick = () => {
if (typeof playUiBack === 'function') playUiBack();
overlay.remove();

const audioToggle = document.getElementById('audio-toggle');
if (musicWasPlaying && audioToggle && audioToggle.checked) {
if (bgMusic && !psnSeasonalBackgroundMusic.deferStartup()) bgMusic.play().catch(e => {});
}
};
};

window.openPkgModal = function(url,filename,fullPath) {
if (typeof playUiClick === 'function') playUiClick();

const overlay = document.createElement('div');
overlay.id = 'psn-pkg-modal';
overlay.style.cssText = `position:fixed; top:0; left:0; width:100vw; height:100vh; background:rgba(0,0,0,0.4); z-index:100000; display:flex; align-items:center; justify-content:center; backdrop-filter:blur(8px); -webkit-backdrop-filter:blur(8px); animation:fadeIn 0.3s ease-out; padding:20px; box-sizing:border-box;`;

overlay.innerHTML = `
			<div class="sys-modal-content" style="width:100%; max-width:500px; display:flex; flex-direction:column;">
				<div class="sys-modal-header" style="background: rgba(255,255,255,0.03);">
					<h2 style="font-size:16px; margin:0;"><i class="fas fa-box" style="color:#ff9800; margin-right:10px;"></i> PKG INSTALLER</h2>
					<button id="close-pkg-modal" class="sys-modal-close"><i class="fas fa-times"></i></button>
				</div>
				
				<div style="padding: 30px; text-align: center;">
					<i class="fas fa-box-open" style="font-size: 55px; color: #ff9800; margin-bottom: 15px; filter: drop-shadow(0 0 10px rgba(255, 152, 0, 0.5));"></i>
					<h3 data-no-translate="true" translate="no" style="margin-top: 0; color: #fff; word-break: break-all; font-size: 15px;">${decodeURIComponent(filename)}</h3>
					<p style="color: var(--text-muted); font-size: 13px; margin-bottom: 25px;">What would you like to do with this package?</p>
					
					<div style="display: flex; flex-direction: column; gap: 12px;">
						<button class="action-btn" onclick="installPkgFromBrowser('${fullPath}', false)" style="justify-content: center; background: rgba(var(--psn-tone-0070cc,0,112,204),0.15); border-color: var(--ps-blue); color: #fff;">
							<i class="fas fa-save"></i> Install and KEEP package
						</button>
						<button class="action-btn" onclick="installPkgFromBrowser('${fullPath}', true)" style="justify-content: center; background: rgba(76, 175, 80, 0.15); border-color: #4caf50; color: #fff;">
							<i class="fas fa-trash-alt"></i> Install and DELETE package
						</button>
						<button class="action-btn" onclick="downloadPS3File('${url}', '${filename}')" style="justify-content: center; background: rgba(255, 255, 255, 0.05); border-color: rgba(255, 255, 255, 0.2); color: #fff; margin-top: 10px;">
							<i class="fas fa-download"></i> Download
						</button>
					</div>
				</div>
				
				<div style="padding: 10px; background: var(--bg-dark); text-align: center; font-size: 10px; color: var(--text-muted); border-top: 1px solid rgba(255,255,255,0.05); font-weight:bold; letter-spacing:1px; text-transform: uppercase;">
					PATH: <span data-no-translate="true" translate="no" style="color: #fff;">${fullPath}</span>
				</div>
			</div>`;

document.body.appendChild(overlay);

document.getElementById('close-pkg-modal').onclick = () => {
if (typeof playUiBack === 'function') playUiBack();
overlay.style.opacity = '0';
setTimeout(() => overlay.remove(),200);
};
};

let fileManagerPkgInstall = null;
let fileManagerPkgInstallPolling = false;
let fileManagerPkgInstallFinishTimer = null;
const FILE_MANAGER_PKG_WAIT_LIMIT_MS = 90000;
const fileManagerPkgCurrentIp = () => typeof getCurrentPs3Ip === 'function' ? getCurrentPs3Ip():(document.getElementById('ps3-ip')?.value || '').trim();
const fileManagerPkgStorageKey = (ip = fileManagerPkgCurrentIp()) => 'psn_fm_pkg_install_v1_' + (localStorage.getItem('psn_username') || 'Guest') + '__' + ip;
const fileManagerPkgIsPending = task => task && ['checking','sending','waiting','installing'].includes(task.stage);
window.isFileManagerPkgInstallPending = ip => !!(fileManagerPkgIsPending(fileManagerPkgInstall) && fileManagerPkgInstall.ip === ip);

function saveFileManagerPkgInstall() {
if (!fileManagerPkgInstall) return;
try {localStorage.setItem(fileManagerPkgStorageKey(fileManagerPkgInstall.ip),JSON.stringify(fileManagerPkgInstall));} catch (_) {}
}

let fileManagerPkgIndicatorRows = new Set();
const fileManagerPkgRowClasses = ['fm-pkg-install-active','fm-pkg-installing','fm-pkg-finished','fm-pkg-review'];

function renderFileManagerPkgInstall() {
const task = fileManagerPkgInstall && fileManagerPkgInstall.ip === fileManagerPkgCurrentIp() ? fileManagerPkgInstall:null;
const pending = fileManagerPkgIsPending(task);
const names = {checking:'CHECKING',sending:'STARTING',waiting:'WAITING',installing:'INSTALLING',finished:'FINISHED',review:'CHECK PS3'};
const visibleRows = new Set();
if (task) for (const pane of ['left','right']) {
const list = getFileManagerPaneElements(pane).list;
let row = null;
for (const tracked of fileManagerPkgIndicatorRows) {
if (tracked.parentElement === list && tracked.dataset.fmPath === task.path) {row = tracked;break;}
}
if (!row) row = getFileManagerRowByPath(task.path,pane);
if (row?.isConnected && row.dataset.fmPkg === '1' && row.closest('#fm-online-container')) visibleRows.add(row);
}
for (const row of fileManagerPkgIndicatorRows) {
if (row.isConnected && !visibleRows.has(row)) row.classList.remove(...fileManagerPkgRowClasses);
}
for (const row of visibleRows) {
row.classList.add('fm-pkg-install-active');
row.classList.toggle('fm-pkg-installing',task.stage === 'installing');
row.classList.toggle('fm-pkg-finished',task.stage === 'finished');
row.classList.toggle('fm-pkg-review',task.stage === 'review');
const label = row.querySelector('.fm-pkg-status-label');
const text = names[task.stage] || 'WAITING';
if (label && label.textContent !== text) label.textContent = text;
}
fileManagerPkgIndicatorRows = visibleRows;
let pill = document.getElementById('fm-pkg-install-presence');
if (!task) {
if (pill && pill.classList.contains('show')) {
pill.classList.remove('show');
delete pill.dataset.fmPkgStatusSignature;
window.psnResetCompactStatusPill?.(pill);
}
return;
}
if (!pill) {
pill = document.createElement('div');
pill.id = 'fm-pkg-install-presence';
pill.setAttribute('role','status');
pill.setAttribute('aria-live','polite');
pill.innerHTML = '<span class="ps3-queue-presence-dot"></span><i class="ps3-queue-presence-icon" aria-hidden="true"></i><span class="psn-pill-copy"><strong class="ps3-queue-presence-title"></strong><span class="ps3-queue-presence-detail" data-no-translate="true" translate="no"></span></span>';
document.body.appendChild(pill);
}
const labels = {checking:'Checking PS3',sending:'Starting PKG',waiting:'Waiting to install',installing:'Installing',finished:'Installation ended',review:'Check PS3'};
const types = {checking:'is-active',sending:'is-active',waiting:'is-waiting',installing:'is-installing',finished:'is-finished',review:'is-review'};
const nextType = types[task.stage] || 'is-waiting';
if (!pill.classList.contains(nextType)) {
pill.classList.remove('is-active','is-waiting','is-installing','is-finished','is-review');
pill.classList.add(nextType);
}
pill.classList.add('show');
const icon = pill.querySelector('.ps3-queue-presence-icon');
const iconClass = 'ps3-queue-presence-icon' + (pending && task.stage !== 'waiting' ? '':' fas ' + (task.stage === 'finished' ? 'fa-check':task.stage === 'review' ? 'fa-exclamation-triangle':'fa-clock'));
if (icon && icon.className !== iconClass) icon.className = iconClass;
const title = pill.querySelector('.ps3-queue-presence-title');
const detail = pill.querySelector('.ps3-queue-presence-detail');
const status = labels[task.stage] || 'Installing';
if (title && title.textContent !== status) title.textContent = status;
if (detail && detail.textContent !== task.name) detail.textContent = task.name;
const tooltip = 'File Manager: ' + status + ' — ' + task.name;
if (pill.title !== tooltip) pill.title = tooltip;
const signature = status + '|' + task.name;
if (pill.dataset.fmPkgStatusSignature !== signature) {
pill.dataset.fmPkgStatusSignature = signature;
window.psnUpdateCompactStatusPill?.(pill,signature);
}
}

function clearFileManagerPkgInstall(task) {
if (fileManagerPkgInstall !== task) return;
if (fileManagerPkgInstallFinishTimer) {clearTimeout(fileManagerPkgInstallFinishTimer);fileManagerPkgInstallFinishTimer = null;}
try {localStorage.removeItem(fileManagerPkgStorageKey(task.ip));} catch (_) {}
fileManagerPkgInstall = null;
renderFileManagerPkgInstall();
}

function finishFileManagerPkgInstall(task,confirmed = false) {
if (fileManagerPkgInstall !== task) return;
task.stage = confirmed ? 'finished':'review';
saveFileManagerPkgInstall();
renderFileManagerPkgInstall();
if (confirmed) {
if (typeof playUiSuccess === 'function') playUiSuccess();
if (typeof showToastNotification === 'function') showToastNotification('PS3™ Installer Finished',task.name + ' — installation activity ended on the console.');
if (task.deleteAfter) {
for (const pane of ['left','right']) {
if (pane === 'right' && !fileManagerDualPaneEnabled) continue;
const parent = normalizeFileManagerPath(task.path.slice(0,task.path.lastIndexOf('/')) || '/');
if (getFileManagerPanePath(pane) === parent) void refreshFileManagerPane(pane);
}
}
} else if (typeof showToastNotification === 'function') {
showToastNotification('PKG Status Not Confirmed',task.name + ' — check the PS3™ screen. No completion was assumed.');
}
if (fileManagerPkgInstallFinishTimer) clearTimeout(fileManagerPkgInstallFinishTimer);
fileManagerPkgInstallFinishTimer = setTimeout(() => clearFileManagerPkgInstall(task),confirmed ? 6500:12000);
}

async function pollFileManagerPkgInstall(ping) {
const task = fileManagerPkgInstall;
if (!fileManagerPkgIsPending(task) || fileManagerPkgInstallPolling || task.stage === 'checking' || task.stage === 'sending') return;
if (!ping || ping.ip !== task.ip || !ping.xmb || task.ip !== fileManagerPkgCurrentIp()) return;
if (!isFileManagerConsoleConnected() || typeof fetchConsoleReadableText !== 'function' || typeof window.psnParsePs3PluginSnapshot !== 'function') return;
fileManagerPkgInstallPolling = true;
try {
const html = await fetchConsoleReadableText('/gameplugin.ps3mapi?proc=0x1000300',8000,task.ip);
if (task !== fileManagerPkgInstall || task.ip !== fileManagerPkgCurrentIp()) return;
const modules = window.psnParsePs3PluginSnapshot(html);
const beforeStage = task.stage;
const beforeSeen = task.seenInstall;
const beforeIdle = task.idleReadings;
if (modules.install) {
task.seenInstall = true;
task.stage = 'installing';
task.idleReadings = 0;
} else if (task.seenInstall) {
const now = Date.now();
if (!task.lastIdleAt || now - task.lastIdleAt >= 3000) {
task.idleReadings = (task.idleReadings || 0) + 1;
task.lastIdleAt = now;
}
if (task.idleReadings >= 2) {finishFileManagerPkgInstall(task,true);return;}
} else if (Date.now() - task.startedAt > FILE_MANAGER_PKG_WAIT_LIMIT_MS) {
finishFileManagerPkgInstall(task,false);return;
}
if (task.stage !== beforeStage || task.seenInstall !== beforeSeen || task.idleReadings !== beforeIdle) saveFileManagerPkgInstall();
if (task.stage !== beforeStage) renderFileManagerPkgInstall();
} catch (_) {
if (task === fileManagerPkgInstall && !task.seenInstall && Date.now() - task.startedAt > FILE_MANAGER_PKG_WAIT_LIMIT_MS) finishFileManagerPkgInstall(task,false);
} finally {fileManagerPkgInstallPolling = false;}
}

window.psnFileManagerPkgOnConsolePing = ping => {restoreFileManagerPkgInstall();void pollFileManagerPkgInstall(ping);};
window.installPkgFromBrowser = async function(fullPath,deleteAfter) {
if (typeof playUiClick === 'function') playUiClick();
const ip = fileManagerPkgCurrentIp();
const path = normalizeFileManagerPath(fullPath);
const toast = (title,detail) => {if (typeof showToastNotification === 'function') showToastNotification(title,detail);else alert(title + '\n' + detail);};
if (!ip || !isFileManagerConsoleConnected()) {toast('PS3™ Disconnected','Connect the console before installing this PKG.');return;}
if (fileManagerPkgIsPending(fileManagerPkgInstall) && fileManagerPkgInstall.ip === ip) {toast('PKG Already Running','Wait for the current File Manager installation to finish.');return;}
const queueBusy = () => window.getPs3DownloadQueueSnapshot?.().some(job => job.status === 'running' || job.status === 'committing');
if (queueBusy()) {toast('PS3™ Busy','Wait for the current Download Queue task to finish installing.');return;}
if (fileManagerPkgInstallFinishTimer) {clearTimeout(fileManagerPkgInstallFinishTimer);fileManagerPkgInstallFinishTimer = null;}
const task = {
ip,path,name:(() => {try {return decodeURIComponent(path.split('/').pop());} catch (_) {return path.split('/').pop();}})(),
deleteAfter:!!deleteAfter,startedAt:Date.now(),stage:'checking',seenInstall:false,idleReadings:0,lastIdleAt:0
};
fileManagerPkgInstall = task;
saveFileManagerPkgInstall();
renderFileManagerPkgInstall();
const modal = document.getElementById('psn-pkg-modal');
if (modal) {modal.style.opacity = '0';setTimeout(() => modal.remove(),200);}
try {
const html = await fetchConsoleReadableText('/gameplugin.ps3mapi?proc=0x1000300',7000,ip);
if (fileManagerPkgInstall !== task) return;
const modules = window.psnParsePs3PluginSnapshot(html);
if (modules.install || modules.download || queueBusy()) {
toast('PS3™ Busy','Another PS3 installation or download is already active.');
clearFileManagerPkgInstall(task);
return;
}
} catch (_) {
}
if (fileManagerPkgInstall !== task || ip !== fileManagerPkgCurrentIp() || !isFileManagerConsoleConnected() || queueBusy()) {
toast('PKG Not Started','PS3 connection or queue state changed. Try again.');
clearFileManagerPkgInstall(task);
return;
}
task.stage = 'sending';
saveFileManagerPkgInstall();
renderFileManagerPkgInstall();
const cmd = deleteAfter ? '/install.ps3':'/install_ps3';
const controller = new AbortController();
const timeout = setTimeout(() => controller.abort(),8500);
let commandUncertain = false;
try {
await fetch(`http://${ip}${cmd}${path}`,{mode:'no-cors',cache:'no-store',signal:controller.signal});
} catch (_) {
commandUncertain = true;
} finally {clearTimeout(timeout);}
if (fileManagerPkgInstall !== task) return;
task.stage = 'waiting';
task.startedAt = Date.now();
saveFileManagerPkgInstall();
renderFileManagerPkgInstall();
toast(commandUncertain ? 'PKG Request Uncertain':'PKG Installation Requested','Monitoring PS3™ installation activity for ' + task.name + '.');
const freshPing = window.__ps3QueueHealthPing;
if (freshPing && freshPing.ip === ip && Date.now() - freshPing.at < 8000) void pollFileManagerPkgInstall(freshPing);
};

let fileManagerPkgRestoredScope = '';
function restoreFileManagerPkgInstall() {
try {
const key = fileManagerPkgStorageKey();
if (key === fileManagerPkgRestoredScope || fileManagerPkgIsPending(fileManagerPkgInstall)) return;
fileManagerPkgRestoredScope = key;
const previous = JSON.parse(localStorage.getItem(key) || 'null');
if (!previous || !previous.ip || !previous.path) return;
if (!fileManagerPkgIsPending(previous) || Date.now() - Number(previous.startedAt || 0) > 6 * 60 * 60 * 1000) {
localStorage.removeItem(key);
return;
}
fileManagerPkgInstall = previous;
if (fileManagerPkgInstall.stage === 'checking' || fileManagerPkgInstall.stage === 'sending') fileManagerPkgInstall.stage = 'waiting';
renderFileManagerPkgInstall();
} catch (_) {}
}
window.addEventListener('DOMContentLoaded',() => setTimeout(restoreFileManagerPkgInstall,0));

function startRename(btnElement,oldPath,pane = 'left') {
const row = btnElement?.classList?.contains('file-row') ? btnElement:btnElement?.closest('.file-row');
if (!row) return;
const nameSpan = row.querySelector('.name-text');
if (!nameSpan) return;

const originalName = nameSpan.innerText.trim();
const currentFontSize = window.getComputedStyle(nameSpan).fontSize;
let renameCommitted = false;

const input = document.createElement('input');
input.type = 'text';
input.value = originalName;

input.style = `
			background: rgba(255,255,255,0.1);
			border: 1px solid #00a2ff;
			color: white;
			border-radius: 4px;
			padding: 2px 6px;
			font-size: ${currentFontSize};
			font-family: inherit;
			outline: none;
			min-width: 150px;
		`;

input.onclick = (e) => e.stopPropagation();

nameSpan.replaceWith(input);
input.focus();
input.select();

const restoreOriginalName = () => {
if (input.isConnected) input.replaceWith(nameSpan);
};

const confirmRename = async () => {
if (renameCommitted) return;
renameCommitted = true;
const newName = input.value.trim();
if (!newName || newName === originalName) {
restoreOriginalName();
return;
}

const pathParts = oldPath.split('/');
pathParts.pop();
const newPath = normalizeFileManagerPath(pathParts.join('/') + '/' + newName);
if (newPath !== normalizeFileManagerPath(oldPath) && getFileManagerRowByPath(newPath,pane)) {
renameCommitted = false;
input.focus();
input.select();
alert('A file or folder with this name already exists.');
return;
}

const previousRects = captureFileManagerRowRects(pane);
const ip = document.getElementById('ps3-ip').value;
try {
await fetch(`http://${ip}/rename.ps3${oldPath}|${newPath}`,{mode:'no-cors'});
if (fileManagerSelection?.path === normalizeFileManagerPath(oldPath)) clearFileManagerSelection({silent:true});
if (input.isConnected) {
const replacement = nameSpan.cloneNode(true);
replacement.textContent = newName;
replacement.style.opacity = '0';
replacement.style.transform = 'translateY(3px)';
replacement.style.transition = 'opacity .16s ease, transform .18s cubic-bezier(.2,.78,.24,1)';
input.replaceWith(replacement);
requestAnimationFrame(() => {
replacement.style.opacity = '1';
replacement.style.transform = 'translateY(0)';
});
await new Promise(resolve => setTimeout(resolve,190));
}
await explorePath(getFileManagerPanePath(pane),pane,{
reveal:false,
preserveScroll:true,
quiet:true,
reconcileRows:true,
flipFromRects:previousRects,
renameFromPath:oldPath,
renameToPath:newPath,
focusOperationPath:newPath,
focusOperationKind:'rename'
});
} catch (e) {
if (typeof playUiError === 'function') playUiError();
await explorePath(getFileManagerPanePath(pane),pane,{
reveal:false,
preserveScroll:true,
quiet:true,
reconcileRows:true
});
}
};

input.onkeydown = (e) => {
e.stopPropagation();
if (e.key === 'Enter') {e.preventDefault();confirmRename();}
if (e.key === 'Escape') {
renameCommitted = true;
restoreOriginalName();
}
};
input.onblur = confirmRename;
}

function downloadPS3File(url,filename) {
const a = document.createElement('a');
a.href = url;
a.download = filename;
document.body.appendChild(a);
a.click();
document.body.removeChild(a);
}


window.addEventListener('DOMContentLoaded',() => {
syncFileManagerDualPaneUi();
bindFileManagerContextMenu();
if (typeof initializePs3ConsoleSelector === 'function') initializePs3ConsoleSelector();
const savedIp = getSavedPs3IpForCurrentUser();
if (savedIp) {
document.getElementById('ps3-ip').value = savedIp;
if (typeof updatePs3ConsoleHeaderUi === 'function') updatePs3ConsoleHeaderUi();
startConnectionMonitor();
if (typeof scheduleSavedPs3Reconnect === 'function') scheduleSavedPs3Reconnect(null,1200);
}

if (typeof startBootPreloads === 'function') startBootPreloads('ps3-reconnect');
});
