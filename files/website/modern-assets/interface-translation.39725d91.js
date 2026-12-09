
(function() {
'use strict';

const INTERFACE_TRANSLATE_CACHE_SCHEMA = '10';
const INTERFACE_TRANSLATE_CACHE_PREFIX = `psn_interface_translate_cache_v${INTERFACE_TRANSLATE_CACHE_SCHEMA}_`;
const INTERFACE_TRANSLATE_MAX_CACHE_ENTRIES = 1200;
const INTERFACE_TRANSLATE_MAX_CONCURRENT = 6;
const INTERFACE_TRANSLATE_CHUNK_LENGTH = 680;
const INTERFACE_TRANSLATE_REQUEST_TIMEOUT = 12000;
const INTERFACE_TRANSLATE_EXPLORE_SLICE_BUDGET_MS = 4.25;
const INTERFACE_TRANSLATE_EXPLORE_SLICE_MAX_NODES = 110;
const INTERFACE_TRANSLATE_EXPLORE_PRIORITY_SELECTOR = [
'.hero-content','.section-header h2','.section-header h3','.explore-right-col',
'.explore-update-pill','.explore-section > h2','.explore-section > h3'
].join(',');
const INTERFACE_TRANSLATE_VISIBILITY_HOST_SELECTOR = [
'[id^="view-"]','[id^="subview-"]','.sys-modal-overlay','.modal-overlay',
'[role="dialog"]','.tab-content','.ps5-auth-container','.profile-country-dialog',
'#user-select-screen','.sidebar-menu[class*="menu-group-"]'
].join(',');
const INTERFACE_TRANSLATE_GLOBAL_VISIBILITY_HOST_SELECTOR = [
'.sys-modal-overlay','.modal-overlay','[role="dialog"]','.profile-country-dialog',
'.ps5-overlay-screen','.ps5-auth-container','#site-disclaimer-modal'
].join(',');
const INTERFACE_TRANSLATE_APP_CHROME_SELECTOR = [
'.global-main-header','.sidebar','.nps-liquid-switcher'
].join(',');
const INTERFACE_TRANSLATE_EAGER_ROOT_SELECTOR = [
'#profile-dropdown','#user-select-screen','.menu-group-home',
'#view-explore > .hero-carousel',
'#view-explore .explore-left-col > .explore-section > .section-header',
'#view-trending > h2','#view-trending .section-header'
].join(',');
const INTERFACE_TRANSLATE_FAST_CARD_SELECTOR = [
'#database-grid > .game-card','#wishlist-grid > .game-card',
'#ps3-local-grid > .game-card','#ps3-favs-grid > .game-card',
'.horizontal-scroll > .game-card','.horizontal-scroll > .explore-snap-slot > .game-card'
].join(',');
const INTERFACE_TRANSLATE_SKIP_SELECTOR = [
'script','style','noscript','code','pre','textarea',
'[data-psn-transient-visual="1"]',
'[contenteditable="true"]','[data-no-translate="true"]','[translate="no"]','[data-live-value="true"]','.metadata-raw-value',
'#chat-messages','.msg-bubble','.msg-row','.chat-reply-block','.chat-gallery',
'#direct-message-list .direct-message-text','#direct-message-list .direct-message-reply-text','#direct-message-list .direct-message-reply-user',
'.online-user-name','.admin-user-name','.profile-user-name','.profile-psn-id','.chat-mention-user-name',
'#sidebar-user-name','#login-username-display','#profile-name-val','.profile-login-username','.seen-user-name',
'#ps5-user-grid .user-profile-card:not(.new-user-card) p',
'.revived-server-name','#home-servers-grid h3','.protected-product-name','.game-trophy-summary-title',
'.game-title','.game-name','.trophy-name','.download-title','.library-game-title',
'.letter-filter','.letter-btn','[data-letter-filter]',
'.country-picker-option-code','.psn-id-value','.content-id','.title-id','.game-id','.modal-base-game-id-link','.file-size','.game-size','.region-tag',
'.user-role-pill','.admin-role-pill','.chat-role-value','.suggestion-command-name',
'.file-name .name-text','.file-extra-info',
'#console-firmware-version','#console-payload-version','#console-bd-info','#console-mac-address','#console-psid','#console-idps',
'.console-plugin-runtime-name','.console-plugin-runtime-path',
'.sidebar-clock-widget','#header-time','#header-date',
'#floating-chat-date','#floating-chat-date *','.date-divider','.date-divider *',
'.logo','.concept-title','#welcome-msg','.site-disclaimer-link','.ps3-pad-page-brand',
'.hero-game-title','.profile-list-game-name','#modal-sys-list .dl-name','.profile-list-owner-name',
'#card-playing a','.trophy-game-title',
'#game-modal .modal-game-title','#game-modal #modal-title','#game-modal .rawg-alt2-studio'
].join(',');

const state = window.__interfaceTranslationState || {
enabled:false,
target:'',
locale:'en',
generation:0,
textRecords:new Map(),
attributeRecords:new Map(),
optionRecords:new Map(),
pendingNodes:new WeakSet(),
cache:Object.create(null),
cacheLoadedFor:'',
observer:null,
portalObserver:null,
contextRoots:new Set(),
contextRefreshTimer:null,
scanTimer:null,
pendingRoots:new Set(),
queue:[],
activeRequests:0,
inFlight:new Map(),
postUiTimer:null,
uiHooksInstalled:false,
fixedCardRecords:new Map(),
fixedCardResizeTimer:null,
dynamicTemplates:new Map(),
statusRenderToken:0,
exploreScanToken:0,
exploreScanHandle:null,
exploreScanHandleType:'',
exploreScanRoot:null
};
window.__interfaceTranslationState = state;
if (!(state.pendingRoots instanceof Set)) state.pendingRoots = new Set();
if (!(state.pendingNodes instanceof WeakSet)) state.pendingNodes = new WeakSet();
if (!(state.inFlight instanceof Map)) state.inFlight = new Map();
if (!(state.optionRecords instanceof Map)) state.optionRecords = new Map();
if (!(state.fixedCardRecords instanceof Map)) state.fixedCardRecords = new Map();
if (!(state.dynamicTemplates instanceof Map)) state.dynamicTemplates = new Map();
if (!(state.contextRoots instanceof Set)) state.contextRoots = new Set();
if (!Object.prototype.hasOwnProperty.call(state,'portalObserver')) state.portalObserver = null;
if (!Object.prototype.hasOwnProperty.call(state,'contextRefreshTimer')) state.contextRefreshTimer = null;
if (!Object.prototype.hasOwnProperty.call(state,'fixedCardResizeTimer')) state.fixedCardResizeTimer = null;
if (!Object.prototype.hasOwnProperty.call(state,'statusRenderToken')) state.statusRenderToken = 0;
if (!Object.prototype.hasOwnProperty.call(state,'exploreScanToken')) state.exploreScanToken = 0;
if (!Object.prototype.hasOwnProperty.call(state,'exploreScanHandle')) state.exploreScanHandle = null;
if (!Object.prototype.hasOwnProperty.call(state,'exploreScanHandleType')) state.exploreScanHandleType = '';
if (!Object.prototype.hasOwnProperty.call(state,'exploreScanRoot')) state.exploreScanRoot = null;
try {
Object.keys(localStorage).forEach(key => {
if (/^psn_interface_translate_cache_v\d+_/.test(key) && !key.startsWith(INTERFACE_TRANSLATE_CACHE_PREFIX)) {
localStorage.removeItem(key);
}
});
} catch (err) {}

function normalizeInterfaceLanguage(value) {
const raw = String(value || '').trim().replace('_','-');
if (!raw) return 'en';
const lower = raw.toLowerCase();
if (lower.startsWith('zh-hant') || lower === 'zh-tw' || lower === 'zh-hk') return 'zh-TW';
if (lower.startsWith('zh')) return 'zh-CN';
return lower.split('-')[0] || 'en';
}

function getDeviceInterfaceLocale() {
const languages = Array.isArray(navigator.languages) ? navigator.languages:[];
return String(languages[0] || navigator.language || navigator.userLanguage || 'en').replace('_','-');
}

window.getInterfaceDisplayLocale = function() {
try {
return window.isInterfaceAutoTranslateEnabled && window.isInterfaceAutoTranslateEnabled()
? getDeviceInterfaceLocale()
:'en';
} catch (err) {
return 'en';
}
};

window.getInterfaceTranslationTargetLang = function() {
return normalizeInterfaceLanguage(getDeviceInterfaceLocale());
};

function hasAuthenticatedInterfaceTranslationUser() {
try {
const activeUser = String(localStorage.getItem('psn_username') || '').trim();
return window.isProfileLoaded === true && !!activeUser && activeUser !== 'null';
} catch (err) {
return false;
}
}

function getStartupInterfaceAutoTranslatePreference() {
try {
const stored = localStorage.getItem(STORAGE_KEY_INTERFACE_AUTO_TRANSLATE_LAST);
return stored === '0' ? '0':'1';
} catch (err) {
return '1';
}
}

function rememberStartupInterfaceAutoTranslatePreference(value) {
try {safeLocalStorageSet(STORAGE_KEY_INTERFACE_AUTO_TRANSLATE_LAST,value === '0' ? '0':'1');}
catch (err) {}
}

window.getStartupInterfaceAutoTranslatePreference = getStartupInterfaceAutoTranslatePreference;

window.isInterfaceAutoTranslateEnabled = function() {
try {
if (hasAuthenticatedInterfaceTranslationUser()) {
return loadState(STORAGE_KEY_INTERFACE_AUTO_TRANSLATE) !== '0';
}
return getStartupInterfaceAutoTranslatePreference() !== '0';
} catch (err) {
return true;
}
};

function getInterfaceLanguageLabel(locale) {
try {
if (typeof Intl !== 'undefined' && Intl.DisplayNames) {
const display = new Intl.DisplayNames(['en'],{type:'language'});
const label = display.of(normalizeInterfaceLanguage(locale));
if (label) return label;
}
} catch (err) {}
if (typeof getChatLanguageName === 'function') return getChatLanguageName(locale);
return String(locale || 'English').toUpperCase();
}

// A language switch must not redirect pending responses into the new
// language's cache. Retain only active and unfinished language records.
const interfaceTranslationCacheRecords = new Map();
function releaseInterfaceTranslationCacheRecord(record) {
if (!record || record.target === state.cacheLoadedFor || record.pending || record.timer || record.dirty) return;
if (interfaceTranslationCacheRecords.get(record.target) === record) interfaceTranslationCacheRecords.delete(record.target);
}
function loadInterfaceTranslationCache(target) {
const previous = interfaceTranslationCacheRecords.get(state.cacheLoadedFor);
let record = interfaceTranslationCacheRecords.get(target);
if (!record) {
const cache = Object.create(null);
try {
const parsed = JSON.parse(localStorage.getItem(INTERFACE_TRANSLATE_CACHE_PREFIX + target) || '{}');
if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) {
for (const key of Object.keys(parsed)) {
if (typeof parsed[key] !== 'string') continue;
cache[key] = parsed[key];
rememberInterfaceDynamicTemplate(key,parsed[key],target);
}
}
} catch (err) {}
record = {target,cache,pending:0,timer:null,dirty:false};
interfaceTranslationCacheRecords.set(target,record);
}
state.cacheLoadedFor = target;
state.cache = record.cache;
if (previous !== record) releaseInterfaceTranslationCacheRecord(previous);
return record;
}

function saveInterfaceTranslationCache(record) {
if (!record) return;
if (record.timer !== null) clearTimeout(record.timer);
record.timer = null;
if (!record.dirty) {releaseInterfaceTranslationCacheRecord(record);return;}
if (window.__psnCacheRepairInProgress) {
record.dirty = false;
releaseInterfaceTranslationCacheRecord(record);
return;
}
try {
const cache = record.cache;
const keys = Object.keys(cache);
let payload = cache;
if (keys.length > INTERFACE_TRANSLATE_MAX_CACHE_ENTRIES) {
payload = Object.create(null);
for (let i = keys.length - INTERFACE_TRANSLATE_MAX_CACHE_ENTRIES;i < keys.length;i++) {
const key = keys[i];
payload[key] = cache[key];
}
}
safeLocalStorageSet(INTERFACE_TRANSLATE_CACHE_PREFIX + record.target,JSON.stringify(payload));
} catch (err) {}
record.dirty = false;
releaseInterfaceTranslationCacheRecord(record);
}
function rememberInterfaceTranslation(record,key,translated) {
if (window.__psnCacheRepairInProgress || record.cache[key] === translated) return;
record.cache[key] = translated;
record.dirty = true;
if (record.timer === null) record.timer = setTimeout(() => saveInterfaceTranslationCache(record),500);
}
function flushInterfaceTranslationCaches() {
for (const record of interfaceTranslationCacheRecords.values()) if (record.dirty) saveInterfaceTranslationCache(record);
}
window.addEventListener('pagehide',flushInterfaceTranslationCaches);
document.addEventListener('visibilitychange',() => {if (document.hidden) flushInterfaceTranslationCaches();});

function normalizeInterfaceSourceText(text) {
return String(text || '').replace(/\s+/g,' ').trim();
}

function tokenizeInterfaceDynamicText(value) {
const tokens = [];
const source = String(value || '');
const skeleton = source.replace(/(?:\b(?:\d{1,3}\.){3}\d{1,3}\b|\b\d{1,4}:\d{2}(?::\d{2})?\b|\b\d+(?:[.,]\d+)?\b)/g,match => {
const token = `PSNDYNAMICXQ${tokens.length}TOKEN`;
tokens.push(match);
return token;
});
return {skeleton,tokens};
}

function rememberInterfaceDynamicTemplate(source,translated,target) {
const sourceParts = tokenizeInterfaceDynamicText(source);
if (!sourceParts.tokens.length) return;
const translatedParts = tokenizeInterfaceDynamicText(translated);
if (translatedParts.tokens.length !== sourceParts.tokens.length) return;
const key = `${target}\u0000${sourceParts.skeleton}`;
state.dynamicTemplates.set(key,translatedParts.skeleton);
if (state.dynamicTemplates.size > 1024) state.dynamicTemplates.delete(state.dynamicTemplates.keys().next().value);
}

function restoreInterfaceDynamicTokens(template,tokens) {
if (tokens.length === 1) return template.replace(/PSNDYNAMICXQ0TOKEN/g,tokens[0]);
if (/PSNDYNAMICXQ[0-9]*PSNDYNAMICXQ/.test(template)) {
for (let index = 0;index < tokens.length;index++) {
template = template.replace(new RegExp(`PSNDYNAMICXQ${index}TOKEN`,'g'),tokens[index]);
}
return template;
}
return template.replace(/PSNDYNAMICXQ(0|[1-9]\d*)TOKEN/g,(marker,index) =>
Number(index) < tokens.length ? tokens[Number(index)]:marker
);
}

function renderInterfaceDynamicTemplate(source,target) {
const sourceParts = tokenizeInterfaceDynamicText(source);
if (!sourceParts.tokens.length) return '';
const key = `${target}\u0000${sourceParts.skeleton}`;
const template = state.dynamicTemplates.get(key);
if (!template) return '';
return restoreInterfaceDynamicTokens(template,sourceParts.tokens);
}

function deriveInterfaceDynamicTranslation(previousOriginal,previousTranslated,nextOriginal) {
const previousSourceParts = tokenizeInterfaceDynamicText(previousOriginal);
const nextSourceParts = tokenizeInterfaceDynamicText(nextOriginal);
if (!previousSourceParts.tokens.length || previousSourceParts.skeleton !== nextSourceParts.skeleton) return '';
const translatedParts = tokenizeInterfaceDynamicText(previousTranslated);
if (translatedParts.tokens.length !== previousSourceParts.tokens.length) return '';
return restoreInterfaceDynamicTokens(translatedParts.skeleton,nextSourceParts.tokens);
}

function getImmediateInterfaceTranslation(source,target) {
const key = normalizeInterfaceSourceText(source);
loadInterfaceTranslationCache(target);
if (Object.prototype.hasOwnProperty.call(state.cache,key)) return state.cache[key];
return renderInterfaceDynamicTemplate(key,target);
}

const INTERFACE_TRANSLATE_COMMON_UI_WORDS = new Set([
'ALL','APPLY','BACK','CANCEL','CLEAR','CLOSE','CONNECT','COPY',
'DELETE','DISCONNECT','DOWNLOAD','EDIT','FILTER','HELP','HOME',
'INSTALL','MORE','NEW','NEXT','NO','OFF','OK','ON','OPEN',
'PLAY','RESET','RETRY','SAVE','SEARCH','SELECT','SEND','SHARE',
'SORT','VIEW','YES','LOCKED','UNLOCKED','REWARD','REQUIRES',
'EXIT','CHEATS','LAUNCH','MOUNT','STORE','MISSING','LEVEL',
'SYNC','REPAIR','DONATE','ERROR'
]);

const interfaceTextEligibilityCache = new Map();
function shouldTranslateInterfaceText(text,node = null) {
const raw = String(text || '');
if (raw.length > 128) return classifyInterfaceText(normalizeInterfaceSourceText(raw));
const cached = interfaceTextEligibilityCache.get(raw);
if (cached !== undefined) return cached;
const eligible = classifyInterfaceText(normalizeInterfaceSourceText(raw));
if (interfaceTextEligibilityCache.size >= 512) interfaceTextEligibilityCache.delete(interfaceTextEligibilityCache.keys().next().value);
interfaceTextEligibilityCache.set(raw,eligible);
return eligible;
}

function classifyInterfaceText(clean) {
if (!clean || clean.length > 5000) return false;
if (clean.length === 1) return false;
if (/^(?:#|0-9|[A-Z])$/i.test(clean)) return false;
if (!/[A-Za-z]/.test(clean)) return false;
if (/^NoPayStation(?:™)?(?:\s+(?:Network\s+)?Database|\s+Control)?$/i.test(clean)) return false;
if (/^(?:Discord|PlayStation Home|Home Laboratory|Home Headquarters|Destination Home)$/i.test(clean)) return false;
if (/^(?:https?:\/\/|www\.|[\w.+-]+@[\w.-]+\.[A-Za-z]{2,})/i.test(clean)) return false;
if (/^\/(?:[A-Za-z0-9._~!$&'()*+,;=:@%-]+\/?)+$/.test(clean)) return false;
if (/^@[A-Za-z0-9._-]+$/.test(clean)) return false;
if (/^(?:user|developer|mod|admin|moderator|banned)$/i.test(clean)) return false;
if (/^(?:\d{1,3}\.){3}\d{1,3}(?::\d+)?$/.test(clean)) return false;
if (/^(?:[0-9A-F]{2}[:-]){5}[0-9A-F]{2}$/i.test(clean)) return false;
if (/^[A-Za-z0-9._-]+\.(?:pkg|rap|sprx|self|bin|sfo|iso|iso\.0|png|jpe?g|gif|bmp|webp|txt|ini|cfg|log|json|lua|py|sh|xml|bat|html?|mp3|wav|ogg|flac|m4a|mp4|mkv|avi|mov|wmv|webm)$/i.test(clean)) return false;

if (/^[A-Z]{2,6}$/.test(clean) && !INTERFACE_TRANSLATE_COMMON_UI_WORDS.has(clean)) return false;
if (/^(?:[A-Z]{4}\d{5}|[A-Z]{2}\d{4}-[A-Z]{4}\d{5})$/.test(clean)) return false;
if (/^(?:v?\d+(?:\.\d+){1,3}|\d+(?:[.,]\d+)?\s?(?:ms|s|m|h|d|KB|MB|GB|TB|FPS|Hz|MHz|GHz|RPM|°C|%))$/i.test(clean)) return false;
if (/^[\d\s.,:%+\-–—/()#]+$/.test(clean)) return false;
return true;
}

function isElementVisible(el) {
if (!el || !el.isConnected) return false;
if (el === document.body || el === document.documentElement) return true;
if (window.psnHasHiddenLayoutAncestor(el)) return false;
// The default display:none of a main tab does not require computed style.
const view = el.closest?.('.view-section');
if (view?.parentElement?.id === 'scroll-area' && !view.style.display) return false;
if (typeof isPsnExplicitPaintSuspended === 'function' && isPsnExplicitPaintSuspended(el)) return false;
const style = window.getComputedStyle ? getComputedStyle(el):null;
if (style && (style.display === 'none' || style.visibility === 'hidden')) return false;
return el.getClientRects().length > 0;
}

function shouldSkipNode(node) {
const parent = node && (node.nodeType === Node.ELEMENT_NODE ? node:node.parentElement);
if (!parent) return true;
try {return !!parent.closest(INTERFACE_TRANSLATE_SKIP_SELECTOR);}
catch (err) {return false;}
}

function scheduleInterfaceTranslationLayoutRefresh() {
// Use the existing 50ms coalesced indicator geometry pass.
if (typeof scheduleNavigationLightsUpdate === 'function') {
scheduleNavigationLightsUpdate({sidebar:true,nav:true,profile:true});
}
}

function getInterfaceFixedCardContext(node) {
const element = node && node.nodeType === Node.TEXT_NODE ? node.parentElement:node;
if (!element || !element.closest) return null;
const paragraph = element.closest('p');
if (!paragraph) return null;

const card = paragraph.parentElement;
if (!card) return null;
const classes = Array.from(card.classList || []);
const isExploreSideCard = !!(
card.closest('#view-explore') &&
card.parentElement && card.parentElement.classList.contains('explore-right-col') &&
classes.some(name => name === 'promo-card' || name.startsWith('promo-card-'))
);
const isFeaturedAboutCard = !!(
card.matches('.promo-card-dark') &&
card.parentElement && card.parentElement.classList.contains('explore-right-col') &&
card.closest('#subview-online-featured')
);
return isExploreSideCard || isFeaturedAboutCard ? {card,paragraph}:null;
}

function captureInlineStyleValue(element,property) {
return {
value:element.style.getPropertyValue(property),
priority:element.style.getPropertyPriority(property)
};
}

function restoreInlineStyleValue(element,property,record) {
if (!element || !record) return;
if (record.value) element.style.setProperty(property,record.value,record.priority || '');
else element.style.removeProperty(property);
}

function countInterfaceTextLines(element) {
if (!element || !element.isConnected) return 1;
try {
const range = document.createRange();
range.selectNodeContents(element);
const rects = Array.from(range.getClientRects()).filter(rect => rect.width > 0.5 && rect.height > 0.5);
range.detach?.();
if (rects.length) {
const tops = [];
rects.forEach(rect => {
if (!tops.some(top => Math.abs(top - rect.top) < 1.25)) tops.push(rect.top);
});
if (tops.length) return tops.length;
}
} catch (err) {}
const computed = getComputedStyle(element);
const fontSize = Math.max(1,parseFloat(computed.fontSize) || 12);
const parsedLineHeight = parseFloat(computed.lineHeight);
const lineHeight = Number.isFinite(parsedLineHeight) ? parsedLineHeight:fontSize * 1.4;
return Math.max(1,Math.round(element.scrollHeight / Math.max(1,lineHeight)));
}

function captureInterfaceFixedCard(node) {
const context = getInterfaceFixedCardContext(node);
if (!context || !context.card.isConnected || !isElementVisible(context.card)) return null;
const {card} = context;
let record = state.fixedCardRecords.get(card);
if (record) return record;

const layoutHeight = card.offsetHeight;
if (!(layoutHeight > 0)) return null;
const paragraphs = Array.from(card.querySelectorAll(':scope > p, :scope > div > p'))
.filter(paragraph => getInterfaceFixedCardContext(paragraph)?.card === card);

record = {
card,
originalHeight:layoutHeight,
cardStyles:{
height:captureInlineStyleValue(card,'height'),
minHeight:captureInlineStyleValue(card,'min-height'),
maxHeight:captureInlineStyleValue(card,'max-height'),
overflow:captureInlineStyleValue(card,'overflow')
},
paragraphs:paragraphs.map(paragraph => {
const computed = getComputedStyle(paragraph);
const fontSize = Math.max(5,parseFloat(computed.fontSize) || 12);
const parsedLineHeight = parseFloat(computed.lineHeight);
return {
element:paragraph,
baseFontSize:fontSize,
baseLineHeight:Number.isFinite(parsedLineHeight) ? parsedLineHeight:fontSize * 1.4,
originalLineCount:countInterfaceTextLines(paragraph),
originalScrollHeight:paragraph.scrollHeight,
styles:{
fontSize:captureInlineStyleValue(paragraph,'font-size'),
lineHeight:captureInlineStyleValue(paragraph,'line-height'),
letterSpacing:captureInlineStyleValue(paragraph,'letter-spacing'),
transform:captureInlineStyleValue(paragraph,'transform'),
transformOrigin:captureInlineStyleValue(paragraph,'transform-origin')
}
};
})
};
state.fixedCardRecords.set(card,record);
return record;
}

function restoreInterfaceFixedCardRecord(record,removeRecord = false) {
if (!record || !record.card) return;
const {card} = record;
restoreInlineStyleValue(card,'height',record.cardStyles.height);
restoreInlineStyleValue(card,'min-height',record.cardStyles.minHeight);
restoreInlineStyleValue(card,'max-height',record.cardStyles.maxHeight);
restoreInlineStyleValue(card,'overflow',record.cardStyles.overflow);
card.classList.remove('interface-translated-fixed-card');

record.paragraphs.forEach(item => {
const paragraph = item.element;
if (!paragraph) return;
restoreInlineStyleValue(paragraph,'font-size',item.styles.fontSize);
restoreInlineStyleValue(paragraph,'line-height',item.styles.lineHeight);
restoreInlineStyleValue(paragraph,'letter-spacing',item.styles.letterSpacing);
restoreInlineStyleValue(paragraph,'transform',item.styles.transform);
restoreInlineStyleValue(paragraph,'transform-origin',item.styles.transformOrigin);
paragraph.classList.remove('interface-translated-card-copy');
});
if (removeRecord) state.fixedCardRecords.delete(card);
}

function setInterfaceFixedCardScale(record,scale) {
record.paragraphs.forEach(item => {
const paragraph = item.element;
if (!paragraph || !paragraph.isConnected) return;

if (scale >= 0.9995) {
restoreInlineStyleValue(paragraph,'font-size',item.styles.fontSize);
restoreInlineStyleValue(paragraph,'line-height',item.styles.lineHeight);
restoreInlineStyleValue(paragraph,'letter-spacing',item.styles.letterSpacing);
} else {
const size = Math.max(item.baseFontSize * 0.70,item.baseFontSize * scale);
const ratio = size / item.baseFontSize;
const lineHeight = Math.max(size * 1.10,item.baseLineHeight * ratio);
paragraph.style.setProperty('font-size',size.toFixed(3) + 'px','important');
paragraph.style.setProperty('line-height',lineHeight.toFixed(3) + 'px','important');
if (ratio < 0.84) paragraph.style.setProperty('letter-spacing','-0.06px','important');
else restoreInlineStyleValue(paragraph,'letter-spacing',item.styles.letterSpacing);
}
paragraph.style.removeProperty('transform');
paragraph.style.removeProperty('transform-origin');
paragraph.classList.add('interface-translated-card-copy');
});
}

function getInterfaceFixedCardLineState(record) {
return record.paragraphs.map(item => ({
item,
lines:countInterfaceTextLines(item.element),
target:Math.max(1,item.originalLineCount || 1)
}));
}

function isInterfaceFixedCardGeometryValid(record) {
const card = record.card;
const cardFits = card.scrollHeight <= card.clientHeight + 1;
const lineState = getInterfaceFixedCardLineState(record);
const linesMatch = lineState.every(entry => entry.lines === entry.target);
return {cardFits,linesMatch,lineState,valid:cardFits && linesMatch};
}

function fitInterfaceFixedCardRecord(record) {
if (!record || !record.card || !record.card.isConnected || !isElementVisible(record.card)) return;
const card = record.card;

card.style.setProperty('height',record.originalHeight + 'px','important');
card.style.setProperty('min-height',record.originalHeight + 'px','important');
card.style.setProperty('max-height',record.originalHeight + 'px','important');
card.style.setProperty('overflow','hidden','important');
card.classList.add('interface-translated-fixed-card');

setInterfaceFixedCardScale(record,1);
let stateAtScale = isInterfaceFixedCardGeometryValid(record);
if (!stateAtScale.valid) {
let chosenScale = null;
let bestFallback = null;

for (let step = 1;step <= 30;step++) {
const scale = 1 - step * 0.01;
setInterfaceFixedCardScale(record,scale);
stateAtScale = isInterfaceFixedCardGeometryValid(record);
if (stateAtScale.valid) {
chosenScale = scale;
break;
}

const lineDistance = stateAtScale.lineState.reduce((sum,entry) => sum + Math.abs(entry.lines - entry.target),0);
const fallbackScore = lineDistance * 100 + (stateAtScale.cardFits ? 0:25) + (1 - scale);
if (!bestFallback || fallbackScore < bestFallback.score) {
bestFallback = {scale,score:fallbackScore,lineDistance,cardFits:stateAtScale.cardFits};
}
}

if (chosenScale === null) {
setInterfaceFixedCardScale(record,bestFallback ? bestFallback.scale:0.70);
}
}
scheduleInterfaceTranslationLayoutRefresh();
}

function fitInterfaceFixedCardForNode(node) {
const record = captureInterfaceFixedCard(node);
if (!record) return;
fitInterfaceFixedCardRecord(record);
}

function restoreAllInterfaceFixedCards() {
Array.from(state.fixedCardRecords.values()).forEach(record => restoreInterfaceFixedCardRecord(record,false));
state.fixedCardRecords.clear();
}

window.refitInterfaceFixedCards = function() {
if (!state.enabled) return;
state.fixedCardRecords.forEach(record => fitInterfaceFixedCardRecord(record));
};

function getCompactInterfaceLabelContext(node) {
if (!node || node.nodeType !== Node.TEXT_NODE) return null;
let parent = node.parentElement;
if (!parent) return null;
let label = parent.classList && parent.classList.contains('interface-compact-label') ? parent:null;
const host = (label ? label.parentElement:parent)?.closest?.('.sidebar-menu li') || null;
if (!host) return null;
if (!label) {
if (parent !== host) return null;
label = document.createElement('span');
label.className = 'interface-compact-label';
parent.insertBefore(label,node);
label.appendChild(node);
}
return {host,label};
}

const pendingInterfaceLabelFits = new Map();
let interfaceLabelFitFrame = 0,interfaceLabelFitTimer = 0,interfaceLabelFitObserver = null;
const nativeFixedInterfaceLabelFits = new Map();

function disposeNativeFixedInterfaceLabelFit(record) {
if (nativeFixedInterfaceLabelFits.get(record.job.element) !== record) return;
nativeFixedInterfaceLabelFits.delete(record.job.element);
record.observer?.disconnect();
if (record.frame) cancelAnimationFrame(record.frame);
record.root.remove();
}

function cancelNativeFixedInterfaceLabelFits(requeue = false) {
for (const record of nativeFixedInterfaceLabelFits.values()) {
if (requeue && record.job.element.isConnected && !pendingInterfaceLabelFits.has(record.job.element)) {
pendingInterfaceLabelFits.set(record.job.element,record.job);
}
disposeNativeFixedInterfaceLabelFit(record);
}
}

// License Pack has a fixed 18px CSS base in a flex row with a fixed-size
// count pill. Its available width is independent of the title's font size.
// Native resize entries provide both that width and the intrinsic widths
// of matching, contained text probes. No synchronous layout reads or
// successive writes to the actual title are needed.
function tryNativeFixedInterfaceLabelFit(job) {
const el = job.element,row = el.parentElement;
if (!job.fixedTitle || job.host !== el || !el.isConnected || el.childElementCount ||
!el.matches('#license-pack-card .license-pack-card-title') ||
!row?.classList.contains('license-pack-title-row') || typeof ResizeObserver !== 'function') return false;
const text = el.textContent;
const previous = nativeFixedInterfaceLabelFits.get(el);
if (previous) {
if (previous.text === text) return true;
disposeNativeFixedInterfaceLabelFit(previous);
}
if (!text.trim()) return false;
const root = document.createElement('div');
root.style.cssText = 'position:absolute;left:0;top:0;width:0;height:0;contain:strict;overflow:hidden;visibility:hidden;pointer-events:none;';
root.setAttribute('aria-hidden','true');
root.setAttribute('data-psn-transient-visual','1');
root.setAttribute('translate','no');
const probes = [];
const base = 18;
for (let step = 0;step <= Math.ceil((base-job.minimum)*2);step++) {
const probe = document.createElement('h3');
probe.style.cssText = 'display:block;flex:none;width:max-content;max-width:none;min-width:0;margin:0;white-space:nowrap;overflow:visible;text-overflow:clip;';
probe.style.fontSize = Math.max(job.minimum,base-step*.5)+'px';
probe.textContent = text;
root.appendChild(probe);
probes.push(probe);
}
const record = {job,root,text,probes,widths:new Map(),frame:0,observer:null};
try {
record.observer = new ResizeObserver(entries => {
if (nativeFixedInterfaceLabelFits.get(el) !== record) return;
if (!el.isConnected) {disposeNativeFixedInterfaceLabelFit(record);return;}
for (const entry of entries) record.widths.set(entry.target,entry.contentRect.width);
const available = record.widths.get(el);
if (!(available > 0) || probes.some(probe => !(record.widths.get(probe) > 0)) || record.frame) return;
record.frame = requestAnimationFrame(() => {
record.frame = 0;
if (nativeFixedInterfaceLabelFits.get(el) !== record) return;
if (!el.isConnected) {disposeNativeFixedInterfaceLabelFit(record);return;}
if (!canFlushInterfaceLabelFits() || el.textContent !== text) {
if (!pendingInterfaceLabelFits.has(el)) pendingInterfaceLabelFits.set(el,job);
disposeNativeFixedInterfaceLabelFit(record);
scheduleInterfaceLabelFitFrame();
return;
}
const started = performance.now();
const width = Math.round(record.widths.get(el));
if (!(width > 0)) return;
const first = probes.findIndex(probe => Math.round(record.widths.get(probe)) <= width+1);
const step = first < 0 ? probes.length-1:first;
const size = step === 0 ? '':Math.max(job.minimum,base-step*.5)+'px';
const spacing = first < 0 ? job.letterSpacing:'';
disposeNativeFixedInterfaceLabelFit(record);
if (el.style.fontSize !== size) el.style.fontSize = size;
if (el.style.letterSpacing !== spacing) el.style.letterSpacing = spacing;
const fullText = normalizeInterfaceSourceText(text);
if (fullText && el.title !== fullText) el.title = fullText;
scheduleInterfaceTranslationLayoutRefresh();
window.psnReportSlowLayoutTask('Native License Pack label fit',started);
window.psnTraceEntryBootWork?.('Native License Pack label fit',started,performance.now());
});
});
nativeFixedInterfaceLabelFits.set(el,record);
row.appendChild(root);
record.observer.observe(el);
for (const probe of probes) record.observer.observe(probe);
return true;
} catch (err) {
disposeNativeFixedInterfaceLabelFit(record);
return false;
}
}
function queueInterfaceLabelFit(element,host,minimum,letterSpacing,fixedTitle = false) {
if (!element?.isConnected) return;
pendingInterfaceLabelFits.set(element,{element,host,minimum,letterSpacing,fixedTitle});
scheduleInterfaceLabelFitFrame();
}

function canFlushInterfaceLabelFits() {
return !window.psnEntryVisualBusy() && !document.hidden &&
document.body?.classList.contains('psn-home-interactive');
}
function cancelInterfaceLabelFitSchedule() {
if (interfaceLabelFitFrame) cancelAnimationFrame(interfaceLabelFitFrame);
if (interfaceLabelFitTimer) clearTimeout(interfaceLabelFitTimer);
if (interfaceLabelFitObserver) interfaceLabelFitObserver.disconnect();
interfaceLabelFitFrame = interfaceLabelFitTimer = 0;
interfaceLabelFitObserver = null;
}

function scheduleInterfaceLabelFitFrame() {
if (!pendingInterfaceLabelFits.size || interfaceLabelFitFrame || interfaceLabelFitTimer ||
interfaceLabelFitObserver || !canFlushInterfaceLabelFits()) return;
interfaceLabelFitFrame = requestAnimationFrame(() => {
interfaceLabelFitFrame = 0;
if (!canFlushInterfaceLabelFits()) return;
// A zero-delay timer after rAF can run with dirty document layout.
// Wait for the native geometry checkpoint on the actual labels instead.
// Initial observation is delivered for offscreen labels too.
const targets = [];
for (const [element,job] of pendingInterfaceLabelFits) {
if (!element.isConnected || !job.host?.isConnected) pendingInterfaceLabelFits.delete(element);
else targets.push(element);
}
if (!targets.length) return;
if (typeof IntersectionObserver === 'function') {
try {
const observer = new IntersectionObserver(() => {
if (interfaceLabelFitObserver === observer) flushInterfaceLabelFits();
},{threshold:0});
interfaceLabelFitObserver = observer;
for (const target of targets) observer.observe(target);
// Hidden/content-visibility targets can defer observer delivery.
interfaceLabelFitTimer = setTimeout(() => {
if (interfaceLabelFitObserver === observer) flushInterfaceLabelFits();
},180);
return;
} catch (err) {cancelInterfaceLabelFitSchedule();}
}
interfaceLabelFitTimer = setTimeout(flushInterfaceLabelFits,0);
});
}

window.addEventListener('psn-main-interactivity-change',() => {
if (canFlushInterfaceLabelFits()) scheduleInterfaceLabelFitFrame();
else {
cancelInterfaceLabelFitSchedule();
cancelNativeFixedInterfaceLabelFits(true);
}
});
window.addEventListener('psn-entry-visual-start',() => {
cancelInterfaceLabelFitSchedule();
cancelNativeFixedInterfaceLabelFits(true);
});
window.addEventListener('psn-entry-visual-settled',scheduleInterfaceLabelFitFrame);
document.addEventListener('visibilitychange',() => {
if (document.hidden) {
cancelInterfaceLabelFitSchedule();
cancelNativeFixedInterfaceLabelFits(true);
} else scheduleInterfaceLabelFitFrame();
},{passive:true});

function getContainedInterfaceFitSteps(jobs) {
if(!jobs.length)return [];
const probeRoot = document.createElement('div');
probeRoot.style.cssText='position:fixed;left:-10000px;top:0;width:1px;height:1px;overflow:hidden;visibility:hidden;pointer-events:none;contain:strict;';
probeRoot.setAttribute('aria-hidden','true');
probeRoot.setAttribute('data-psn-transient-visual','1');
const candidates=[];
const properties=['fontFamily','fontWeight','fontStyle','fontStretch','fontVariant','fontKerning','fontFeatureSettings','fontVariationSettings','fontOpticalSizing','fontSizeAdjust','textTransform','textRendering','letterSpacing','wordSpacing','textIndent','direction','writingMode','whiteSpace','paddingLeft','paddingRight'];
for(const job of jobs){
const el=job.element,style=getComputedStyle(el),width=el.clientWidth;
if(el.childElementCount || style.whiteSpace!=='nowrap' || style.writingMode!=='horizontal-tb' || width<=0 || job.hi>80)continue;
const template=document.createElement('span');
template.style.cssText='display:block;box-sizing:border-box;overflow:hidden;white-space:nowrap;';
template.style.width=width+'px';
for(const property of properties)if(style[property])template.style[property]=style[property];
template.textContent=el.textContent;
const probes=[];
for(let step=1;step<=job.hi;step++){
const probe=template.cloneNode(true);
probe.style.fontSize=Math.max(job.minimum,job.base-step*.5)+'px';
probes.push(probe);
probeRoot.appendChild(probe);
}
candidates.push({job,probes});
}
if(!candidates.length)return [];
const measured=[];
document.body.appendChild(probeRoot);
try{
for(const {job,probes} of candidates){
const first=probes.findIndex(probe=>probe.scrollWidth<=probe.clientWidth+1);
job.probeFound=first>=0;
job.lo=first<0?job.hi:first+1;
measured.push(job);
}
}finally{probeRoot.remove();}
for(const job of measured)job.element.style.fontSize=Math.max(job.minimum,job.base-job.lo*.5)+'px';
return measured;
}

function flushInterfaceLabelFits() {
cancelInterfaceLabelFitSchedule();
if (!canFlushInterfaceLabelFits()) return;
const started=performance.now();
const jobs = Array.from(pendingInterfaceLabelFits.values());
pendingInterfaceLabelFits.clear();
const visible = jobs.filter(job => job.element.isConnected && !tryNativeFixedInterfaceLabelFit(job) && isElementVisible(job.host));
if (!visible.length) return;
const visibleAt = performance.now();
// Reset all labels before reading any font sizes. Hidden labels are fitted on their next normal refresh.
for (const job of visible) {
if(job.element.style.fontSize)job.element.style.fontSize = '';
if(job.element.style.letterSpacing)job.element.style.letterSpacing = '';
}
const fits = el => el.clientWidth <= 0 || el.scrollWidth <= el.clientWidth + 1;
for (const job of visible) {
const hostSize = parseFloat(getComputedStyle(job.host).fontSize);
job.base = Math.max(job.minimum,hostSize || (job.fixedTitle ? 18:14));
job.lo = 0;
job.hi = Math.ceil((job.base - job.minimum) * 2);
job.needsBase = !job.fixedTitle && Math.abs((parseFloat(getComputedStyle(job.element).fontSize) || 0)-job.base)>.001;
if(!job.needsBase)job.fitsBase=fits(job.element);
}
const changedBase=visible.some(job=>job.needsBase);
for (const job of visible) if (job.needsBase) job.element.style.fontSize = job.base + 'px';
let pending = visible.filter(job => !(changedBase ? fits(job.element):job.fitsBase) && job.hi > 0);
const baseAt = performance.now();
// Measure ordinary one-line labels in an isolated layout. If the
// actual label disagrees (e.g. pseudo-content), retain the exact old search.
const isolated=getContainedInterfaceFitSteps(pending);
const probeAt = performance.now();
const accepted=new Set(),verifyLarger=[];
for(const job of isolated){
const actualFits=fits(job.element);
if(job.probeFound && actualFits){
if(job.lo>1)verifyLarger.push(job);
else accepted.add(job);
}else if(!job.probeFound && !actualFits)accepted.add(job);
else job.lo=0;
}
// Verify the exact boundary against the real layout when the probe
// selected a smaller font. A mismatch uses the old binary search.
for(const job of verifyLarger)job.element.style.fontSize=Math.max(job.minimum,job.base-(job.lo-1)*.5)+'px';
for(const job of verifyLarger){
if(!fits(job.element))accepted.add(job);
else{job.hi=job.lo-1;job.lo=0;}
}
pending=pending.filter(job=>!accepted.has(job));
// Exact half-pixel binary search for unusual label layouts.
while (pending.length) {
for (const job of pending) {
job.mid = (job.lo + job.hi) >> 1;
job.element.style.fontSize = Math.max(job.minimum,job.base - job.mid * .5) + 'px';
}
for (const job of pending) {
if (fits(job.element)) job.hi = job.mid;
else job.lo = job.mid + 1;
}
pending = pending.filter(job => job.lo < job.hi);
}
for (const job of visible) {
const nextSize=job.lo>0 ? Math.max(job.minimum,job.base-job.lo*.5)+'px':job.fixedTitle?'':job.base+'px';
if(job.element.style.fontSize!==nextSize)job.element.style.fontSize=nextSize;
}
const searchAt = performance.now();
const stillOverflowing = visible.filter(job => !fits(job.element));
for (const job of stillOverflowing) job.element.style.letterSpacing = job.letterSpacing;
for (const job of visible) {
if (job.fixedTitle) {
const fullText = normalizeInterfaceSourceText(job.element.textContent || '');
if (fullText && job.element.title !== fullText) job.element.title = fullText;
}
}
if(visible.length)scheduleInterfaceTranslationLayoutRefresh();
window.psnReportSlowLayoutTask('Interface label fit ('+visible.length+')'+(visible.length===1?': '+String(visible[0].element.textContent||'').trim().slice(0,45):''),started);
const ended = performance.now();
window.psnTraceEntryBootWork?.('Interface label fit ('+visible.length+')',started,ended);
if (ended-started >= 50 && window.psnEntryTraceActive?.()) {
console.log('[PSN PERF] Label fit stages: visibility '+(visibleAt-started).toFixed(1)+'ms | base '+(baseAt-visibleAt).toFixed(1)+'ms | isolated probes '+(probeAt-baseAt).toFixed(1)+'ms | exact search '+(searchAt-probeAt).toFixed(1)+'ms | final '+(ended-searchAt).toFixed(1)+'ms');
}
}

function fitCompactInterfaceLabel(node) {
const context = getCompactInterfaceLabelContext(node);
if (!context) {
scheduleInterfaceTranslationLayoutRefresh();
return;
}
queueInterfaceLabelFit(context.label,context.host,11,'-0.15px');
}

function fitFixedInterfaceSingleLineElement(element) {
queueInterfaceLabelFit(element,element,12,'-0.2px',true);
}

window.refitInterfaceSingleLineLabels = function(root = document) {
const base = root && root.querySelectorAll ? root:document;
base.querySelectorAll('.license-pack-card-title').forEach(fitFixedInterfaceSingleLineElement);
};

function fitFixedInterfaceLabelForNode(node) {
const element = node && node.nodeType === Node.TEXT_NODE ? node.parentElement:node;
const fixedLabel = element && element.closest ? element.closest('.license-pack-card-title'):null;
if (fixedLabel) fitFixedInterfaceSingleLineElement(fixedLabel);
}

function withInterfaceTranslationTimeout(request) {
return new Promise((resolve,reject) => {
let settled = false;
const timer = setTimeout(() => {
if (settled) return;
settled = true;
reject(new Error('translation-timeout'));
},INTERFACE_TRANSLATE_REQUEST_TIMEOUT);
Promise.resolve(request).then(value => {
if (settled) return;
settled = true;
clearTimeout(timer);
resolve(value);
},error => {
if (settled) return;
settled = true;
clearTimeout(timer);
reject(error);
});
});
}

function requestInterfaceTranslation(text,target) {
if (typeof requestChatTranslation === 'function') {
return withInterfaceTranslationTimeout(
requestChatTranslation(text,target).then(result => result && result.text ? result.text:text)
);
}
return withInterfaceTranslationTimeout(new Promise((resolve,reject) => {
const url = 'https://translate.googleapis.com/translate_a/single?client=gtx&sl=en&tl=' + encodeURIComponent(target) + '&dt=t&q=' + encodeURIComponent(text);
const xhr = new XMLHttpRequest();
xhr.open('GET',url,true);
xhr.timeout = INTERFACE_TRANSLATE_REQUEST_TIMEOUT;
xhr.onreadystatechange = function() {
if (xhr.readyState !== 4) return;
if (xhr.status < 200 || xhr.status >= 300) return reject(new Error('status'));
try {
const data = JSON.parse(xhr.responseText || '[]');
const translated = Array.isArray(data[0]) ? data[0].map(part => part && part[0] ? part[0]:'').join(''):'';
translated ? resolve(translated):reject(new Error('empty'));
} catch (err) {reject(err);}
};
xhr.onerror = function() {reject(new Error('network'));};
xhr.ontimeout = function() {reject(new Error('translation-timeout'));};
xhr.send();
}));
}

function splitInterfaceTranslationText(text,maxLength = INTERFACE_TRANSLATE_CHUNK_LENGTH) {
const clean = normalizeInterfaceSourceText(text);
if (clean.length <= maxLength) return [clean];
const chunks = [];
let remaining = clean;
while (remaining.length > maxLength) {
const windowText = remaining.slice(0,maxLength + 1);
let cut = -1;
const preferred = ['. ','! ','? ','; ',': ',', ',' '];
for (const separator of preferred) {
const index = windowText.lastIndexOf(separator);
if (index >= Math.floor(maxLength * 0.55)) {
cut = index + separator.length;
break;
}
}
if (cut < 1) cut = maxLength;
chunks.push(remaining.slice(0,cut).trim());
remaining = remaining.slice(cut).trim();
}
if (remaining) chunks.push(remaining);
return chunks.filter(Boolean);
}

let interfaceProviderActive = 0;
const interfaceProviderQueues = new Map();
function takeInterfaceProviderJob() {
const selected = interfaceProviderQueues.has(state.target) ? state.target:interfaceProviderQueues.keys().next().value;
if (selected === undefined) return null;
const queue = interfaceProviderQueues.get(selected);
const job = queue.jobs[queue.head];
queue.jobs[queue.head++] = undefined;
if (queue.head >= queue.jobs.length) interfaceProviderQueues.delete(selected);
else if (queue.head >= 128 && queue.head * 2 >= queue.jobs.length) {
queue.jobs.splice(0,queue.head);
queue.head = 0;
}
return job;
}
function drainInterfaceProviderQueue() {
while (interfaceProviderActive < INTERFACE_TRANSLATE_MAX_CONCURRENT && interfaceProviderQueues.size) {
const job = takeInterfaceProviderJob();
if (!job) continue;
interfaceProviderActive++;
Promise.resolve().then(() => requestInterfaceTranslation(job.key,job.target))
.then(job.resolve,job.reject).finally(() => {
interfaceProviderActive--;
drainInterfaceProviderQueue();
});
}
}
function queueInterfaceProviderRequest(key,target) {
return new Promise((resolve,reject) => {
let queue = interfaceProviderQueues.get(target);
if (!queue) interfaceProviderQueues.set(target,queue = {jobs:[],head:0});
queue.jobs.push({key,target,resolve,reject});
drainInterfaceProviderQueue();
});
}
function translateCachedShort(source,target) {
const key = normalizeInterfaceSourceText(source);
const record = loadInterfaceTranslationCache(target);
if (Object.prototype.hasOwnProperty.call(record.cache,key)) return Promise.resolve(record.cache[key]);
const flightKey = target + '\u0000' + key;
if (state.inFlight.has(flightKey)) return state.inFlight.get(flightKey);
record.pending++;
const request = queueInterfaceProviderRequest(key,target).then(translated => {
const clean = normalizeInterfaceSourceText(translated) || key;
rememberInterfaceTranslation(record,key,clean);
rememberInterfaceDynamicTemplate(key,clean,target);
return clean;
}).finally(() => {
if (state.inFlight.get(flightKey) === request) state.inFlight.delete(flightKey);
record.pending--;
releaseInterfaceTranslationCacheRecord(record);
});
state.inFlight.set(flightKey,request);
return request;
}

function translateCached(source,target) {
const key = normalizeInterfaceSourceText(source);
const record = loadInterfaceTranslationCache(target);
if (Object.prototype.hasOwnProperty.call(record.cache,key)) return Promise.resolve(record.cache[key]);
const chunks = splitInterfaceTranslationText(key);
if (chunks.length === 1) return translateCachedShort(chunks[0],target);
const flightKey = target + '\u0000FULL\u0000' + key;
if (state.inFlight.has(flightKey)) return state.inFlight.get(flightKey);
record.pending++;
const request = Promise.all(chunks.map(chunk => translateCachedShort(chunk,target))).then(parts => {
const translated = parts.join(' ').replace(/\s+/g,' ').trim() || key;
rememberInterfaceTranslation(record,key,translated);
return translated;
}).finally(() => {
if (state.inFlight.get(flightKey) === request) state.inFlight.delete(flightKey);
record.pending--;
releaseInterfaceTranslationCacheRecord(record);
});
state.inFlight.set(flightKey,request);
return request;
}

let interfaceTranslationQueueHead = 0;
function clearInterfaceTranslationQueue() {
state.queue.length = 0;
interfaceTranslationQueueHead = 0;
}

function takeInterfaceTranslationTask() {
const task = state.queue[interfaceTranslationQueueHead];
state.queue[interfaceTranslationQueueHead++] = undefined;
if (interfaceTranslationQueueHead === state.queue.length) clearInterfaceTranslationQueue();
else if (interfaceTranslationQueueHead >= 128 && interfaceTranslationQueueHead * 2 >= state.queue.length) {
state.queue.splice(0,interfaceTranslationQueueHead);
interfaceTranslationQueueHead = 0;
}
return task;
}

function enqueueInterfaceTranslation(task) {
state.queue.push(task);
drainInterfaceTranslationQueue();
}

function drainInterfaceTranslationQueue() {
if (!state.enabled) {
clearInterfaceTranslationQueue();
state.pendingNodes = new WeakSet();
return;
}
while (state.activeRequests < INTERFACE_TRANSLATE_MAX_CONCURRENT && interfaceTranslationQueueHead < state.queue.length) {
const task = takeInterfaceTranslationTask();
if (!task || task.generation !== state.generation || (task.node && !task.node.isConnected)) {
if (task?.node) state.pendingNodes.delete(task.node);
continue;
}
const taskGeneration = task.generation;
state.activeRequests++;
translateCached(task.source,task.target)
.then(translated => {
if (!state.enabled || taskGeneration !== state.generation || !task.node?.isConnected) return;
task.apply(translated);
})
.catch(() => {})
.finally(() => {
if (taskGeneration !== state.generation) return;
state.activeRequests = Math.max(0,state.activeRequests - 1);
if (task.node) state.pendingNodes.delete(task.node);
drainInterfaceTranslationQueue();
});
}
}

const INTERFACE_TRANSLATE_PROTECTED_TERMS = [
'NoPayStation™ Network Database','NoPayStation Network Database',
'PlayStation Home','Home Headquarters','Home Laboratory','Destination Home',
'NoPayStation™','NoPayStation','PlayStation','Discord',
'No-PSN','No PSN','Online ID','@Username',
'PSNSTATUSSTART','PSNSTATUSEND'
];
const INTERFACE_TRANSLATE_PROTECTED_WORDS = [
'Homebrew','Homebrews','Port','Ports','Trailer',
'PKG','RAP','XML','PSN','XMB','webMAN','Artemis',
'CFW','DNS','IP','PS1','PS2','PS3','PS4','PS5','PSP','PSX',
'DLC','DLCs','LFG'
];

function escapeInterfaceTranslationRegExp(value) {
return String(value || '').replace(/[.*+?^${}()|[\]\\]/g,'\\$&');
}

let interfaceProtectedTermMatchers = [];
const interfaceProtectedPreparationCache = new Map();
let interfaceProtectedPreparationTermCount = INTERFACE_TRANSLATE_PROTECTED_TERMS.length;
const interfaceProtectedWordMatchers = INTERFACE_TRANSLATE_PROTECTED_WORDS.map(word =>
new RegExp(`\\b${escapeInterfaceTranslationRegExp(word)}\\b`,'gi')
);

function getInterfaceProtectedTermMatchers() {
if (interfaceProtectedTermMatchers.length !== INTERFACE_TRANSLATE_PROTECTED_TERMS.length) {
interfaceProtectedTermMatchers = INTERFACE_TRANSLATE_PROTECTED_TERMS.map(term =>
new RegExp(escapeInterfaceTranslationRegExp(term),'gi')
);
}
return interfaceProtectedTermMatchers;
}

function getInterfaceOwnerName(node) {
const element = node && node.nodeType === Node.TEXT_NODE ? node.parentElement:node;
if (!element || !element.closest) return '';
const host = element.closest('[data-interface-owner-name]');
if (!host) return '';
const stored = String(host.getAttribute('data-interface-owner-name') || '');
if (!stored) return '';
try {return decodeURIComponent(stored);}
catch (err) {return stored;}
}

function prepareInterfaceProtectedTranslation(source,node = null) {
let prepared = String(source || '');
const owner = getInterfaceOwnerName(node);
if (interfaceProtectedPreparationTermCount !== INTERFACE_TRANSLATE_PROTECTED_TERMS.length) {
interfaceProtectedPreparationCache.clear();
interfaceProtectedPreparationTermCount = INTERFACE_TRANSLATE_PROTECTED_TERMS.length;
}
const cacheKey = prepared.length <= 512 && owner.length <= 128
? owner.length + ':' + owner + prepared:null;
if (cacheKey !== null) {
const cached = interfaceProtectedPreparationCache.get(cacheKey);
if (cached) {
interfaceProtectedPreparationCache.delete(cacheKey);
interfaceProtectedPreparationCache.set(cacheKey,cached);
return cached;
}
}
const replacements = [];
const reserveMatcher = (matcher,prefix) => {
prepared = prepared.replace(matcher,match => {
const token = `PSN${prefix}XQ${replacements.length}TOKEN`;
replacements.push({token,value:match});
return token;
});
};
const reserve = (value,prefix) => {
const cleanValue = String(value || '');
if (!cleanValue) return;
reserveMatcher(new RegExp(escapeInterfaceTranslationRegExp(cleanValue),'gi'),prefix);
};

reserve(owner,'OWNER');
getInterfaceProtectedTermMatchers().forEach(matcher => reserveMatcher(matcher,'BRAND'));
interfaceProtectedWordMatchers.forEach(matcher => reserveMatcher(matcher,'TERM'));
reserveMatcher(/\/(?:kick|unspam|ban|unban|role|resetpassword|clean|reload)\b/gi,'CMD');
reserveMatcher(/\/(?:dev_[A-Za-z0-9._-]+)(?:\/[A-Za-z0-9 ._~!$&'()+,;=@%\-\[\]]+)*\/?/gi,'PATH');
reserveMatcher(/\b(?:\d{1,3}\.){3}\d{1,3}(?::\d+)?\b/g,'IP');
reserveMatcher(/\b(?:[0-9A-F]{2}[:-]){5}[0-9A-F]{2}\b/gi,'MAC');
reserveMatcher(/\b(?:[A-Z]{4}\d{5}|[A-Z]{2}\d{4}-[A-Z]{4}\d{5})\b/g,'TITLEID');
reserveMatcher(/\b\d+(?:[.,]\d+)?\s?(?:bytes?|KB|MB|GB|TB|FPS|Hz|MHz|GHz|RPM|°C|%)\b/gi,'MEASURE');

const restoreMatchers = replacements.map(item => ({
matcher:new RegExp(escapeInterfaceTranslationRegExp(item.token),'gi'),value:item.value
}));
const result = {
source:prepared,
restore(value) {
let restored = String(value || '');
restoreMatchers.forEach(item => {
restored = restored.replace(item.matcher,item.value);
});
return restored;
}
};
if (cacheKey !== null && prepared.length <= 4096) {
interfaceProtectedPreparationCache.set(cacheKey,result);
if (interfaceProtectedPreparationCache.size > 256) {
interfaceProtectedPreparationCache.delete(interfaceProtectedPreparationCache.keys().next().value);
}
}
return result;
}

window.getImmediateInterfaceDisplayText = function(source,host = null) {
const text = String(source || '');
if (!state.enabled || !state.target || state.target === 'en') return text;
const protectedSource = prepareInterfaceProtectedTranslation(text,host);
loadInterfaceTranslationCache(state.target);
const key = normalizeInterfaceSourceText(protectedSource.source);
if (!Object.prototype.hasOwnProperty.call(state.cache,key)) return '';
return protectedSource.restore(state.cache[key]);
};

window.resolveInterfaceDisplayText = function(source,host = null) {
const text = String(source || '');
if (!state.enabled || !state.target || state.target === 'en') return Promise.resolve(text);
const protectedSource = prepareInterfaceProtectedTranslation(text,host);
return translateCached(protectedSource.source,state.target)
.then(translated => protectedSource.restore(translated || protectedSource.source))
.catch(() => text);
};

window.warmPsnWelcomeMessageTranslations = function() {
if (!state.enabled || !state.target || state.target === 'en') return;
const fakeHost = document.createElement('span');
const previewName = 'PSNPreviewUser';
fakeHost.setAttribute('data-interface-owner-name',encodeURIComponent(previewName));
[
'Welcome to NoPayStation™ Network Database',
'Welcome Back to NoPayStation™ Network Database',
`Logging in as ${previewName}...`,
'Preparing your session...'
].forEach(source => window.resolveInterfaceDisplayText(source,fakeHost).catch(() => {}));
};

function translateTextNode(node,target,generation,options = {}) {
if (!node || node.nodeType !== Node.TEXT_NODE || state.pendingNodes.has(node) || shouldSkipNode(node)) return;
const parent = node.parentElement;
if (parent && parent.tagName === 'OPTION') return;
const allowHidden = options.allowHidden === true;
const skipFit = options.skipFit === true;
if (!parent || !parent.isConnected) return;

const current = String(node.nodeValue || '');
const existing = state.textRecords.get(node);
const pendingOriginal = existing && existing.target === target ? existing.pendingOriginal:'';
if (existing && existing.target === target && current === existing.translated && !pendingOriginal) return;

const sourceValue = pendingOriginal || (existing && current === existing.translated ? existing.original:current);
const match = sourceValue.match(/^(\s*)([\s\S]*?)(\s*)$/);
const leading = match ? match[1]:'';
const core = match ? match[2]:sourceValue;
const trailing = match ? match[3]:'';
if (!shouldTranslateInterfaceText(core,node) || (!allowHidden && !isElementVisible(parent))) return;

captureInterfaceFixedCard(node);
const protectedSource = prepareInterfaceProtectedTranslation(core,node);
state.pendingNodes.add(node);
enqueueInterfaceTranslation({
node,
source:protectedSource.source,
target,
generation,
apply:translated => {
const latest = state.textRecords.get(node);
if (latest && latest.pendingOriginal && latest.pendingOriginal !== sourceValue) {
setTimeout(() => scheduleInterfaceTranslationScan(node.parentElement),0);
return;
}
const translatedCore = protectedSource.restore(String(translated || ''));
const next = leading + translatedCore + trailing;
state.textRecords.set(node,{original:sourceValue,translated:next,target,pendingOriginal:''});
node.nodeValue = next;
if (!skipFit) {
fitCompactInterfaceLabel(node);
fitFixedInterfaceLabelForNode(node);
}
fitInterfaceFixedCardForNode(node);
}
});
}

function translateSelectOption(option,target,generation) {
if (!option || option.nodeType !== Node.ELEMENT_NODE || option.tagName !== 'OPTION') return;
if (state.pendingNodes.has(option) || shouldSkipNode(option)) return;

const current = String(option.textContent || '');
const existing = state.optionRecords.get(option);
if (existing && existing.target === target && current === existing.translated) return;

const source = existing && current === existing.translated ? existing.original:current;
if (!shouldTranslateInterfaceText(source,option)) return;
const protectedSource = prepareInterfaceProtectedTranslation(source,option);

state.pendingNodes.add(option);
enqueueInterfaceTranslation({
node:option,
source:protectedSource.source,
target,
generation,
apply:translated => {
const restoredTranslation = protectedSource.restore(String(translated || ''));
state.optionRecords.set(option,{original:source,translated:restoredTranslation,target});
option.textContent = restoredTranslation;
const select = option.parentElement;
if (select && select.tagName === 'SELECT') {
select.setAttribute('data-interface-options-translated',target);
}
}
});
}

function translateSelectOptions(select,target,generation) {
if (!select || select.nodeType !== Node.ELEMENT_NODE || select.tagName !== 'SELECT') return;
if (shouldSkipNode(select)) return;
Array.from(select.options || []).forEach(option => translateSelectOption(option,target,generation));
}

function applyImmediateInterfaceTranslationToAttribute(el,attr,target,checked = false) {
if (!checked && (!el || el.nodeType !== Node.ELEMENT_NODE || shouldSkipNode(el) || !el.hasAttribute(attr))) return false;
const current = el.getAttribute(attr) || '';
const records = state.attributeRecords.get(el) || {};
const existing = records[attr];
if (existing && existing.target === target && current === existing.translated) return true;
const source = existing && current === existing.translated ? existing.original:current;
if (!shouldTranslateInterfaceText(source,el)) return false;
const protectedSource = prepareInterfaceProtectedTranslation(source,el);
const immediate = getImmediateInterfaceTranslation(protectedSource.source,target);
if (!immediate) return false;
const restoredTranslation = protectedSource.restore(String(immediate || ''));
records[attr] = {original:source,translated:restoredTranslation,target};
state.attributeRecords.set(el,records);
if (current !== restoredTranslation) el.setAttribute(attr,restoredTranslation);
return true;
}

const INTERFACE_TRANSLATION_ATTRIBUTES = ['placeholder','data-placeholder','title','aria-label'];

function translateElementAttributes(el,target,generation,options = {}) {
const allowHidden = options.allowHidden === true;
if (!el || el.nodeType !== Node.ELEMENT_NODE || !el.isConnected) return;
let checked = false;
for (const attr of INTERFACE_TRANSLATION_ATTRIBUTES) {
if (!el.hasAttribute(attr)) continue;
if (!checked) {
if (shouldSkipNode(el) || (!allowHidden && !options.visibilityChecked && !isElementVisible(el))) return;
checked = true;
}
if (applyImmediateInterfaceTranslationToAttribute(el,attr,target,true)) continue;
const current = el.getAttribute(attr) || '';
const elementRecords = state.attributeRecords.get(el) || {};
const existing = elementRecords[attr];
const source = existing && current === existing.translated ? existing.original:current;
if (!shouldTranslateInterfaceText(source,el)) continue;
const protectedSource = prepareInterfaceProtectedTranslation(source,el);
enqueueInterfaceTranslation({
node:el,
source:protectedSource.source,
target,
generation,
apply:translated => {
const restoredTranslation = protectedSource.restore(String(translated || ''));
const records = state.attributeRecords.get(el) || {};
records[attr] = {original:source,translated:restoredTranslation,target};
state.attributeRecords.set(el,records);
el.setAttribute(attr,restoredTranslation);
}
});
}
}

function applyImmediateInterfaceTranslationToTextNode(node,target,options = {}) {
if (!node || node.nodeType !== Node.TEXT_NODE || (!options.skipChecked && shouldSkipNode(node))) return false;
const skipFit = options.skipFit === true;
const parent = node.parentElement;
if (!parent || !parent.isConnected) return false;
if (parent.tagName === 'OPTION') return false;
const current = String(node.nodeValue || '');
const existing = state.textRecords.get(node);
if (existing && current === existing.translated && !existing.pendingOriginal) return true;

const match = current.match(/^(\s*)([\s\S]*?)(\s*)$/);
const leading = match ? match[1]:'';
const core = match ? match[2]:current;
const trailing = match ? match[3]:'';
if (!shouldTranslateInterfaceText(core,node)) return false;

captureInterfaceFixedCard(node);
const protectedSource = prepareInterfaceProtectedTranslation(core,node);
let immediate = getImmediateInterfaceTranslation(protectedSource.source,target);
if (immediate) immediate = protectedSource.restore(String(immediate || ''));
if (!immediate && existing && existing.target === target) {
immediate = deriveInterfaceDynamicTranslation(existing.original,existing.translated,current);
}
if (immediate) {
const next = leading + immediate + trailing;
state.textRecords.set(node,{original:current,translated:next,target,pendingOriginal:''});
node.nodeValue = next;
if (!skipFit) {
fitCompactInterfaceLabel(node);
fitFixedInterfaceLabelForNode(node);
}
fitInterfaceFixedCardForNode(node);
return true;
}

if (existing && existing.target === target && existing.translated) {
state.textRecords.set(node,{...existing,pendingOriginal:current});
node.nodeValue = existing.translated;
}
return false;
}

function applyImmediateInterfaceTranslations(root) {
if (!state.enabled || !root) return;
const target = state.target;
if (root.nodeType === Node.TEXT_NODE) {
applyImmediateInterfaceTranslationToTextNode(root,target);
return;
}
const base = root.nodeType === Node.ELEMENT_NODE ? root:null;
if (!base || shouldSkipNode(base)) return;
const walker = document.createTreeWalker(base,NodeFilter.SHOW_ELEMENT | NodeFilter.SHOW_TEXT,{
acceptNode(node) {
if (node.nodeType === Node.ELEMENT_NODE) {
// The base was checked above. Reject an excluded subtree
// once instead of checking every text node under it.
try {return node.matches(INTERFACE_TRANSLATE_SKIP_SELECTOR) ? NodeFilter.FILTER_REJECT:NodeFilter.FILTER_SKIP;}
catch (err) {return NodeFilter.FILTER_SKIP;}
}
return NodeFilter.FILTER_ACCEPT;
}
});
let node = walker.nextNode();
while (node) {
applyImmediateInterfaceTranslationToTextNode(node,target);
node = walker.nextNode();
}
}

function scanNewBrowseCardInterfaceFast(card) {
if (!state.enabled || !card || card.nodeType !== Node.ELEMENT_NODE || !card.isConnected) return false;
if (!card.matches?.(INTERFACE_TRANSLATE_FAST_CARD_SELECTOR)) return false;
const target = state.target;
const generation = state.generation;
if (!target || target === 'en') return true;

const walker = document.createTreeWalker(card,NodeFilter.SHOW_TEXT,{
acceptNode(node) {
return shouldSkipNode(node) ? NodeFilter.FILTER_REJECT:NodeFilter.FILTER_ACCEPT;
}
});
let textNode = walker.nextNode();
while (textNode) {
if (!applyImmediateInterfaceTranslationToTextNode(textNode,target,{skipFit:true,skipChecked:true})) {
translateTextNode(textNode,target,generation,{allowHidden:true,skipFit:true});
}
textNode = walker.nextNode();
}

const attributeSelector = '[placeholder],[data-placeholder],[title],[aria-label]';
if (card.matches(attributeSelector)) translateElementAttributes(card,target,generation,{allowHidden:true});
card.querySelectorAll(attributeSelector).forEach(el => translateElementAttributes(el,target,generation,{allowHidden:true}));
return true;
}

function scanEagerInterfaceRoot(root) {
if (!state.enabled || !root) return;
const target = state.target;
const generation = state.generation;
const base = root.nodeType === Node.TEXT_NODE ? root.parentElement:root;
if (!base || !base.isConnected || shouldSkipNode(base)) return;

applyImmediateInterfaceTranslations(base);
const walker = document.createTreeWalker(base,NodeFilter.SHOW_TEXT | NodeFilter.SHOW_ELEMENT,{
acceptNode(node) {
if (node !== base && shouldSkipNode(node)) return NodeFilter.FILTER_REJECT;
return NodeFilter.FILTER_ACCEPT;
}
});
let node = walker.currentNode;
while (node) {
if (node.nodeType === Node.TEXT_NODE) translateTextNode(node,target,generation,{allowHidden:true});
else if (node.nodeType === Node.ELEMENT_NODE) {
translateElementAttributes(node,target,generation,{allowHidden:true});
if (node.tagName === 'SELECT') translateSelectOptions(node,target,generation);
else if (node.tagName === 'OPTION') translateSelectOption(node,target,generation);
}
node = walker.nextNode();
}
}

function warmInterfaceTranslationCacheOnly(root) {
if (!state.enabled || !root || !root.isConnected || state.target === 'en') return;
const walker = document.createTreeWalker(root,NodeFilter.SHOW_TEXT,{
acceptNode(node) {
return shouldSkipNode(node) ? NodeFilter.FILTER_REJECT:NodeFilter.FILTER_ACCEPT;
}
});
let node = walker.nextNode();
while (node) {
const source = String(node.nodeValue || '').trim();
if (shouldTranslateInterfaceText(source,node)) {
window.resolveInterfaceDisplayText(source,node.parentElement).catch(() => {});
}
node = walker.nextNode();
}
}

function warmEagerInterfaceRoots() {
if (!state.enabled || !document.querySelectorAll) return;
document.querySelectorAll(INTERFACE_TRANSLATE_EAGER_ROOT_SELECTOR).forEach(scanEagerInterfaceRoot);

const exploreSideCards = document.querySelector('#view-explore .explore-right-col');
if (exploreSideCards) warmInterfaceTranslationCacheOnly(exploreSideCards);
}
window.warmEagerInterfaceRoots = warmEagerInterfaceRoots;

function scanVisibleInterface(root) {
if (!state.enabled || !root) return;
const target = state.target;
const generation = state.generation;
const base = root.nodeType === Node.TEXT_NODE ? root.parentElement:root;
if (!base || shouldSkipNode(base)) return;

const walker = document.createTreeWalker(base,NodeFilter.SHOW_TEXT | NodeFilter.SHOW_ELEMENT,{
acceptNode(node) {
if (node !== base && shouldSkipNode(node)) return NodeFilter.FILTER_REJECT;
if (node.nodeType === Node.ELEMENT_NODE && node !== base && !isElementVisible(node)) return NodeFilter.FILTER_REJECT;
return NodeFilter.FILTER_ACCEPT;
}
});
let node = walker.currentNode;
while (node) {
if (node.nodeType === Node.TEXT_NODE) translateTextNode(node,target,generation);
else if (node.nodeType === Node.ELEMENT_NODE) {
translateElementAttributes(node,target,generation,{visibilityChecked:node !== base});
if (node.tagName === 'SELECT') translateSelectOptions(node,target,generation);
else if (node.tagName === 'OPTION') translateSelectOption(node,target,generation);
}
node = walker.nextNode();
}
}

function isExploreInterfaceTranslationRoot(root) {
const base = root && root.nodeType === Node.TEXT_NODE ? root.parentElement:root;
return !!(base && base.nodeType === Node.ELEMENT_NODE && base.id === 'view-explore');
}

function cancelExploreInterfaceTranslationScan() {
state.exploreScanToken = (Number(state.exploreScanToken) || 0) + 1;
if (state.exploreScanHandle !== null) {
try {
if (state.exploreScanHandleType === 'idle' && typeof cancelIdleCallback === 'function') cancelIdleCallback(state.exploreScanHandle);
else if (state.exploreScanHandleType === 'raf' && typeof cancelAnimationFrame === 'function') cancelAnimationFrame(state.exploreScanHandle);
else clearTimeout(state.exploreScanHandle);
} catch (err) {}
}
state.exploreScanHandle = null;
state.exploreScanHandleType = '';
state.exploreScanRoot = null;
}

function scanExploreInterfacePriority(root) {
if (!state.enabled || !root || !root.isConnected || !isElementVisible(root)) return;
const seen = new Set();
const process = el => {
if (!el || !el.isConnected || seen.has(el) || shouldSkipNode(el) || !isElementVisible(el)) return;
seen.add(el);
applyImmediateInterfaceTranslations(el);
scanVisibleInterface(el);
};
try {
root.querySelectorAll(INTERFACE_TRANSLATE_EXPLORE_PRIORITY_SELECTOR).forEach(process);
} catch (err) {}
}

function scheduleExploreInterfaceTranslationScan(root) {
if (!state.enabled || !root || !root.isConnected || state.target === 'en') return;
cancelExploreInterfaceTranslationScan();
const token = state.exploreScanToken;
const generation = state.generation;
const target = state.target;
state.exploreScanRoot = root;

const walker = document.createTreeWalker(root,NodeFilter.SHOW_TEXT | NodeFilter.SHOW_ELEMENT,{
acceptNode(node) {
if (node !== root && shouldSkipNode(node)) return NodeFilter.FILTER_REJECT;
if (node.nodeType === Node.ELEMENT_NODE && node !== root && !isElementVisible(node)) return NodeFilter.FILTER_REJECT;
return NodeFilter.FILTER_ACCEPT;
}
});
let node = walker.currentNode;

const scheduleNext = (first = false) => {
if (token !== state.exploreScanToken || generation !== state.generation || !state.enabled || !root.isConnected || document.hidden) return;
if (first && typeof requestAnimationFrame === 'function') {
state.exploreScanHandleType = 'raf';
state.exploreScanHandle = requestAnimationFrame(runSlice);
return;
}
if (typeof requestIdleCallback === 'function') {
state.exploreScanHandleType = 'idle';
state.exploreScanHandle = requestIdleCallback(runSlice,{timeout:80});
} else {
state.exploreScanHandleType = 'timeout';
state.exploreScanHandle = setTimeout(runSlice,16);
}
};

const runSlice = deadline => {
state.exploreScanHandle = null;
state.exploreScanHandleType = '';
if (token !== state.exploreScanToken || generation !== state.generation || !state.enabled || state.target !== target || !root.isConnected || document.hidden) return;

const started = performance && typeof performance.now === 'function' ? performance.now():Date.now();
let processed = 0;
while (node) {
const current = node;
node = walker.nextNode();
if (current.nodeType === Node.TEXT_NODE) {
if (!applyImmediateInterfaceTranslationToTextNode(current,target,{skipFit:true})) {
translateTextNode(current,target,generation,{skipFit:true});
}
} else if (current.nodeType === Node.ELEMENT_NODE) {
translateElementAttributes(current,target,generation);
if (current.tagName === 'SELECT') translateSelectOptions(current,target,generation);
else if (current.tagName === 'OPTION') translateSelectOption(current,target,generation);
}
processed++;
const now = performance && typeof performance.now === 'function' ? performance.now():Date.now();
const idleLow = deadline && typeof deadline.timeRemaining === 'function' && !deadline.didTimeout && deadline.timeRemaining() < 1;
if (processed >= INTERFACE_TRANSLATE_EXPLORE_SLICE_MAX_NODES || (now - started) >= INTERFACE_TRANSLATE_EXPLORE_SLICE_BUDGET_MS || idleLow) break;
}

if (node) scheduleNext(false);
else if (token === state.exploreScanToken) {
state.exploreScanRoot = null;
state.exploreScanHandle = null;
state.exploreScanHandleType = '';
}
};

scheduleNext(true);
}

function scheduleInterfaceTranslationScan(root) {
if (!state.enabled) return;
const candidate = root && root.nodeType === Node.TEXT_NODE ? root.parentElement:root;
if (isExploreInterfaceTranslationRoot(candidate)) {
scheduleExploreInterfaceTranslationScan(candidate);
return;
}
if (candidate && candidate.isConnected) state.pendingRoots.add(candidate);
if (state.scanTimer) return;
state.scanTimer = setTimeout(() => {
state.scanTimer = null;
const roots = [];
for (const root of state.pendingRoots) if (root && root.isConnected) roots.push(root);
state.pendingRoots.clear();
if (!roots.length) return;
const queuedRoots = new Set(roots);
roots.forEach(root => {
for (let ancestor = root.parentNode;ancestor;ancestor = ancestor.parentNode) {
if (queuedRoots.has(ancestor)) return;
}
scanVisibleInterface(root);
});
},28);
}
window.scheduleInterfaceTranslationScan = scheduleInterfaceTranslationScan;

function restoreInterfaceTranslations() {
window.finishPsnAccentTextReveals?.();
state.textRecords.forEach((record,node) => {
if (node && node.isConnected) node.nodeValue = record.original;
});
state.attributeRecords.forEach((records,el) => {
if (!el || !el.isConnected) return;
Object.entries(records).forEach(([attr,record]) => el.setAttribute(attr,record.original));
});
state.optionRecords.forEach((record,option) => {
if (option && option.isConnected) {
option.textContent = record.original;
option.parentElement?.removeAttribute('data-interface-options-translated');
}
});
state.textRecords.clear();
state.attributeRecords.clear();
state.optionRecords.clear();
cancelInterfaceLabelFitSchedule();
cancelNativeFixedInterfaceLabelFits();
pendingInterfaceLabelFits.clear();
clearInterfaceTranslationQueue();
state.pendingNodes = new WeakSet();
document.querySelectorAll('.sidebar-menu .interface-compact-label').forEach(label => {
label.style.fontSize = '';
label.style.letterSpacing = '';
label.removeAttribute('title');
});
document.querySelectorAll('.interface-compact-label:not([data-sidebar-press-label])').forEach(label => {
const parent = label.parentNode;
if (!parent) return;
while (label.firstChild) parent.insertBefore(label.firstChild,label);
label.remove();
});
document.querySelectorAll('.license-pack-card-title').forEach(label => {
label.style.fontSize = '';
label.style.letterSpacing = '';
label.removeAttribute('title');
});
restoreAllInterfaceFixedCards();
scheduleInterfaceTranslationLayoutRefresh();
}

function refreshCountryLanguageUi() {
try {
// Country data is locale-keyed; closed lists are built on their actual opening.
const picker = document.getElementById('new-psn-country-picker');
if (picker && typeof setNewProfileCountry === 'function') setNewProfileCountry(picker.dataset.value || getImmediateProfileCountrySuggestion(),false);
const countrySearch = document.getElementById('new-psn-country-search');
if (picker?.classList.contains('is-open') && countrySearch && typeof window.filterNewProfileCountryPicker === 'function') window.filterNewProfileCountryPicker(countrySearch.value || '');
const countryDialog = document.getElementById('modal-sys-profile-country');
const profileSearch = document.getElementById('profile-country-dialog-search');
if (countryDialog?.style.display === 'flex' && countryDialog.getAttribute('aria-hidden') !== 'true' &&
profileSearch && typeof window.filterProfileCountryDialog === 'function') window.filterProfileCountryDialog(profileSearch.value || '');
const activeName = String(localStorage.getItem('psn_username') || '');
const profileModal = document.getElementById('modal-sys-profile');
if (profileModal && profileModal.classList.contains('active') && typeof renderProfileCountry === 'function') {
const profileName = String(profileModal.dataset.profileUsername || activeName);
const isMe = !!activeName && profileName === activeName;
let sourceUser = null;
if (isMe) {
const ownCountry = loadState(STORAGE_KEY_PROFILE_COUNTRY);
sourceUser = {countryCode:ownCountry,settingsData:{countryCode:ownCountry}};
} else {
const pools = [window.currentOnlineList,window.globalSearchResults,window.friendsList];
for (const pool of pools) {
if (!Array.isArray(pool)) continue;
sourceUser = pool.find(user => String(user && (user.name || user) || '') === profileName) || null;
if (sourceUser) break;
}
}
renderProfileCountry(profileName,sourceUser,isMe);
}
if (typeof isOnlinePlayersModalVisible === 'function' && isOnlinePlayersModalVisible()) renderOnlineList();
} catch (err) {}
}

function isInterfaceTranslationVisibilityHost(el) {
if (!el || el.nodeType !== Node.ELEMENT_NODE) return false;
try {return el.matches(INTERFACE_TRANSLATE_VISIBILITY_HOST_SELECTOR);}
catch (err) {return false;}
}

function scheduleInterfaceTranslationAfterUiChange(root = null) {
if (!state.enabled) return;
const activeView = typeof getCurrentPsnViewElement === 'function' ? getCurrentPsnViewElement():null;
const candidate = root && root !== document.body && root.isConnected ? root:(activeView || Array.from(state.contextRoots || [])[0] || null);
if (!candidate) return;
requestAnimationFrame(() => {
if (candidate.isConnected) scheduleInterfaceTranslationScan(candidate);
});
clearTimeout(state.postUiTimer);
state.postUiTimer = setTimeout(() => {
if (candidate.isConnected) scheduleInterfaceTranslationScan(candidate);
},160);
}
window.scheduleInterfaceTranslationAfterUiChange = scheduleInterfaceTranslationAfterUiChange;

function installInterfaceTranslationUiHooks() {
if (state.uiHooksInstalled) return;
state.uiHooksInstalled = true;

document.addEventListener('change',event => {
if (!state.enabled) return;
const select = event.target && event.target.tagName === 'SELECT' ? event.target:null;
if (select) scheduleInterfaceTranslationScan(select);
},true);


const scheduleCurrentInterfaceViewTranslation = () => {
if (!state.enabled) return;
const visibleView = typeof getCurrentPsnViewElement === 'function' ? getCurrentPsnViewElement():null;
refreshInterfaceTranslationContext(visibleView,{immediate:true,scan:true});
};
window.addEventListener('popstate',scheduleCurrentInterfaceViewTranslation);
window.addEventListener('hashchange',scheduleCurrentInterfaceViewTranslation);
window.addEventListener('resize',() => {
if (!state.enabled || !state.fixedCardRecords.size) return;
clearTimeout(state.fixedCardResizeTimer);
state.fixedCardResizeTimer = setTimeout(() => {
try {window.refitInterfaceFixedCards();} catch (err) {}
},120);
},{passive:true});
}

function disconnectInterfaceTranslationObservers() {
if (state.observer) state.observer.disconnect();
state.observer = null;
if (state.portalObserver) state.portalObserver.disconnect();
state.portalObserver = null;
state.contextRoots.clear();
if (state.visibilityObservers && state.visibilityObservers.size) {
state.visibilityObservers.forEach(observer => {try {observer.disconnect();} catch (err) {}});
state.visibilityObservers.clear();
}
}

function observeInterfaceTranslationVisibilityHosts(root = null) {
if (!window.MutationObserver || !root) return;
if (!state.visibilityObservers) state.visibilityObservers = new Map();
const register = host => {
if (!host || host.nodeType !== Node.ELEMENT_NODE || state.visibilityObservers.has(host) || !isInterfaceTranslationVisibilityHost(host)) return;
let wasVisible = isElementVisible(host);
const observer = new MutationObserver(() => {
if (!host.isConnected) return;
const visible = isElementVisible(host);
if (state.enabled && visible && !wasVisible) {
scheduleInterfaceTranslationScan(host);
if (host.matches?.(INTERFACE_TRANSLATE_GLOBAL_VISIBILITY_HOST_SELECTOR)) scheduleInterfaceTranslationContextRefresh();
} else if (state.enabled && !visible && wasVisible && host.matches?.(INTERFACE_TRANSLATE_GLOBAL_VISIBILITY_HOST_SELECTOR)) {
scheduleInterfaceTranslationContextRefresh();
}
wasVisible = visible;
});
observer.observe(host,{attributes:true,attributeFilter:['class','style','hidden','open','aria-hidden']});
observer.psnResetVisibility = () => {wasVisible = isElementVisible(host);};
state.visibilityObservers.set(host,observer);
};
if (root.nodeType === Node.ELEMENT_NODE) register(root);
if (root.nodeType === Node.ELEMENT_NODE && root.id === 'view-explore') return;
if (root.querySelectorAll && (root.nodeType !== Node.ELEMENT_NODE || root.firstElementChild)) root.querySelectorAll(INTERFACE_TRANSLATE_VISIBILITY_HOST_SELECTOR).forEach(register);
}

function observeGlobalInterfaceTranslationVisibilityHosts() {
if (!document.querySelectorAll) return;
document.querySelectorAll(INTERFACE_TRANSLATE_GLOBAL_VISIBILITY_HOST_SELECTOR).forEach(host => {
if (host.closest?.('[id^="view-"]')) return;
observeInterfaceTranslationVisibilityHosts(host);
});
}

function cleanupInterfaceTranslationVisibilityHosts() {
if (!state.visibilityObservers || !state.visibilityObservers.size) return;
state.visibilityObservers.forEach((observer,host) => {
if (host && host.isConnected) return;
try {observer.disconnect();} catch (err) {}
state.visibilityObservers.delete(host);
});
}

function getInterfaceTranslationContextRoots(preferredView = null) {
const roots = new Set();
const activeView = preferredView && preferredView.isConnected ? preferredView:(typeof getCurrentPsnViewElement === 'function' ? getCurrentPsnViewElement():null);
const push = root => {
if (!root || roots.has(root) || root.nodeType !== Node.ELEMENT_NODE || !root.isConnected || !isElementVisible(root) || shouldSkipNode(root)) return;
roots.add(root);
};

if (!hasAuthenticatedInterfaceTranslationUser()) {
push(document.getElementById('ps5-boot-container'));
} else {
document.querySelectorAll(INTERFACE_TRANSLATE_APP_CHROME_SELECTOR).forEach(push);
push(activeView);
}

document.querySelectorAll(INTERFACE_TRANSLATE_GLOBAL_VISIBILITY_HOST_SELECTOR).forEach(host => {
if (activeView && activeView.contains(host)) return;
push(host);
});

return Array.from(roots).filter(root => {
for (let parent = root.parentElement;parent;parent = parent.parentElement) {
if (roots.has(parent)) return false;
}
return true;
});
}

window.isPsnInterfaceTranslationNodePending = node => state.enabled && state.pendingNodes.has(node);
function scheduleDetachedInterfaceTranslationCleanup() {
if (state.detachedCleanupTimer || !(state.textRecords.size || state.attributeRecords.size || state.optionRecords.size || state.fixedCardRecords.size)) return;
state.detachedCleanupTimer = setTimeout(() => {
state.detachedCleanupTimer = null;
if (!state.enabled) return;
state.textRecords.forEach((record,node) => {
if (node.isConnected || window.psnIsAccentTextTemporarilyDetached?.(node)) return;
if (node.nodeValue === record.translated) node.nodeValue = record.pendingOriginal || record.original;
state.textRecords.delete(node);
});
state.attributeRecords.forEach((records,el) => {
if (el.isConnected) return;
Object.entries(records).forEach(([attr,record]) => {
if (el.getAttribute(attr) === record.translated) el.setAttribute(attr,record.original);
});
state.attributeRecords.delete(el);
});
state.optionRecords.forEach((record,option) => {
if (option.isConnected) return;
if (option.textContent === record.translated) option.textContent = record.original;
state.optionRecords.delete(option);
});
state.fixedCardRecords.forEach((record,card) => {
if (!card.isConnected) restoreInterfaceFixedCardRecord(record,true);
});
},64);
}

window.schedulePsnInterfaceDetachedCleanup = scheduleDetachedInterfaceTranslationCleanup;

function removedInterfaceNodesNeedCleanup(nodes) {
for (const node of nodes || []) {
if (node?.nodeType === 1 && node.getAttribute('data-psn-transient-visual') === '1') continue;
if (!window.psnIsAccentTextTemporarilyDetached?.(node) && !node?.classList?.contains('psn-accent-reveal-text')) return true;
}
return false;
}

function handleInterfaceTranslationMutations(mutations) {
if (!state.enabled) return;
let removedVisibilityHost = false;
let removedElements = false;
const seenText = new Set();
const seenElements = new Set();
const seenAttributes = new Map();
for (const mutation of mutations) {
if (mutation.type === 'characterData') {
const target = mutation.target;
if (!target?.isConnected || seenText.has(target) || !normalizeInterfaceSourceText(target.nodeValue || '')) continue;
seenText.add(target);
if (!applyImmediateInterfaceTranslationToTextNode(target,state.target)) {
scheduleInterfaceTranslationScan(target.parentElement);
}
continue;
}
if (mutation.type === 'attributes') {
const target = mutation.target;
if (!target?.isConnected) continue;
const attr = mutation.attributeName || '';
let attrs = seenAttributes.get(target);
if (!attrs) {attrs = new Set();seenAttributes.set(target,attrs);}
if (attrs.has(attr)) continue;
attrs.add(attr);
if (!applyImmediateInterfaceTranslationToAttribute(target,attr,state.target)) scheduleInterfaceTranslationScan(target);
continue;
}
if (mutation.addedNodes && mutation.addedNodes.length) {
mutation.addedNodes.forEach(node => {
if (!node || !node.isConnected) return;
if (node.nodeType === Node.TEXT_NODE) {
if (seenText.has(node) || !normalizeInterfaceSourceText(node.nodeValue || '')) return;
seenText.add(node);
if (!applyImmediateInterfaceTranslationToTextNode(node,state.target)) scheduleInterfaceTranslationScan(node.parentElement);
return;
}
if (node.nodeType !== Node.ELEMENT_NODE || seenElements.has(node) || shouldSkipNode(node)) return;
seenElements.add(node);
if (scanNewBrowseCardInterfaceFast(node)) return;
observeInterfaceTranslationVisibilityHosts(node);
applyImmediateInterfaceTranslations(node);
scheduleInterfaceTranslationScan(node);
});
}
if (!removedElements && mutation.removedNodes?.length && removedInterfaceNodesNeedCleanup(mutation.removedNodes)) removedElements = true;
if (!removedVisibilityHost && mutation.removedNodes && mutation.removedNodes.length) {
for (const node of mutation.removedNodes) {
if (!node || node.nodeType !== Node.ELEMENT_NODE || node.isConnected || node.classList?.contains('psn-accent-reveal-text') || node.getAttribute('data-psn-transient-visual') === '1') continue;
if (state.visibilityObservers?.has(node) || node.matches?.(INTERFACE_TRANSLATE_VISIBILITY_HOST_SELECTOR) || (node.firstElementChild && node.querySelector?.(INTERFACE_TRANSLATE_VISIBILITY_HOST_SELECTOR))) {
removedVisibilityHost = true;
break;
}
}
}
}
if (removedVisibilityHost) cleanupInterfaceTranslationVisibilityHosts();
if (removedElements) scheduleDetachedInterfaceTranslationCleanup();
}

function handleInterfaceTranslationPortalMutations(mutations) {
if (!state.enabled) return;
let needsContextRefresh = false;
let removedElements = false;
for (const mutation of mutations) {
if (!mutation.addedNodes?.length && !mutation.removedNodes?.length) continue;
mutation.addedNodes?.forEach(node => {
if (!node || !node.isConnected || node.nodeType !== Node.ELEMENT_NODE || shouldSkipNode(node)) return;
observeInterfaceTranslationVisibilityHosts(node);
const isGlobalHost = node.matches?.(INTERFACE_TRANSLATE_GLOBAL_VISIBILITY_HOST_SELECTOR) || !!node.querySelector?.(INTERFACE_TRANSLATE_GLOBAL_VISIBILITY_HOST_SELECTOR);
if (isElementVisible(node)) {
applyImmediateInterfaceTranslations(node);
scheduleInterfaceTranslationScan(node);
}
if (isGlobalHost) needsContextRefresh = true;
});
if (!removedElements && mutation.removedNodes?.length && removedInterfaceNodesNeedCleanup(mutation.removedNodes)) removedElements = true;
mutation.removedNodes?.forEach(node => {
if (!node || node.nodeType !== Node.ELEMENT_NODE || node.classList?.contains('psn-accent-reveal-text') || node.getAttribute('data-psn-transient-visual') === '1') return;
if (state.contextRoots.has(node) || state.visibilityObservers?.has(node) || node.matches?.(INTERFACE_TRANSLATE_GLOBAL_VISIBILITY_HOST_SELECTOR)) needsContextRefresh = true;
});
}
if (needsContextRefresh) scheduleInterfaceTranslationContextRefresh();
if (removedElements) scheduleDetachedInterfaceTranslationCleanup();
}

function startInterfaceTranslationObserver(preferredView = null) {
if (!window.MutationObserver || document.hidden || !state.enabled || state.target === 'en') return;
const roots = getInterfaceTranslationContextRoots(preferredView);
if (state.observer && state.portalObserver && roots.length === state.contextRoots.size && roots.every(root => state.contextRoots.has(root))) {
cleanupInterfaceTranslationVisibilityHosts();
// Keep the same baseline as rebuilding the visibility observers.
state.visibilityObservers?.forEach(observer => observer.psnResetVisibility?.());
roots.forEach(observeInterfaceTranslationVisibilityHosts);
observeGlobalInterfaceTranslationVisibilityHosts();
return;
}
disconnectInterfaceTranslationObservers();
state.visibilityObservers = new Map();
state.contextRoots = new Set(roots);
state.observer = new MutationObserver(handleInterfaceTranslationMutations);
roots.forEach(root => {
observeInterfaceTranslationVisibilityHosts(root);
state.observer.observe(root,{
childList:true,
subtree:true,
characterData:true,
attributes:true,
attributeFilter:['placeholder','data-placeholder','title','aria-label']
});
});
observeGlobalInterfaceTranslationVisibilityHosts();

state.portalObserver = new MutationObserver(handleInterfaceTranslationPortalMutations);
state.portalObserver.observe(document.body,{childList:true});
}

function scheduleInterfaceTranslationContextRefresh(preferredView = null) {
if (!state.enabled || state.target === 'en' || document.hidden) return;
clearTimeout(state.contextRefreshTimer);
state.contextRefreshTimer = setTimeout(() => {
state.contextRefreshTimer = null;
refreshInterfaceTranslationContext(preferredView,{immediate:true,scan:true});
},0);
}

function refreshInterfaceTranslationContext(preferredView = null,options = {}) {
if (!state.enabled || state.target === 'en' || document.hidden) return false;
startInterfaceTranslationObserver(preferredView);
const roots = Array.from(state.contextRoots).filter(root => root && root.isConnected && isElementVisible(root));
let exploreRoot = null;
roots.forEach(root => {
if (isExploreInterfaceTranslationRoot(root)) {
exploreRoot = root;
return;
}
if (options.immediate !== false) applyImmediateInterfaceTranslations(root);
if (options.scan !== false) scheduleInterfaceTranslationScan(root);
});
if (exploreRoot) {
if (options.immediate !== false) scanExploreInterfacePriority(exploreRoot);
if (options.scan !== false) scheduleExploreInterfaceTranslationScan(exploreRoot);
} else {
cancelExploreInterfaceTranslationScan();
}
return !!roots.length;
}
window.refreshInterfaceTranslationContext = refreshInterfaceTranslationContext;

document.addEventListener('visibilitychange',() => {
if (!state.enabled || state.target === 'en') return;
if (document.hidden) {
disconnectInterfaceTranslationObservers();
cancelExploreInterfaceTranslationScan();
clearTimeout(state.scanTimer);
clearTimeout(state.postUiTimer);
state.scanTimer = null;
state.postUiTimer = null;
state.pendingRoots.clear();
return;
}
const visibleView = typeof getCurrentPsnViewElement === 'function' ? getCurrentPsnViewElement():null;
refreshInterfaceTranslationContext(visibleView,{immediate:true,scan:true});
},{passive:true});

function refreshInterfaceTranslationDependentUi() {
refreshCountryLanguageUi();
window.refitInterfaceSingleLineLabels(document);
try {if (typeof window.refreshHeaderClock === 'function') window.refreshHeaderClock();} catch (err) {}
try {if (typeof window.refreshChatInputPlaceholderTranslation === 'function') window.refreshChatInputPlaceholderTranslation();} catch (err) {}
try {if (typeof window.refreshChatHistoryLoadingTranslation === 'function') window.refreshChatHistoryLoadingTranslation();} catch (err) {}
try {if (typeof window.refreshChatDatePillLocale === 'function') window.refreshChatDatePillLocale();} catch (err) {}
}

function resetInterfaceTranslationPendingWork() {
flushInterfaceTranslationCaches();
cancelExploreInterfaceTranslationScan();
clearTimeout(state.scanTimer);
clearTimeout(state.postUiTimer);
clearTimeout(state.contextRefreshTimer);
state.scanTimer = null;
state.postUiTimer = null;
state.contextRefreshTimer = null;
state.pendingRoots.clear();
clearInterfaceTranslationQueue();
state.pendingNodes = new WeakSet();
state.activeRequests = 0;
}

function enableInterfaceTranslation() {
const target = window.getInterfaceTranslationTargetLang();
const locale = getDeviceInterfaceLocale();
const alreadyEnabledForTarget = state.enabled && state.target === target && state.locale === locale;

if (alreadyEnabledForTarget) {
document.documentElement.lang = locale || target;
document.body?.classList.add('interface-auto-translate-enabled');
refreshInterfaceTranslationDependentUi();
if (target !== 'en') {
installInterfaceTranslationUiHooks();
const visibleView = typeof getCurrentPsnViewElement === 'function' ? getCurrentPsnViewElement():null;
refreshInterfaceTranslationContext(visibleView,{immediate:true,scan:true});
warmEagerInterfaceRoots();
if (typeof window.warmNativeDialogTranslations === 'function') window.warmNativeDialogTranslations();
}
return;
}

if (state.enabled && (state.target !== target || state.locale !== locale)) {
disconnectInterfaceTranslationObservers();
restoreInterfaceTranslations();
}

state.generation++;
resetInterfaceTranslationPendingWork();
state.enabled = true;
state.target = target;
state.locale = locale;
document.documentElement.lang = locale || target;
document.body?.classList.add('interface-auto-translate-enabled');
refreshInterfaceTranslationDependentUi();
if (target !== 'en') {
installInterfaceTranslationUiHooks();
const visibleView = typeof getCurrentPsnViewElement === 'function' ? getCurrentPsnViewElement():null;
refreshInterfaceTranslationContext(visibleView,{immediate:true,scan:true});
warmEagerInterfaceRoots();
if (typeof window.warmPsnWelcomeMessageTranslations === 'function') window.warmPsnWelcomeMessageTranslations();
if (typeof window.refreshPsnWelcomeMessageTranslation === 'function') window.refreshPsnWelcomeMessageTranslation();
if (typeof window.warmNativeDialogTranslations === 'function') window.warmNativeDialogTranslations();
}
}

function disableInterfaceTranslation() {
if (!state.enabled) {
resetInterfaceTranslationPendingWork();
restoreInterfaceTranslations();
document.documentElement.lang = 'en';
document.body?.classList.remove('interface-auto-translate-enabled');
refreshInterfaceTranslationDependentUi();
return;
}

state.enabled = false;
state.generation++;
resetInterfaceTranslationPendingWork();
clearTimeout(state.fixedCardResizeTimer);
state.fixedCardResizeTimer = null;
disconnectInterfaceTranslationObservers();
restoreInterfaceTranslations();
if (typeof window.restorePsnWelcomeMessageSource === 'function') window.restorePsnWelcomeMessageSource();
document.documentElement.lang = 'en';
document.body?.classList.remove('interface-auto-translate-enabled');
refreshInterfaceTranslationDependentUi();
}

function setInterfaceAutoTranslateStatusContent(status,text) {
if (!status) return;
const label = ' ' + String(text || '');
const first = status.firstChild;
const last = status.lastChild;
if (status.childNodes.length === 2 && first.nodeName === 'I' && first.className === 'fas fa-language' && !first.hasChildNodes() && last.nodeType === 3 && last.nodeValue === label) return;
const icon = document.createElement('i');
icon.className = 'fas fa-language';
status.replaceChildren(icon,document.createTextNode(label));
}

function renderInterfaceAutoTranslateStatus(status,sourceText,enabled) {
if (!status) return;
const token = ++state.statusRenderToken;
const target = enabled ? getInterfaceTranslationTargetLang():'en';
const apply = value => {
if (token !== state.statusRenderToken || !status.isConnected) return;
setInterfaceAutoTranslateStatusContent(status,value || sourceText);
};

if (!enabled || target === 'en') {
apply(sourceText);
return;
}

const cacheKey = normalizeInterfaceSourceText(sourceText);
loadInterfaceTranslationCache(target);
if (Object.prototype.hasOwnProperty.call(state.cache,cacheKey)) {
apply(state.cache[cacheKey]);
return;
}

apply(sourceText);
translateCached(sourceText,target).then(apply).catch(() => apply(sourceText));
}

window.updateInterfaceAutoTranslateUi = function(options = {}) {
const sessionReady = hasAuthenticatedInterfaceTranslationUser();
const enabledPreference = window.isInterfaceAutoTranslateEnabled();
const targetLanguage = getInterfaceTranslationTargetLang();
const translationNeeded = targetLanguage !== 'en';
const enabled = enabledPreference && translationNeeded;
if (sessionReady) rememberStartupInterfaceAutoTranslatePreference(enabledPreference ? '1':'0');

const setting = document.getElementById('interface-auto-translate-setting');
const toggle = document.getElementById('interface-auto-translate-toggle');
const status = document.getElementById('interface-auto-translate-status');
if (setting) {
setting.classList.toggle('setting-unavailable',!translationNeeded);
setting.setAttribute('aria-disabled',(!translationNeeded || !sessionReady) ? 'true':'false');
}
if (toggle) {
toggle.checked = enabled;
toggle.disabled = !sessionReady || !translationNeeded;
}
if (status) {
const language = getInterfaceLanguageLabel(getDeviceInterfaceLocale());
const sourceStatus = !translationNeeded
? 'DEVICE LANGUAGE: ENGLISH'
:(enabledPreference
? 'DEVICE LANGUAGE: ' + language.toUpperCase()
:'OFF — ENGLISH INTERFACE');
renderInterfaceAutoTranslateStatus(status,sourceStatus,enabled);
}
if (enabled) enableInterfaceTranslation();
else disableInterfaceTranslation();
};

window.resetInterfaceTranslationForLoginScreen = function() {
const enabledPreference = getStartupInterfaceAutoTranslatePreference() !== '0';
const translationNeeded = getInterfaceTranslationTargetLang() !== 'en';
const enabled = enabledPreference && translationNeeded;
if (enabled) enableInterfaceTranslation();
else disableInterfaceTranslation();

const setting = document.getElementById('interface-auto-translate-setting');
const toggle = document.getElementById('interface-auto-translate-toggle');
const status = document.getElementById('interface-auto-translate-status');
if (setting) {
setting.classList.toggle('setting-unavailable',!translationNeeded);
setting.setAttribute('aria-disabled','true');
}
if (toggle) {
toggle.checked = enabled;
toggle.disabled = true;
}
state.statusRenderToken++;
if (status) {
const language = getInterfaceLanguageLabel(getDeviceInterfaceLocale());
const sourceStatus = !translationNeeded
? 'DEVICE LANGUAGE: ENGLISH'
:(enabledPreference
? 'DEVICE LANGUAGE: ' + language.toUpperCase()
:'OFF — ENGLISH INTERFACE');
renderInterfaceAutoTranslateStatus(status,sourceStatus,enabled);
}
};

window.setInterfaceAutoTranslateEnabled = function(enabled,options = {}) {
if (!hasAuthenticatedInterfaceTranslationUser() || getInterfaceTranslationTargetLang() === 'en') {
window.updateInterfaceAutoTranslateUi({silent:true});
return;
}
const value = enabled ? '1':'0';
saveState(STORAGE_KEY_INTERFACE_AUTO_TRANSLATE,value);
rememberStartupInterfaceAutoTranslatePreference(value);
if (options.sync !== false) {
if (typeof markProfileSettingsChanged === 'function') markProfileSettingsChanged();
else if (typeof queueRealtimeSettingsUpdate === 'function') queueRealtimeSettingsUpdate('interface_auto_translate');
}
window.updateInterfaceAutoTranslateUi();
if (options.silent !== true) {
if (enabled && typeof playUiSwitchOn === 'function') playUiSwitchOn();
if (!enabled && typeof playUiSwitchOff === 'function') playUiSwitchOff();
if (typeof triggerHapticFeedback === 'function') triggerHapticFeedback(18);
}
};

window.toggleInterfaceAutoTranslate = function() {
const toggle = document.getElementById('interface-auto-translate-toggle');
if (!toggle || toggle.disabled || getInterfaceTranslationTargetLang() === 'en') {
window.updateInterfaceAutoTranslateUi({silent:true});
return;
}
window.setInterfaceAutoTranslateEnabled(!!toggle.checked);
};

if (!window.__interfaceLanguageChangeUiBound) {
window.__interfaceLanguageChangeUiBound = true;
window.addEventListener('languagechange',function() {
if (hasAuthenticatedInterfaceTranslationUser()) window.updateInterfaceAutoTranslateUi({silent:true});
else window.resetInterfaceTranslationForLoginScreen();
});
}


if (!window.__nativeDialogTranslationPatched) {
window.__nativeDialogTranslationPatched = true;

const nativeBrowserAlert = window.alert.bind(window);
const nativeBrowserConfirm = window.confirm.bind(window);
const nativeBrowserPrompt = window.prompt.bind(window);

const NATIVE_DIALOG_PROMPT_DEFAULTS = new Set([
"Banned by administrator",
"Account deleted by administrator.",
"Spam / abuse / inappropriate content"
]);
const NATIVE_DIALOG_PRIORITY_EXACT = [
"PS3™ is connected!\n\nSend this Download All queue directly to the console?\n\n[OK] = Download on PS3™\n[Cancel] = Download on this device",
"Do you want to clear all history and statistics?",
"Do you want to clear all notifications?",
"Force reload for everyone currently connected? This sends the same /reload command used in chat.",
"Permanently clear the global chat history? This cannot be undone.",
"Clear server log?",
"Clear moderation log?",
"Enable maintenance mode now for normal users?",
"Clear all pending reports? With the updated server this also resolves them in the database.",
"Are you sure you want to log out?",
"Are you sure you want to relaunch the game?",
"Are you sure you want to exit the game?",
"Turn off the PS3™?",
"Unpin this message?",
"Unpin this message for everyone?",
"🚨 WARNING: This will clear the global chat history. A server backup will be saved first. Continue?",
"Do you want to delete this message?",
"Banned by administrator",
"Account deleted by administrator.",
"Spam / abuse / inappropriate content",
"Disable CFW syscalls on the PS3™?",
"Re-enable CFW syscalls on the PS3™ if webMAN allows it?",
"Clear webMAN history files on the PS3™?",
"Restart the PS3™ now?"
];
const NATIVE_DIALOG_OTHER_EXACT = [
"Maintenance mode is active. Only a saved admin profile can log in here.",
"Password is too short. Minimum 4 characters.",
"This Online ID already exists in this device.",
"Cannot connect to PSN Database. Check your internet connection.",
"Cannot connect to PSN Database. Server might be offline.",
"No PKG files found inside this XML manifest.",
"Failed to process the XML.",
"Administrator access required.",
"Socket is offline. Showing only locally cached users.",
"Image upload failed.",
"Write a message or attach an image before sending.",
"Socket is offline. Cannot send broadcast.",
"Socket is offline. Cannot force reload.",
"The server refused to clear the chat.",
"Socket is offline. Cannot clear chat.",
"Socket is offline. Cannot kick user.",
"Socket is offline. Cannot reset password.",
"Password reset failed.",
"Socket is offline. Cannot unban user.",
"Unban failed.",
"Socket is offline. Cannot ban user.",
"Ban failed.",
"Socket is offline. Cannot delete account.",
"Delete account failed.",
"Clipboard blocked by the browser. Diagnostics were printed in the console.",
"No saved admin profile was found on this device.",
"Select at least one day for scheduled maintenance.",
"Start and end time cannot be the same.",
"Socket is offline. Cannot broadcast maintenance notice.",
"Write an announcement first.",
"Socket is offline. Chat controls were not synced to the server.",
"Server refused chat controls update.",
"Invalid role. Use user, developer, mod or admin. Ban is now controlled by the Ban/Unban button.",
"Database reload failed. Check console.",
"Socket is offline. Showing local reports only.",
"That message is not in the loaded chat history anymore.",
"Console Not Connected\n\nPlease enter your PS3™ IP in the top header and click the connect icon before applying DNS.",
"This server has no DNS set.",
"Console Offline\n\nPlease click the connect button in the header when the PS3™ is turned on.",
"No valid PS3 Title ID was detected for the current game.",
"Please enter PS3™ IP first!",
"Please enter the PS3™ IP address first!",
"Invalid IP format. Please enter a valid IP (e.g. 192.168.1.100).",
"Installation command sent! Please check your PS3™ screen.",
"Could not reopen this image for editing.",
"This account is not an administrator. Maintenance login was rejected.",
"Only admins can use the /clean command.",
"Only admins can use the /reload command.",
"You cannot kick this user.",
"User not found or offline.",
"Only admins/moderators can use the /kick command.",
"Only admins/moderators can use /unspam.",
"Use: /unspam @Username",
"Use: /ban @Username",
"Only admins can use the /ban command.",
"Use: /unban @Username",
"Only admins can use the /unban command.",
"Use: /resetpassword @Username",
"Only admins can use the /resetpassword command.",
"Use: /role @Username user|developer|mod|admin",
"Only admins can use the /role command.",
"Please enter a report reason.",
"Could not send report.",
"Report sent to the moderation team.",
"Socket is offline. Cannot send report now.",
"An error occurred during the upload.",
"An error occurred while updating the image.",
"Maximum 4 options allowed.",
"Please enter a question.",
"You need at least 2 options.",
"Enter your PSN™ ID.",
"Legacy Online ID must be 3 to 32 characters.",
"Invalid legacy Online ID.",
"Online ID cannot be the same as your password.",
"Online ID must be 3 to 16 characters.",
"Online ID must start with a letter.",
"Use only letters, numbers, hyphens (-), and underscores (_). No spaces, accents, or symbols.",
"Download All is only available when the search results belong to the same Title ID.",
"Command sent to the console!"
];
const NATIVE_DIALOG_PATTERN_DEFS = [
{
"source":"File \"PSNDIALOGVALUE0TOKEN\" is too large! Max 10MB.",
"regex":"^File\\ \"([\\s\\S]*?)\"\\ is\\ too\\ large!\\ Max\\ 10MB\\.$"
},
{
"source":"PSNDIALOGVALUE0TOKEN can now enter a new password. This authorization expires in 10 minutes.",
"regex":"^([\\s\\S]*?)\\ can\\ now\\ enter\\ a\\ new\\ password\\.\\ This\\ authorization\\ expires\\ in\\ 10\\ minutes\\.$"
},
{
"source":"Password reset authorization sent for PSNDIALOGVALUE0TOKEN. It expires in 10 minutes.",
"regex":"^Password\\ reset\\ authorization\\ sent\\ for\\ ([\\s\\S]*?)\\.\\ It\\ expires\\ in\\ 10\\ minutes\\.$"
},
{
"source":"Unban request sent for PSNDIALOGVALUE0TOKEN.",
"regex":"^Unban\\ request\\ sent\\ for\\ ([\\s\\S]*?)\\.$"
},
{
"source":"Ban request sent for PSNDIALOGVALUE0TOKEN.",
"regex":"^Ban\\ request\\ sent\\ for\\ ([\\s\\S]*?)\\.$"
},
{
"source":"No confirmation received from server for deleting PSNDIALOGVALUE0TOKEN. Please refresh the admin panel before trying again.",
"regex":"^No\\ confirmation\\ received\\ from\\ server\\ for\\ deleting\\ ([\\s\\S]*?)\\.\\ Please\\ refresh\\ the\\ admin\\ panel\\ before\\ trying\\ again\\.$"
},
{
"source":"PSNDIALOGVALUE0TOKEN DNS command sent to PS3™. Restarting system...",
"regex":"^([\\s\\S]*?)\\ DNS\\ command\\ sent\\ to\\ PS3™\\.\\ Restarting\\ system\\.\\.\\.$"
},
{
"source":"Failed to connect to PSNDIALOGVALUE0TOKEN!\n\nFirefox is blocking the connection to the PS3™ due to security rules (Mixed Content).",
"regex":"^Failed\\ to\\ connect\\ to\\ ([\\s\\S]*?)!\\\n\\\nFirefox\\ is\\ blocking\\ the\\ connection\\ to\\ the\\ PS3™\\ due\\ to\\ security\\ rules\\ \\(Mixed\\ Content\\)\\.$"
},
{
"source":"Failed to connect to PSNDIALOGVALUE0TOKEN!\nPlease verify that the PS3™ is turned on and webMAN is running.",
"regex":"^Failed\\ to\\ connect\\ to\\ ([\\s\\S]*?)!\\\nPlease\\ verify\\ that\\ the\\ PS3™\\ is\\ turned\\ on\\ and\\ webMAN\\ is\\ running\\.$"
},
{
"source":"Delete failed: PSNDIALOGVALUE0TOKEN",
"regex":"^Delete\\ failed:\\ ([\\s\\S]*?)$"
},
{
"source":"PSNDIALOGVALUE0TOKEN is already banned.",
"regex":"^([\\s\\S]*?)\\ is\\ already\\ banned\\.$"
},
{
"source":"PSNDIALOGVALUE0TOKEN is not banned.",
"regex":"^([\\s\\S]*?)\\ is\\ not\\ banned\\.$"
},
{
"source":"Do you really want to delete the \"PSNDIALOGVALUE0TOKEN\"?",
"regex":"^Do\\ you\\ really\\ want\\ to\\ delete\\ the\\ \"([\\s\\S]*?)\"\\?$",
"priority":true
},
{
"source":"PS3™ is connected!\n\nDo you want to send \"PSNDIALOGVALUE0TOKEN\" directly to the console?\n\n[OK] = Download on PS3™\n[Cancel] = Download on this device",
"regex":"^PS3™\\ is\\ connected!\\\n\\\nDo\\ you\\ want\\ to\\ send\\ \"([\\s\\S]*?)\"\\ directly\\ to\\ the\\ console\\?\\\n\\\n\\[OK\\]\\ =\\ Download\\ on\\ PS3™\\\n\\[Cancel\\]\\ =\\ Download\\ on\\ this\\ device$",
"priority":true
},
{
"source":"Kick PSNDIALOGVALUE0TOKEN from the current session?",
"regex":"^Kick\\ ([\\s\\S]*?)\\ from\\ the\\ current\\ session\\?$",
"priority":true
},
{
"source":"Unban PSNDIALOGVALUE0TOKEN? The account should be able to log in again after this.",
"regex":"^Unban\\ ([\\s\\S]*?)\\?\\ The\\ account\\ should\\ be\\ able\\ to\\ log\\ in\\ again\\ after\\ this\\.$",
"priority":true
},
{
"source":"Ban PSNDIALOGVALUE0TOKEN? This should block the account on the server.",
"regex":"^Ban\\ ([\\s\\S]*?)\\?\\ This\\ should\\ block\\ the\\ account\\ on\\ the\\ server\\.$",
"priority":true
},
{
"source":"Unload VSH plugin slot PSNDIALOGVALUE0TOKEN?",
"regex":"^Unload\\ VSH\\ plugin\\ slot\\ ([\\s\\S]*?)\\?$",
"priority":true
},
{
"source":"Delete this file/folder?\n\nPSNDIALOGVALUE0TOKEN",
"regex":"^Delete\\ this\\ file/folder\\?\\\n\\\n([\\s\\S]*?)$",
"priority":true
},
{
"source":"Kick PSNDIALOGVALUE0TOKEN?",
"regex":"^Kick\\ ([\\s\\S]*?)\\?$",
"priority":true
},
{
"source":"Delete PSNDIALOGVALUE0TOKEN?",
"regex":"^Delete\\ ([\\s\\S]*?)\\?$",
"priority":true
},
{
"source":"Are you sure you want to kick PSNDIALOGVALUE0TOKEN?",
"regex":"^Are\\ you\\ sure\\ you\\ want\\ to\\ kick\\ ([\\s\\S]*?)\\?$",
"priority":true
},
{
"source":"Allow PSNDIALOGVALUE0TOKEN to create a new password? This authorization expires in 10 minutes.",
"regex":"^Allow\\ ([\\s\\S]*?)\\ to\\ create\\ a\\ new\\ password\\?\\ This\\ authorization\\ expires\\ in\\ 10\\ minutes\\.$",
"priority":true
},
{
"source":"Reason for banning PSNDIALOGVALUE0TOKEN:",
"regex":"^Reason\\ for\\ banning\\ ([\\s\\S]*?):$",
"priority":true
},
{
"source":"Reason for deleting PSNDIALOGVALUE0TOKEN:",
"regex":"^Reason\\ for\\ deleting\\ ([\\s\\S]*?):$",
"priority":true
},
{
"source":"This will delete PSNDIALOGVALUE0TOKEN from the database and block automatic recreation. Type DELETE to confirm:",
"regex":"^This\\ will\\ delete\\ ([\\s\\S]*?)\\ from\\ the\\ database\\ and\\ block\\ automatic\\ recreation\\.\\ Type\\ DELETE\\ to\\ confirm:$",
"priority":true
},
{
"source":"Set role for PSNDIALOGVALUE0TOKEN: user, developer, mod, admin",
"regex":"^Set\\ role\\ for\\ ([\\s\\S]*?):\\ user,\\ developer,\\ mod,\\ admin$",
"priority":true
},
{
"source":"Report message from PSNDIALOGVALUE0TOKEN. Reason:",
"regex":"^Report\\ message\\ from\\ ([\\s\\S]*?)\\.\\ Reason:$",
"priority":true
},
{
"source":"Download PSNDIALOGVALUE0TOKEN from these PSNDIALOGVALUE1TOKEN?\n\nDownloads will start in a queue. If the browser asks to allow multiple downloads, click Allow.",
"regex":"^Download\\ ([\\s\\S]*?)\\ from\\ these\\ ([\\s\\S]*?)\\?\\\n\\\nDownloads\\ will\\ start\\ in\\ a\\ queue\\.\\ If\\ the\\ browser\\ asks\\ to\\ allow\\ multiple\\ downloads,\\ click\\ Allow\\.$",
"priority":true
},
{
"source":"Found PSNDIALOGVALUE0TOKEN package parts for: PSNDIALOGVALUE1TOKEN.\n\nWould you like to start the download queue?\n\nNote: If the browser asks to 'Download multiple files', please click 'Allow'.",
"regex":"^Found\\ ([\\s\\S]*?)\\ package\\ parts\\ for:\\ ([\\s\\S]*?)\\.\\\n\\\nWould\\ you\\ like\\ to\\ start\\ the\\ download\\ queue\\?\\\n\\\nNote:\\ If\\ the\\ browser\\ asks\\ to\\ 'Download\\ multiple\\ files',\\ please\\ click\\ 'Allow'\\.$",
"priority":true
},
{
"source":"Apply PSNDIALOGVALUE0TOKEN DNS to your PS3™?\n\nDNS: PSNDIALOGVALUE1TOKEN\n\nWarning:\nAfter applying this DNS, PSN™ games and games from other revived servers may not work until you set a DNS that supports them.\n\nYour PS3™ system will be restarted to apply the changes.",
"regex":"^Apply\\ ([\\s\\S]*?)\\ DNS\\ to\\ your\\ PS3™\\?\\\n\\\nDNS:\\ ([\\s\\S]*?)\\\n\\\nWarning:\\\nAfter\\ applying\\ this\\ DNS,\\ PSN™\\ games\\ and\\ games\\ from\\ other\\ revived\\ servers\\ may\\ not\\ work\\ until\\ you\\ set\\ a\\ DNS\\ that\\ supports\\ them\\.\\\n\\\nYour\\ PS3™\\ system\\ will\\ be\\ restarted\\ to\\ apply\\ the\\ changes\\.$",
"priority":true
},
{
"source":"No PSNDIALOGVALUE0TOKEN downloads found on this page.",
"regex":"^No\\ ([\\s\\S]*?)\\ downloads\\ found\\ on\\ this\\ page\\.$"
},
{
"source":"Download All is only available when this page has more than one PSNDIALOGVALUE0TOKEN.",
"regex":"^Download\\ All\\ is\\ only\\ available\\ when\\ this\\ page\\ has\\ more\\ than\\ one\\ ([\\s\\S]*?)\\.$"
},
{
"source":"Oops! The game (PSNDIALOGVALUE0TOKEN) is not cataloged in our Database.\n\nThis is a Physical (Disc) game, which cannot be downloaded directly from the PSN Store.",
"regex":"^Oops!\\ The\\ game\\ \\(([\\s\\S]*?)\\)\\ is\\ not\\ cataloged\\ in\\ our\\ Database\\.\\\n\\\nThis\\ is\\ a\\ Physical\\ \\(Disc\\)\\ game,\\ which\\ cannot\\ be\\ downloaded\\ directly\\ from\\ the\\ PSN\\ Store\\.$"
},
{
"source":"Oops! The game (PSNDIALOGVALUE0TOKEN) is not cataloged in our Database.\n\nThis is a Digital (PSN) game, but it seems to be missing from our current servers.",
"regex":"^Oops!\\ The\\ game\\ \\(([\\s\\S]*?)\\)\\ is\\ not\\ cataloged\\ in\\ our\\ Database\\.\\\n\\\nThis\\ is\\ a\\ Digital\\ \\(PSN\\)\\ game,\\ but\\ it\\ seems\\ to\\ be\\ missing\\ from\\ our\\ current\\ servers\\.$"
},
{
"source":"Oops! The game (PSNDIALOGVALUE0TOKEN) is not cataloged in our Database.\n\nThis appears to be an unofficial release, homebrew, or an invalid entry.",
"regex":"^Oops!\\ The\\ game\\ \\(([\\s\\S]*?)\\)\\ is\\ not\\ cataloged\\ in\\ our\\ Database\\.\\\n\\\nThis\\ appears\\ to\\ be\\ an\\ unofficial\\ release,\\ homebrew,\\ or\\ an\\ invalid\\ entry\\.$"
}
];
const NATIVE_DIALOG_ALL_PATTERNS = NATIVE_DIALOG_PATTERN_DEFS.map(item => ({
source:item.source,
regex:new RegExp(item.regex),
priority:item.priority === true
}));
const NATIVE_DIALOG_PRIORITY_PATTERNS = NATIVE_DIALOG_ALL_PATTERNS.filter(item => item.priority);
const NATIVE_DIALOG_OTHER_PATTERNS = NATIVE_DIALOG_ALL_PATTERNS.filter(item => !item.priority);

for (let index = 0;index < 12;index++) {
const valueToken = `PSNDIALOGVALUE${index}TOKEN`;
const breakToken = `PSNDIALOGBREAK${index}TOKEN`;
if (!INTERFACE_TRANSLATE_PROTECTED_TERMS.includes(valueToken)) INTERFACE_TRANSLATE_PROTECTED_TERMS.push(valueToken);
if (!INTERFACE_TRANSLATE_PROTECTED_TERMS.includes(breakToken)) INTERFACE_TRANSLATE_PROTECTED_TERMS.push(breakToken);
}

function isNativeDialogTranslationActive() {
return !!state.enabled && !!state.target && state.target !== 'en';
}

function protectNativeDialogLineBreaks(value) {
let breakIndex = 0;
const source = String(value).replace(/\r\n|\r|\n/g,() => `PSNDIALOGBREAK${breakIndex++}TOKEN`);
return {
source,
restore(translated) {
return String(translated || '').replace(/PSNDIALOGBREAK(\d+)TOKEN/g,'\n');
}
};
}

function getCachedNativeDialogTranslation(value) {
const original = String(value);
if (!isNativeDialogTranslationActive()) return original;

const lineProtected = protectNativeDialogLineBreaks(original);
const protectedSource = prepareInterfaceProtectedTranslation(lineProtected.source,null);
const cached = getImmediateInterfaceTranslation(protectedSource.source,state.target);
if (!cached) return '';
return lineProtected.restore(protectedSource.restore(cached));
}

function resolveNativeDialogTranslation(value) {
const original = String(value);
if (!isNativeDialogTranslationActive()) return Promise.resolve(original);

const lineProtected = protectNativeDialogLineBreaks(original);
const protectedSource = prepareInterfaceProtectedTranslation(lineProtected.source,null);
return translateCached(protectedSource.source,state.target)
.then(translated => lineProtected.restore(protectedSource.restore(translated || protectedSource.source)))
.catch(() => original);
}

function findNativeDialogPattern(original) {
for (const item of NATIVE_DIALOG_ALL_PATTERNS) {
const match = String(original).match(item.regex);
if (match) return {item,match};
}
return null;
}

function restoreNativeDialogPatternValues(translated,match) {
return String(translated || '').replace(/PSNDIALOGVALUE(\d+)TOKEN/g,(token,indexText) => {
const index = Number(indexText) + 1;
return match[index] === undefined ? token:String(match[index]);
});
}

const nativeDialogSingleWarm = new Map();

function warmSingleNativeDialogSource(source) {
if (!isNativeDialogTranslationActive()) return Promise.resolve(String(source));
const key = state.target + '\u0000' + String(source);
if (nativeDialogSingleWarm.has(key)) return nativeDialogSingleWarm.get(key);
const request = resolveNativeDialogTranslation(source)
.finally(() => nativeDialogSingleWarm.delete(key));
nativeDialogSingleWarm.set(key,request);
return request;
}

function getNativeDialogDisplayText(value,options = {}) {
const original = String(value);
if (!isNativeDialogTranslationActive()) return original;

const exact = getCachedNativeDialogTranslation(original);
if (exact) return exact;

const patternResult = findNativeDialogPattern(original);
if (patternResult) {
const translatedPattern = getCachedNativeDialogTranslation(patternResult.item.source);
if (translatedPattern) return restoreNativeDialogPatternValues(translatedPattern,patternResult.match);
warmSingleNativeDialogSource(patternResult.item.source).catch(() => {});
return original;
}

if (options.warmUnknown !== false) warmSingleNativeDialogSource(original).catch(() => {});
return original;
}

let nativeDialogWarmPromise = null;
let nativeDialogWarmKey = '';
const nativeDialogWarmedTargets = new Set();

window.warmNativeDialogTranslations = function() {
if (!isNativeDialogTranslationActive()) return Promise.resolve();
const targetKey = state.target + '|' + state.locale;
if (nativeDialogWarmedTargets.has(targetKey)) return Promise.resolve();
if (nativeDialogWarmPromise && nativeDialogWarmKey === targetKey) return nativeDialogWarmPromise;

const orderedSources = [
...NATIVE_DIALOG_PRIORITY_EXACT,
...NATIVE_DIALOG_PRIORITY_PATTERNS.map(item => item.source),
...NATIVE_DIALOG_OTHER_EXACT,
...NATIVE_DIALOG_OTHER_PATTERNS.map(item => item.source)
];
const sources = Array.from(new Set(orderedSources.map(value => String(value)).filter(Boolean)));
let cursor = 0;
nativeDialogWarmKey = targetKey;

const worker = async () => {
while (cursor < sources.length && isNativeDialogTranslationActive() && nativeDialogWarmKey === targetKey) {
const source = sources[cursor++];
await warmSingleNativeDialogSource(source).catch(() => {});
}
};

nativeDialogWarmPromise = Promise.all([worker(),worker(),worker()])
.then(() => {
if (isNativeDialogTranslationActive() && nativeDialogWarmKey === targetKey) {
nativeDialogWarmedTargets.add(targetKey);
}
})
.finally(() => {
if (nativeDialogWarmKey === targetKey) {
nativeDialogWarmPromise = null;
nativeDialogWarmKey = '';
}
});

return nativeDialogWarmPromise;
};

window.alert = function(message) {
return nativeBrowserAlert(getNativeDialogDisplayText(message));
};

window.confirm = function(message) {
return nativeBrowserConfirm(getNativeDialogDisplayText(message));
};

window.prompt = function(message,defaultValue) {
const translatedMessage = getNativeDialogDisplayText(message);
if (arguments.length < 2) return nativeBrowserPrompt(translatedMessage);

const originalDefault = String(defaultValue);
const translatedDefault = NATIVE_DIALOG_PROMPT_DEFAULTS.has(originalDefault)
? getNativeDialogDisplayText(originalDefault,{warmUnknown:false})
:originalDefault;
return nativeBrowserPrompt(translatedMessage,translatedDefault);
};
}

window.resetInterfaceTranslationForLoginScreen();
})();
