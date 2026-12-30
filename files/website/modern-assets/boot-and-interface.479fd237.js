
const psnShortDateFormatters = new Map();
const psnLocalClockFormatters = new Map();
const psnLastSeenLabels = new Map();
const PSN_FORMATTED_DATE_CACHE_LIMIT = 1024;
let psnFormattedDateCaches = new WeakMap();
function formatPsnCachedDate(formatter,date){
if(!(date instanceof Date))return formatter.format(date);
const timestamp = Number(date);
if(!Number.isFinite(timestamp))return formatter.format(timestamp);
let cache = psnFormattedDateCaches.get(formatter);
if(!cache){cache = new Map();psnFormattedDateCaches.set(formatter,cache);}
const cached = cache.get(timestamp);
if(cached !== undefined)return cached;
const formatted = formatter.format(timestamp);
if(cache.size >= PSN_FORMATTED_DATE_CACHE_LIMIT)cache.delete(cache.keys().next().value);
cache.set(timestamp,formatted);
return formatted;
}
function resetPsnShortDateFormatters(){
psnFormattedDateCaches = new WeakMap();
psnShortDateFormatters.clear();
psnLocalClockFormatters.clear();
psnLastSeenLabels.clear();
}
const psnCalendarContextResetters = new Set([resetPsnShortDateFormatters]);
function getPsnCalendarContext(){
try{
const options = new Intl.DateTimeFormat().resolvedOptions();
return[options.locale,options.timeZone,options.calendar,options.numberingSystem,
(navigator.languages ||[]).join(','),new Date().getTimezoneOffset()].join('|');
}catch(e){return null;}
}
let psnCalendarContext = getPsnCalendarContext();
function refreshPsnCalendarContext(force = false){
const next = getPsnCalendarContext();
if(!force && next !== null && next === psnCalendarContext)return;
psnCalendarContext = next;
for(const reset of psnCalendarContextResetters)reset();
}
window.addEventListener('languagechange',()=> refreshPsnCalendarContext(true));
window.addEventListener('focus',()=> refreshPsnCalendarContext());
document.addEventListener('visibilitychange',()=>{
if(!document.hidden)refreshPsnCalendarContext();
});
function formatPsnShortDate(date,includeYear = true,browserLocale = false,utc = false){
const locale = browserLocale ? undefined:'en-US';
const key =(includeYear ? 1:0)|(browserLocale ? 2:0)|(utc ? 4:0);
if(!Number.isFinite(date.getTime()))return date.toLocaleDateString(locale,{
month:'short',day:'numeric',
...(includeYear ?{year:'numeric'}:{}),
...(utc ?{timeZone:'UTC'}:{})
});
let formatter = psnShortDateFormatters.get(key);
if(!formatter){
formatter = new Intl.DateTimeFormat(locale,{
month:'short',day:'numeric',
...(includeYear ?{year:'numeric'}:{}),
...(utc ?{timeZone:'UTC'}:{})
});
psnShortDateFormatters.set(key,formatter);
}
return formatPsnCachedDate(formatter,date);
}
function formatPsnLocalClock(date,force24 = false){
let formatter = psnLocalClockFormatters.get(force24);
if(!formatter || !Number.isFinite(date.getTime())){
const options ={hour:'2-digit',minute:'2-digit',...(force24 ?{hour12:false}:{})};
if(!Number.isFinite(date.getTime()))return date.toLocaleTimeString([],options);
formatter = new Intl.DateTimeFormat([],options);
psnLocalClockFormatters.set(force24,formatter);
}
return formatPsnCachedDate(formatter,date);
}
window.isProfileLoaded = false;
window.__trophiesHydrated = false;
const COOKIE_NAME_HISTORY = "psn_dl_history";
const STORAGE_KEY_WISHLIST = "psn_wishlist_db";
let psnWishlistIdentitySetCache = null;
let psnFavoriteKeySetCache = null;
window.getWishlistIdentityKey = function(item ={},fallbackCategory = 'games'){
const contentId = String(item.contentId || '').trim();
if(contentId)return `content:${contentId}`;
const titleId = String(item.id || item.titleId || '').trim();
if(!titleId)return '';
const rawCategory = item.rawCategory || item.category || fallbackCategory || 'games';
const category =(typeof window.normalizeContentCategoryKey === 'function')
? window.normalizeContentCategoryKey(rawCategory,'games')
:String(rawCategory || 'games').trim().toLowerCase().replace(/\s+/g,'_');
return `title:${category}:${titleId}`;
};
window.isWishlistItemSaved = function(item ={},fallbackCategory = 'games'){
const targetKey = window.getWishlistIdentityKey(item,fallbackCategory);
if(!targetKey)return false;
return getPsnWishlistIdentitySet().has(targetKey);
};
const STORAGE_KEY_AUDIO = "psn_audio_state";
const STORAGE_KEY_BACKGROUND_MUSIC_VOLUME = psnBackgroundMusicVolume.key;
const STORAGE_KEY_SOUND_EFFECTS_VOLUME = psnSoundEffectsVolume.key;
const STORAGE_KEY_UX = "psn_ux_sounds_state";
const STORAGE_KEY_CHAT_SOUND = "psn_chat_sound_state";
const STORAGE_KEY_DIRECT_CHAT_SOUND = "psn_direct_chat_sound_state";
const STORAGE_KEY_AUTO_FOLLOW_POSTS = "psn_auto_follow_posts";
const STORAGE_KEY_HAPTIC_FEEDBACK = "psn_haptic_feedback_state";
const STORAGE_KEY_INTERFACE_BLUR = "psn_interface_blur_v3";
const STORAGE_KEY_RECENTLY_VISITED_VISIBLE = "psn_recently_visited_visible";
const STORAGE_KEY_COLLECTION_MEMORY_OPTIMIZATION = "psn_collection_memory_optimization";
const STORAGE_KEY_CHAT_AUTO_TRANSLATE = "psn_chat_auto_translate";
const STORAGE_KEY_DIRECT_CHAT_AUTO_TRANSLATE = "psn_direct_chat_auto_translate";
const STORAGE_KEY_INTERFACE_AUTO_TRANSLATE = "psn_interface_auto_translate";
const STORAGE_KEY_INTERFACE_AUTO_TRANSLATE_LAST = "psn_interface_auto_translate_last";
const STORAGE_KEY_SETTINGS_UPDATED_AT = "psn_settings_updated_at";
const STORAGE_KEY_THEME_COLOR_UPDATED_AT = "psn_theme_color_updated_at";
const STORAGE_KEY_PROFILE_CARD_STYLE = "psn_profile_card_effect";
const STORAGE_KEY_PROFILE_COUNTRY = "psn_profile_country";
const STORAGE_KEY_PROFILE_CARD_STYLE_UPDATED_AT = "psn_profile_card_effect_updated_at";
const STORAGE_KEY_DOWNLOAD_CLEAR_PENDING = "psn_dl_history_cleared_at";
const STORAGE_KEY_COMPANION_PLUGIN = "psn_companion_plugin_enabled";
const STORAGE_KEY_FPS_COUNTER = "psn_fps_counter_enabled";
const STORAGE_KEY_FPS_COUNTER_DEFAULT_OFF_MIGRATION = "psn_fps_counter_default_off_v1";
const STORAGE_KEY_AUTO_LIBRARY_SCAN = "psn_auto_library_scan_enabled";
const STORAGE_KEY_CONSOLE_FAN_MODE = "psn_console_fan_mode";
const STORAGE_KEY_CONSOLE_FAN_SPEED = "psn_console_fan_speed";
const STORAGE_KEY_CONSOLE_FAN_TARGET = "psn_console_fan_target_temp";
const STORAGE_KEY_PERFORMANCE_MODE = "psn_console_performance_mode";
const STORAGE_KEY_PERFORMANCE_RSX = "psn_console_performance_rsx";
const STORAGE_KEY_PERFORMANCE_VRAM = "psn_console_performance_vram";
const STORAGE_KEY_FAVS = "ps3_library_favs";
const GLOBAL_USERS_KEY = 'psn_global_users';
const STORAGE_KEY_FRIENDS = "psn_friends_list";
const PROFILE_NOTIFICATION_STATE_VERSION = "3";
const PROFILE_NOTIFICATION_SYNC_KEY_CATEGORY ={
psn_dl_dot:'downloads',psn_dl_dot_items:'downloads',
psn_wish_dot:'wishlist',psn_wish_dot_items:'wishlist',
psn_fav_dot:'favorites',psn_fav_dot_items:'favorites',
psn_play_together_dot:'playtogether',psn_play_together_dot_items:'playtogether',
psn_trophy_dot:'trophies',psn_trophy_dot_items:'trophies',psn_last_trophy_color:'trophies'
};
const PROFILE_NOTIFICATION_SYNC_KEYS = new Set(Object.keys(PROFILE_NOTIFICATION_SYNC_KEY_CATEGORY));
window.__profileNotificationSyncKeys = PROFILE_NOTIFICATION_SYNC_KEYS;
const PROFILE_LIST_SYNC_TIMESTAMP_KEYS ={
downloads:"psn_downloads_updated_at",
wishlist:"psn_wishlist_updated_at",
favorites:"psn_favorites_updated_at",
library:"psn_library_updated_at",
friends:"psn_friends_updated_at",
recentlyvisited:"psn_recently_visited_updated_at"
};
if(!window.friendsList)window.friendsList =[];
const AVAILABLE_AVATARS =[
"https://raw.githubusercontent.com/PS3-Pro/PSN-Content/main/resources/interface/modern/images/avatars/00.png",
"https://raw.githubusercontent.com/PS3-Pro/PSN-Content/main/resources/interface/modern/images/avatars/01.png",
"https://raw.githubusercontent.com/PS3-Pro/PSN-Content/main/resources/interface/modern/images/avatars/02.png",
"https://raw.githubusercontent.com/PS3-Pro/PSN-Content/main/resources/interface/modern/images/avatars/03.png",
"https://raw.githubusercontent.com/PS3-Pro/PSN-Content/main/resources/interface/modern/images/avatars/29.png",
"https://raw.githubusercontent.com/PS3-Pro/PSN-Content/main/resources/interface/modern/images/avatars/30.png",
"https://raw.githubusercontent.com/PS3-Pro/PSN-Content/main/resources/interface/modern/images/avatars/04.png",
"https://raw.githubusercontent.com/PS3-Pro/PSN-Content/main/resources/interface/modern/images/avatars/05.png",
"https://raw.githubusercontent.com/PS3-Pro/PSN-Content/main/resources/interface/modern/images/avatars/06.png",
"https://raw.githubusercontent.com/PS3-Pro/PSN-Content/main/resources/interface/modern/images/avatars/07.png",
"https://raw.githubusercontent.com/PS3-Pro/PSN-Content/main/resources/interface/modern/images/avatars/08.png",
"https://raw.githubusercontent.com/PS3-Pro/PSN-Content/main/resources/interface/modern/images/avatars/09.png",
"https://raw.githubusercontent.com/PS3-Pro/PSN-Content/main/resources/interface/modern/images/avatars/10.png",
"https://raw.githubusercontent.com/PS3-Pro/PSN-Content/main/resources/interface/modern/images/avatars/11.png",
"https://raw.githubusercontent.com/PS3-Pro/PSN-Content/main/resources/interface/modern/images/avatars/12.png",
];
const PROFILE_COUNTRY_CODES =['AD','AE','AF','AG','AI','AL','AM','AO','AQ','AR','AS','AT','AU','AW','AX','AZ','BA','BB','BD','BE','BF','BG','BH','BI','BJ','BL','BM','BN','BO','BQ','BR','BS','BT','BV','BW','BY','BZ','CA','CC','CD','CF','CG','CH','CI','CK','CL','CM','CN','CO','CR','CU','CV','CW','CX','CY','CZ','DE','DJ','DK','DM','DO','DZ','EC','EE','EG','EH','ER','ES','ET','FI','FJ','FK','FM','FO','FR','GA','GB','GD','GE','GF','GG','GH','GI','GL','GM','GN','GP','GQ','GR','GS','GT','GU','GW','GY','HK','HM','HN','HR','HT','HU','ID','IE','IL','IM','IN','IO','IQ','IR','IS','IT','JE','JM','JO','JP','KE','KG','KH','KI','KM','KN','KP','KR','KW','KY','KZ','LA','LB','LC','LI','LK','LR','LS','LT','LU','LV','LY','MA','MC','MD','ME','MF','MG','MH','MK','ML','MM','MN','MO','MP','MQ','MR','MS','MT','MU','MV','MW','MX','MY','MZ','NA','NC','NE','NF','NG','NI','NL','NO','NP','NR','NU','NZ','OM','PA','PE','PF','PG','PH','PK','PL','PM','PN','PR','PS','PT','PW','PY','QA','RE','RO','RS','RU','RW','SA','SB','SC','SD','SE','SG','SH','SI','SJ','SK','SL','SM','SN','SO','SR','SS','ST','SV','SX','SY','SZ','TC','TD','TF','TG','TH','TJ','TK','TL','TM','TN','TO','TR','TT','TV','TW','TZ','UA','UG','UM','US','UY','UZ','VA','VC','VE','VG','VI','VN','VU','WF','WS','YE','YT','ZA','ZM','ZW'];
const PROFILE_COUNTRY_CODE_SET = new Set(PROFILE_COUNTRY_CODES);
const PROFILE_COUNTRY_FALLBACK_NAMES ={BR:'Brazil',US:'United States',GB:'United Kingdom',PT:'Portugal',CA:'Canada',MX:'Mexico',AR:'Argentina',CL:'Chile',CO:'Colombia',PE:'Peru',ES:'Spain',FR:'France',DE:'Germany',IT:'Italy',JP:'Japan',KR:'South Korea',CN:'China',AU:'Australia',NZ:'New Zealand',ZA:'South Africa'};
const PROFILE_COUNTRY_GEO_CACHE_KEY = 'psn_profile_country_geo_cache';
const PROFILE_COUNTRY_GEO_CACHE_TTL = 7 * 24 * 60 * 60 * 1000;
let profileCountryDisplayNames = null;
let profileCountryDisplayNamesLocale = '';
const profileCountryNamesByCode = new Map();
let profileCountryEntries = null;
let profileCountryEntriesLocale = '';
let profileCountryDetectionPromise = null;
function normalizeProfileCountryCode(value){
const code = String(value || '').trim().toUpperCase();
return /^[A-Z]{2}$/.test(code)&& PROFILE_COUNTRY_CODE_SET.has(code)? code:'';
}
function getProfileCountryName(value,displayLocale){
const code = normalizeProfileCountryCode(value);
if(!code)return '';
try{
const locale =(displayLocale === undefined ?((typeof getInterfaceDisplayLocale === 'function')? getInterfaceDisplayLocale():'en'):displayLocale)|| 'en';
if((!profileCountryDisplayNames || profileCountryDisplayNamesLocale !== locale)&& typeof Intl !== 'undefined' && Intl.DisplayNames){
profileCountryDisplayNames = new Intl.DisplayNames([locale],{type:'region'});
profileCountryDisplayNamesLocale = locale;
profileCountryNamesByCode.clear();
}
if(profileCountryDisplayNames){
if(profileCountryNamesByCode.has(code))return profileCountryNamesByCode.get(code);
const name = profileCountryDisplayNames.of(code);
const resolved = name && name !== code ? name:(PROFILE_COUNTRY_FALLBACK_NAMES[code]|| code);
profileCountryNamesByCode.set(code,resolved);
return resolved;
}
}catch(err){}
return PROFILE_COUNTRY_FALLBACK_NAMES[code]|| code;
}
function getProfileCountryFlagUrl(value,width = 40){
const code = normalizeProfileCountryCode(value);
return code ? `https://flagcdn.com/w${width}/${code.toLowerCase()}.png`:'';
}
function getProfileCountryEntries(){
const locale = typeof getInterfaceDisplayLocale === 'function' ? getInterfaceDisplayLocale():'en';
if(!profileCountryEntries || profileCountryEntriesLocale !== locale){
const compare = new Intl.Collator(locale).compare;
profileCountryEntries = PROFILE_COUNTRY_CODES
.map(code =>({code,name:getProfileCountryName(code,locale)}))
.sort((a,b)=> compare(a.name,b.name));
profileCountryEntriesLocale = locale;
}
return profileCountryEntries;
}
function detectSuggestedProfileCountry(){
try{
const locales = Array.isArray(navigator.languages)&& navigator.languages.length ? navigator.languages:[navigator.language || ''];
for(const locale of locales){
const match = String(locale || '').match(/[-_]([A-Za-z]{2})(?:$|[-_])/);
const code = normalizeProfileCountryCode(match ? match[1]:'');
if(code)return code;
}
const zone = Intl.DateTimeFormat().resolvedOptions().timeZone || '';
const zoneMap ={
'America/Sao_Paulo':'BR','America/Fortaleza':'BR','America/Recife':'BR','America/Manaus':'BR','America/Belem':'BR','America/Bahia':'BR',
'America/New_York':'US','America/Chicago':'US','America/Denver':'US','America/Los_Angeles':'US','America/Phoenix':'US',
'Europe/Lisbon':'PT','Europe/London':'GB','Europe/Madrid':'ES','Europe/Paris':'FR','Europe/Berlin':'DE','Europe/Rome':'IT',
'Asia/Tokyo':'JP','Asia/Seoul':'KR','Australia/Sydney':'AU','Pacific/Auckland':'NZ'
};
return normalizeProfileCountryCode(zoneMap[zone]|| '');
}catch(err){
return '';
}
}
function readCachedProfileCountryDetection(){
try{
const cached = JSON.parse(localStorage.getItem(PROFILE_COUNTRY_GEO_CACHE_KEY)|| 'null');
const code = normalizeProfileCountryCode(cached && cached.code);
const savedAt = Number(cached && cached.savedAt)|| 0;
if(code && savedAt && Date.now()- savedAt < PROFILE_COUNTRY_GEO_CACHE_TTL)return code;
if(cached)localStorage.removeItem(PROFILE_COUNTRY_GEO_CACHE_KEY);
return '';
}catch(err){
try{localStorage.removeItem(PROFILE_COUNTRY_GEO_CACHE_KEY);}catch(e){}
return '';
}
}
function cacheProfileCountryDetection(value){
const code = normalizeProfileCountryCode(value);
if(!code)return;
try{
safeLocalStorageSet(PROFILE_COUNTRY_GEO_CACHE_KEY,JSON.stringify({code,savedAt:Date.now()}));
}catch(err){}
}
async function fetchProfileCountryCode(url,parser){
const controller = typeof AbortController !== 'undefined' ? new AbortController():null;
const timer = controller ? setTimeout(()=> controller.abort(),4500):null;
try{
const response = await fetch(url,{cache:'no-store',signal:controller ? controller.signal:undefined});
if(!response.ok)return '';
return normalizeProfileCountryCode(await parser(response));
}catch(err){
return '';
}finally{
if(timer)clearTimeout(timer);
}
}
async function detectProfileCountryByIp(){
const cached = readCachedProfileCountryDetection();
if(cached)return cached;
if(profileCountryDetectionPromise)return profileCountryDetectionPromise;
profileCountryDetectionPromise =(async()=>{
let code = await fetchProfileCountryCode('https://ipapi.co/country/',response => response.text());
if(!code){
code = await fetchProfileCountryCode('https://ipwho.is/?fields=success,country_code',async response =>{
const data = await response.json();
return data && data.success !== false ? data.country_code:'';
});
}
code = code || detectSuggestedProfileCountry()|| 'US';
cacheProfileCountryDetection(code);
return code;
})().finally(()=>{profileCountryDetectionPromise = null;});
return profileCountryDetectionPromise;
}
function getImmediateProfileCountrySuggestion(){
return readCachedProfileCountryDetection()|| detectSuggestedProfileCountry()|| 'US';
}
function resolveProfileCountryCode(username,sourceUser = null){
const freshUser = username && typeof window.getFreshPsnUserMeta === 'function' ? window.getFreshPsnUserMeta(username):null;
const freshSettings = freshUser && freshUser.settingsData && typeof freshUser.settingsData === 'object' ? freshUser.settingsData:{};
const fromFresh = normalizeProfileCountryCode(freshUser &&(freshUser.countryCode || freshUser.country_code || freshUser.country || freshSettings.countryCode || freshSettings.country_code || freshSettings.country));
if(fromFresh)return fromFresh;
const settings = sourceUser && sourceUser.settingsData && typeof sourceUser.settingsData === 'object' ? sourceUser.settingsData:{};
const fromNetwork = normalizeProfileCountryCode(sourceUser &&(sourceUser.countryCode || sourceUser.country_code || sourceUser.country || settings.countryCode || settings.country_code || settings.country));
const sourceUpdatedAt = Number(sourceUser &&(sourceUser.profileUpdatedAt || settings.settingsUpdatedAt)|| 0);
const storedUpdatedAt = username ? Number(localStorage.getItem(`${username}_psn_profile_updated_at`)|| 0):0;
if(fromNetwork &&(!storedUpdatedAt || !sourceUpdatedAt || sourceUpdatedAt >= storedUpdatedAt))return fromNetwork;
const activeUser = localStorage.getItem('psn_username')|| '';
const scoped = username ? normalizeProfileCountryCode(localStorage.getItem(`${username}_${STORAGE_KEY_PROFILE_COUNTRY}`)):'';
if(scoped)return scoped;
if(fromNetwork)return fromNetwork;
return username && username === activeUser ? normalizeProfileCountryCode(loadState(STORAGE_KEY_PROFILE_COUNTRY)):'';
}
function persistProfileCountry(username,value,options ={}){
const code = normalizeProfileCountryCode(value);
if(!username || !code)return '';
const activeUser = localStorage.getItem('psn_username')|| '';
safeLocalStorageSet(`${username}_${STORAGE_KEY_PROFILE_COUNTRY}`,code);
if(username === activeUser)saveState(STORAGE_KEY_PROFILE_COUNTRY,code);
if(options.sync !== false && username === activeUser && window.isProfileLoaded){
if(typeof markProfileSettingsChanged === 'function')markProfileSettingsChanged();
else if(typeof queueRealtimeSettingsUpdate === 'function')queueRealtimeSettingsUpdate('profile_country');
}
return code;
}
async function ensureProfileCountryForUser(username,sourceUser = null){
const existing = resolveProfileCountryCode(username,sourceUser);
if(existing)return existing;
const code = await detectProfileCountryByIp();
persistProfileCountry(username,code,{sync:true});
const modal = document.getElementById('modal-sys-profile');
if(modal && modal.dataset.profileUsername === username)renderProfileCountry(username,{countryCode:code},username ===(localStorage.getItem('psn_username')|| ''));
return code;
}
window.ensureProfileCountryForUser = ensureProfileCountryForUser;
function getCountryOptionsLocale(){
return(typeof getInterfaceDisplayLocale === 'function' ? getInterfaceDisplayLocale():(navigator.language || 'en'))|| 'en';
}
function ensureCountryOptionsDom(container,onSelectName,locale = getCountryOptionsLocale()){
if(!container)return[];
const entries = getProfileCountryEntries();
const ready = container.dataset.countryOptionsLocale === locale &&
container.dataset.countryOptionsSelect === onSelectName &&
container.__countryOptionButtons && container.__countryOptionButtons.length === entries.length;
if(ready)return container.__countryOptionButtons;
container.innerHTML = entries.map(item => `
			<button type="button" class="country-picker-option" role="option" aria-selected="false" data-country-code="${item.code}" onclick="${onSelectName}('${item.code}')">
				<img src="${getProfileCountryFlagUrl(item.code)}" alt="" loading="lazy" decoding="async" referrerpolicy="no-referrer">
				<span class="country-picker-option-name">${item.name}</span>
				<span class="country-picker-option-code">${item.code}</span>
			</button>`).join('')+ '<div class="country-picker-empty" hidden>No country found</div>';
const buttons = Array.from(container.querySelectorAll(':scope > .country-picker-option'));
const buttonsByCode = new Map();
buttons.forEach((button,index)=>{
const item = entries[index];
button.__countrySearchText = `${item.name} ${item.code}`.toLocaleLowerCase(locale);
buttonsByCode.set(item.code,button);
});
container.__countryOptionButtons = buttons;
container.__countryOptionButtonsByCode = buttonsByCode;
container.__countryEmptyNode = container.querySelector(':scope > .country-picker-empty');
delete container.dataset.countryOptionsRenderSignature;
container.__countryOptionRenderState = null;
container.dataset.countryOptionsLocale = locale;
container.dataset.countryOptionsSelect = onSelectName;
return buttons;
}
function renderCountryOptions(container,query,selectedCode,onSelectName){
if(!container)return;
const locale = getCountryOptionsLocale();
const search = String(query || '').trim().toLocaleLowerCase(locale);
const normalizedSelected = normalizeProfileCountryCode(selectedCode);
const renderSignature = `${locale}|${onSelectName}|${search}|${normalizedSelected}`;
const buttons = ensureCountryOptionsDom(container,onSelectName,locale);
if(container.dataset.countryOptionsRenderSignature === renderSignature)return;
container.dataset.countryOptionsRenderSignature = renderSignature;
const previous = container.__countryOptionRenderState;
const filterChanged = !previous || previous.search !== search;
const selectionChanged = !previous || previous.selected !== normalizedSelected;
let visibleButtons = previous?.visibleButtons || buttons;
if(filterChanged){
const candidates = previous && search.includes(previous.search)? visibleButtons:buttons;
visibleButtons =[];
for(const button of candidates){
const visible = !search || String(button.__countrySearchText || '').includes(search);
const nextHidden = !visible;
if(button.hidden !== nextHidden)button.hidden = nextHidden;
if(visible)visibleButtons.push(button);
}
}
if(selectionChanged){
const applySelection =(button,selected)=>{
if(!button)return;
if(button.classList.contains('is-selected')!== selected)button.classList.toggle('is-selected',selected);
const nextAriaSelected = selected ? 'true':'false';
if(button.getAttribute('aria-selected')!== nextAriaSelected)button.setAttribute('aria-selected',nextAriaSelected);
};
const byCode = container.__countryOptionButtonsByCode;
if(previous && byCode){
applySelection(byCode.get(previous.selected),false);
applySelection(byCode.get(normalizedSelected),true);
}else{
for(const button of buttons)applySelection(button,button.dataset.countryCode === normalizedSelected);
}
}
container.__countryOptionRenderState ={search,selected:normalizedSelected,visibleButtons};
let empty = container.__countryEmptyNode;
if(!empty || !empty.isConnected){
empty = container.querySelector(':scope > .country-picker-empty');
container.__countryEmptyNode = empty || null;
}
if(empty){
const nextHidden = visibleButtons.length !== 0;
if(empty.hidden !== nextHidden)empty.hidden = nextHidden;
}
}
function setNewProfileCountry(value,userChanged = false){
const code = normalizeProfileCountryCode(value)|| getImmediateProfileCountrySuggestion();
const input = document.getElementById('new-psn-country');
const flag = document.getElementById('new-psn-country-flag');
const label = document.getElementById('new-psn-country-value');
const picker = document.getElementById('new-psn-country-picker');
if(input && input.value !== code)input.value = code;
const countryName = getProfileCountryName(code);
if(flag){
const nextSrc = getProfileCountryFlagUrl(code);
const nextAlt = `${countryName} flag`;
if(flag.getAttribute('src')!== nextSrc)flag.src = nextSrc;
if(flag.alt !== nextAlt)flag.alt = nextAlt;
}
const nextLabel = `${countryName} (${code})`;
if(label && label.textContent !== nextLabel)label.textContent = nextLabel;
if(picker && userChanged && picker.dataset.userChanged !== '1')picker.dataset.userChanged = '1';
}
function shouldAutoFocusCountrySearch(){
try{
return !!(window.matchMedia && window.matchMedia('(hover: hover) and (pointer: fine)').matches);
}catch(e){
return false;
}
}
function positionNewProfileCountryPicker(){
const picker = document.getElementById('new-psn-country-picker');
const button = document.getElementById('new-psn-country-button');
const menu = document.getElementById('new-psn-country-menu');
const options = document.getElementById('new-psn-country-options');
if(!picker || !button || !menu || !options)return;
if(window.innerWidth <= 768){
if(picker.classList.contains('opens-up'))picker.classList.remove('opens-up');
if(menu.style.maxHeight)menu.style.removeProperty('max-height');
if(options.style.getPropertyValue('--country-picker-options-height'))options.style.removeProperty('--country-picker-options-height');
return;
}
const rect = button.getBoundingClientRect();
const viewportHeight = window.visualViewport ? window.visualViewport.height:window.innerHeight;
const safeMargin = 16;
const menuGap = 7;
const spaceAbove = Math.max(0,rect.top - safeMargin - menuGap);
const spaceBelow = Math.max(0,viewportHeight - rect.bottom - safeMargin - menuGap);
const preferredMenuHeight = 286;
const minimumComfortableHeight = 210;
const opensUp = spaceBelow < minimumComfortableHeight && spaceAbove > spaceBelow;
const availableSpace = opensUp ? spaceAbove:spaceBelow;
const menuHeight = Math.max(145,Math.min(preferredMenuHeight,availableSpace));
const fixedMenuChrome = 61;
const optionsHeight = Math.max(82,menuHeight - fixedMenuChrome);
const nextMenuHeight = `${menuHeight}px`;
const nextOptionsHeight = `${optionsHeight}px`;
if(picker.classList.contains('opens-up')!== opensUp)picker.classList.toggle('opens-up',opensUp);
if(menu.style.maxHeight !== nextMenuHeight)menu.style.maxHeight = nextMenuHeight;
if(options.style.getPropertyValue('--country-picker-options-height')!== nextOptionsHeight)options.style.setProperty('--country-picker-options-height',nextOptionsHeight);
}
function closeNewProfileCountryPicker(){
const picker = document.getElementById('new-psn-country-picker');
const button = document.getElementById('new-psn-country-button');
const menu = document.getElementById('new-psn-country-menu');
const options = document.getElementById('new-psn-country-options');
if(picker)picker.classList.remove('is-open','opens-up');
if(button)button.setAttribute('aria-expanded','false');
if(menu)menu.style.removeProperty('max-height');
if(options)options.style.removeProperty('--country-picker-options-height');
}
window.toggleNewProfileCountryPicker = function(event){
if(event)event.stopPropagation();
const picker = document.getElementById('new-psn-country-picker');
const button = document.getElementById('new-psn-country-button');
const search = document.getElementById('new-psn-country-search');
const options = document.getElementById('new-psn-country-options');
if(!picker)return;
const opening = !picker.classList.contains('is-open');
if(!opening){
closeNewProfileCountryPicker();
return;
}
window.filterNewProfileCountryPicker('');
positionNewProfileCountryPicker();
picker.classList.add('is-open');
if(button)button.setAttribute('aria-expanded','true');
requestAnimationFrame(()=>{
positionNewProfileCountryPicker();
const selectedOption = options ? options.querySelector('.country-picker-option.is-selected'):null;
if(selectedOption)selectedOption.scrollIntoView({block:'nearest'});
if(search){
search.value = '';
if(shouldAutoFocusCountrySearch()){
try{search.focus({preventScroll:true});}catch(e){search.focus();}
}else{
search.blur();
}
}
});
};
let newProfileCountryPickerResizeFrame = 0;
function scheduleNewProfileCountryPickerPosition(){
const picker = document.getElementById('new-psn-country-picker');
if(!picker || !picker.classList.contains('is-open'))return;
if(newProfileCountryPickerResizeFrame)return;
newProfileCountryPickerResizeFrame = requestAnimationFrame(()=>{
newProfileCountryPickerResizeFrame = 0;
if(picker.isConnected && picker.classList.contains('is-open'))positionNewProfileCountryPicker();
});
}
window.addEventListener('resize',scheduleNewProfileCountryPickerPosition,{passive:true});
if(window.visualViewport){
window.visualViewport.addEventListener('resize',scheduleNewProfileCountryPickerPosition,{passive:true});
}
window.filterNewProfileCountryPicker = function(query){
const selected = normalizeProfileCountryCode(document.getElementById('new-psn-country')?.value);
renderCountryOptions(document.getElementById('new-psn-country-options'),query,selected,'selectNewProfileCountry');
};
window.selectNewProfileCountry = function(value){
setNewProfileCountry(value,true);
closeNewProfileCountryPicker();
if(typeof playUiClick === 'function')playUiClick();
};
async function initializeNewProfileCountryPicker(){
const picker = document.getElementById('new-psn-country-picker');
if(picker)delete picker.dataset.userChanged;
setNewProfileCountry(getImmediateProfileCountrySuggestion(),false);
const detected = await detectProfileCountryByIp();
if(!picker || picker.dataset.userChanged !== '1')setNewProfileCountry(detected,false);
}
function clearCountrySearchInput(inputId,filterFn,event){
if(event){
event.preventDefault();
event.stopPropagation();
}
const input = document.getElementById(inputId);
if(!input)return;
input.value = '';
if(typeof filterFn === 'function')filterFn('');
try{input.focus({preventScroll:true});}catch(e){input.focus();}
if(typeof playUiBackspace === 'function')playUiBackspace();
}
window.clearNewProfileCountrySearch = function(event){
clearCountrySearchInput('new-psn-country-search',window.filterNewProfileCountryPicker,event);
};
window.clearProfileCountrySearch = function(event){
clearCountrySearchInput('profile-country-dialog-search',window.filterProfileCountryDialog,event);
};
window.filterProfileCountryDialog = function(query){
const myName = localStorage.getItem('psn_username')|| '';
renderCountryOptions(document.getElementById('profile-country-dialog-options'),query,resolveProfileCountryCode(myName),'saveProfileCountryFromSelect');
};
function renderProfileCountry(username,sourceUser,isMe){
const row = document.getElementById('card-country');
const flag = document.getElementById('card-country-flag');
const label = document.getElementById('card-country-text');
const nameText = document.getElementById('card-country-name');
const edit = document.getElementById('card-country-edit');
if(!row || !flag || !label || !nameText)return;
const code = resolveProfileCountryCode(username,sourceUser);
const countryName = code ? getProfileCountryName(code):'Detecting…';
if(row.style.display !== 'flex')row.style.display = 'flex';
if(row.classList.contains('is-editable')!== !!isMe)row.classList.toggle('is-editable',!!isMe);
if(row.classList.contains('is-pending')!== !code)row.classList.toggle('is-pending',!code);
if(row.dataset.countryCode !== code)row.dataset.countryCode = code;
if(label.textContent !== 'Localization:')label.textContent = 'Localization:';
if(nameText.textContent !== countryName)nameText.textContent = countryName;
if(code){
const nextFlagSrc = getProfileCountryFlagUrl(code);
if(flag.getAttribute('src')!== nextFlagSrc)flag.setAttribute('src',nextFlagSrc);
const nextAlt = `${countryName} flag`;
if(flag.alt !== nextAlt)flag.alt = nextAlt;
if(flag.style.display !== 'block')flag.style.display = 'block';
if(flag.style.visibility !== 'visible')flag.style.visibility = 'visible';
if(flag.dataset.countryErrorBound !== '1'){
flag.dataset.countryErrorBound = '1';
flag.onerror = function(){this.style.visibility = 'hidden';};
}
}else{
if(flag.hasAttribute('src'))flag.removeAttribute('src');
if(flag.alt)flag.alt = '';
if(flag.style.display !== 'block')flag.style.display = 'block';
if(flag.style.visibility !== 'hidden')flag.style.visibility = 'hidden';
}
if(edit){const nextDisplay = isMe ? '':'none';if(edit.style.display !== nextDisplay)edit.style.display = nextDisplay;}
if(!code && isMe)ensureProfileCountryForUser(username,sourceUser);
}
let profileCountryDialogCloseTimer = null;
window.startProfileCountryEdit = function(event){
if(event){
event.preventDefault();
event.stopPropagation();
}
const modal = document.getElementById('modal-sys-profile');
const myName = String(localStorage.getItem('psn_username')|| '').trim();
if(!modal || !myName || myName === 'null' || myName === 'undefined')return;
const displayedName = String(modal.dataset.profileUsername || document.getElementById('card-username')?.textContent || '').trim();
if(displayedName && displayedName !== myName)return;
modal.dataset.profileUsername = myName;
const dialog = document.getElementById('modal-sys-profile-country');
const dialogCard = dialog ? dialog.querySelector('.profile-country-dialog-card'):null;
const search = document.getElementById('profile-country-dialog-search');
if(!dialog)return;
if(profileCountryDialogCloseTimer){
clearTimeout(profileCountryDialogCloseTimer);
profileCountryDialogCloseTimer = null;
}
if(dialogCard)dialogCard.style.removeProperty('height');
if(search)search.value = '';
window.filterProfileCountryDialog('');
dialog.classList.remove('show');
dialog.style.display = 'flex';
if(dialogCard){
const initialHeight = window.getComputedStyle(dialogCard).height;
if(initialHeight && initialHeight !== 'auto')dialogCard.style.height = initialHeight;
}
dialog.style.removeProperty('opacity');
dialog.style.removeProperty('pointer-events');
dialog.setAttribute('aria-hidden','false');
requestAnimationFrame(()=>{
dialog.classList.add('show');
});
if(search){
if(shouldAutoFocusCountrySearch()){
setTimeout(()=>{
try{search.focus({preventScroll:true});}catch(e){search.focus();}
},0);
}else{
search.blur();
}
}
if(typeof playUiClick === 'function')playUiClick();
};
window.cancelProfileCountryEdit = function(){
const dialog = document.getElementById('modal-sys-profile-country');
if(!dialog)return;
if(profileCountryDialogCloseTimer)clearTimeout(profileCountryDialogCloseTimer);
dialog.classList.remove('show');
dialog.setAttribute('aria-hidden','true');
dialog.style.removeProperty('opacity');
dialog.style.removeProperty('pointer-events');
profileCountryDialogCloseTimer = setTimeout(()=>{
dialog.style.display = 'none';
profileCountryDialogCloseTimer = null;
},300);
};
window.saveProfileCountryFromSelect = function(value){
const myName = localStorage.getItem('psn_username')|| '';
if(!myName || myName === 'null')return;
const code = persistProfileCountry(myName,value,{sync:true});
if(!code)return;
window.cancelProfileCountryEdit();
renderProfileCountry(myName,{countryCode:code,settingsData:{countryCode:code}},true);
if(typeof isOnlinePlayersModalVisible === 'function' && isOnlinePlayersModalVisible())renderOnlineList();
if(typeof playUiClick === 'function')playUiClick();
};
document.addEventListener('click',event =>{
const picker = document.getElementById('new-psn-country-picker');
if(picker?.classList.contains('is-open')&& !picker.contains(event.target))closeNewProfileCountryPicker();
});
let selectedAvatarUrl = AVAILABLE_AVATARS[0];
if(!window.userTrophies)window.userTrophies ={};
if(!window.wishlist)window.wishlist =[];
if(!window.downloadHistory)window.downloadHistory =[];
if(!window.favoritesLibrary)window.favoritesLibrary =[];
window.__libraryDataRevision = Number(window.__libraryDataRevision || 0);
window.__libraryStructureRevision = Number(window.__libraryStructureRevision || 0);
window.__favoritesDataRevision = Number(window.__favoritesDataRevision || 0);
window.__psnStoreCacheRevision = Number(window.__psnStoreCacheRevision || 0);
window.bumpLibraryCollectionRevision = function(scope = 'all',lastPlayedOnly = false){
if(scope === 'library' || scope === 'all'){
window.__libraryDataRevision++;
if(!lastPlayedOnly){
window.__libraryStructureRevision++;
window.refreshRevivedSavedLibrary?.();
}
}
if(scope === 'favorites' || scope === 'all')window.__favoritesDataRevision++;
};
window.bumpPsnStoreCacheRevision = function(){
window.__psnStoreCacheRevision++;
};
function getAllUsers(){
const users = localStorage.getItem(GLOBAL_USERS_KEY);
return users ? JSON.parse(users):[];
}
// Start decoding bundled choices while the rest of the application scripts load.
// Never request custom profile URLs here. The rendered grid owns those images.
function warmPsnLoginAvatars(){
try{
if(navigator.connection?.saveData||document.hidden||window.psnLabOff?.('warm'))return;
const users=getAllUsers();
if(!Array.isArray(users))return;
if(!users.length){getPickerAvatar(0);return;}
for(const name of users.slice(0,3)){
const url=localStorage.getItem(name+'_psn_avatar')||AVAILABLE_AVATARS[0];
const index=AVAILABLE_AVATARS.indexOf(url);
if(index>=0)getPickerAvatar(index);
}
}catch(_){}
}
function saveUserToGlobalList(username){
let users = getAllUsers();
if(!users.includes(username)){
if(users.length < 3){
users.push(username);
safeLocalStorageSet(GLOBAL_USERS_KEY,JSON.stringify(users));
return true;
}
return false;
}
return true;
}
function deleteUser(username,btnElement){
if(!getAllUsers().includes(username))return;
if(!confirm(`Do you really want to delete the "${username}"?`))return;
const card = btnElement?.closest('.user-profile-card');
const keysToClear =[
'psn_user_trophies',COOKIE_NAME_HISTORY,STORAGE_KEY_WISHLIST,
'psn_accessed_days','psn_download_trophy_stats',STORAGE_KEY_FAVS,'psn_trailers_watched',STORAGE_KEY_AUDIO,STORAGE_KEY_BACKGROUND_MUSIC_VOLUME,STORAGE_KEY_SOUND_EFFECTS_VOLUME,
STORAGE_KEY_UX,STORAGE_KEY_CHAT_SOUND,STORAGE_KEY_DIRECT_CHAT_SOUND,STORAGE_KEY_AUTO_FOLLOW_POSTS,STORAGE_KEY_HAPTIC_FEEDBACK,STORAGE_KEY_INTERFACE_BLUR,PSN_MEDIUM_BLUR_KEY,'psn_interface_blur_auto_v1','psn_card_blur_enabled','psn_card_blur_choice_v2',STORAGE_KEY_COLLECTION_MEMORY_OPTIMIZATION,'psn_last_chat_read',
'psn_chat_dot','psn_dl_dot','psn_wish_dot','psn_wish_dot_items','psn_trophy_dot','psn_fav_dot','psn_fav_dot_items',
'psn_avatar','psn_theme_color',STORAGE_KEY_THEME_COLOR_UPDATED_AT,STORAGE_KEY_PROFILE_COUNTRY
];
const token = window.schedulePsnUndoAction({
title:'User removed',
description:`${username} was removed from this device.`,
duration:6500,
stage:()=>{
const users = getAllUsers();
const index = users.indexOf(username);
if(index < 0 || safeLocalStorageSet(GLOBAL_USERS_KEY,JSON.stringify(users.filter(user => user !== username)))=== false){
throw new Error('Could not remove saved user');
}
const staged ={index,active:true,animation:null};
const finish =()=>{
if(!staged.active)return;
staged.active = false;
card?.remove();
loadUserGrid();
};
if(card && typeof card.animate === 'function'){
card.classList.add('psn-login-user-removing');
staged.animation = card.animate([
{transform:'translate3d(0,0,0) scale(1)',opacity:1,filter:'blur(0px)'},
{transform:'translate3d(0,-3px,0) scale(.72)',opacity:.90,filter:'blur(0px)',offset:.50},
{transform:'translate3d(0,-10px,0) scale(.06)',opacity:0,filter:'blur(calc(4px * var(--psn-ui-blur-scale,1)))'}
],{duration:540,easing:'cubic-bezier(.24,.7,.25,1)',fill:'forwards'});
staged.animation.finished.then(finish,()=>{});
}else{
finish();
}
if(typeof playUiRemove === 'function')playUiRemove();
return staged;
},
undo:staged =>{
if(!staged)return;
staged.active = false;
if(staged.animation)staged.animation.cancel();
const users = getAllUsers();
if(!users.includes(username)){
users.splice(Math.min(staged.index,users.length),0,username);
safeLocalStorageSet(GLOBAL_USERS_KEY,JSON.stringify(users));
}
loadUserGrid();
const restored = Array.from(document.querySelectorAll('#ps5-user-grid .user-profile-card:not(.new-user-card)'))
.find(item => item.querySelector('.profile-login-username')?.textContent === username);
if(restored && typeof restored.animate === 'function'){
restored.style.setProperty('animation','none','important');
const motion = restored.animate([
{transform:'translate3d(0,3px,0) scale(.16)',opacity:0,filter:'blur(calc(3px * var(--psn-ui-blur-scale,1)))'},
{transform:'translate3d(0,-2px,0) scale(1.035)',opacity:1,filter:'blur(0px)',offset:.75},
{transform:'translate3d(0,0,0) scale(1)',opacity:1,filter:'blur(0px)'}
],{duration:490,easing:'cubic-bezier(.16,1,.3,1)'});
motion.finished.finally(()=> restored.style.removeProperty('animation')).catch(()=>{});
}
},
commit:staged =>{
if(!staged)return;
if(staged.active){
staged.active = false;
staged.animation?.cancel();
card?.remove();
loadUserGrid();
}
if(getAllUsers().includes(username))return;
keysToClear.forEach(key => localStorage.removeItem(`${username}_${key}`));
if(typeof window.clearContentReportMineCacheForUser === 'function')window.clearContentReportMineCacheForUser(username);
if(localStorage.getItem('psn_username')=== username)localStorage.removeItem('psn_username');
}
});
if(token){
const toast = document.getElementById('android-toast');
if(toast)toast.style.zIndex = '10000020';
}
}
let currentLoginUser = null;
window.__psnPasswordResetUser = window.__psnPasswordResetUser || '';
window.__psnPasswordResetExpiryTimer = window.__psnPasswordResetExpiryTimer || null;
window.setPasswordResetLoginMode = function(username = '',enabled = true){
const name = String(username || '').trim();
if(enabled && name){
window.__psnPasswordResetUser = name;
}else if(!enabled &&(!name || String(window.__psnPasswordResetUser || '')=== name)){
window.__psnPasswordResetUser = '';
}
const activeName = String(window.__psnPasswordResetUser || '');
const active = !!activeName &&(!name || activeName === name);
const passwordLabel = document.getElementById('login-password-label');
const passInput = document.getElementById('login-psn-pass');
if(passwordLabel){
const label = active ? 'Enter New Password':'Enter Password';
if(passwordLabel.textContent !== label)passwordLabel.textContent = label;
}
if(passInput)passInput.classList.toggle('password-reset-mode',active);
return active;
};
window.clearPasswordResetExpiryTimer = function(){
if(window.__psnPasswordResetExpiryTimer){
clearTimeout(window.__psnPasswordResetExpiryTimer);
window.__psnPasswordResetExpiryTimer = null;
}
};
window.schedulePasswordResetExpiry = function(username = '',expiresAt = 0){
window.clearPasswordResetExpiryTimer();
const name = String(username || '').trim();
const expiry = Number(expiresAt || 0);
if(!name || !Number.isFinite(expiry)|| expiry <= Date.now())return;
window.__psnPasswordResetExpiryTimer = setTimeout(()=>{
window.__psnPasswordResetExpiryTimer = null;
if(String(window.__psnPasswordResetUser || '')!== name)return;
window.setPasswordResetLoginMode(name,false);
localStorage.removeItem(`${name}_psn_password`);
if(typeof currentLoginUser !== 'undefined')currentLoginUser = name;
if(typeof window.psnResetLoginUiState === 'function')window.psnResetLoginUiState(name);
const passInput = document.getElementById('login-psn-pass');
if(passInput){
passInput.value = '';
passInput.classList.remove('password-reset-mode');
}
},Math.max(0,expiry - Date.now())+ 50);
};
let currentAvatarIndex = 0;
function getPsnWelcomeMessageContent(){
return document.getElementById('welcome-msg');
}
window.getPsnWelcomeMessageContent = getPsnWelcomeMessageContent;
function getPsnWelcomeMessageSource(mode = 'welcome',value = ''){
switch(mode){
case 'welcome-back':
return{sourceText:'Welcome Back to NoPayStation™ Network Database',ownerName:''};
case 'logging':{
const ownerName = String(value || '').trim();
return{sourceText:`Logging in as ${ownerName}...`,ownerName};
}
case 'text':
return{sourceText:String(value || ''),ownerName:''};
case 'welcome':
default:
return{sourceText:'Welcome to NoPayStation™ Network Database',ownerName:''};
}
}
window.getPsnWelcomeMessageSource = getPsnWelcomeMessageSource;
window.setPsnUserSelectSubtitle = function(sourceText = '',options ={}){
const subtitle = document.getElementById('user-select-subtitle');
if(!subtitle)return null;
const source = String(sourceText || '');
const renderToken = String((Number(subtitle.dataset.psnSubtitleRenderToken || 0)|| 0)+ 1);
subtitle.dataset.psnSubtitleRenderToken = renderToken;
subtitle.dataset.psnSubtitleSource = encodeURIComponent(source);
const applyText = displayText =>{
if(!subtitle.isConnected || subtitle.dataset.psnSubtitleRenderToken !== renderToken)return;
const text=String(displayText || source);
if(subtitle.textContent!==text)subtitle.textContent=text;
};
const immediate = typeof window.getImmediateInterfaceDisplayText === 'function'
? window.getImmediateInterfaceDisplayText(source,subtitle)
:'';
const translationPromise = immediate
? Promise.resolve(immediate)
:(options.translate !== false && typeof window.resolveInterfaceDisplayText === 'function'
? window.resolveInterfaceDisplayText(source,subtitle).catch(()=> source)
:Promise.resolve(source));
if(options.animate === true){
const restingOpacity = subtitle.dataset.psnSubtitleRestingOpacity || subtitle.style.opacity || '0.5';
subtitle.dataset.psnSubtitleRestingOpacity = restingOpacity;
subtitle.style.transition = 'opacity 0.25s ease';
subtitle.style.opacity = '0';
const fadeOutDone = new Promise(resolve => setTimeout(resolve,250));
const translationReady = Promise.race([
translationPromise,
new Promise(resolve => setTimeout(()=> resolve(source),650))
]);
Promise.all([fadeOutDone,translationReady]).then(([,displayText])=>{
if(!subtitle.isConnected || subtitle.dataset.psnSubtitleRenderToken !== renderToken)return;
applyText(displayText);
requestAnimationFrame(()=>{
if(subtitle.dataset.psnSubtitleRenderToken === renderToken)subtitle.style.opacity = restingOpacity;
});
});
return subtitle;
}
if(subtitle.dataset.psnSubtitleRestingOpacity)subtitle.style.opacity = subtitle.dataset.psnSubtitleRestingOpacity;
applyText(immediate || source);
if(!immediate && options.translate !== false && typeof window.resolveInterfaceDisplayText === 'function'){
translationPromise.then(applyText).catch(()=>{});
}
return subtitle;
};
window.restorePsnUserSelectSubtitle = function(knownUsers){
const maintenanceAdminOnly = document.body.classList.contains('admin-maintenance-login-bypass')&& typeof adminGetLocalAdminUsers === 'function';
const urlAdminBootstrap = maintenanceAdminOnly && typeof adminMaintenanceUrlBypassEnabled === 'function' && adminMaintenanceUrlBypassEnabled();
const users = Array.isArray(knownUsers)?knownUsers:maintenanceAdminOnly ? adminGetLocalAdminUsers():(typeof getAllUsers === 'function' ? getAllUsers():[]);
const showAdminBootstrapCard = maintenanceAdminOnly && urlAdminBootstrap && users.length === 0;
const sourceText = maintenanceAdminOnly
?(showAdminBootstrapCard
? 'Maintenance mode is active. Use ?bypass or &admin in the URL, then create or log into an admin account.'
:'Maintenance mode is active. Select a local admin profile to continue.')
:"Who's using this device?";
return window.setPsnUserSelectSubtitle(sourceText);
};
function preparePsnWelcomeMessageHost(content,sourceText,ownerName = ''){
if(!content)return;
if(ownerName)content.setAttribute('data-interface-owner-name',encodeURIComponent(ownerName));
else content.removeAttribute('data-interface-owner-name');
content.dataset.psnWelcomeSource = encodeURIComponent(String(sourceText || ''));
}
let psnAccentGraphemeSegmenter = null;
function psnHeadingGraphemes(text){
if(/^[\x20-\x7e\u2122]*$/.test(text)||typeof Intl.Segmenter!=='function')return text;
psnAccentGraphemeSegmenter ||= new Intl.Segmenter(undefined,{granularity:'grapheme'});
return psnAccentGraphemeSegmenter.segment(text);
}
function renderPsnWelcomeMessageText(content,displayText,animate = false){
const text = String(displayText || '');
const alreadyAnimated = content.firstElementChild?.classList.contains('psn-welcome-reveal');
if(content.textContent === text &&(!animate || alreadyAnimated))return;
if(!animate || !text || window.matchMedia('(prefers-reduced-motion: reduce)').matches){
content.textContent = text;
return;
}
const wrapper = document.createElement('span');
wrapper.className = 'psn-welcome-reveal';
let index = 0;
for(const part of text.split(/(\s+)/)){
if(!part)continue;
if(/^\s+$/.test(part)){
wrapper.append(document.createTextNode(part));
continue;
}
const word = document.createElement('span');
word.className = 'psn-intro-title-word';
for(const piece of psnHeadingGraphemes(part)){
const character = typeof piece==='string' ? piece:piece.segment;
const span = document.createElement('span');
span.className = 'psn-intro-title-char';
span.style.setProperty('--psn-title-char-index',String(Math.min(index++,60)));
span.textContent = character;
word.append(span);
}
wrapper.append(word);
}
content.replaceChildren(wrapper);
}
const psnAccentActiveHeadings = new WeakMap();
const psnAccentActiveRecords = new Set();
const psnAccentDetachedNodes = new WeakSet();
const psnAccentRevealWrappers = new WeakSet();
window.psnIsAccentRevealWrapper = node => psnAccentRevealWrappers.has(node);
const psnAccentMotionPreference = window.matchMedia('(prefers-reduced-motion: reduce)');
window.psnIsAccentTextTemporarilyDetached = node => psnAccentDetachedNodes.has(node);
window.finishPsnAccentTextReveal = host => psnAccentActiveHeadings.get(host)?.finish();
window.finishPsnAccentTextReveals =()=>{
for(const record of psnAccentActiveRecords)record.finish();
};
document.addEventListener('visibilitychange',()=>{
if(document.hidden)window.finishPsnAccentTextReveals();
});
psnAccentMotionPreference.addEventListener?.('change',event =>{
if(event.matches)window.finishPsnAccentTextReveals();
});
window.psnRevealAccentText = function(host,options ={}){
if(!host?.isConnected || document.hidden || psnAccentMotionPreference.matches || window.isRestoringHistory)return false;
const active = psnAccentActiveHeadings.get(host);
if(active){
if(active.replacements.some(entry=>entry.wrapper.parentNode===host))return false;
active.finish();
}
const textNodes =[];
for(const node of host.childNodes){
if(node.nodeType === 3 && node.textContent.trim()&&
!window.isPsnInterfaceTranslationNodePending?.(node))textNodes.push(node);
}
if(!textNodes.length)return false;
// A logo-only or already wrapped heading cannot reveal text; avoid geometry.
if(!options.knownVisible && !host.getClientRects().length)return false;
const replacements =[];
const flightTiming = options.morphTiming === 'flight';
const groupSize = flightTiming ? 4:1;
let index = 0;
for(const original of textNodes){
if(index >= 60)break;
const wrapper = document.createElement('span');
wrapper.className = 'psn-accent-reveal-text' +(options.colorOnly ? ' psn-accent-reveal-color-only':'')+
(options.morphTiming === 'flight' ? ' psn-accent-reveal-morph-flight':
options.morphTiming === 'contained' ? ' psn-accent-reveal-morph-contained':'');
wrapper.setAttribute('data-no-translate','true');
wrapper.setAttribute('translate','no');
if(options.color)wrapper.style.setProperty('--psn-accent-start',options.color);
const text = original.textContent;
const segments = psnHeadingGraphemes(text);
let offset = 0,run = '',runIndex = 0,runCount = 0,spaces = '';
const flushRun =()=>{
if(!runCount)return;
const span = document.createElement('span');
span.className = 'psn-accent-reveal-char';
span.style.setProperty('--psn-accent-index',String(runIndex));
span.textContent = run;
wrapper.append(span);
run = '';
runCount = 0;
};
for(const piece of segments){
if(index >= 60)break;
const char = typeof piece === 'string' ? piece:piece.segment;
offset += char.length;
if(/^\s+$/.test(char)){
if(runCount)run += char;
else spaces += char;
continue;
}
if(!runCount){
if(spaces){wrapper.append(document.createTextNode(spaces));spaces = '';}
runIndex = index;
}
run += char;
index++;
if(++runCount === groupSize)flushRun();
}
flushRun();
const tail = spaces + text.slice(offset);
if(tail)wrapper.append(document.createTextNode(tail));
psnAccentDetachedNodes.add(original);
psnAccentRevealWrappers.add(wrapper);
original.replaceWith(wrapper);
replacements.push({original,wrapper});
}
if(!index)return false;
const record ={replacements,timer:0,finish:null};
const finish = record.finish =()=>{
if(psnAccentActiveHeadings.get(host)!== record)return;
psnAccentActiveHeadings.delete(host);
psnAccentActiveRecords.delete(record);
clearTimeout(record.timer);
let needsTranslationCleanup = false;
for(const{original,wrapper}of replacements){
psnAccentDetachedNodes.delete(original);
if(wrapper.parentNode === host)wrapper.replaceWith(original);
if(!original.isConnected && !flightTiming)needsTranslationCleanup = true;
}
if(needsTranslationCleanup)window.schedulePsnInterfaceDetachedCleanup?.();
};
psnAccentActiveHeadings.set(host,record);
psnAccentActiveRecords.add(record);
const cleanupDelay = options.morphTiming === 'flight' ? 240 + index * 2:
450 + index * 12 +(options.morphTiming === 'contained' ? 173:0);
record.timer = setTimeout(finish,cleanupDelay);
return true;
};
const psnAccentViewHeadingSelectors ={
'view-social':'.psn-social-heading-title h1',
'view-explore':'.hero-slide.active-slide .hero-game-title',
'view-trending':':scope > h2 > div',
'view-browse':'.browse-title-text',
'view-franchises':'#psn-franchise-title',
'view-downloads':':scope > h2 > div',
'view-wishlist':':scope > h2 > div',
'view-guides':'.guides-title-text',
'view-notifications':':scope > h2 > div',
'view-settings':':scope > h2 > span',
'view-admin':':scope > h2 > div',
'view-rewards':':scope > h2 > div',
'view-trophies':'.trophy-header-title h2',
'subview-games':'.library-title-label',
'subview-favs':':scope > h2 > div',
'subview-files':'.file-manager-title-label',
'subview-chat':':scope > h2 > div:first-child > div:first-child',
'subview-messages':':scope > h2 > div:first-child',
'subview-monitor':'.system-monitor-title-main > span:first-child',
'subview-online-revived':'#revived-server-title-label',
'subview-online-featured':'.hero-game-title',
'subview-friends':'#friends-title-val',
'subview-activity':'.psn-social-subview-title',
'subview-play-together':'.psn-social-subview-title'
};
// Only audited fixed heading paths use structural visibility. Keep geometry
// for dynamic or changed markup, even if its view is visibly active.
const psnAccentFixedRootHeadings = new Set([
'view-trending','view-downloads','view-wishlist','view-notifications','view-settings','view-rewards',
'view-browse','view-franchises','view-guides'
]);
const psnAccentFixedSubviewParents = new Map([
['subview-favs','view-library'],['subview-chat','view-chat'],['subview-messages','view-chat'],
['subview-files','view-library'],['subview-online-revived','view-online'],
['subview-friends','view-chat'],['subview-activity','view-chat'],['subview-play-together','view-chat']
]);
function isPsnAccentFixedHeadingPath(view,host){
if(!host)return false;
const parentId=psnAccentFixedSubviewParents.get(view.id);
if(!parentId && !psnAccentFixedRootHeadings.has(view.id))return false;
const root=parentId?view.parentElement:view;
if(parentId&&root?.id!==parentId)return false;
if(root?.parentElement?.id!=='scroll-area')return false;
const parent=host.parentElement;
const grand=parent?.parentElement;
switch(view.id){
case 'view-browse':
return host.tagName==='SPAN'&&host.classList.contains('browse-title-text')&&
parent?.tagName==='DIV'&&parent.classList.contains('browse-title-main')&&
grand?.tagName==='H2'&&grand.classList.contains('browse-title-row')&&grand.parentElement===view;
case 'view-franchises':
return host.tagName==='SPAN'&&host.id==='psn-franchise-title'&&
parent?.tagName==='H2'&&parent.classList.contains('section-title')&&
grand?.tagName==='DIV'&&grand.classList.contains('content-area')&&grand.parentElement===view;
case 'view-guides':
case 'subview-files':
case 'subview-online-revived':
return host.tagName==='SPAN'&&parent?.tagName==='DIV'&&grand?.tagName==='H2'&&
grand.parentElement===view&&(
view.id==='view-guides'?host.classList.contains('guides-title-text'):
view.id==='subview-files'?host.classList.contains('file-manager-title-label')&&parent.classList.contains('file-manager-title-main'):
host.id==='revived-server-title-label');
case 'subview-friends':
return host.tagName==='DIV'&&host.id==='friends-title-val'&&parent?.tagName==='DIV'&&
parent.classList.contains('psn-social-subview-title')&&grand?.tagName==='H2'&&grand.parentElement===view;
case 'subview-activity':
case 'subview-play-together':
return host.tagName==='DIV'&&host.classList.contains('psn-social-subview-title')&&
parent?.tagName==='H2'&&parent.parentElement===view;
default:{
const expectedHeader=view.id==='subview-chat'?grand:parent;
if(expectedHeader?.tagName!=='H2'||expectedHeader.parentElement!==view)return false;
return view.id==='view-settings'?host.tagName==='SPAN':host.tagName==='DIV';
}
}
}
function revealPsnViewHeading(view,preparedHost=undefined){
if(!view || document.hidden || window.isRestoringHistory)return;
const selector = psnAccentViewHeadingSelectors[view.id];
if(!selector)return;
const host=preparedHost===undefined?view.querySelector(selector):preparedHost;
// Audited heading paths have no responsive display:none rules. Verify the
// live parent path and explicitly shown views; retain the fallback for
// any future markup change, CSS-only hiding state or dynamic heading.
const fixedPath=isPsnAccentFixedHeadingPath(view,host);
const staticRootHeading=(view.id === 'view-explore' || view.id === 'view-social' ||
(fixedPath&&psnAccentFixedRootHeadings.has(view.id))) && view.style.display === 'block';
const staticSubviewHeading=(view.id === 'subview-games' || view.id === 'subview-online-featured' ||
(fixedPath&&psnAccentFixedSubviewParents.has(view.id))) &&
(view.style.display === 'block' || view.style.display === 'flex') &&
view.closest('.view-section')?.style.display === 'block';
let knownVisible = !!host && (staticRootHeading || staticSubviewHeading) &&
document.body.classList.contains('psn-home-interactive') &&
!document.body.classList.contains('ps3-pad-page-active');
if(knownVisible){
for(let node = host;node;node = node.parentElement){
if(node.hidden || node.style.display === 'none' || node.style.display === 'contents'){knownVisible = false;break;}
}
}
window.psnRevealAccentText(host,knownVisible ? {knownVisible:true}:undefined);
}
function isPsnWelcomeRevealPending(content){
return !!content.closest('#ps5-boot-container')?.classList.contains('boot-intro-pending');
}
window.setPsnWelcomeMessage = function(mode = 'welcome',value = '',options ={}){
const content = getPsnWelcomeMessageContent();
if(!content)return null;
if(mode !== 'logging')document.getElementById('psn-login-welcome-symbol')?.style.removeProperty('opacity');
const{sourceText,ownerName}= getPsnWelcomeMessageSource(mode,value);
preparePsnWelcomeMessageHost(content,sourceText,ownerName);
const renderToken = String((Number(content.dataset.psnWelcomeRenderToken || 0)|| 0)+ 1);
content.dataset.psnWelcomeRenderToken = renderToken;
const animate = options.animate !== false &&(mode === 'welcome' || mode === 'welcome-back' || mode === 'logging' || /^Welcome (?:back )?to /i.test(sourceText));
const applyText =(displayText,reveal = animate)=>{
if(!content.isConnected || content.dataset.psnWelcomeRenderToken !== renderToken)return;
renderPsnWelcomeMessageText(content,String(displayText || sourceText),reveal);
};
if(Object.prototype.hasOwnProperty.call(options,'displayText')){
applyText(options.displayText);
return content;
}
const immediate = typeof window.getImmediateInterfaceDisplayText === 'function'
? window.getImmediateInterfaceDisplayText(sourceText,content)
:'';
applyText(immediate || sourceText);
if(!immediate && options.translate !== false && typeof window.resolveInterfaceDisplayText === 'function'){
window.resolveInterfaceDisplayText(sourceText,content)
.then(displayText => applyText(displayText,animate && isPsnWelcomeRevealPending(content)))
.catch(()=>{});
}
return content;
};
window.restorePsnWelcomeMessageSource = function(){
const content = getPsnWelcomeMessageContent();
if(!content)return;
let sourceText = '';
try{sourceText = decodeURIComponent(content.dataset.psnWelcomeSource || '');}
catch(err){sourceText = content.dataset.psnWelcomeSource || '';}
if(sourceText)renderPsnWelcomeMessageText(content,sourceText,isPsnWelcomeRevealPending(content));
};
window.refreshPsnWelcomeMessageTranslation = function(){
const content = getPsnWelcomeMessageContent();
if(!content)return;
let sourceText = '';
try{sourceText = decodeURIComponent(content.dataset.psnWelcomeSource || '');}
catch(err){sourceText = content.dataset.psnWelcomeSource || '';}
if(!sourceText)sourceText = content.textContent || '';
const immediate = typeof window.getImmediateInterfaceDisplayText === 'function'
? window.getImmediateInterfaceDisplayText(sourceText,content)
:'';
if(immediate){
renderPsnWelcomeMessageText(content,immediate,isPsnWelcomeRevealPending(content));
return;
}
if(typeof window.resolveInterfaceDisplayText !== 'function')return;
const token = String((Number(content.dataset.psnWelcomeRenderToken || 0)|| 0)+ 1);
content.dataset.psnWelcomeRenderToken = token;
window.resolveInterfaceDisplayText(sourceText,content).then(displayText =>{
if(content.isConnected && content.dataset.psnWelcomeRenderToken === token)renderPsnWelcomeMessageText(content,displayText,isPsnWelcomeRevealPending(content));
}).catch(()=>{});
};
function loadUserGrid(){
const maintenanceAdminOnly = document.body.classList.contains('admin-maintenance-login-bypass')&& typeof adminGetLocalAdminUsers === 'function';
const urlAdminBootstrap = maintenanceAdminOnly && typeof adminMaintenanceUrlBypassEnabled === 'function' && adminMaintenanceUrlBypassEnabled();
const users = maintenanceAdminOnly ? adminGetLocalAdminUsers():getAllUsers();
const showAdminBootstrapCard = maintenanceAdminOnly && urlAdminBootstrap && users.length === 0;
const userGrid = document.getElementById('ps5-user-grid');
const welcomeMsg = document.getElementById('welcome-msg');
const subtitle = document.getElementById('user-select-subtitle');
const lastUser = localStorage.getItem('psn_username');
const rememberedLogin = lastUser || localStorage.getItem('psn_last_login_user');
const lastLogin = users.includes(rememberedLogin)?rememberedLogin:users[0];
const manageBtn = document.getElementById('manage-profiles-btn');
const emptyProfileHint = document.getElementById('ps5-empty-profile-hint');
if(!userGrid)return;
cancelPsnUserEditMotion();
if(emptyProfileHint)emptyProfileHint.classList.toggle('is-visible',!maintenanceAdminOnly && users.length === 0);
if(manageBtn){
if(maintenanceAdminOnly){
manageBtn.style.display = 'none';
isEditMode = false;
userGrid.classList.remove('edit-mode');
manageBtn.classList.remove('active');
}else if(users.length > 0){
manageBtn.style.display = 'flex';
}else{
manageBtn.style.display = 'none';
isEditMode = false;
userGrid.classList.remove('edit-mode');
manageBtn.classList.remove('active');
}
}
if(welcomeMsg){
if(maintenanceAdminOnly){
window.setPsnWelcomeMessage('text',showAdminBootstrapCard ? 'Admin login required':'Admin access required');
}else{
window.setPsnWelcomeMessage(users.length > 0 ? 'welcome-back':'welcome');
}
}
const oldController = document.getElementById('ps5-controller-indicator');
if(!subtitle)oldController?.remove();
if(subtitle){
window.restorePsnUserSelectSubtitle(users);
if(!oldController)subtitle.insertAdjacentHTML('afterend',`
				<div id="ps5-controller-indicator" style="display: flex; flex-direction: column; align-items: center; margin-top: 15px; margin-bottom: 25px; opacity: 0.8;">
					<i class="fas fa-gamepad" style="font-size: 24px; color: #fff;"></i>
                    <div class="psn-login-pad-light" style="width: 14px; height: 3px; background: var(--ps-blue, #0070cc); border-radius: 2px; margin-top: 4px; box-shadow: 0 0 8px var(--ps-blue, #0070cc);"></div>
				</div>
			`);
}
const userCardHtml =[];
users.forEach(user =>{
const userImg = localStorage.getItem(`${user}_psn_avatar`)|| AVAILABLE_AVATARS[0];
const isActive =(user === lastUser);
const activeClass = isActive ? "active-user":"";
const isLast = user===lastLogin;
const loginTheme = normalizeSystemTheme(localStorage.getItem(`${user}_psn_theme_color`));
const nameStyle = isActive ? "color: var(--ps-blue);":"color: white;";
userCardHtml.push(`
				<div class="user-profile-card ${isLast?'psn-login-last-user':''}" data-login-theme="${loginTheme}" onmouseenter="if(typeof playUiHover === 'function') playUiHover()">
					<div onclick="if(!isEditMode) promptLogin('${user}')" style="position: relative; display: flex; flex-direction: column; align-items: center;">
						<div class="psn-login-avatar-motion"><div class="user-avatar-ps5 ${activeClass}">
							<img decoding="async" src="${userImg}">
							<button class="delete-user-btn" onclick="event.stopPropagation(); deleteUser('${user}', this)">
								<i class="fas fa-trash-alt"></i>
							</button>
						</div></div>
						<p class="profile-login-username" data-no-translate="true" translate="no" style="margin-top: 15px; font-weight: bold; transition: 0.3s; ${nameStyle}">${user}</p>
					</div>
				</div>`);
});
if((users.length < 3 && !maintenanceAdminOnly)|| showAdminBootstrapCard){
const isFirstUser = users.length === 0;
const avatarScale = isFirstUser ? "1":"0.7";
const labelMargin = isFirstUser ? "15px":"-15px";
const labelClass = isFirstUser ? "":"hover-only";
const iconClass = showAdminBootstrapCard ? 'fas fa-user-shield':'fas fa-plus';
const labelText = showAdminBootstrapCard ? 'Admin Login':'Add User';
userCardHtml.push(`
				<div class="user-profile-card new-user-card" onclick="promptNewUser()" onmouseenter="if(typeof playUiHover === 'function') playUiHover()" style="opacity: 0.78;">
					<div style="display: flex; flex-direction: column; align-items: center;">
						<div class="psn-login-avatar-motion" style="--new-user-scale: ${avatarScale};"><div class="user-avatar-ps5 add-user-icon" style="transform-origin: center center;">
							<i class="${iconClass}"></i>
						</div></div>
						<p class="new-user-label ${labelClass}" style="margin-top: ${labelMargin}; font-weight: bold; color: white; transition: opacity 0.3s ease;">${labelText}</p>
					</div>
				</div>`);
}
userGrid.innerHTML=userCardHtml.join('');
userGrid.classList.toggle('edit-mode',isEditMode);
manageBtn?.classList.toggle('active',isEditMode);
const addUserCard = userGrid.querySelector('.new-user-card');
if(addUserCard && isEditMode)addUserCard.style.display = 'none';
window.dispatchEvent(new Event('psn-login-grid-change'));
}
function getUserKey(key){
const user = localStorage.getItem('psn_username');
return(user && user !== "null")? `${user}_${key}`:key;
}
function saveState(key,value){
const finalKey = getUserKey(key);
const nextValue = String(value);
const previousValue = window.localStorage.getItem(finalKey);
const stored = safeLocalStorageSet(finalKey,nextValue,previousValue);
if(stored !== false && previousValue !== nextValue && window.__profileNotificationSyncKeys && window.__profileNotificationSyncKeys.has(key)&& typeof window.queueProfileNotificationStateSync === 'function'){
window.queueProfileNotificationStateSync(key,previousValue,nextValue);
}
return stored;
}
function loadState(key){
const finalKey = getUserKey(key);
return window.localStorage.getItem(finalKey);
}
function getProfileListTimestampStorageKey(type){
return PROFILE_LIST_SYNC_TIMESTAMP_KEYS[type]|| `psn_${type}_updated_at`;
}
function normalizeProfileListTimestamp(value){
const timestamp = Number(value || 0);
return Number.isFinite(timestamp)&& timestamp > 0 ? timestamp:0;
}
function getProfileSettingsUpdatedAtForUser(username){
const activeUser = localStorage.getItem('psn_username')|| '';
const safeUser = username || activeUser || '';
const scoped = safeUser ? normalizeProfileListTimestamp(localStorage.getItem(`${safeUser}_${STORAGE_KEY_SETTINGS_UPDATED_AT}`)):0;
const active =(!safeUser || safeUser === activeUser)? normalizeProfileListTimestamp(localStorage.getItem(STORAGE_KEY_SETTINGS_UPDATED_AT)):0;
return Math.max(scoped,active)|| 0;
}
function setProfileSettingsUpdatedAtForUser(username,value){
const timestamp = normalizeProfileListTimestamp(value);
if(!timestamp)return 0;
const activeUser = localStorage.getItem('psn_username')|| '';
const safeUser = username || activeUser || '';
if(safeUser && safeUser !== "null")safeLocalStorageSet(`${safeUser}_${STORAGE_KEY_SETTINGS_UPDATED_AT}`,String(timestamp));
if(!safeUser || safeUser === activeUser)safeLocalStorageSet(STORAGE_KEY_SETTINGS_UPDATED_AT,String(timestamp));
return timestamp;
}
const PROFILE_SYNC_PENDING_STORAGE_SUFFIX = 'psn_profile_sync_pending_v1';
const PROFILE_SYNC_PERSISTENT_SECTIONS =['trophies','downloads','wishlist','favorites','library','friends','recentlyvisited','settings'];
function getPersistentProfileSyncStorageKey(username = localStorage.getItem('psn_username')|| ''){
const name = String(username || '').trim();
return name && name !== 'null' && name !== 'undefined' ? `${name}_${PROFILE_SYNC_PENDING_STORAGE_SUFFIX}`:'';
}
window.__persistentProfileSyncPendingCache = window.__persistentProfileSyncPendingCache instanceof Map ? window.__persistentProfileSyncPendingCache:new Map();
function clonePersistentProfileSyncPending(state,username = ''){
return{
version:1,
username:String(username ||(state && state.username)|| ''),
updatedAt:normalizeProfileListTimestamp(state && state.updatedAt),
sections:{...((state && state.sections)||{})}
};
}
function readPersistentProfileSyncPending(username = localStorage.getItem('psn_username')|| ''){
const key = getPersistentProfileSyncStorageKey(username);
const empty ={version:1,username:String(username || ''),updatedAt:0,sections:{}};
if(!key)return empty;
const raw = localStorage.getItem(key)|| '';
const cached = window.__persistentProfileSyncPendingCache.get(key);
if(cached && cached.state &&(cached.volatile === true || cached.raw === raw))return clonePersistentProfileSyncPending(cached.state,username);
let state = empty;
try{
const parsed = raw ? JSON.parse(raw):null;
if(parsed && typeof parsed === 'object' && !Array.isArray(parsed)){
const sections ={};
PROFILE_SYNC_PERSISTENT_SECTIONS.forEach(section =>{
const stamp = normalizeProfileListTimestamp(parsed.sections && parsed.sections[section]);
if(stamp)sections[section]= stamp;
});
state ={version:1,username:String(username || ''),updatedAt:normalizeProfileListTimestamp(parsed.updatedAt),sections};
}
}catch(err){}
window.__persistentProfileSyncPendingCache.set(key,{raw,state});
return clonePersistentProfileSyncPending(state,username);
}
window.readPersistentProfileSyncPending = readPersistentProfileSyncPending;
function writePersistentProfileSyncPending(username,state){
const key = getPersistentProfileSyncStorageKey(username);
if(!key)return;
const sections = state && state.sections && typeof state.sections === 'object' ? state.sections:{};
const cleanSections ={};
PROFILE_SYNC_PERSISTENT_SECTIONS.forEach(section =>{
const stamp = normalizeProfileListTimestamp(sections[section]);
if(stamp)cleanSections[section]= stamp;
});
if(!Object.keys(cleanSections).length){
localStorage.removeItem(key);
window.__persistentProfileSyncPendingCache.set(key,{raw:'',state:{version:1,username:String(username || ''),updatedAt:0,sections:{}}});
return;
}
const canonical ={version:1,username:String(username || ''),updatedAt:Date.now(),sections:cleanSections};
const raw = JSON.stringify(canonical);
const previousRaw = localStorage.getItem(key)|| '';
const stored = previousRaw === raw || safeLocalStorageSet(key,raw,previousRaw);
window.__persistentProfileSyncPendingCache.set(key,{raw:stored === false ? previousRaw:raw,state:canonical,volatile:stored === false});
}
if(!window.__persistentProfileSyncPendingStorageListenerInstalled){
window.__persistentProfileSyncPendingStorageListenerInstalled = true;
window.addEventListener('storage',event =>{
if(event && event.key && event.key.endsWith(`_${PROFILE_SYNC_PENDING_STORAGE_SUFFIX}`))window.__persistentProfileSyncPendingCache.delete(event.key);
});
}
function shouldPersistProfileSyncPendingNow(){
if(window.__psnOfflineModeActive === true)return true;
try{
if(typeof socketChat === 'undefined' || !socketChat || !socketChat.connected)return true;
}catch(err){
return true;
}
return false;
}
function markPersistentProfileSyncPending(type,stamp = Date.now(),username = localStorage.getItem('psn_username')|| ''){
const section = normalizeProfileSyncDirtyType(type);
if(!PROFILE_SYNC_PERSISTENT_SECTIONS.includes(section))return 0;
const name = String(username || '').trim();
if(!name || name === 'null' || name === 'undefined')return 0;
const timestamp = normalizeProfileListTimestamp(stamp)|| Date.now();
const state = readPersistentProfileSyncPending(name);
state.sections[section]= Math.max(normalizeProfileListTimestamp(state.sections[section]),timestamp);
state.updatedAt = Date.now();
writePersistentProfileSyncPending(name,state);
return state.sections[section];
}
window.markPersistentProfileSyncPending = markPersistentProfileSyncPending;
function clearPersistentProfileSyncPending(type,username = localStorage.getItem('psn_username')|| ''){
const section = normalizeProfileSyncDirtyType(type);
const name = String(username || '').trim();
if(!name || !PROFILE_SYNC_PERSISTENT_SECTIONS.includes(section))return;
const state = readPersistentProfileSyncPending(name);
delete state.sections[section];
state.updatedAt = Date.now();
writePersistentProfileSyncPending(name,state);
}
window.clearPersistentProfileSyncPending = clearPersistentProfileSyncPending;
function getLocalProfileSectionVersion(username,section,pendingState = null){
const pending = pendingState || readPersistentProfileSyncPending(username);
let stamp = normalizeProfileListTimestamp(pending.sections[section]);
if(section === 'settings'){
stamp = Math.max(stamp,getProfileSettingsUpdatedAtForUser(username));
}else if(section !== 'trophies'){
const key = getProfileListTimestampStorageKey(section);
stamp = Math.max(stamp,normalizeProfileListTimestamp(localStorage.getItem(`${username}_${key}`)));
}
if(section === 'downloads'){
stamp = Math.max(stamp,normalizeProfileListTimestamp(localStorage.getItem(`${username}_${STORAGE_KEY_DOWNLOAD_CLEAR_PENDING}`)));
}
return stamp;
}
function getIncomingProfileSectionVersion(section,userData ={},payload ={}){
if(section === 'settings')return normalizeProfileListTimestamp(
(userData.settingsData &&(userData.settingsData.settingsUpdatedAt || userData.settingsData.settingsSyncedAt || userData.settingsData.settingsVersion))||
userData.settingsUpdatedAt || payload.settingsUpdatedAt
);
if(section === 'downloads')return Math.max(
normalizeProfileListTimestamp(userData.downloadsUpdatedAt || payload.downloadsUpdatedAt),
normalizeProfileListTimestamp(userData.downloadsClearedAt || payload.downloadsClearedAt)
);
const map ={
wishlist:'wishlistUpdatedAt',
favorites:'favoritesUpdatedAt',
library:'libraryUpdatedAt',
friends:'friendsUpdatedAt',
recentlyvisited:'recentlyVisitedUpdatedAt'
};
const key = map[section];
return key ? normalizeProfileListTimestamp(userData[key]|| payload[key]):0;
}
function parsePersistentLocalJson(key,fallback){
try{
const parsed = JSON.parse(localStorage.getItem(key)|| 'null');
return parsed === null || parsed === undefined ? fallback:parsed;
}catch(err){
return fallback;
}
}
function restorePersistentLocalProfileSection(username,section){
if(!username)return;
if(section === 'settings')return;
if(section === 'trophies'){
window.userTrophies = parsePersistentLocalJson(`${username}_psn_user_trophies`,{});
return;
}
if(section === 'downloads'){
const raw = parsePersistentLocalJson(`${username}_${COOKIE_NAME_HISTORY}`,[]);
window.downloadHistory = Array.isArray(raw)? raw:[];
return;
}
if(section === 'wishlist'){
const raw = parsePersistentLocalJson(`${username}_psn_wishlist_db`,[]);
window.wishlist = Array.isArray(raw)? raw:[];
return;
}
if(section === 'favorites'){
const raw = parsePersistentLocalJson(`${username}_ps3_library_favs`,[]);
window.favoritesLibrary = Array.isArray(raw)? raw:[];
if(typeof window.bumpLibraryCollectionRevision === 'function')window.bumpLibraryCollectionRevision('favorites');
return;
}
if(section === 'library'){
const raw = parsePersistentLocalJson(`${username}_psn_local_library`,[]);
const list = Array.isArray(raw)? raw:[];
if(typeof lastScannedGames !== 'undefined')lastScannedGames = list;
window.lastScannedGames = list;
if(typeof window.bumpLibraryCollectionRevision === 'function')window.bumpLibraryCollectionRevision('library');
return;
}
if(section === 'friends'){
const raw = parsePersistentLocalJson(`${username}_psn_friends_list`,[]);
window.friendsList = Array.isArray(raw)? raw:[];
if(typeof window.setSidebarCountPill === 'function')window.setSidebarCountPill('friends',window.friendsList.length);
return;
}
if(section === 'recentlyvisited'){
const raw = parsePersistentLocalJson(getRecentlyVisitedStorageKey(username),[]);
window.recentlyVisitedGames = normalizeRecentlyVisitedGames(raw);
if(typeof window.renderRecentlyVisited === 'function')window.renderRecentlyVisited();
}
}
function protectPendingProfileSectionFromIncoming(username,section,userData ={},payload ={},pendingState = null){
const pending = pendingState || readPersistentProfileSyncPending(username);
if(!normalizeProfileListTimestamp(pending.sections[section]))return false;
const dataKeys ={trophies:'trophiesData',downloads:'downloadsData',wishlist:'wishlistData',
favorites:'favoritesData',library:'libraryData',friends:'friendsData',
recentlyvisited:'recentlyVisitedData'};
if(dataKeys[section]&& !Object.prototype.hasOwnProperty.call(userData,dataKeys[section]))return false;
const localVersion = getLocalProfileSectionVersion(username,section,pending);
const incomingVersion = getIncomingProfileSectionVersion(section,userData,payload);
if(section !== 'trophies' && incomingVersion && incomingVersion > localVersion){
delete pending.sections[section];
writePersistentProfileSyncPending(username,pending);
const syncState = window.__profileSyncDirtyState && window.__profileSyncDirtyState.username === username ? window.__profileSyncDirtyState:null;
if(syncState && syncState.dirty)syncState.dirty[section]= false;
return false;
}
restorePersistentLocalProfileSection(username,section);
const fields ={
trophies:['trophiesData','trophies','level','xp'],
downloads:['downloadsData','downloads','downloadsUpdatedAt','downloadsClearedAt'],
wishlist:['wishlistData','wishlist','wishlistUpdatedAt'],
favorites:['favoritesData','favorites','favoritesUpdatedAt'],
library:['libraryData','library','libraryUpdatedAt'],
friends:['friendsData','friendsUpdatedAt'],
recentlyvisited:['recentlyVisitedData','recentlyVisited','recentlyVisitedUpdatedAt'],
settings:['settingsData','settingsUpdatedAt','themeColor','themeColorUpdatedAt','countryCode','country_code','country']
};
(fields[section]||[]).forEach(key =>{delete userData[key];});
const syncState = getProfileSyncDirtyState();
if(syncState && syncState.dirty && Object.prototype.hasOwnProperty.call(syncState.dirty,section))syncState.dirty[section]= true;
return true;
}
window.prepareIncomingProfileForPersistentPending = function(username,userData ={},payload ={}){
const name = String(username || '').trim();
if(!name || !userData || typeof userData !== 'object')return[];
const pending = readPersistentProfileSyncPending(name);
const pendingSections = pending && pending.sections ? pending.sections:{};
const protectedSections =[];
PROFILE_SYNC_PERSISTENT_SECTIONS.forEach(section =>{
if(!normalizeProfileListTimestamp(pendingSections[section]))return;
if(protectPendingProfileSectionFromIncoming(name,section,userData,payload,pending))protectedSections.push(section);
});
if(Array.isArray(userData.wishlistData)&& userData.wishlistData.length === 0 && !protectedSections.includes('wishlist')){
const cachedWishlist = parsePersistentLocalJson(`${name}_psn_wishlist_db`,[]);
if(Array.isArray(cachedWishlist)&& cachedWishlist.length){
const localVersion = getLocalProfileSectionVersion(name,'wishlist',pending);
const incomingVersion = getIncomingProfileSectionVersion('wishlist',userData,payload);
if(!incomingVersion || incomingVersion <= localVersion){
window.wishlist = cachedWishlist;
delete userData.wishlistData;
delete userData.wishlist;
delete userData.wishlistUpdatedAt;
const recoveryStamp = localVersion || Date.now();
markPersistentProfileSyncPending('wishlist',recoveryStamp,name);
const syncState = getProfileSyncDirtyState();
if(syncState && syncState.dirty)syncState.dirty.wishlist = true;
protectedSections.push('wishlist');
}
}
}
return protectedSections;
};
function persistCurrentProfileSyncDirtyState(username = localStorage.getItem('psn_username')|| ''){
const state = getProfileSyncDirtyState();
if(!state || !state.dirty)return;
Object.keys(state.dirty).forEach(section =>{
if(state.dirty[section])markPersistentProfileSyncPending(section,getLocalProfileSectionVersion(username,section)|| Date.now(),username);
});
}
window.persistCurrentProfileSyncDirtyState = persistCurrentProfileSyncDirtyState;
window.__profileSyncIndicatorActive = 0;
window.__profileSyncIndicatorShowTimer = null;
window.__profileSyncIndicatorHideTimer = null;
function getProfileSyncIndicator(){
let el = document.getElementById('profile-sync-indicator');
if(el || !document.body)return el;
el = document.createElement('div');
el.id = 'profile-sync-indicator';
el.className = 'profile-sync-indicator';
el.setAttribute('role','status');
el.setAttribute('aria-live','polite');
el.innerHTML = '<span class="profile-sync-dot"></span><i class="profile-sync-icon" aria-hidden="true"></i><span class="profile-sync-copy"><span class="profile-sync-title"></span><span class="profile-sync-detail"></span></span>';
document.body.appendChild(el);
return el;
}
function profileSyncIndicatorBlocked(){
const offlineBadge = document.getElementById('psn-offline-mode-badge');
return window.__psnOfflineModeActive === true || !!(offlineBadge && offlineBadge.classList.contains('show'));
}
function setProfileSyncIndicatorState(state){
const el = getProfileSyncIndicator();
if(!el)return null;
el.classList.remove('is-syncing','is-synced','is-pending');
const icon = el.querySelector('.profile-sync-icon');
const title = el.querySelector('.profile-sync-title');
const detail = el.querySelector('.profile-sync-detail');
if(state === 'synced'){
el.classList.add('is-synced','show');
if(icon && icon.className !== 'fas fa-cloud-arrow-up profile-sync-icon')icon.className = 'fas fa-cloud-arrow-up profile-sync-icon';
if(title && title.textContent !== 'Synced')title.textContent = 'Synced';
if(detail && detail.textContent !== 'Changes saved')detail.textContent = 'Changes saved';
}else if(state === 'pending'){
el.classList.add('is-pending','show');
if(icon && icon.className !== 'fas fa-clock profile-sync-icon')icon.className = 'fas fa-clock profile-sync-icon';
if(title && title.textContent !== 'Pending')title.textContent = 'Pending';
if(detail && detail.textContent !== 'Waiting to retry')detail.textContent = 'Waiting to retry';
}else{
el.classList.add('is-syncing','show');
if(icon && icon.className !== 'profile-sync-icon')icon.className = 'profile-sync-icon';
if(title && title.textContent !== 'Syncing')title.textContent = 'Syncing';
if(detail && detail.textContent !== 'Saving changes')detail.textContent = 'Saving changes';
}
window.psnUpdateCompactStatusPill?.(el,state);
return el;
}
window.resetProfileSyncIndicator = function(){
clearTimeout(window.__profileSyncIndicatorShowTimer);
clearTimeout(window.__profileSyncIndicatorHideTimer);
window.__profileSyncIndicatorShowTimer = null;
window.__profileSyncIndicatorHideTimer = null;
window.__profileSyncIndicatorActive = 0;
const el = document.getElementById('profile-sync-indicator');
if(el){el.className = 'profile-sync-indicator';window.psnResetCompactStatusPill?.(el);}
};
window.resetProfileClientSyncRuntime = function(){
if(window.__profileHydratedSections instanceof Set)window.__profileHydratedSections.clear();
window.__profileSectionRequests ={};
if(window.__pendingFriendUndoRemovals instanceof Set)window.__pendingFriendUndoRemovals.clear();
window.__pendingFriendsMutation = null;
window.__profileBaseSyncPending = false;
window.__profileUpdateQueued = false;
window.__profileUpdateInFlight = false;
window.resetProfileSyncIndicator();
};
window.beginProfileSyncIndicator = function(){
window.__profileSyncIndicatorActive = Math.max(0,Number(window.__profileSyncIndicatorActive)|| 0)+ 1;
if(window.__profileSyncIndicatorShowTimer)return;
window.__profileSyncIndicatorShowTimer = setTimeout(function(){
window.__profileSyncIndicatorShowTimer = null;
if(window.__profileSyncIndicatorActive < 1 || profileSyncIndicatorBlocked())return;
clearTimeout(window.__profileSyncIndicatorHideTimer);
window.__profileSyncIndicatorHideTimer = null;
setProfileSyncIndicatorState('syncing');
},850);
};
window.endProfileSyncIndicator = function(ok = true){
window.__profileSyncIndicatorActive = Math.max(0,(Number(window.__profileSyncIndicatorActive)|| 0)- 1);
if(window.__profileSyncIndicatorActive > 0)return;
clearTimeout(window.__profileSyncIndicatorShowTimer);
window.__profileSyncIndicatorShowTimer = null;
const el = document.getElementById('profile-sync-indicator');
if(!el || !el.classList.contains('is-syncing')|| !el.classList.contains('show'))return;
if(profileSyncIndicatorBlocked()){el.className = 'profile-sync-indicator';return;}
setProfileSyncIndicatorState(ok ? 'synced':'pending');
clearTimeout(window.__profileSyncIndicatorHideTimer);
window.__profileSyncIndicatorHideTimer = setTimeout(function(){
window.__profileSyncIndicatorHideTimer = null;
const current = document.getElementById('profile-sync-indicator');
if(current)current.classList.remove('show');
},3000);
};
function getProfileSyncDirtyState(){
const username = localStorage.getItem('psn_username')|| '';
if(!window.__profileSyncDirtyState || window.__profileSyncDirtyState.username !== username){
const persistent = readPersistentProfileSyncPending(username);
const dirty ={trophies:false,downloads:false,wishlist:false,favorites:false,library:false,friends:false};
Object.keys(persistent.sections ||{}).forEach(section =>{
if(Object.prototype.hasOwnProperty.call(dirty,section))dirty[section]= true;
});
window.__profileSyncDirtyState ={username,dirty,lastBaseSignature:''};
}
return window.__profileSyncDirtyState;
}
function normalizeProfileSyncDirtyType(type){
const value = String(type || '').trim().toLowerCase();
if(value === 'favs' || value === 'favorite')return 'favorites';
if(value === 'friend')return 'friends';
if(value === 'trophy')return 'trophies';
return value;
}
function markProfileSyncDirty(type,stamp = Date.now()){
const key = normalizeProfileSyncDirtyType(type);
const state = getProfileSyncDirtyState();
if(Object.prototype.hasOwnProperty.call(state.dirty,key)){
state.dirty[key]= true;
if(shouldPersistProfileSyncPendingNow())markPersistentProfileSyncPending(key,stamp);
}
return state;
}
window.markProfileSyncDirty = markProfileSyncDirty;
function markProfileSettingsChanged(stamp = Date.now()){
const username = localStorage.getItem('psn_username')|| '';
const appliedStamp = setProfileSettingsUpdatedAtForUser(username,Math.max(Number(stamp)|| Date.now(),getProfileSettingsUpdatedAtForUser(username)+ 1))|| Date.now();
if(typeof markPersistentProfileSyncPending === 'function')markPersistentProfileSyncPending('settings',appliedStamp,username);
if(typeof queueRealtimeSettingsUpdate === 'function')queueRealtimeSettingsUpdate('settings_changed');
return appliedStamp;
}
window.markProfileSettingsChanged = markProfileSettingsChanged;
function getProfileThemeColorUpdatedAtForUser(username){
const activeUser = localStorage.getItem('psn_username')|| '';
const safeUser = username || activeUser || '';
const scoped = safeUser ? normalizeProfileListTimestamp(localStorage.getItem(`${safeUser}_${STORAGE_KEY_THEME_COLOR_UPDATED_AT}`)):0;
const active =(!safeUser || safeUser === activeUser)? normalizeProfileListTimestamp(localStorage.getItem(STORAGE_KEY_THEME_COLOR_UPDATED_AT)):0;
return Math.max(scoped,active)|| 0;
}
function setProfileThemeColorUpdatedAtForUser(username,value){
const timestamp = normalizeProfileListTimestamp(value);
if(!timestamp)return 0;
const activeUser = localStorage.getItem('psn_username')|| '';
const safeUser = username || activeUser || '';
if(safeUser && safeUser !== "null")safeLocalStorageSet(`${safeUser}_${STORAGE_KEY_THEME_COLOR_UPDATED_AT}`,String(timestamp));
if(!safeUser || safeUser === activeUser)safeLocalStorageSet(STORAGE_KEY_THEME_COLOR_UPDATED_AT,String(timestamp));
return timestamp;
}
function getProfileCardStyleUpdatedAtForUser(username){
const activeUser = localStorage.getItem('psn_username')|| '';
const safeUser = username || activeUser || '';
const scoped = safeUser ? normalizeProfileListTimestamp(localStorage.getItem(`${safeUser}_${STORAGE_KEY_PROFILE_CARD_STYLE_UPDATED_AT}`)):0;
const active =(!safeUser || safeUser === activeUser)? normalizeProfileListTimestamp(localStorage.getItem(STORAGE_KEY_PROFILE_CARD_STYLE_UPDATED_AT)):0;
return Math.max(scoped,active)|| 0;
}
function setProfileCardStyleUpdatedAtForUser(username,value){
const timestamp = normalizeProfileListTimestamp(value);
if(!timestamp)return 0;
const activeUser = localStorage.getItem('psn_username')|| '';
const safeUser = username || activeUser || '';
if(safeUser && safeUser !== "null")safeLocalStorageSet(`${safeUser}_${STORAGE_KEY_PROFILE_CARD_STYLE_UPDATED_AT}`,String(timestamp));
if(!safeUser || safeUser === activeUser)safeLocalStorageSet(STORAGE_KEY_PROFILE_CARD_STYLE_UPDATED_AT,String(timestamp));
return timestamp;
}
function markProfileCardStyleChanged(stamp = Date.now()){
return setProfileCardStyleUpdatedAtForUser(localStorage.getItem('psn_username')|| '',stamp)|| Date.now();
}
function setProfileListUpdatedAtForUser(username,type,value){
const timestamp = normalizeProfileListTimestamp(value);
if(!username || username === "null" || !timestamp)return 0;
const storageKey = `${username}_${getProfileListTimestampStorageKey(type)}`;
const serialized = String(timestamp);
safeLocalStorageSet(storageKey,serialized);
return timestamp;
}
function applyProfileListUpdatedAtFromServer(username,type,value){
return setProfileListUpdatedAtForUser(username,type,value);
}
function markProfileListChanged(type,stamp = Date.now()){
if(type === 'wishlist')psnWishlistIdentitySetCache = null;
if(type === 'favorites')psnFavoriteKeySetCache = null;
if(type === 'downloads')window.invalidateDownloadTrophyStatsCache?.();
const key = getProfileListTimestampStorageKey(type);
const timestamp = normalizeProfileListTimestamp(stamp)|| Date.now();
saveState(key,String(timestamp));
if(typeof markProfileSyncDirty === 'function')markProfileSyncDirty(type,timestamp);
return timestamp;
}
window.markProfileListChanged = markProfileListChanged;
function buildPersistentProfileSyncReplayPayload(username,section){
const requestId = `offline-sync-${Date.now()}-${Math.random().toString(36).slice(2,8)}`;
const payload ={_syncRequestId:requestId,_syncReason:'offline-replay',_syncSections:[section]};
if(section === 'settings'){
if(typeof getRuntimePluginSettingsPayload !== 'function')return null;
payload.settingsData = getRuntimePluginSettingsPayload();
payload.settingsData.settingsUpdatedAt = getProfileSettingsUpdatedAtForUser(username)|| Date.now();
payload.themeColor =(typeof getRuntimeSettingsThemeColor === 'function')? getRuntimeSettingsThemeColor():(localStorage.getItem(`${username}_psn_theme_color`)|| '#0070cc');
payload.themeColorUpdatedAt =(typeof getProfileThemeColorUpdatedAtForUser === 'function')? getProfileThemeColorUpdatedAtForUser(username):0;
return payload;
}
if(section === 'trophies'){
const trophiesData = parsePersistentLocalJson(`${username}_psn_user_trophies`,{});
let totalXp = 0;
let totalTrophies = 0;
const xpMap ={bronze:15,silver:30,gold:90,platinum:300};
Object.keys(trophiesData ||{}).forEach(id =>{
const trophy = trophiesData[id];
if(!trophy || trophy.unlocked !== true)return;
totalTrophies++;
if(typeof TROPHY_DATA !== 'undefined' && TROPHY_DATA[id])totalXp += xpMap[TROPHY_DATA[id].type]|| 0;
});
payload.trophiesData = trophiesData ||{};
payload.trophies = totalTrophies;
payload.level = Math.floor(totalXp / 100)+ 1;
payload.xp = totalXp;
return payload;
}
if(section === 'downloads'){
const list = parsePersistentLocalJson(`${username}_${COOKIE_NAME_HISTORY}`,[]);
payload.downloadsData = Array.isArray(list)? list:[];
payload.downloads = payload.downloadsData.length;
payload.downloadsUpdatedAt = getLocalProfileSectionVersion(username,'downloads');
payload.downloadsClearedAt = normalizeProfileListTimestamp(localStorage.getItem(`${username}_${STORAGE_KEY_DOWNLOAD_CLEAR_PENDING}`));
return payload;
}
const config ={
wishlist:{dataKey:'wishlistData',countKey:'wishlist',storageKey:`${username}_psn_wishlist_db`,versionKey:'wishlistUpdatedAt'},
favorites:{dataKey:'favoritesData',countKey:'favorites',storageKey:`${username}_ps3_library_favs`,versionKey:'favoritesUpdatedAt'},
library:{dataKey:'libraryData',countKey:'library',storageKey:`${username}_psn_local_library`,versionKey:'libraryUpdatedAt'},
friends:{dataKey:'friendsData',countKey:'',storageKey:`${username}_psn_friends_list`,versionKey:'friendsUpdatedAt'},
recentlyvisited:{dataKey:'recentlyVisitedData',countKey:'recentlyVisited',storageKey:getRecentlyVisitedStorageKey(username),versionKey:'recentlyVisitedUpdatedAt'}
}[section];
if(!config)return null;
const list = parsePersistentLocalJson(config.storageKey,[]);
payload[config.dataKey]= Array.isArray(list)? list:[];
if(config.countKey)payload[config.countKey]= payload[config.dataKey].length;
payload[config.versionKey]= getLocalProfileSectionVersion(username,section);
return payload;
}
function emitPersistentProfileUpdateWithAck(payload,timeoutMs = 7000){
return new Promise(resolve =>{
if(typeof socketChat === 'undefined' || !socketChat || !socketChat.connected){
resolve({ok:false,error:'Socket disconnected.'});
return;
}
let settled = false;
const finish = response =>{
if(settled)return;
settled = true;
const normalized = response && typeof response === 'object' ? response:{ok:false,error:'Invalid synchronization response.'};
resolve(normalized);
};
try{
if(typeof socketChat.timeout === 'function'){
socketChat.timeout(timeoutMs).emit('update_profile',payload,(err,response)=>{
if(err)finish({ok:false,error:'Synchronization acknowledgement timed out.'});
else finish(response);
});
return;
}
const timer = setTimeout(()=> finish({ok:false,error:'Synchronization acknowledgement timed out.'}),timeoutMs);
socketChat.emit('update_profile',payload,response =>{
clearTimeout(timer);
finish(response);
});
}catch(err){
finish({ok:false,error:err && err.message ? err.message:'Synchronization could not be sent.'});
}
});
}
window.replayPersistentProfileSyncPending = async function(reason = 'session-restore'){
const session = capturePsnAccountSession();
const replaySocket = typeof socketChat !== 'undefined' ? socketChat:null;
const connectionId = replaySocket?.id;
const isCurrent =()=> isPsnAccountSessionCurrent(session)&& socketChat === replaySocket && replaySocket?.connected && replaySocket.id === connectionId;
const previous = window.__persistentProfileReplayFlight;
if(previous && previous.isCurrent())return previous.promise;
const flight ={isCurrent,promise:null};
window.__persistentProfileReplayFlight = flight;
flight.promise =(async()=>{
const username = session.name;
if(!username || username === 'null' || username === 'undefined')return{ok:true,remaining:[]};
if(!window.isProfileLoaded || window.__initialProfileSyncInProgress === true)return{ok:false,deferred:true,remaining:Object.keys(readPersistentProfileSyncPending(username).sections ||{})};
if(typeof socketChat === 'undefined' || !socketChat || !socketChat.connected)return{ok:false,remaining:Object.keys(readPersistentProfileSyncPending(username).sections ||{})};
const state = readPersistentProfileSyncPending(username);
const sections = PROFILE_SYNC_PERSISTENT_SECTIONS.filter(section => normalizeProfileListTimestamp(state.sections[section]));
if(!sections.length)return{ok:true,remaining:[]};
console.log(`[PROFILE SYNC] Replaying ${sections.length} saved offline section(s) after ${reason}.`);
const rejected =[];
for(const section of sections){
if(!isCurrent())break;
const sentPendingAt = readPersistentProfileSyncPending(username).sections[section]|| 0;
if(!sentPendingAt)continue;
const payload = buildPersistentProfileSyncReplayPayload(username,section);
if(!payload)continue;
if(section === 'friends' && typeof readCommittedFriendsMutation === 'function'){
const mutation = readCommittedFriendsMutation(username);
if(mutation && normalizeProfileListTimestamp(mutation.updatedAt)=== normalizeProfileListTimestamp(payload.friendsUpdatedAt)&& Number(mutation.nextCount)=== payload.friendsData.length)payload._friendsMutation ={...mutation};
}
const response = await emitPersistentProfileUpdateWithAck(payload);
if(!isCurrent())break;
if(!response || response.ok !== true){
console.warn(`[PROFILE SYNC] Offline replay for ${section} was not acknowledged:`,response && response.error ? response.error:'Unknown error');
continue;
}
const wasRejected = Array.isArray(response.rejectedSections)&& response.rejectedSections.includes(section);
const accepted = Array.isArray(response.acceptedSections)&& response.acceptedSections.includes(section);
if((accepted || wasRejected)&&(readPersistentProfileSyncPending(username).sections[section]|| 0)<= sentPendingAt){
clearPersistentProfileSyncPending(section,username);
if(section === 'friends' && typeof clearCommittedFriendsMutation === 'function')clearCommittedFriendsMutation('',username);
const syncState = getProfileSyncDirtyState();
if(syncState && syncState.dirty && Object.prototype.hasOwnProperty.call(syncState.dirty,section))syncState.dirty[section]= false;
}
if(wasRejected)rejected.push(section);
}
const remaining = Object.keys(readPersistentProfileSyncPending(username).sections ||{});
if(rejected.length && isCurrent()){
setTimeout(()=>{
if(isCurrent())replaySocket.emit('request_profile_sync',{forceRefresh:true,reason:'offline-replay-server-newer',at:Date.now()});
},80);
}
return{ok:isCurrent()&& remaining.length === 0,remaining,rejected};
})().finally(()=>{
if(window.__persistentProfileReplayFlight === flight)window.__persistentProfileReplayFlight = null;
});
return flight.promise;
};
function ensureFpsCounterDefaultOff(){
if(typeof STORAGE_KEY_FPS_COUNTER === 'undefined' || typeof STORAGE_KEY_FPS_COUNTER_DEFAULT_OFF_MIGRATION === 'undefined')return false;
const migrated = loadState(STORAGE_KEY_FPS_COUNTER_DEFAULT_OFF_MIGRATION);
const currentState = loadState(STORAGE_KEY_FPS_COUNTER);
if(migrated !== "1"){
saveState(STORAGE_KEY_FPS_COUNTER,"0");
saveState(STORAGE_KEY_FPS_COUNTER_DEFAULT_OFF_MIGRATION,"1");
return true;
}
if(currentState === null){
saveState(STORAGE_KEY_FPS_COUNTER,"0");
return true;
}
return false;
}
window.ensureFpsCounterDefaultOff = ensureFpsCounterDefaultOff;
function normalizeProfileNotificationPendingValue(value){
try{
const parsed = Array.isArray(value)? value:JSON.parse(String(value || '[]'));
if(!Array.isArray(parsed))return[];
const unique = new Set();
parsed.forEach(item =>{
const key = String(item || '').trim();
if(key)unique.add(key);
});
return Array.from(unique);
}catch(e){
return[];
}
}
function profileNotificationPendingListsEqual(left,right){
if(left.length !== right.length)return false;
for(let i = 0;i < left.length;i++)if(left[i]!== right[i])return false;
return true;
}
function getDownloadNotificationItemKey(item ={}){
const recordId = String(item.id || '').trim();
if(recordId)return `id:${recordId}`;
const contentId = String(item.contentId || item.contentID || '').trim().toUpperCase();
if(contentId)return `content:${contentId}`;
const titleId = String(item.titleId || '').trim().toUpperCase();
const category = String(item.category || item.rawCategory || 'games').trim().toLowerCase();
const name = String(item.cleanName || item.name || item.title || '').trim().toLowerCase();
return titleId || name ? `item:${category}|${titleId}|${name}`:'';
}
function collectDownloadNotificationPendingItems(){
if(!Array.isArray(window.downloadHistory))return normalizeProfileNotificationPendingValue(loadState('psn_dl_dot_items'));
const live = new Set();
for(const item of window.downloadHistory){
if(!item || item.isNew !== true)continue;
const key = getDownloadNotificationItemKey(item);
if(key)live.add(key);
}
if(window.__initialProfileSyncInProgress === true && !live.size)return normalizeProfileNotificationPendingValue(loadState('psn_dl_dot_items'));
return Array.from(live);
}
function collectTrophyNotificationPendingItems(){
if(!window.userTrophies || typeof window.userTrophies !== 'object' || Array.isArray(window.userTrophies))return normalizeProfileNotificationPendingValue(loadState('psn_trophy_dot_items'));
const live =[];
for(const id of Object.keys(window.userTrophies)){
const trophy = window.userTrophies[id];
if(trophy && trophy.unlocked === true && trophy.isNew === true)live.push(id);
}
if(window.__trophiesHydrated !== true && !live.length)return normalizeProfileNotificationPendingValue(loadState('psn_trophy_dot_items'));
return live;
}
function applyProfileNotificationPendingEffects(downloadPending =[],trophyPending =[]){
const downloadSet = new Set((downloadPending ||[]).map(String));
if(Array.isArray(window.downloadHistory)){
window.downloadHistory.forEach(item =>{
if(!item || typeof item !== 'object')return;
const key = downloadSet.size ? getDownloadNotificationItemKey(item):'';
const nextIsNew = !!(key && downloadSet.has(key));
if(item.isNew !== nextIsNew)item.isNew = nextIsNew;
});
}
const trophySet = new Set((trophyPending ||[]).map(String));
if(window.userTrophies && typeof window.userTrophies === 'object' && !Array.isArray(window.userTrophies)){
Object.keys(window.userTrophies).forEach(id =>{
const state = window.userTrophies[id];
if(!state || typeof state !== 'object')return;
const nextIsNew = state.unlocked === true && trophySet.has(id);
if(state.isNew !== nextIsNew)state.isNew = nextIsNew;
});
}
}
const STORAGE_KEY_SAVED_PS3_CONSOLES = 'psn_saved_ps3_consoles_v1';
const STORAGE_KEY_ACTIVE_PS3_CONSOLE = 'psn_active_ps3_console_v1';
const PS3_SAVED_CONSOLES_MAX = 12;
function getPs3ConsoleScopedKey(username,key){
const user = String(username || '').trim();
return user && user !== 'null' ? `${user}_${key}`:key;
}
function setPs3ConsoleStorageValue(key,value){
try{
if(typeof safeLocalStorageSet === 'function')safeLocalStorageSet(key,String(value));
else localStorage.setItem(key,String(value));
return true;
}catch(err){return false;}
}
function normalizeSavedPs3ConsoleIp(value){
const ip = String(value || '').trim();
const regex = /^(25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?)\.(25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?)\.(25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?)\.(25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?)$/;
return regex.test(ip)? ip:'';
}
function normalizeSavedPs3ConsoleId(value,ip = '',index = 0){
let id = String(value || '').trim().replace(/[^a-zA-Z0-9_-]/g,'').slice(0,72);
if(!id){
const safeIp = normalizeSavedPs3ConsoleIp(ip);
id = safeIp ? `ps3-${safeIp.replace(/\./g,'-')}`:`ps3-${Date.now().toString(36)}-${Math.max(0,Number(index)|| 0)}`;
}
return id;
}
function normalizePs3IdentityHash(value){
const hash = String(value || '').trim().toLowerCase();
return /^[0-9a-f]{64}$/.test(hash)? hash:'';
}
function normalizeSavedPs3ConsoleName(value,fallback = 'PS3'){
const name = String(value || '').replace(/\s+/g,' ').trim().slice(0,32);
return name || fallback;
}
function normalizeSavedPs3Consoles(value){
let source = value;
if(typeof source === 'string'){
try{source = JSON.parse(source);}catch(err){source =[];}
}
if(!Array.isArray(source))return[];
const result =[];
const seenIds = new Set();
const seenIps = new Set();
for(let i = 0;i < source.length && result.length < PS3_SAVED_CONSOLES_MAX;i++){
const entry = source[i]&& typeof source[i]=== 'object' ? source[i]:{};
const ip = normalizeSavedPs3ConsoleIp(entry.ip || entry.address || entry.host);
if(!ip || seenIps.has(ip))continue;
let id = normalizeSavedPs3ConsoleId(entry.id,ip,i);
if(seenIds.has(id))id = `${id}-${i + 1}`.slice(0,72);
if(seenIds.has(id))continue;
const fallbackName = result.length ? `PS3 ${result.length + 1}`:'My PS3';
const psidHash = normalizePs3IdentityHash(entry.psidHash);
result.push({id,name:normalizeSavedPs3ConsoleName(entry.name || entry.label,fallbackName),ip,...(psidHash ?{psidHash}:{})});
seenIds.add(id);
seenIps.add(ip);
}
return result;
}
function readSavedPs3ConsoleStorage(username,key){
const activeUser = String(localStorage.getItem('psn_username')|| '').trim();
const user = String(username || activeUser || '').trim();
let raw = '';
try{
if(user && user !== 'null')raw = localStorage.getItem(getPs3ConsoleScopedKey(user,key))|| '';
if(!raw &&(!user || user === activeUser))raw = localStorage.getItem(key)|| '';
}catch(err){}
return raw;
}
function writeSavedPs3ConsolesForUser(username,consoles){
const activeUser = String(localStorage.getItem('psn_username')|| '').trim();
const user = String(username || activeUser || '').trim();
const normalized = normalizeSavedPs3Consoles(consoles);
const serialized = JSON.stringify(normalized);
if(user && user !== 'null')setPs3ConsoleStorageValue(getPs3ConsoleScopedKey(user,STORAGE_KEY_SAVED_PS3_CONSOLES),serialized);
if(!user || user === activeUser)setPs3ConsoleStorageValue(STORAGE_KEY_SAVED_PS3_CONSOLES,serialized);
return normalized;
}
function writeActivePs3ConsoleIdForUser(username,consoleId){
const activeUser = String(localStorage.getItem('psn_username')|| '').trim();
const user = String(username || activeUser || '').trim();
const id = String(consoleId || '').trim().replace(/[^a-zA-Z0-9_-]/g,'').slice(0,72);
if(user && user !== 'null')setPs3ConsoleStorageValue(getPs3ConsoleScopedKey(user,STORAGE_KEY_ACTIVE_PS3_CONSOLE),id);
if(!user || user === activeUser)setPs3ConsoleStorageValue(STORAGE_KEY_ACTIVE_PS3_CONSOLE,id);
return id;
}
function getLegacyPs3IpForUser(username = null){
const activeUser = String(localStorage.getItem('psn_username')|| '').trim();
const user = String(username || activeUser || '').trim();
try{
return normalizeSavedPs3ConsoleIp(
(user && user !== 'null' ? localStorage.getItem(`${user}_ps3_ip`):'')||
((!user || user === activeUser)&& typeof loadState === 'function' ? loadState('ps3_ip'):'')||
((!user || user === activeUser)? localStorage.getItem('ps3_ip'):'')||
''
);
}catch(err){return '';}
}
function getSavedPs3ConsolesForUser(username = null,options ={}){
const activeUser = String(localStorage.getItem('psn_username')|| '').trim();
const user = String(username || activeUser || '').trim();
const savedValue = readSavedPs3ConsoleStorage(user,STORAGE_KEY_SAVED_PS3_CONSOLES);
let consoles = normalizeSavedPs3Consoles(savedValue);
const namingDialog = document.getElementById('ps3-console-editor-modal');
const awaitingRequiredName = namingDialog?.classList.contains('show')&& namingDialog.dataset.required === '1';
if(!savedValue && !consoles.length && options.migrateLegacy !== false && !window.__ps3ConsoleIdentityCheck && !awaitingRequiredName){
const legacyIp = getLegacyPs3IpForUser(user);
if(legacyIp){
consoles =[{id:normalizeSavedPs3ConsoleId('',legacyIp,0),name:'My PS3',ip:legacyIp}];
writeSavedPs3ConsolesForUser(user,consoles);
}
}
return consoles;
}
function getActivePs3ConsoleIdForUser(username = null,consoles = null){
const activeUser = String(localStorage.getItem('psn_username')|| '').trim();
const user = String(username || activeUser || '').trim();
const list = Array.isArray(consoles)? normalizeSavedPs3Consoles(consoles):getSavedPs3ConsolesForUser(user);
let id = String(readSavedPs3ConsoleStorage(user,STORAGE_KEY_ACTIVE_PS3_CONSOLE)|| '').trim();
if(id && !list.some(item => item.id === id))id = '';
if(!id){
const legacyIp = getLegacyPs3IpForUser(user);
const match = legacyIp ? list.find(item => item.ip === legacyIp):null;
if(match){
id = match.id;
writeActivePs3ConsoleIdForUser(user,id);
}
}
return id;
}
function getActiveSavedPs3Console(username = null){
const consoles = getSavedPs3ConsolesForUser(username);
const activeId = getActivePs3ConsoleIdForUser(username,consoles);
return consoles.find(item => item.id === activeId)|| null;
}
window.getSavedPs3ConsolesForUser = getSavedPs3ConsolesForUser;
window.getActivePs3ConsoleIdForUser = getActivePs3ConsoleIdForUser;
window.getActiveSavedPs3Console = getActiveSavedPs3Console;
function getRuntimePluginSettingsPayload(){
const username = localStorage.getItem('psn_username');
const prefix = username && username !== 'null' ? username + '_':'';
const readSetting = key => window.localStorage.getItem(prefix + key);
const interfaceBlur = readSetting(STORAGE_KEY_INTERFACE_BLUR);
const profileCardStyle = typeof readProfileCardStyleLocalValue === 'function'
? readProfileCardStyleLocalValue(username,'default')
:(typeof normalizeProfileCardStyle === 'function' ? normalizeProfileCardStyle(readSetting(STORAGE_KEY_PROFILE_CARD_STYLE)|| 'default'):(readSetting(STORAGE_KEY_PROFILE_CARD_STYLE)|| 'default'));
const savedPs3Consoles = getSavedPs3ConsolesForUser(username);
return{
audio:readSetting(STORAGE_KEY_AUDIO)|| "1",
musicVolume:String(psnBackgroundMusicVolume.normalize(readSetting(STORAGE_KEY_BACKGROUND_MUSIC_VOLUME))),
soundEffectsVolume:String(psnSoundEffectsVolume.normalize(readSetting(STORAGE_KEY_SOUND_EFFECTS_VOLUME))),
ux:readSetting(STORAGE_KEY_UX)|| "1",
hapticFeedback:readSetting(STORAGE_KEY_HAPTIC_FEEDBACK)=== "0" ? "0":"1",
...((interfaceBlur === "0" || interfaceBlur === "1")?{interfaceBlurV3:interfaceBlur}:{}),
recentlyVisitedVisible:readSetting(STORAGE_KEY_RECENTLY_VISITED_VISIBLE)=== "0" ? "0":"1",
collectionMemoryOptimization:readSetting(STORAGE_KEY_COLLECTION_MEMORY_OPTIMIZATION)=== "0" ? "0":"1",
chatSound:readSetting(STORAGE_KEY_CHAT_SOUND)|| "1",
directChatSound:readSetting(STORAGE_KEY_DIRECT_CHAT_SOUND)=== "0" ? "0":"1",
autoFollowPosts:readSetting(STORAGE_KEY_AUTO_FOLLOW_POSTS)=== "0" ? "0":"1",
chatAutoTranslate:readSetting(STORAGE_KEY_CHAT_AUTO_TRANSLATE)=== "1" ? "1":"0",
directChatAutoTranslate:readSetting(STORAGE_KEY_DIRECT_CHAT_AUTO_TRANSLATE)=== "1" ? "1":"0",
interfaceAutoTranslate:readSetting(STORAGE_KEY_INTERFACE_AUTO_TRANSLATE)!== "0" ? "1":"0",
settingsUpdatedAt:(typeof getProfileSettingsUpdatedAtForUser === 'function')? getProfileSettingsUpdatedAtForUser(username):0,
themeColor:getRuntimeSettingsThemeColor(),
themeColorUpdatedAt:(typeof getProfileThemeColorUpdatedAtForUser === 'function')? getProfileThemeColorUpdatedAtForUser(username):0,
profileCardStyle,
...window.PSNAvatarFrames.payload(username),
profileCardEffect:profileCardStyle,
profileCardStyleUpdatedAt:(typeof getProfileCardStyleUpdatedAtForUser === 'function')? getProfileCardStyleUpdatedAtForUser(username):0,
countryCode:normalizeProfileCountryCode(readSetting(STORAGE_KEY_PROFILE_COUNTRY)),
ps3Ip:readSetting('ps3_ip')|| "",
savedPs3Consoles,
activePs3ConsoleId:getActivePs3ConsoleIdForUser(username,savedPs3Consoles),
companionPlugin:(readSetting(STORAGE_KEY_COMPANION_PLUGIN)!== "0")? "1":"0",
fpsCounterPlugin:(readSetting(STORAGE_KEY_FPS_COUNTER)=== "1")? "1":"0",
automaticLibraryScan:(readSetting(STORAGE_KEY_AUTO_LIBRARY_SCAN)!== "0")? "1":"0",
consoleFanMode:readSetting(STORAGE_KEY_CONSOLE_FAN_MODE)|| "dynamic",
consoleFanSpeed:readSetting(STORAGE_KEY_CONSOLE_FAN_SPEED)|| "35",
consoleFanTarget:readSetting(STORAGE_KEY_CONSOLE_FAN_TARGET)|| "68",
performanceMode:readSetting(STORAGE_KEY_PERFORMANCE_MODE)|| "balanced",
performanceRsx:readSetting(STORAGE_KEY_PERFORMANCE_RSX)|| "500",
performanceVram:readSetting(STORAGE_KEY_PERFORMANCE_VRAM)|| "650",
siteDisclaimerSkipToday:(typeof getStoredSiteDisclaimerSkipToday === 'function')? getStoredSiteDisclaimerSkipToday(username):""
};
}
function getRuntimeSettingsThemeColor(){
try{
return loadState('psn_theme_color')|| localStorage.getItem('psn_theme_color')|| '#0070cc';
}catch(err){
return '#0070cc';
}
}
function emitRealtimeSettingsUpdate(reason = 'settings'){
try{
if(window.__applyingRemoteProfileSync || window.__applyingRealtimeSettingsSync || window.__applyingSyncedProfileSettings)return false;
if(!window.isProfileLoaded || typeof socketChat === 'undefined' || !socketChat || !socketChat.connected)return false;
const myName = localStorage.getItem('psn_username');
if(!myName || myName === "null")return false;
if(typeof getRuntimePluginSettingsPayload !== 'function')return false;
const settingsData = getRuntimePluginSettingsPayload();
if(!Number(settingsData.settingsUpdatedAt || 0)&& typeof getProfileSettingsUpdatedAtForUser === 'function'){
settingsData.settingsUpdatedAt = getProfileSettingsUpdatedAtForUser(myName)|| 0;
}
const payload ={
settingsData,
themeColor:getRuntimeSettingsThemeColor(),
themeColorUpdatedAt:(typeof getProfileThemeColorUpdatedAtForUser === 'function')? getProfileThemeColorUpdatedAtForUser(myName):0,
reason,
clientSentAt:Date.now()
};
const session = capturePsnAccountSession();
const sentSocket = socketChat;
const connectionId = sentSocket.id;
const isCurrent =()=> isPsnAccountSessionCurrent(session)&& socketChat === sentSocket && sentSocket.connected && sentSocket.id === connectionId;
const finish =(err,response)=>{
if(!isCurrent())return;
if(!err && response && response.ok === true &&(response.accepted === true || response.rejected === true)){
window.PSNAvatarFrames.reject(myName,settingsData,response);
const pending = readPersistentProfileSyncPending(myName);
const newerPending = pending.sections.settings > Number(settingsData.settingsUpdatedAt || 0);
if(pending.sections.settings && !newerPending)clearPersistentProfileSyncPending('settings',myName);
if(response.rejected === true && !newerPending)sentSocket.emit('request_profile_sync',{forceRefresh:true,reason:'settings-realtime-rejected',at:Date.now()});
return;
}
if(typeof window.replayPersistentProfileSyncPending === 'function' && socketChat && socketChat.connected){
setTimeout(()=>{if(isCurrent())window.replayPersistentProfileSyncPending('settings-realtime-retry');},900);
}
};
if(typeof socketChat.timeout === 'function'){
socketChat.timeout(4500).emit('settings_realtime_update',payload,(err,response)=> finish(err,response));
}else{
let settled = false;
const timer = setTimeout(()=>{if(!settled){settled = true;finish(new Error('Settings acknowledgement timed out.'),null);}},4500);
socketChat.emit('settings_realtime_update',payload,response =>{
if(settled)return;
settled = true;
clearTimeout(timer);
finish(null,response);
});
}
return true;
}catch(err){
console.warn('[SETTINGS REALTIME] Could not emit realtime settings:',err);
return false;
}
}
window.emitRealtimeSettingsUpdate = emitRealtimeSettingsUpdate;
function queueRealtimeSettingsUpdate(reason = 'settings'){
if(window.__applyingRemoteProfileSync || window.__applyingRealtimeSettingsSync || window.__applyingSyncedProfileSettings)return false;
clearTimeout(window.__settingsRealtimeUpdateTimer);
const session = capturePsnAccountSession();
window.__settingsRealtimeUpdateTimer = setTimeout(()=>{
window.__settingsRealtimeUpdateTimer = null;
if(isPsnAccountSessionCurrent(session))emitRealtimeSettingsUpdate(reason);
},25);
return true;
}
window.queueRealtimeSettingsUpdate = queueRealtimeSettingsUpdate;
function getProfileNotificationUpdatedAtStorageKey(category){
return `psn_notification_state_${String(category || '')}_updated_at`;
}
function getProfileNotificationLocalCategoryState(category,options ={}){
const allowLegacyFallback = options.allowLegacyFallback === true;
if(category === 'downloads'){
const raw = loadState('psn_dl_dot_items');
return{
pendingItems:raw === null && allowLegacyFallback ? collectDownloadNotificationPendingItems():normalizeProfileNotificationPendingValue(raw),
dot:loadState('psn_dl_dot')=== 'true'
};
}
if(category === 'wishlist')return{pendingItems:normalizeProfileNotificationPendingValue(loadState('psn_wish_dot_items')),dot:loadState('psn_wish_dot')=== 'true'};
if(category === 'favorites')return{pendingItems:normalizeProfileNotificationPendingValue(loadState('psn_fav_dot_items')),dot:loadState('psn_fav_dot')=== 'true'};
if(category === 'playtogether')return{pendingItems:normalizeProfileNotificationPendingValue(loadState('psn_play_together_dot_items')),dot:loadState('psn_play_together_dot')=== 'true'};
if(category === 'trophies'){
const raw = loadState('psn_trophy_dot_items');
return{
pendingItems:raw === null && allowLegacyFallback ? collectTrophyNotificationPendingItems():normalizeProfileNotificationPendingValue(raw),
dot:loadState('psn_trophy_dot')=== 'true',
color:loadState('psn_last_trophy_color')|| ''
};
}
return{pendingItems:[],dot:false};
}
window.__profileNotificationPendingOps = window.__profileNotificationPendingOps ||{};
window.__profileNotificationInFlight = window.__profileNotificationInFlight ||{};
window.__profileNotificationSyncTimers = window.__profileNotificationSyncTimers ||{};
window.__profileNotificationPendingSyncCategories = window.__profileNotificationPendingSyncCategories || new Set();
window.__profileNotificationMutationSequence = Number(window.__profileNotificationMutationSequence || 0);
function getProfileNotificationRuntimeOwner(username = localStorage.getItem('psn_username')|| ''){
return String(username || '').trim();
}
function getProfileNotificationRuntimeKey(category,username = localStorage.getItem('psn_username')|| ''){
const owner = getProfileNotificationRuntimeOwner(username);
const safeCategory = String(category || '').trim().toLowerCase();
return owner && safeCategory ? `${owner.toLowerCase()}|${safeCategory}`:'';
}
const PROFILE_NOTIFICATION_PENDING_STORAGE_SUFFIX = 'psn_notification_sync_pending_v1';
const PROFILE_NOTIFICATION_SYNC_CATEGORIES =['downloads','wishlist','favorites','playtogether','trophies'];
function getPersistentProfileNotificationPendingKey(username = localStorage.getItem('psn_username')|| ''){
const owner = getProfileNotificationRuntimeOwner(username);
return owner ? `${owner}_${PROFILE_NOTIFICATION_PENDING_STORAGE_SUFFIX}`:'';
}
function readPersistentProfileNotificationPending(username = localStorage.getItem('psn_username')|| ''){
const key = getPersistentProfileNotificationPendingKey(username);
const out ={};
if(!key)return out;
try{
const parsed = JSON.parse(localStorage.getItem(key)|| '{}');
PROFILE_NOTIFICATION_SYNC_CATEGORIES.forEach(category =>{
const stamp = normalizeProfileListTimestamp(parsed && parsed[category]);
if(stamp)out[category]= stamp;
});
}catch(err){}
return out;
}
function writePersistentProfileNotificationPending(username,state){
const key = getPersistentProfileNotificationPendingKey(username);
if(!key)return;
const clean ={};
PROFILE_NOTIFICATION_SYNC_CATEGORIES.forEach(category =>{
const stamp = normalizeProfileListTimestamp(state && state[category]);
if(stamp)clean[category]= stamp;
});
if(!Object.keys(clean).length)localStorage.removeItem(key);
else safeLocalStorageSet(key,JSON.stringify(clean));
}
function markPersistentProfileNotificationPending(category,username = localStorage.getItem('psn_username')|| '',stamp = Date.now()){
const owner = getProfileNotificationRuntimeOwner(username);
if(!owner || !PROFILE_NOTIFICATION_SYNC_CATEGORIES.includes(category))return 0;
const state = readPersistentProfileNotificationPending(owner);
state[category]= Math.max(normalizeProfileListTimestamp(state[category]),normalizeProfileListTimestamp(stamp)|| Date.now());
writePersistentProfileNotificationPending(owner,state);
return state[category];
}
function clearPersistentProfileNotificationPending(category,username = localStorage.getItem('psn_username')|| ''){
const owner = getProfileNotificationRuntimeOwner(username);
if(!owner)return;
const state = readPersistentProfileNotificationPending(owner);
delete state[category];
writePersistentProfileNotificationPending(owner,state);
}
function restorePersistentProfileNotificationPending(username = localStorage.getItem('psn_username')|| ''){
const owner = getProfileNotificationRuntimeOwner(username);
if(!owner)return false;
const state = readPersistentProfileNotificationPending(owner);
let restored = false;
PROFILE_NOTIFICATION_SYNC_CATEGORIES.forEach(category =>{
if(!normalizeProfileListTimestamp(state[category]))return;
const runtimeKey = getProfileNotificationRuntimeKey(category,owner);
if(!runtimeKey || window.__profileNotificationInFlight[runtimeKey]|| window.__profileNotificationPendingOps[runtimeKey])return;
const local = getProfileNotificationLocalCategoryState(category,{allowLegacyFallback:true});
const op = ensureProfileNotificationPendingOp(category,owner);
if(!op)return;
op.replacePending = true;
op.pendingItems = local.pendingItems.slice();
op.hasDot = true;
op.dot = !!local.dot;
if(category === 'trophies'){op.hasColor = true;op.color = local.color || '';}
window.__profileNotificationPendingSyncCategories.add(runtimeKey);
restored = true;
});
return restored;
}
function createProfileNotificationMutationId(category){
window.__profileNotificationMutationSequence += 1;
return `${String(category || 'state')}-${Date.now().toString(36)}-${window.__profileNotificationMutationSequence.toString(36)}-${Math.random().toString(36).slice(2,10)}`;
}
function ensureProfileNotificationPendingOp(category,username = localStorage.getItem('psn_username')|| ''){
const owner = getProfileNotificationRuntimeOwner(username);
const runtimeKey = getProfileNotificationRuntimeKey(category,owner);
if(!runtimeKey)return null;
const current = window.__profileNotificationPendingOps[runtimeKey];
if(current)return current;
const op ={owner,category,addItems:new Set(),removeItems:new Set(),clearPending:false,replacePending:false,pendingItems:[],hasDot:false,dot:false,hasColor:false,color:''};
window.__profileNotificationPendingOps[runtimeKey]= op;
return op;
}
function mergeProfileNotificationStorageChange(category,key,previousValue,nextValue){
const isItems = key.endsWith('_dot_items');
let previousItems,nextItems;
if(isItems){
previousItems = normalizeProfileNotificationPendingValue(previousValue);
nextItems = normalizeProfileNotificationPendingValue(nextValue);
if(profileNotificationPendingListsEqual(previousItems,nextItems))return false;
}else if(key === 'psn_last_trophy_color'){
if(String(previousValue || '')=== String(nextValue || ''))return false;
}else if((String(previousValue)=== 'true')===(String(nextValue)=== 'true')){
return false;
}
const op = ensureProfileNotificationPendingOp(category);
if(!op)return false;
if(isItems){
if(op.replacePending){
op.pendingItems = nextItems.slice();
op.clearPending = false;
op.addItems.clear();
op.removeItems.clear();
return true;
}
const previousSet = new Set(previousItems);
const nextSet = new Set(nextItems);
if(!nextItems.length && previousItems.length){
op.clearPending = true;
op.addItems.clear();
op.removeItems.clear();
}else{
nextItems.forEach(item =>{
if(!previousSet.has(item)){op.addItems.add(item);op.removeItems.delete(item);}
});
previousItems.forEach(item =>{
if(!nextSet.has(item)&& !op.clearPending){op.removeItems.add(item);op.addItems.delete(item);}
});
}
}else if(key === 'psn_last_trophy_color'){
op.hasColor = true;
op.color = String(nextValue || '');
}else{
op.hasDot = true;
op.dot = String(nextValue)=== 'true';
}
return true;
}
function buildProfileNotificationSyncPayload(category,op){
const payload ={category,mutationId:createProfileNotificationMutationId(category),clientSentAt:Date.now()};
if(op.replacePending){payload.replacePending = true;payload.pendingItems = op.pendingItems.slice();}
else{
if(op.clearPending)payload.clearPending = true;
if(op.addItems.size)payload.addItems = Array.from(op.addItems);
if(op.removeItems.size)payload.removeItems = Array.from(op.removeItems);
}
if(op.hasDot)payload.dot = !!op.dot;
if(category === 'trophies' && op.hasColor)payload.color = op.color;
return payload;
}
function scheduleProfileNotificationInflightRetry(category,owner,delay = 900){
const runtimeKey = getProfileNotificationRuntimeKey(category,owner);
if(!runtimeKey)return;
clearTimeout(window.__profileNotificationSyncTimers[runtimeKey]);
window.__profileNotificationSyncTimers[runtimeKey]= setTimeout(()=> flushProfileNotificationCategoryState(category,owner),delay);
}
// Reuse the durable, account-scoped mutation queue. Back off only failures;
// normal sends, acknowledgements and the first retry keep their existing timing.
function deferProfileNotificationInflight(category,owner,inflight){
const now = Date.now();
if(!inflight.retryAt || inflight.retryAt <= now){
inflight.retryFailures = Math.min(7,Number(inflight.retryFailures || 0)+ 1);
inflight.retryAt = now + Math.min(30000,900 * 2 ** (inflight.retryFailures - 1));
}
if(getProfileNotificationRuntimeOwner()=== owner && window.isProfileLoaded && typeof socketChat !== 'undefined' && socketChat && socketChat.connected){
scheduleProfileNotificationInflightRetry(category,owner,Math.max(0,inflight.retryAt - now));
}
}
function sendProfileNotificationInflight(category,owner = localStorage.getItem('psn_username')|| ''){
owner = getProfileNotificationRuntimeOwner(owner);
const runtimeKey = getProfileNotificationRuntimeKey(category,owner);
const inflight = runtimeKey ? window.__profileNotificationInFlight[runtimeKey]:null;
if(!inflight)return false;
const activeName = getProfileNotificationRuntimeOwner();
if(activeName !== owner || !window.isProfileLoaded || typeof socketChat === 'undefined' || !socketChat || !socketChat.connected){
window.__profileNotificationPendingSyncCategories.add(runtimeKey);
return false;
}
// A genuine reconnect is a new opportunity; ordinary Home/profile flushes
// on the same connection must not defeat the failed-operation deadline.
if(inflight.retrySocketId !== socketChat.id){
inflight.retrySocketId = socketChat.id;
clearTimeout(inflight.ackTimer);
inflight.ackTimer = null;
inflight.sending = false;
inflight.retryAt = 0;
inflight.retryFailures = 0;
}
if(inflight.sending)return false;
const retryWait = Number(inflight.retryAt || 0) - Date.now();
if(retryWait > 0){
scheduleProfileNotificationInflightRetry(category,owner,retryWait);
return false;
}
inflight.retryAt = 0;
inflight.sending = true;
inflight.attempt = Number(inflight.attempt || 0)+ 1;
const attemptToken = inflight.attempt;
clearTimeout(inflight.ackTimer);
inflight.ackTimer = setTimeout(()=>{
const current = window.__profileNotificationInFlight[runtimeKey];
if(current !== inflight || current.attempt !== attemptToken)return;
current.ackTimer = null;
current.sending = false;
window.__profileNotificationPendingSyncCategories.add(runtimeKey);
deferProfileNotificationInflight(category,owner,current);
},4500);
socketChat.emit('profile_notification_state_update',inflight.payload,response =>{
const current = window.__profileNotificationInFlight[runtimeKey];
if(current !== inflight || current.attempt !== attemptToken)return;
const wasSending = current.sending;
clearTimeout(current.ackTimer);
current.ackTimer = null;
current.sending = false;
if(!response || response.ok !== true){
// The timeout already accounted for this attempt if its negative ACK is late.
if(!wasSending)return;
window.__profileNotificationPendingSyncCategories.add(runtimeKey);
deferProfileNotificationInflight(category,owner,current);
return;
}
clearTimeout(window.__profileNotificationSyncTimers[runtimeKey]);
delete window.__profileNotificationSyncTimers[runtimeKey];
delete window.__profileNotificationInFlight[runtimeKey];
const hasQueuedLocalChanges = !!window.__profileNotificationPendingOps[runtimeKey];
if(!hasQueuedLocalChanges){
window.__profileNotificationPendingSyncCategories.delete(runtimeKey);
clearPersistentProfileNotificationPending(category,owner);
}
const categoryState = response.categoryState ||{};
const updatedAt = Number(categoryState.updatedAt || 0);
if(updatedAt){
const timeKey = getProfileNotificationUpdatedAtStorageKey(category);
const scopedTimeKey = `${owner}_${timeKey}`;
const currentUpdatedAt = Number(localStorage.getItem(scopedTimeKey)|| 0);
if(updatedAt > currentUpdatedAt)safeLocalStorageSet(scopedTimeKey,String(updatedAt));
if(getProfileNotificationRuntimeOwner()=== owner && updatedAt > Number(loadState(timeKey)|| 0))safeLocalStorageSet(timeKey,String(updatedAt));
}
if(getProfileNotificationRuntimeOwner()=== owner && response.notificationState && typeof window.applyProfileNotificationStateFromServer === 'function'){
window.applyProfileNotificationStateFromServer(owner,response.notificationState,null);
}
if(hasQueuedLocalChanges && getProfileNotificationRuntimeOwner()=== owner)scheduleProfileNotificationInflightRetry(category,owner,45);
});
return true;
}
function flushProfileNotificationCategoryState(category,owner = localStorage.getItem('psn_username')|| ''){
owner = getProfileNotificationRuntimeOwner(owner);
const runtimeKey = getProfileNotificationRuntimeKey(category,owner);
if(!runtimeKey)return false;
clearTimeout(window.__profileNotificationSyncTimers[runtimeKey]);
delete window.__profileNotificationSyncTimers[runtimeKey];
if(window.__profileNotificationInFlight[runtimeKey])return sendProfileNotificationInflight(category,owner);
const op = window.__profileNotificationPendingOps[runtimeKey];
if(!op){
window.__profileNotificationPendingSyncCategories.delete(runtimeKey);
return false;
}
if(getProfileNotificationRuntimeOwner()!== owner || !window.isProfileLoaded || typeof socketChat === 'undefined' || !socketChat || !socketChat.connected){
window.__profileNotificationPendingSyncCategories.add(runtimeKey);
return false;
}
if(!op.replacePending && !op.clearPending && !op.addItems.size && !op.removeItems.size && !op.hasDot && !op.hasColor){
delete window.__profileNotificationPendingOps[runtimeKey];
window.__profileNotificationPendingSyncCategories.delete(runtimeKey);
clearPersistentProfileNotificationPending(category,owner);
return false;
}
const payload = buildProfileNotificationSyncPayload(category,op);
delete window.__profileNotificationPendingOps[runtimeKey];
window.__profileNotificationInFlight[runtimeKey]={owner,category,payload,sending:false,attempt:0,ackTimer:null};
window.__profileNotificationPendingSyncCategories.add(runtimeKey);
return sendProfileNotificationInflight(category,owner);
}
function queueProfileNotificationStateSync(reason = 'notification_state',previousValue = null,nextValue = null){
if(window.__applyingRemoteProfileSync || window.__applyingRealtimeSettingsSync || window.__applyingSyncedProfileSettings || window.__applyingProfileNotificationState)return false;
if(!window.isProfileLoaded)return false;
const category = PROFILE_NOTIFICATION_SYNC_KEY_CATEGORY[String(reason || '')]|| '';
const owner = getProfileNotificationRuntimeOwner();
const runtimeKey = getProfileNotificationRuntimeKey(category,owner);
if(!category || !runtimeKey)return false;
if(!mergeProfileNotificationStorageChange(category,String(reason),previousValue,nextValue))return false;
markPersistentProfileNotificationPending(category,owner);
window.__profileNotificationPendingSyncCategories.add(runtimeKey);
if(!window.__profileNotificationInFlight[runtimeKey]){
clearTimeout(window.__profileNotificationSyncTimers[runtimeKey]);
window.__profileNotificationSyncTimers[runtimeKey]= setTimeout(()=> flushProfileNotificationCategoryState(category,owner),90);
}
return true;
}
window.queueProfileNotificationStateSync = queueProfileNotificationStateSync;
function seedProfileNotificationStateMigration(){
const owner = getProfileNotificationRuntimeOwner();
if(!owner)return;
['downloads','wishlist','favorites','playtogether','trophies'].forEach(category =>{
const local = getProfileNotificationLocalCategoryState(category,{allowLegacyFallback:true});
const op = ensureProfileNotificationPendingOp(category,owner);
if(!op)return;
op.replacePending = true;
op.pendingItems = local.pendingItems.slice();
op.hasDot = true;
op.dot = !!local.dot;
if(category === 'trophies'){op.hasColor = true;op.color = local.color || '';}
window.__profileNotificationPendingSyncCategories.add(getProfileNotificationRuntimeKey(category,owner));
});
}
function flushProfileNotificationStateSyncPending(){
const activeOwner = getProfileNotificationRuntimeOwner();
Array.from(window.__profileNotificationPendingSyncCategories ||[]).forEach(runtimeKey =>{
const op = window.__profileNotificationPendingOps[runtimeKey];
const inflight = window.__profileNotificationInFlight[runtimeKey];
const state = op || inflight;
if(!state){window.__profileNotificationPendingSyncCategories.delete(runtimeKey);return;}
if(!state.owner || state.owner !== activeOwner)return;
clearTimeout(window.__profileNotificationSyncTimers[runtimeKey]);
window.__profileNotificationSyncTimers[runtimeKey]= setTimeout(()=> flushProfileNotificationCategoryState(state.category,state.owner),0);
});
}
window.flushProfileNotificationStateSyncPending = flushProfileNotificationStateSyncPending;
function syncProfileNotificationStateMigration(){
if(!window.isProfileLoaded || window.__initialProfileSyncInProgress === true)return false;
restorePersistentProfileNotificationPending();
if(window.__profileNotificationStateNeedsMigration){
window.__profileNotificationStateNeedsMigration = false;
seedProfileNotificationStateMigration();
}
flushProfileNotificationStateSyncPending();
return true;
}
window.syncProfileNotificationStateMigration = syncProfileNotificationStateMigration;
// Both profile hydration and the Home entry can request the same immediate flush.
// Coalesce pending work only, never suppress a later retry after hydration completes.
let profileNotificationMigrationTimer = null;
let profileNotificationMigrationSession = null;
window.scheduleProfileNotificationStateMigration = function(){
const session = window.__psnAccountSessionGeneration;
if(profileNotificationMigrationTimer !== null){
if(profileNotificationMigrationSession === session)return;
clearTimeout(profileNotificationMigrationTimer);
}
profileNotificationMigrationSession = session;
profileNotificationMigrationTimer = setTimeout(()=>{
profileNotificationMigrationTimer = null;
if(session === window.__psnAccountSessionGeneration)window.syncProfileNotificationStateMigration();
},0);
};
function normalizeSyncedToggleValue(value,fallback = "1"){
if(value === undefined || value === null || value === "")return fallback === "0" ? "0":"1";
return String(value)=== "0" ? "0":"1";
}
function normalizeSyncedTextValue(value,fallback = ""){
return String(value === undefined || value === null ? fallback:value).trim();
}
function normalizeSyncedConsoleFanMode(value){
const mode = normalizeSyncedTextValue(value,"dynamic").toLowerCase();
return["dynamic","auto","manual","syscon"].includes(mode)? mode:"dynamic";
}
function normalizeSyncedPerformanceMode(value){
let mode = normalizeSyncedTextValue(value,"balanced").toLowerCase();
if(mode === "power")mode = "default";
return["default","balanced","boost","custom"].includes(mode)? mode:"balanced";
}
function clampSyncedNumber(value,fallback,min,max){
const parsed = Number(value === undefined || value === null || value === "" ? fallback:value);
const clean = Number.isFinite(parsed)? parsed:Number(fallback);
if(typeof clampConsoleValue === 'function')return clampConsoleValue(clean,min,max);
return Math.min(max,Math.max(min,clean));
}
function writeSyncedSettingForUser(username,key,value){
if(!username || username === "null" || typeof key === 'undefined')return;
safeLocalStorageSet(`${username}_${key}`,String(value));
}
function readSyncedSettingForUser(username,key,fallback = null){
if(!username || username === "null" || typeof key === 'undefined')return fallback;
const scoped = localStorage.getItem(`${username}_${key}`);
if(scoped !== null && scoped !== undefined)return scoped;
return fallback;
}
function getLegacyProfileNotificationStateFromSettings(incomingSettings ={}){
if(!incomingSettings || typeof incomingSettings !== 'object')return null;
const legacyKeys =['notificationStateVersion','downloadDot','downloadDotItems','wishlistDotItems','favoritesDotItems','trophyDot','trophyDotItems','trophyDotColor'];
if(!legacyKeys.some(key => Object.prototype.hasOwnProperty.call(incomingSettings,key)))return null;
const wishlistPending = normalizeProfileNotificationPendingValue(incomingSettings.wishlistDotItems);
const favoritesPending = normalizeProfileNotificationPendingValue(incomingSettings.favoritesDotItems);
return{
version:0,
downloads:{pendingItems:normalizeProfileNotificationPendingValue(incomingSettings.downloadDotItems),dot:String(incomingSettings.downloadDot)=== '1' || incomingSettings.downloadDot === true,updatedAt:0},
wishlist:{pendingItems:wishlistPending,dot:wishlistPending.length > 0,updatedAt:0},
favorites:{pendingItems:favoritesPending,dot:favoritesPending.length > 0,updatedAt:0},
trophies:{pendingItems:normalizeProfileNotificationPendingValue(incomingSettings.trophyDotItems),dot:String(incomingSettings.trophyDot)=== '1' || incomingSettings.trophyDot === true,color:String(incomingSettings.trophyDotColor || ''),updatedAt:0}
};
}
function applyProfileNotificationStateFromServer(username,incomingState = null,legacySettings = null,options ={}){
const name = String(username || '').trim();
if(!name || name === 'null')return false;
let state = incomingState && typeof incomingState === 'object' && !Array.isArray(incomingState)? incomingState:null;
if(!state && options.partial === true)return false;
const fromLegacy = !state;
if(!state)state = getLegacyProfileNotificationStateFromSettings(legacySettings);
if(!state){
const activeName = localStorage.getItem('psn_username')|| '';
const loginName =(typeof currentLoginUser !== 'undefined' && currentLoginUser)? String(currentLoginUser):'';
if(name === activeName || name === loginName)window.__profileNotificationStateNeedsMigration = true;
return false;
}
window.__profileNotificationStateSignatures = window.__profileNotificationStateSignatures || Object.create(null);
const notificationStateSignature = typeof window.getLiveRenderSignature === 'function' ? window.getLiveRenderSignature(state):JSON.stringify(state);
if(!fromLegacy && window.__profileNotificationStateSignatures[name]=== notificationStateSignature){
const storageKeys ={
downloads:['psn_dl_dot_items','psn_dl_dot'],
wishlist:['psn_wish_dot_items','psn_wish_dot'],
favorites:['psn_fav_dot_items','psn_fav_dot'],
playtogether:['psn_play_together_dot_items','psn_play_together_dot'],
trophies:['psn_trophy_dot_items','psn_trophy_dot','psn_last_trophy_color']
};
let localMirrorMatches =['downloads','wishlist','favorites','playtogether','trophies'].every(category =>{
const incoming = state[category];
if(!incoming || typeof incoming !== 'object' || Array.isArray(incoming))return true;
const keys = storageKeys[category];
const localPending = normalizeProfileNotificationPendingValue(readSyncedSettingForUser(name,keys[0],'[]'));
const localDotRaw = readSyncedSettingForUser(name,keys[1],'false');
const localDot = localDotRaw === true || String(localDotRaw)=== '1' || String(localDotRaw).toLowerCase()=== 'true';
const incomingPending = normalizeProfileNotificationPendingValue(incoming.pendingItems);
const incomingDot = incoming.dot === true || String(incoming.dot)=== '1' || String(incoming.dot).toLowerCase()=== 'true';
if(localDot !== incomingDot || !profileNotificationPendingListsEqual(localPending,incomingPending))return false;
if(category === 'trophies' && String(readSyncedSettingForUser(name,keys[2],'')|| '')!== String(incoming.color || ''))return false;
const updatedAtKey = getProfileNotificationUpdatedAtStorageKey(category);
const localUpdatedAt = Math.max(0,Number(readSyncedSettingForUser(name,updatedAtKey,0))|| 0);
const incomingUpdatedAt = Math.max(0,Number(incoming.updatedAt || 0)|| 0);
return !incomingUpdatedAt || localUpdatedAt === incomingUpdatedAt;
});
if(localMirrorMatches && state.admin && typeof state.admin === 'object' && !Array.isArray(state.admin)){
const adminState = window.__adminPendingSeenState;
const incomingAdmin = normalizeProfileNotificationPendingValue(state.admin.pendingItems).slice().sort();
const localAdmin = adminState && adminState.ready === true && adminState.tokens instanceof Set ? Array.from(adminState.tokens).sort():null;
localMirrorMatches = !!localAdmin && JSON.stringify(localAdmin)=== JSON.stringify(incomingAdmin)&& Number(adminState.updatedAt || 0)=== Math.max(0,Number(state.admin.updatedAt || 0)|| 0);
}
if(localMirrorMatches){
window.__profileNotificationStateNeedsMigration = Number(state.version || 0)< Number(PROFILE_NOTIFICATION_STATE_VERSION);
return false;
}
}
window.__profileNotificationStateNeedsMigration = fromLegacy || Number(state.version || 0)< Number(PROFILE_NOTIFICATION_STATE_VERSION);
const categories =['downloads','wishlist','favorites','playtogether','trophies'];
const active =(localStorage.getItem('psn_username')|| '')=== name;
let trophyPendingChanged = false;
window.__applyingProfileNotificationState = true;
try{
categories.forEach(category =>{
const incoming = state[category];
if(!incoming || typeof incoming !== 'object' || Array.isArray(incoming))return;
const runtimeKey = getProfileNotificationRuntimeKey(category,name);
if(window.__profileNotificationPendingSyncCategories && window.__profileNotificationPendingSyncCategories.has(runtimeKey))return;
const incomingUpdatedAt = Number(incoming.updatedAt || 0);
const durablePendingAt = normalizeProfileListTimestamp(readPersistentProfileNotificationPending(name)[category]);
if(durablePendingAt){
if(!incomingUpdatedAt || incomingUpdatedAt <= durablePendingAt)return;
clearPersistentProfileNotificationPending(category,name);
}
const timeKey = getProfileNotificationUpdatedAtStorageKey(category);
const scopedTimeKey = `${name}_${timeKey}`;
const localUpdatedAt = Number(localStorage.getItem(scopedTimeKey)||(active ? loadState(timeKey):0)|| 0);
if(incomingUpdatedAt && localUpdatedAt && incomingUpdatedAt < localUpdatedAt)return;
const pending = normalizeProfileNotificationPendingValue(incoming.pendingItems);
const dot = incoming.dot === true || String(incoming.dot)=== '1' || String(incoming.dot).toLowerCase()=== 'true';
if(category === 'playtogether' && !incomingUpdatedAt){
const localPending = normalizeProfileNotificationPendingValue(readSyncedSettingForUser(name,'psn_play_together_dot_items','[]'));
const localDotRaw = readSyncedSettingForUser(name,'psn_play_together_dot','false');
const localDot = localDotRaw === true || String(localDotRaw)=== '1' || String(localDotRaw).toLowerCase()=== 'true';
if(localPending.length || localDot){
window.__profileNotificationStateNeedsMigration = true;
return;
}
}
if(category === 'downloads'){
writeSyncedSettingForUser(name,'psn_dl_dot_items',JSON.stringify(pending));
writeSyncedSettingForUser(name,'psn_dl_dot',dot ? 'true':'false');
}else if(category === 'wishlist'){
writeSyncedSettingForUser(name,'psn_wish_dot_items',JSON.stringify(pending));
writeSyncedSettingForUser(name,'psn_wish_dot',dot ? 'true':'false');
}else if(category === 'favorites'){
writeSyncedSettingForUser(name,'psn_fav_dot_items',JSON.stringify(pending));
writeSyncedSettingForUser(name,'psn_fav_dot',dot ? 'true':'false');
}else if(category === 'playtogether'){
writeSyncedSettingForUser(name,'psn_play_together_dot_items',JSON.stringify(pending));
writeSyncedSettingForUser(name,'psn_play_together_dot',dot ? 'true':'false');
}else if(category === 'trophies'){
trophyPendingChanged = !profileNotificationPendingListsEqual(normalizeProfileNotificationPendingValue(loadState('psn_trophy_dot_items')),pending);
writeSyncedSettingForUser(name,'psn_trophy_dot_items',JSON.stringify(pending));
writeSyncedSettingForUser(name,'psn_trophy_dot',dot ? 'true':'false');
writeSyncedSettingForUser(name,'psn_last_trophy_color',String(incoming.color || ''));
}
if(incomingUpdatedAt){
safeLocalStorageSet(scopedTimeKey,String(incomingUpdatedAt));
if(active)safeLocalStorageSet(timeKey,String(incomingUpdatedAt));
}
});
writeSyncedSettingForUser(name,'psn_category_dot_pending_schema','2');
if(state.admin && typeof state.admin === 'object' && !Array.isArray(state.admin)&& typeof window.applyAdminPendingSeenStateFromServer === 'function'){
window.applyAdminPendingSeenStateFromServer(name,state.admin);
}
if(active){
const downloadPending = normalizeProfileNotificationPendingValue(loadState('psn_dl_dot_items'));
const trophyPending = normalizeProfileNotificationPendingValue(loadState('psn_trophy_dot_items'));
applyProfileNotificationPendingEffects(downloadPending,trophyPending);
if(typeof window.refreshCategoryDot === 'function'){window.refreshCategoryDot('wishlist');window.refreshCategoryDot('favorites');}
if(typeof window.refreshPlayTogetherNewDot === 'function')window.refreshPlayTogetherNewDot();
const dlDot = document.getElementById('dl-dot');
if(dlDot){const nextDisplay = loadState('psn_dl_dot')=== 'true' ? 'block':'none';if(dlDot.style.display !== nextDisplay)dlDot.style.display = nextDisplay;}
const trophyDotEl = document.getElementById('trophy-dot');
if(trophyDotEl){
const trophyDotVisible = loadState('psn_trophy_dot')=== 'true';
const nextDisplay = trophyDotVisible ? 'block':'none';
if(trophyDotEl.style.display !== nextDisplay)trophyDotEl.style.display = nextDisplay;
const color = loadState('psn_last_trophy_color')|| '';
if(trophyDotVisible && color && trophyDotEl.dataset.liveDotColor !== color){trophyDotEl.dataset.liveDotColor = color;trophyDotEl.style.background = color;}
}
if(trophyPendingChanged && window.__trophiesHydrated === true){
if(typeof psnMarkTrophyViewsDirty === 'function')psnMarkTrophyViewsDirty();
if(typeof window.refreshTrophiesWithMotion === 'function' && psnIsViewVisible('view-trophies'))window.refreshTrophiesWithMotion({revealNew:false});
}
}
}finally{
window.__applyingProfileNotificationState = false;
}
if(!fromLegacy)window.__profileNotificationStateSignatures[name]= notificationStateSignature;
return true;
}
window.applyProfileNotificationStateFromServer = applyProfileNotificationStateFromServer;
function applySyncedBackgroundMusic(enabled){
psnBackgroundMusicVolume.reload();
const audioEl = document.getElementById('background_music');
if(!audioEl)return;
const bootContainer = document.getElementById('ps5-boot-container');
const bootVisible = !!(bootContainer && bootContainer.style.display !== 'none');
const canPlayMusic = !!(
enabled &&
window.__allowBackgroundMusicPlayback === true &&
window.isProfileLoaded === true &&
!bootVisible &&
!window.__loginRevealBusy
);
if(canPlayMusic && window.psnGameTheme?.isMixing())return;
if(canPlayMusic && window.psnGameTheme?.isActive()){
audioEl.pause();
}else if(canPlayMusic){
if(psnSeasonalBackgroundMusic.deferStartup())return;
psnMusicFade.volume(audioEl,psnBackgroundMusicVolume.gain());
audioEl.play().catch(e => console.log("Play blocked by the browser until user interaction."));
}else{
audioEl.pause();
}
}
function applySyncedConsoleSettingsUi(next ={}){
if(typeof updateConsoleFanUI === 'function'){
updateConsoleFanUI(next.consoleFanSpeed,next.consoleFanMode,next.consoleFanTarget);
}
const rsxInput = document.getElementById('console-custom-rsx');
const vramInput = document.getElementById('console-custom-vram');
if(rsxInput && document.activeElement !== rsxInput && String(rsxInput.value)!== String(next.performanceRsx))rsxInput.value = next.performanceRsx;
if(vramInput && document.activeElement !== vramInput && String(vramInput.value)!== String(next.performanceVram))vramInput.value = next.performanceVram;
}
function runSyncedPluginActions(previous ={},next ={},options ={}){
if(options.runPluginActions === false)return;
if(typeof isPs3CurrentlyConnected !== 'function' || !isPs3CurrentlyConnected())return;
const companionChanged = previous.companionPlugin !== undefined && previous.companionPlugin !== next.companionPlugin;
const fpsChanged = previous.fpsCounterPlugin !== undefined && previous.fpsCounterPlugin !== next.fpsCounterPlugin;
if(!companionChanged && !fpsChanged)return;
const ip =(typeof getCurrentPs3Ip === 'function')? getCurrentPs3Ip():(document.getElementById('ps3-ip')?.value || '').trim();
if(!ip)return;
const actionStamp = Date.now();
window.__lastSyncedSettingsActionAt = actionStamp;
window.__applyingSyncedProfileSettings = true;
(async()=>{
try{
if(companionChanged){
const companionEnabled = next.companionPlugin !== "0";
try{
if(typeof companionPluginLoadTimer !== 'undefined' && companionPluginLoadTimer){
clearTimeout(companionPluginLoadTimer);
companionPluginLoadTimer = null;
}
if(typeof companionPluginRetryCount !== 'undefined')companionPluginRetryCount = 0;
if(companionEnabled){
if(typeof companionPluginPs3ProDetected !== 'undefined' && companionPluginPs3ProDetected){
if(typeof updateCompanionPluginStatus === 'function')updateCompanionPluginStatus();
}else if(typeof loadCompanionPlugin === 'function'){
await loadCompanionPlugin(ip,true);
}else if(typeof queueCompanionPluginLoad === 'function'){
queueCompanionPluginLoad(ip,0,'profile-sync');
}
}else if(typeof unloadCompanionPlugin === 'function'){
await unloadCompanionPlugin(ip);
}else if(typeof updateCompanionPluginStatus === 'function'){
updateCompanionPluginStatus();
}
}catch(err){
console.warn('[PROFILE SYNC] Companion Plugin action failed:',err);
if(typeof updateCompanionPluginStatus === 'function')updateCompanionPluginStatus();
}
}
if(fpsChanged && typeof window.toggleFpsCounter === 'function'){
try{
const fpsToggle = document.getElementById('fps-counter-toggle');
if(fpsToggle)fpsToggle.checked = next.fpsCounterPlugin === "1";
await window.toggleFpsCounter(next.fpsCounterPlugin === "1",{
persistPreference:false,
playSound:false,
notify:false,
reason:'profile-sync'
});
}catch(err){
console.warn('[PROFILE SYNC] FPS Counter action failed:',err);
if(typeof updateFpsCounterStatus === 'function')updateFpsCounterStatus();
}
}
}finally{
if(window.__lastSyncedSettingsActionAt === actionStamp)window.__applyingSyncedProfileSettings = false;
}
})();
}
window.applySyncedProfileSettings = function(username,incomingSettings ={},options ={}){
const name = normalizeSyncedTextValue(username || localStorage.getItem('psn_username'),"");
if(!name || name === "null" || !incomingSettings || typeof incomingSettings !== 'object')return null;
window.PSNAvatarFrames.ingest(name,incomingSettings);
window.PSNAvatarFrames.refresh(name);
const settingsTrace=PSN_PERF_DIAGNOSTICS && options.source==='auth_success' ?[]:null;
const settingsStarted=performance.now();
let settingsCheckpoint=settingsStarted;
const markSettingsStage=name=>{
if(!settingsTrace)return;
const now=performance.now();
settingsTrace.push(name+' '+(now-settingsCheckpoint).toFixed(1)+'ms');
settingsCheckpoint=now;
};
const previous ={
audio:readSyncedSettingForUser(name,STORAGE_KEY_AUDIO,"1")|| "1",
musicVolume:String(psnBackgroundMusicVolume.normalize(readSyncedSettingForUser(name,STORAGE_KEY_BACKGROUND_MUSIC_VOLUME,"15"))),
soundEffectsVolume:String(psnSoundEffectsVolume.normalize(readSyncedSettingForUser(name,STORAGE_KEY_SOUND_EFFECTS_VOLUME,"100"))),
ux:readSyncedSettingForUser(name,STORAGE_KEY_UX,"1")|| "1",
hapticFeedback:readSyncedSettingForUser(name,STORAGE_KEY_HAPTIC_FEEDBACK,"1")=== "0" ? "0":"1",
chatSound:readSyncedSettingForUser(name,STORAGE_KEY_CHAT_SOUND,"1")|| "1",
directChatSound:readSyncedSettingForUser(name,STORAGE_KEY_DIRECT_CHAT_SOUND,"1")=== "0" ? "0":"1",
autoFollowPosts:readSyncedSettingForUser(name,STORAGE_KEY_AUTO_FOLLOW_POSTS,"1")=== "0" ? "0":"1",
cardBlur:readSyncedSettingForUser(name,STORAGE_KEY_INTERFACE_BLUR,"1")=== "0" ? "0":"1",
recentlyVisitedVisible:readSyncedSettingForUser(name,STORAGE_KEY_RECENTLY_VISITED_VISIBLE,"1")!== "0" ? "1":"0",
collectionMemoryOptimization:readSyncedSettingForUser(name,STORAGE_KEY_COLLECTION_MEMORY_OPTIMIZATION,"1")!== "0" ? "1":"0",
chatAutoTranslate:readSyncedSettingForUser(name,STORAGE_KEY_CHAT_AUTO_TRANSLATE,"0")=== "1" ? "1":"0",
directChatAutoTranslate:readSyncedSettingForUser(name,STORAGE_KEY_DIRECT_CHAT_AUTO_TRANSLATE,"0")=== "1" ? "1":"0",
interfaceAutoTranslate:readSyncedSettingForUser(name,STORAGE_KEY_INTERFACE_AUTO_TRANSLATE,"1")!== "0" ? "1":"0",
companionPlugin:(readSyncedSettingForUser(name,STORAGE_KEY_COMPANION_PLUGIN,"1")!== "0")? "1":"0",
fpsCounterPlugin:(readSyncedSettingForUser(name,STORAGE_KEY_FPS_COUNTER,"0")=== "1")? "1":"0",
automaticLibraryScan:(readSyncedSettingForUser(name,STORAGE_KEY_AUTO_LIBRARY_SCAN,"1")!== "0")? "1":"0",
consoleFanMode:readSyncedSettingForUser(name,STORAGE_KEY_CONSOLE_FAN_MODE,"dynamic")|| "dynamic",
consoleFanSpeed:readSyncedSettingForUser(name,STORAGE_KEY_CONSOLE_FAN_SPEED,"35")|| "35",
consoleFanTarget:readSyncedSettingForUser(name,STORAGE_KEY_CONSOLE_FAN_TARGET,"68")|| "68",
performanceMode:readSyncedSettingForUser(name,STORAGE_KEY_PERFORMANCE_MODE,"balanced")|| "balanced",
performanceRsx:readSyncedSettingForUser(name,STORAGE_KEY_PERFORMANCE_RSX,"500")|| "500",
performanceVram:readSyncedSettingForUser(name,STORAGE_KEY_PERFORMANCE_VRAM,"650")|| "650",
countryCode:normalizeProfileCountryCode(readSyncedSettingForUser(name,STORAGE_KEY_PROFILE_COUNTRY,"")),
ps3Ip:normalizeSyncedTextValue(localStorage.getItem(`${name}_ps3_ip`)||(name ===(localStorage.getItem('psn_username')|| '')? localStorage.getItem('ps3_ip'):'')|| '',''),
savedPs3Consoles:getSavedPs3ConsolesForUser(name)
};
previous.activePs3ConsoleId = getActivePs3ConsoleIdForUser(name,previous.savedPs3Consoles);
markSettingsStage('read previous values');
const next ={
audio:normalizeSyncedToggleValue(incomingSettings.audio,previous.audio || "1"),
musicVolume:String(psnBackgroundMusicVolume.normalize(incomingSettings.musicVolume??previous.musicVolume)),
soundEffectsVolume:String(psnSoundEffectsVolume.normalize(incomingSettings.soundEffectsVolume??previous.soundEffectsVolume)),
ux:normalizeSyncedToggleValue(incomingSettings.ux,previous.ux || "1"),
hapticFeedback:normalizeSyncedToggleValue(incomingSettings.hapticFeedback ?? incomingSettings.haptics,previous.hapticFeedback || "1"),
chatSound:normalizeSyncedToggleValue(incomingSettings.chatSound,previous.chatSound || "1"),
directChatSound:normalizeSyncedToggleValue(incomingSettings.directChatSound,previous.directChatSound || "1"),
autoFollowPosts:normalizeSyncedToggleValue(incomingSettings.autoFollowPosts,previous.autoFollowPosts || "1"),
cardBlur:previous.cardBlur,
recentlyVisitedVisible:normalizeSyncedToggleValue(incomingSettings.recentlyVisitedVisible,previous.recentlyVisitedVisible || "1"),
collectionMemoryOptimization:normalizeSyncedToggleValue(incomingSettings.collectionMemoryOptimization ?? incomingSettings.memoryOptimization ?? incomingSettings.largeCollectionOptimization,previous.collectionMemoryOptimization || "1"),
chatAutoTranslate:Object.prototype.hasOwnProperty.call(incomingSettings,'chatAutoTranslate')?(String(incomingSettings.chatAutoTranslate)=== "1" ? "1":"0"):previous.chatAutoTranslate,
directChatAutoTranslate:Object.prototype.hasOwnProperty.call(incomingSettings,'directChatAutoTranslate')?(String(incomingSettings.directChatAutoTranslate)=== "1" ? "1":"0"):previous.directChatAutoTranslate,
interfaceAutoTranslate:Object.prototype.hasOwnProperty.call(incomingSettings,"interfaceAutoTranslate")?(String(incomingSettings.interfaceAutoTranslate)=== "1" ? "1":"0"):previous.interfaceAutoTranslate,
ps3Ip:(Object.prototype.hasOwnProperty.call(incomingSettings,'ps3Ip')|| Object.prototype.hasOwnProperty.call(incomingSettings,'ps3_ip'))? normalizeSyncedTextValue(incomingSettings.ps3Ip ?? incomingSettings.ps3_ip,""):previous.ps3Ip,
savedPs3Consoles:Object.prototype.hasOwnProperty.call(incomingSettings,'savedPs3Consoles')? normalizeSavedPs3Consoles(incomingSettings.savedPs3Consoles):previous.savedPs3Consoles,
activePs3ConsoleId:Object.prototype.hasOwnProperty.call(incomingSettings,'activePs3ConsoleId')? String(incomingSettings.activePs3ConsoleId || '').trim().replace(/[^a-zA-Z0-9_-]/g,'').slice(0,72):previous.activePs3ConsoleId,
companionPlugin:normalizeSyncedToggleValue(incomingSettings.companionPlugin,previous.companionPlugin || "1"),
fpsCounterPlugin:normalizeSyncedToggleValue(incomingSettings.fpsCounterPlugin ?? incomingSettings.fpsCounter,previous.fpsCounterPlugin || "0"),
automaticLibraryScan:normalizeSyncedToggleValue(incomingSettings.automaticLibraryScan ?? incomingSettings.autoLibraryScan,previous.automaticLibraryScan || "1"),
consoleFanMode:normalizeSyncedConsoleFanMode(incomingSettings.consoleFanMode || previous.consoleFanMode || "dynamic"),
consoleFanSpeed:String(Math.round(clampSyncedNumber(incomingSettings.consoleFanSpeed,previous.consoleFanSpeed || 35,20,95))),
consoleFanTarget:String(Math.round(clampSyncedNumber(incomingSettings.consoleFanTarget,previous.consoleFanTarget || 68,50,90))),
performanceMode:normalizeSyncedPerformanceMode(incomingSettings.performanceMode || previous.performanceMode || "balanced"),
performanceRsx:String(Math.round(clampSyncedNumber(incomingSettings.performanceRsx,previous.performanceRsx || 500,300,1200))),
performanceVram:String(Math.round(clampSyncedNumber(incomingSettings.performanceVram,previous.performanceVram || 650,300,1200))),
countryCode:(Object.prototype.hasOwnProperty.call(incomingSettings,'countryCode')|| Object.prototype.hasOwnProperty.call(incomingSettings,'country_code')|| Object.prototype.hasOwnProperty.call(incomingSettings,'country'))
? normalizeProfileCountryCode(incomingSettings.countryCode || incomingSettings.country_code || incomingSettings.country)
:previous.countryCode
};
if(!next.savedPs3Consoles.length && !Object.prototype.hasOwnProperty.call(incomingSettings,'savedPs3Consoles')&& !readSavedPs3ConsoleStorage(name,STORAGE_KEY_SAVED_PS3_CONSOLES)){
const migrationIp = normalizeSavedPs3ConsoleIp(next.ps3Ip);
if(migrationIp)next.savedPs3Consoles =[{id:normalizeSavedPs3ConsoleId('',migrationIp,0),name:'My PS3',ip:migrationIp}];
}
if(next.activePs3ConsoleId && !next.savedPs3Consoles.some(item => item.id === next.activePs3ConsoleId))next.activePs3ConsoleId = '';
if(!next.activePs3ConsoleId){
const ipMatch = next.savedPs3Consoles.find(item => item.ip === normalizeSavedPs3ConsoleIp(next.ps3Ip));
if(ipMatch)next.activePs3ConsoleId = ipMatch.id;
}
const nextActivePs3Console = next.savedPs3Consoles.find(item => item.id === next.activePs3ConsoleId)|| null;
if(nextActivePs3Console)next.ps3Ip = nextActivePs3Console.ip;
markSettingsStage('normalize');
const incomingSettingsUpdatedAt = Number(incomingSettings.settingsUpdatedAt || incomingSettings.settingsSyncedAt || incomingSettings.settingsVersion || options.userData?.settingsUpdatedAt || options.payload?.settingsUpdatedAt || options.userData?.profileUpdatedAt || options.incomingProfileUpdatedAt || 0);
const currentSettingsUpdatedAt =(typeof getProfileSettingsUpdatedAtForUser === 'function')? getProfileSettingsUpdatedAtForUser(name):0;
const serverAuthoritative = options.serverAuthoritative === true;
const pendingSettingsAt = readPersistentProfileSyncPending(name).sections.settings || 0;
if(pendingSettingsAt && incomingSettingsUpdatedAt < pendingSettingsAt)return null;
if(!serverAuthoritative && incomingSettingsUpdatedAt && currentSettingsUpdatedAt && incomingSettingsUpdatedAt < currentSettingsUpdatedAt)return null;
if(incomingSettingsUpdatedAt && typeof setProfileSettingsUpdatedAtForUser === 'function')setProfileSettingsUpdatedAtForUser(name,incomingSettingsUpdatedAt);
const currentThemeColorForNoop = String(localStorage.getItem(`${name}_psn_theme_color`)||(name ===(localStorage.getItem('psn_username')|| '')? localStorage.getItem('psn_theme_color'):'')|| '#0070cc').trim().toLowerCase();
const incomingThemeColorForNoop = normalizeSystemTheme(incomingSettings.themeColor || options.themeColor || options.userData?.themeColor || options.payload?.themeColor,'');
const incomingThemeColorUpdatedAt = Math.max(0,...[incomingSettings.themeColorUpdatedAt,incomingSettings.themeUpdatedAt,options.themeColorUpdatedAt,options.userData?.themeColorUpdatedAt,options.payload?.themeColorUpdatedAt].map(value => Number(value)|| 0));
const currentThemeColorUpdatedAt =(typeof getProfileThemeColorUpdatedAtForUser === 'function')? getProfileThemeColorUpdatedAtForUser(name):0;
const incomingThemeIsFresh = !!incomingThemeColorForNoop && isIncomingThemeFresh(incomingThemeColorUpdatedAt,currentThemeColorUpdatedAt,currentThemeColorForNoop,serverAuthoritative);
const incomingBlurValue = incomingSettings.interfaceBlurV3;
const hasIncomingBlurChoice =[true,false,0,1,"0","1","true","false"].includes(incomingBlurValue);
if(hasIncomingBlurChoice){
next.cardBlur =[false,0,"0","false"].includes(incomingBlurValue)? "0":"1";
}
const canSkipRepeatedRemoteSettings = options.source === 'settings_realtime_sync' ||(options.source === 'profile_sync' && window.__initialProfileSyncInProgress !== true);
let sameSettingsValues=false;
if(canSkipRepeatedRemoteSettings){
const currentProfileCardStyleForNoop =(typeof readProfileCardStyleLocalValue === 'function')
?((typeof normalizeProfileCardStyle === 'function')? normalizeProfileCardStyle(readProfileCardStyleLocalValue(name,'default')):readProfileCardStyleLocalValue(name,'default'))
:'default';
const incomingProfileCardStyleForNoopRaw = incomingSettings.profileCardStyle || incomingSettings.profileCardEffect || incomingSettings.profileCardTheme || '';
const nextProfileCardStyleForNoop = incomingProfileCardStyleForNoopRaw
?((typeof normalizeProfileCardStyle === 'function')? normalizeProfileCardStyle(incomingProfileCardStyleForNoopRaw):String(incomingProfileCardStyleForNoopRaw))
:currentProfileCardStyleForNoop;
const nextThemeColorForNoop = incomingThemeIsFresh ? incomingThemeColorForNoop:currentThemeColorForNoop;
const currentDisclaimerForNoop =(typeof getSiteDisclaimerDailyKey === 'function')? String(localStorage.getItem(getSiteDisclaimerDailyKey(name))|| ''):'';
const incomingDisclaimerForNoop = String(incomingSettings.siteDisclaimerSkipToday || '').trim();
const nextDisclaimerForNoop = /^\d{4}-\d{2}-\d{2}$/.test(incomingDisclaimerForNoop)? incomingDisclaimerForNoop:currentDisclaimerForNoop;
const settingsKeysForNoop = Object.keys(next);
const currentSettingsValueSignature = typeof window.getLiveRenderSignature === 'function'
? window.getLiveRenderSignature([settingsKeysForNoop.map(key =>[key,previous[key]]),currentProfileCardStyleForNoop,currentThemeColorForNoop,currentDisclaimerForNoop])
:JSON.stringify([settingsKeysForNoop.map(key =>[key,previous[key]]),currentProfileCardStyleForNoop,currentThemeColorForNoop,currentDisclaimerForNoop]);
const nextSettingsValueSignature = typeof window.getLiveRenderSignature === 'function'
? window.getLiveRenderSignature([settingsKeysForNoop.map(key =>[key,next[key]]),nextProfileCardStyleForNoop,nextThemeColorForNoop,nextDisclaimerForNoop])
:JSON.stringify([settingsKeysForNoop.map(key =>[key,next[key]]),nextProfileCardStyleForNoop,nextThemeColorForNoop,nextDisclaimerForNoop]);
sameSettingsValues=currentSettingsValueSignature===nextSettingsValueSignature;
}
if(sameSettingsValues){
if(hasIncomingBlurChoice){
if(readSyncedSettingForUser(name,STORAGE_KEY_INTERFACE_BLUR)!== next.cardBlur)writeSyncedSettingForUser(name,STORAGE_KEY_INTERFACE_BLUR,next.cardBlur);
if(name ===(localStorage.getItem('psn_username')|| ''))applyCardBlurSetting();
}
const sameStyleUpdatedAt = Number(incomingSettings.profileCardStyleUpdatedAt || incomingSettings.profileCardEffectUpdatedAt || incomingSettings.profileCardThemeUpdatedAt || options.userData?.profileCardStyleUpdatedAt || options.payload?.profileCardStyleUpdatedAt || options.incomingProfileUpdatedAt || 0);
if(sameStyleUpdatedAt && typeof setProfileCardStyleUpdatedAtForUser === 'function')setProfileCardStyleUpdatedAtForUser(name,sameStyleUpdatedAt);
if(incomingThemeIsFresh && incomingThemeColorUpdatedAt > currentThemeColorUpdatedAt && typeof setProfileThemeColorUpdatedAtForUser === 'function')setProfileThemeColorUpdatedAtForUser(name,incomingThemeColorUpdatedAt);
return next;
}
markSettingsStage('version checks');
if(typeof applySiteDisclaimerSkipTodayFromSettings === 'function')applySiteDisclaimerSkipTodayFromSettings(name,incomingSettings.siteDisclaimerSkipToday);
writeSyncedSettingForUser(name,STORAGE_KEY_AUDIO,next.audio);
writeSyncedSettingForUser(name,STORAGE_KEY_BACKGROUND_MUSIC_VOLUME,next.musicVolume);
writeSyncedSettingForUser(name,STORAGE_KEY_SOUND_EFFECTS_VOLUME,next.soundEffectsVolume);
writeSyncedSettingForUser(name,STORAGE_KEY_UX,next.ux);
writeSyncedSettingForUser(name,STORAGE_KEY_HAPTIC_FEEDBACK,next.hapticFeedback);
if(name ===(localStorage.getItem('psn_username')|| '')&& typeof savePsnHapticFeedbackStorageValue === 'function')savePsnHapticFeedbackStorageValue(next.hapticFeedback);
writeSyncedSettingForUser(name,STORAGE_KEY_CHAT_SOUND,next.chatSound);
writeSyncedSettingForUser(name,STORAGE_KEY_DIRECT_CHAT_SOUND,next.directChatSound);
writeSyncedSettingForUser(name,STORAGE_KEY_AUTO_FOLLOW_POSTS,next.autoFollowPosts);
if(hasIncomingBlurChoice)writeSyncedSettingForUser(name,STORAGE_KEY_INTERFACE_BLUR,next.cardBlur);
writeSyncedSettingForUser(name,STORAGE_KEY_RECENTLY_VISITED_VISIBLE,next.recentlyVisitedVisible);
if(name ===(localStorage.getItem('psn_username')|| ''))saveState(STORAGE_KEY_RECENTLY_VISITED_VISIBLE,next.recentlyVisitedVisible);
writeSyncedSettingForUser(name,STORAGE_KEY_COLLECTION_MEMORY_OPTIMIZATION,next.collectionMemoryOptimization);
if(name ===(localStorage.getItem('psn_username')|| ''))saveState(STORAGE_KEY_COLLECTION_MEMORY_OPTIMIZATION,next.collectionMemoryOptimization);
writeSyncedSettingForUser(name,STORAGE_KEY_CHAT_AUTO_TRANSLATE,next.chatAutoTranslate);
writeSyncedSettingForUser(name,STORAGE_KEY_DIRECT_CHAT_AUTO_TRANSLATE,next.directChatAutoTranslate);
writeSyncedSettingForUser(name,STORAGE_KEY_INTERFACE_AUTO_TRANSLATE,next.interfaceAutoTranslate);
if(name ===(localStorage.getItem('psn_username')|| '')){
saveState(STORAGE_KEY_INTERFACE_AUTO_TRANSLATE,next.interfaceAutoTranslate);
safeLocalStorageSet(STORAGE_KEY_INTERFACE_AUTO_TRANSLATE_LAST,next.interfaceAutoTranslate);
}
writeSyncedSettingForUser(name,STORAGE_KEY_COMPANION_PLUGIN,next.companionPlugin);
writeSyncedSettingForUser(name,STORAGE_KEY_FPS_COUNTER,next.fpsCounterPlugin);
writeSyncedSettingForUser(name,STORAGE_KEY_FPS_COUNTER_DEFAULT_OFF_MIGRATION,"1");
writeSyncedSettingForUser(name,STORAGE_KEY_AUTO_LIBRARY_SCAN,next.automaticLibraryScan);
writeSyncedSettingForUser(name,STORAGE_KEY_CONSOLE_FAN_MODE,next.consoleFanMode);
writeSyncedSettingForUser(name,STORAGE_KEY_CONSOLE_FAN_SPEED,next.consoleFanSpeed);
writeSyncedSettingForUser(name,STORAGE_KEY_CONSOLE_FAN_TARGET,next.consoleFanTarget);
writeSyncedSettingForUser(name,STORAGE_KEY_PERFORMANCE_MODE,next.performanceMode);
writeSyncedSettingForUser(name,STORAGE_KEY_PERFORMANCE_RSX,next.performanceRsx);
writeSyncedSettingForUser(name,STORAGE_KEY_PERFORMANCE_VRAM,next.performanceVram);
writeSyncedSettingForUser(name,STORAGE_KEY_PROFILE_COUNTRY,next.countryCode);
if(name ===(localStorage.getItem('psn_username')|| ''))saveState(STORAGE_KEY_PROFILE_COUNTRY,next.countryCode);
writeSavedPs3ConsolesForUser(name,next.savedPs3Consoles);
writeActivePs3ConsoleIdForUser(name,next.activePs3ConsoleId);
safeLocalStorageSet(`${name}_ps3_ip`,next.ps3Ip);
if(name ===(localStorage.getItem('psn_username')|| ''))safeLocalStorageSet('ps3_ip',next.ps3Ip);
markSettingsStage('persistent settings');
if(typeof STORAGE_KEY_PROFILE_CARD_STYLE !== 'undefined' &&(incomingSettings.profileCardStyle || incomingSettings.profileCardEffect || incomingSettings.profileCardTheme)){
const incomingProfileCardStyle =(typeof normalizeProfileCardStyle === 'function')? normalizeProfileCardStyle(incomingSettings.profileCardStyle || incomingSettings.profileCardEffect || incomingSettings.profileCardTheme || 'default'):(incomingSettings.profileCardStyle || incomingSettings.profileCardEffect || incomingSettings.profileCardTheme || 'default');
const incomingProfileCardStyleUpdatedAt = Number(incomingSettings.profileCardStyleUpdatedAt || incomingSettings.profileCardEffectUpdatedAt || incomingSettings.profileCardThemeUpdatedAt || options.userData?.profileCardStyleUpdatedAt || options.payload?.profileCardStyleUpdatedAt || options.incomingProfileUpdatedAt || 0);
const previousProfileCardStyle = typeof readProfileCardStyleLocalValue === 'function' ? readProfileCardStyleLocalValue(name,'default'):'';
const profileCardStyleChanged = previousProfileCardStyle !== incomingProfileCardStyle;
if(typeof writeProfileCardStyleForUser === 'function')writeProfileCardStyleForUser(name,incomingProfileCardStyle,incomingProfileCardStyleUpdatedAt);
else writeSyncedSettingForUser(name,STORAGE_KEY_PROFILE_CARD_STYLE,incomingProfileCardStyle);
if(incomingProfileCardStyleUpdatedAt && typeof setProfileCardStyleUpdatedAtForUser === 'function')setProfileCardStyleUpdatedAtForUser(name,incomingProfileCardStyleUpdatedAt);
if(name === localStorage.getItem('psn_username')){
saveState(STORAGE_KEY_PROFILE_CARD_STYLE,incomingProfileCardStyle);
if(incomingProfileCardStyleUpdatedAt)safeLocalStorageSet(STORAGE_KEY_PROFILE_CARD_STYLE_UPDATED_AT,String(incomingProfileCardStyleUpdatedAt));
}
if(profileCardStyleChanged && typeof refreshOpenProfileCardStyleForUser === 'function')refreshOpenProfileCardStyleForUser(name);
}
markSettingsStage('profile style');
const audioToggle = document.getElementById('audio-toggle');
const uxToggle = document.getElementById('ux-sounds-toggle');
const hapticToggle = document.getElementById('haptic-feedback-toggle');
const chatToggle = document.getElementById('chat-sound-toggle');
const directChatSoundToggle = document.getElementById('direct-chat-sound-toggle');
const autoFollowPostsToggle = document.getElementById('auto-follow-posts-toggle');
const recentlyVisitedVisibilityToggle = document.getElementById('recently-visited-visibility-toggle');
const collectionMemoryOptimizationToggle = document.getElementById('collection-memory-optimization-toggle');
const chatAutoTranslateToggle = document.getElementById('chat-auto-translate-toggle');
const directChatAutoTranslateToggle = document.getElementById('direct-chat-auto-translate-toggle');
const interfaceAutoTranslateToggle = document.getElementById('interface-auto-translate-toggle');
const companionToggle = document.getElementById('companion-plugin-toggle');
const fpsCounterToggle = document.getElementById('fps-counter-toggle');
const automaticLibraryScanToggle = document.getElementById('automatic-library-scan-toggle');
const ipInput = document.getElementById('ps3-ip');
if(audioToggle)audioToggle.checked = next.audio !== "0";
if(uxToggle)uxToggle.checked = next.ux !== "0";
psnSoundEffectsVolume.reload();
if(hapticToggle)hapticToggle.checked = next.hapticFeedback !== "0";
if(chatToggle)chatToggle.checked = next.chatSound !== "0";
if(directChatSoundToggle)directChatSoundToggle.checked = next.directChatSound !== "0";
if(autoFollowPostsToggle)autoFollowPostsToggle.checked = next.autoFollowPosts !== "0";
if(typeof applyCardBlurSetting === 'function')applyCardBlurSetting();
if(recentlyVisitedVisibilityToggle)recentlyVisitedVisibilityToggle.checked = next.recentlyVisitedVisible !== "0";
if(typeof applyRecentlyVisitedVisibilitySetting === 'function')applyRecentlyVisitedVisibilitySetting();
if(collectionMemoryOptimizationToggle)collectionMemoryOptimizationToggle.checked = next.collectionMemoryOptimization !== "0";
if(typeof applyCollectionMemoryOptimizationSetting === 'function')applyCollectionMemoryOptimizationSetting();
if(chatAutoTranslateToggle)chatAutoTranslateToggle.checked = next.chatAutoTranslate === "1";
if(directChatAutoTranslateToggle)directChatAutoTranslateToggle.checked = next.directChatAutoTranslate === "1";
if(interfaceAutoTranslateToggle)interfaceAutoTranslateToggle.checked = next.interfaceAutoTranslate === "1";
if(companionToggle)companionToggle.checked = next.companionPlugin !== "0";
if(fpsCounterToggle)fpsCounterToggle.checked = next.fpsCounterPlugin === "1";
if(automaticLibraryScanToggle)automaticLibraryScanToggle.checked = next.automaticLibraryScan !== "0";
if(next.automaticLibraryScan === "0" && typeof cancelScheduledAutomaticPs3Scan === 'function')cancelScheduledAutomaticPs3Scan();
if(typeof updateAutomaticLibraryScanStatus === 'function')updateAutomaticLibraryScanStatus();
if(ipInput)ipInput.value = next.ps3Ip;
if(name ===(localStorage.getItem('psn_username')|| '')&& typeof window.updatePs3ConsoleHeaderUi === 'function')window.updatePs3ConsoleHeaderUi();
markSettingsStage('controls and preferences');
// A volume-only realtime update must not restart or interrupt an active crossfade.
if(options.source==='settings_realtime_sync' && next.audio===previous.audio){
psnBackgroundMusicVolume.reload();
}else{
applySyncedBackgroundMusic(next.audio !== "0");
window.psnGameTheme?.settingsChanged();
}
markSettingsStage('music and theme runtime');
if(typeof updateChatAutoTranslateUi === 'function')updateChatAutoTranslateUi();
if(typeof updateInterfaceAutoTranslateUi === 'function' && window.isProfileLoaded === true && name ===(localStorage.getItem('psn_username')|| ''))updateInterfaceAutoTranslateUi({silent:true});
markSettingsStage('translation runtime');
if(typeof updateHapticFeedbackUi === 'function')updateHapticFeedbackUi();
if(typeof updateCompanionPluginStatus === 'function')updateCompanionPluginStatus();
if(typeof updateFpsCounterStatus === 'function')updateFpsCounterStatus();
markSettingsStage('device and plugin status');
applySyncedConsoleSettingsUi(next);
if(typeof updateConsoleDashboardUI === 'function')updateConsoleDashboardUI();
if(next.ps3Ip === ""){
try{
if(typeof _lastConnectionState !== 'undefined')_lastConnectionState = false;
if(typeof stopConnectionMonitorRuntime === 'function')stopConnectionMonitorRuntime();
const globalIcon = document.getElementById('global-status-icon');
if(globalIcon){
globalIcon.className = "fas fa-circle status-dot-base status-dot-disconnected";
globalIcon.style.color = "#ff4444";
}
const btnConnect = document.getElementById('btn-connect-ps3');
const btnShutdown = document.getElementById('btn-shutdown-ps3');
if(btnConnect)btnConnect.style.display = 'flex';
if(btnShutdown)btnShutdown.style.display = 'none';
}catch(err){}
}
markSettingsStage('runtime and console UI');
if(incomingThemeIsFresh){
safeLocalStorageSet(`${name}_psn_theme_color`,incomingThemeColorForNoop);
if(incomingThemeColorUpdatedAt && typeof setProfileThemeColorUpdatedAtForUser === 'function')setProfileThemeColorUpdatedAtForUser(name,incomingThemeColorUpdatedAt);
if(name === localStorage.getItem('psn_username')){
rememberCommittedThemeColor(incomingThemeColorForNoop);
const themeModal = document.getElementById('modal-sys-theme');
if(themeModal?.classList.contains('show')&& themeModal.dataset.themeConfirmed === 'false'){
const hasLocalPreview = themeModal.dataset.themePending !== themeModal.dataset.themeOriginal;
themeModal.dataset.themeOriginal = incomingThemeColorForNoop;
if(!hasLocalPreview){
const selected = getSelectableThemeColor(incomingThemeColorForNoop);
themeModal.dataset.themePending = selected;
themeModal.querySelectorAll('.theme-btn').forEach(btn => btn.classList.toggle('active',btn.dataset.color === selected));
if(!isLoginThemeWaitingForReveal())applyThemeColorPreview(selected);
}
}else if(!isLoginThemeWaitingForReveal())applyThemeColorPreview(incomingThemeColorForNoop);
}
}
runSyncedPluginActions(previous,next,options);
markSettingsStage('theme and plugins');
if(settingsTrace && performance.now()-settingsStarted>=25)console.log('[PSN PERF] Auth settings stages: '+settingsTrace.join(' | '));
return next;
};
function parseLocalJsonForAuth(rawValue,fallback){
if(rawValue === undefined || rawValue === null || rawValue === "")return fallback;
try{
const parsed = JSON.parse(rawValue);
return parsed === null || parsed === undefined ? fallback:parsed;
}catch(err){
return fallback;
}
}
function getDownloadHistoryClearPendingAt(username = localStorage.getItem('psn_username')){
if(!username || username === "null")return 0;
const activeUser = localStorage.getItem('psn_username');
const direct = Number(localStorage.getItem(`${username}_${STORAGE_KEY_DOWNLOAD_CLEAR_PENDING}`)|| 0);
const active = activeUser === username ? Number(localStorage.getItem(STORAGE_KEY_DOWNLOAD_CLEAR_PENDING)|| 0):0;
return Math.max(direct,active)|| 0;
}
function markDownloadHistoryClearPending(){
const stamp = String(Date.now());
saveState(STORAGE_KEY_DOWNLOAD_CLEAR_PENDING,stamp);
return stamp;
}
function clearDownloadHistoryPendingFlag(username = localStorage.getItem('psn_username')){
if(username && username !== "null")localStorage.removeItem(`${username}_${STORAGE_KEY_DOWNLOAD_CLEAR_PENDING}`);
const activeUser = localStorage.getItem('psn_username');
if(!username || activeUser === username)localStorage.removeItem(STORAGE_KEY_DOWNLOAD_CLEAR_PENDING);
}
function normalizeDownloadHistoryText(value){
return String(value || '').trim().toLowerCase();
}
function normalizeDownloadHistoryName(value){
return normalizeDownloadHistoryText(value)
.replace(/&amp;/g,'&')
.replace(/[^a-z0-9]+/g,'');
}
const DOWNLOAD_HISTORY_CATEGORY_ALIASES ={
game:'games',app:'apps',demo:'demos',dlc:'dlcs',update:'updates',guide:'guides',guides:'guides',soundtrack:'soundtracks',soundtracks:'soundtracks',video:'videos',videos:'videos',movie:'videos',movies:'videos',
avatar:'avatars',theme:'themes',homebrew:'homebrew_games',port:'ports',
prototype:'prototypes',emulator:'emulators',launcher:'launchers',tool:'tools',
dev_tool:'dev_tools',manager:'backup_manager'
};
function normalizeDownloadHistoryCategory(value){
const raw = normalizeDownloadHistoryText(value || 'games').replace(/[\s-]+/g,'_');
return DOWNLOAD_HISTORY_CATEGORY_ALIASES[raw]|| raw || 'games';
}
const PSN_SOUNDTRACK_TITLE_SIGNAL_REGEX = /(?:\bsound\s*track\b|\bsountrack\b|\bost\b|\bbanda\s+sonora\b|\bcolonna\s+sonora\b|\btrilha\s+sonora\b|\boriginal\s+score\b|\bpiano\s+remixes?\b|\bmusical\s+montage\b)/i;
function isPsnSoundtrackTitle(value){
return PSN_SOUNDTRACK_TITLE_SIGNAL_REGEX.test(String(value || ''));
}
const PSN_VIDEO_NAME_SIGNAL_REGEX = /(?:\btrailer\b|\bteaser\b|\bfeaturettes?\b|\bmaking\s+(?:of|the)\b|\bbehind\s+the\s+scenes\b|\bgame\s+directors?\s+live\b|\bunearthing\s+the\s+legend\b|\bdigest\s+movie\b|\bshort\s+film\b)/i;
const PSN_VIDEO_CONTENT_ID_SIGNAL_REGEX = /(?:VIDEO|MOVIES?|TRAILER|FEATURETTE|MAKINGOF|BEHINDTHESCENES|BTS)/i;
const PSN_VIDEO_CONTENT_ID_EXCLUSION_REGEX = /(?:MOVIEGAME|LEGOMOVIE|GVIDEOPOKE)/i;
const PSN_VIDEO_NAME_EXCLUSION_REGEX = /(?:\b(?:the\s+)?(?:official\s+)?video\s*game\b|\bvideogame\b|\bvideo\s+poker\b|\b(?:amazon\s+)?(?:instant|prime|unlimited)\s+video\b|\bvideo\s+editor(?:\s+and\s+uploader)?\b|\bmovie\s+service\b)/i;
const PSN_VIDEO_TEST_VERSION_REGEX = /(?:\b(?:demo|trial|beta|bèta|network\s+test|test\s*ver(?:sion)?|testver|testversie)\b|体験版|체험판|демо(?:нстрационная)?(?:\s*[-–—]?\s*версия)?|пробная\s+версия|vers[aã]o\s+demo|versi[oó]n\s+demo|version\s+d[ée]mo|\bd[ée]mo(?:\s+de)?\b|demoversion)/i;
function isPsnVideoItem(value,contentId = '',titleId = ''){
const text = String(value || '');
const cleanContentId = String(contentId || '').toUpperCase();
if(!text && !cleanContentId)return false;
const nameSignal = PSN_VIDEO_NAME_SIGNAL_REGEX.test(text);
if(!nameSignal && !PSN_VIDEO_CONTENT_ID_SIGNAL_REGEX.test(cleanContentId))return false;
const cleanTitleId = String(titleId || '').trim().toUpperCase();
if(!nameSignal && /^[BS][CL][A-Z]{2}\d{5}$/.test(cleanTitleId))return false;
if(isPsnSoundtrackTitle(text))return false;
if(PSN_VIDEO_TEST_VERSION_REGEX.test(text))return false;
if(PSN_VIDEO_NAME_EXCLUSION_REGEX.test(text))return false;
if(PSN_VIDEO_CONTENT_ID_EXCLUSION_REGEX.test(cleanContentId))return false;
if(cleanTitleId && typeof DICT_APPS_FILTER !== 'undefined' && DICT_APPS_FILTER[cleanTitleId]=== 1)return false;
return true;
}
function getDownloadHistoryCategoryText(item){
return `${item.cleanName || ''} ${item.name || ''} ${item.title || ''} ${item.rawName || ''}`;
}
function isGuideDownloadHistoryItem(item ={},text = getDownloadHistoryCategoryText(item).toLowerCase()){
return /\b(?:guidebook|guide|play\s*view)\b/i.test(text);
}
function isSoundtrackDownloadHistoryItem(item ={},text = getDownloadHistoryCategoryText(item).toLowerCase()){
return isPsnSoundtrackTitle(text);
}
function isVideoDownloadHistoryItem(item ={},text = getDownloadHistoryCategoryText(item)){
return isPsnVideoItem(text,item.contentId || item.contentID || '',item.id || item.titleId || item.titleID || '');
}
function isDemoDownloadHistoryItem(item ={},text = getDownloadHistoryCategoryText(item).toLowerCase()){
return /(?:\b(?:demo|trial|beta|bèta|network\s+test|test\s*ver(?:sion)?|testver|testversie)\b|体験版|체험판|демо(?:нстрационная)?(?:\s*[-–—]?\s*версия)?|пробная\s+версия|vers[aã]o\s+demo|versi[oó]n\s+demo|version\s+d[ée]mo|\bd[ée]mo(?:\s+de)?\b|demoversion)/i.test(text);
}
function resolveDownloadHistoryCategory(item ={}){
const category = normalizeDownloadHistoryCategory(item.category || item.rawCategory || 'games');
if(category === 'games' || category === 'apps'){
const text = getDownloadHistoryCategoryText(item);
const lower = text.toLowerCase();
if(isGuideDownloadHistoryItem(item,lower))return 'guides';
if(isSoundtrackDownloadHistoryItem(item,lower))return 'soundtracks';
if(isVideoDownloadHistoryItem(item,text))return 'videos';
if(isDemoDownloadHistoryItem(item,lower))return 'demos';
}
return category;
}
function getDownloadHistoryItemCount(item){
const count = Number(item && item.downloadCount);
return Number.isFinite(count)&& count > 0 ? Math.floor(count):1;
}
function isSameDownloadHistoryItem(first,second){
if(!first || !second)return false;
return sameDownloadHistoryIdentity(getCachedDownloadHistoryIdentity(first),getCachedDownloadHistoryIdentity(second));
}
window.isSameDownloadHistoryItem = isSameDownloadHistoryItem;
function getDownloadHistoryIdentity(item,category = resolveDownloadHistoryCategory(item)){
return{
category,
titleId:normalizeDownloadHistoryText(item.titleId || item.id).toUpperCase(),
contentId:normalizeDownloadHistoryText(item.contentId || item.contentID).toUpperCase(),
name:normalizeDownloadHistoryName(item.cleanName || item.name || item.title || item.rawName)
};
}
const downloadHistoryIdentityFields =['category','rawCategory','cleanName','name','title','rawName','contentId','contentID','id','titleId','titleID'];
const downloadHistoryIdentityCache = new WeakMap();
function getCachedDownloadHistoryIdentity(item,cacheKey = item){
const cacheable = cacheKey && typeof cacheKey === 'object';
if(cacheable){
const cached = downloadHistoryIdentityCache.get(cacheKey);
if(cached && downloadHistoryIdentityFields.every((key,index)=> Object.is(item[key],cached.fields[index])))return cached.identity;
}
const identity = getDownloadHistoryIdentity(item);
if(cacheable){
const fields = downloadHistoryIdentityFields.map(key => item[key]);
if(fields.every(value => value == null || typeof value === 'string' || typeof value === 'number' || typeof value === 'boolean'))downloadHistoryIdentityCache.set(cacheKey,{fields,identity});
else downloadHistoryIdentityCache.delete(cacheKey);
}
return identity;
}
function sameDownloadHistoryIdentity(first,second){
if(first.category !== second.category)return false;
if(first.titleId && second.titleId && first.titleId !== second.titleId)return false;
if(first.contentId && second.contentId)return first.contentId === second.contentId;
if(first.titleId && second.titleId){
if(first.name && second.name)return first.name === second.name;
return !first.contentId && !second.contentId;
}
if(first.contentId || second.contentId)return false;
return !!(first.name && second.name && first.name === second.name);
}
function normalizeDownloadHistoryRecords(history){
const source = Array.isArray(history)? history:[];
const grouped =[];
const identities =[];
let titleIndex = null;
const contentIndex = new Map();
let nameIndex = null;
const titleNameWithoutContentIndex = new Map();
let changed = !Array.isArray(history);
const addIndex =(map,key,groupIndex)=>{
if(!key)return;
const indexes = map.get(key);
if(indexes === undefined)map.set(key,groupIndex);
else if(typeof indexes === 'number'){
if(indexes !== groupIndex)map.set(key,new Set([indexes,groupIndex]));
}else indexes.add(groupIndex);
};
const indexGroup =(groupIndex,identity = getDownloadHistoryIdentity(grouped[groupIndex]))=>{
identities[groupIndex]= identity;
const{category,titleId,contentId,name}= identity;
if(titleIndex && titleId)addIndex(titleIndex,`${category}|${titleId}`,groupIndex);
if(contentId)addIndex(contentIndex,`${category}|${contentId}`,groupIndex);
if(nameIndex && name)addIndex(nameIndex,`${category}|${name}`,groupIndex);
if(!contentId && titleId && name)addIndex(titleNameWithoutContentIndex,`${category}|${titleId}|${name}`,groupIndex);
};
const ensureLegacyIndexes =()=>{
if(titleIndex)return;
titleIndex = new Map();
nameIndex = new Map();
for(let i = 0;i < identities.length;i++){
const{category,titleId,name}= identities[i];
if(titleId)addIndex(titleIndex,`${category}|${titleId}`,i);
if(name)addIndex(nameIndex,`${category}|${name}`,i);
}
};
const findExistingIndex = identity =>{
const{category,titleId,contentId,name}= identity;
let first = -1;
const consider = indexes =>{
if(indexes === undefined || first === 0)return;
if(typeof indexes === 'number'){
if((first < 0 || indexes < first)&& sameDownloadHistoryIdentity(identities[indexes],identity))first = indexes;
return;
}
for(const index of indexes){
if((first < 0 || index < first)&& sameDownloadHistoryIdentity(identities[index],identity))first = index;
}
};
if(contentId){
consider(contentIndex.get(`${category}|${contentId}`));
if(titleId && name)consider(titleNameWithoutContentIndex.get(`${category}|${titleId}|${name}`));
}else if(titleId || name){
ensureLegacyIndexes();
if(titleId)consider(titleIndex.get(`${category}|${titleId}`));
if(name)consider(nameIndex.get(`${category}|${name}`));
}
return first;
};
source.forEach(rawItem =>{
if(!rawItem || typeof rawItem !== 'object' || Array.isArray(rawItem)){
return;
}
const item ={...rawItem};
const legacyRemoteSuffixRegex = /\s*\((?:sent\s+to\s+)?ps3™?\)\s*$/i;
const originalItemName = String(item.name || '');
const originalCleanName = String(item.cleanName || '');
const legacyRemoteEntry = legacyRemoteSuffixRegex.test(originalItemName)|| legacyRemoteSuffixRegex.test(originalCleanName);
const normalizedItemName = originalItemName.replace(legacyRemoteSuffixRegex,'').trim();
const normalizedCleanName = originalCleanName.replace(legacyRemoteSuffixRegex,'').trim();
if(normalizedItemName !== originalItemName){
item.name = normalizedItemName;
changed = true;
}
if(normalizedCleanName !== originalCleanName){
item.cleanName = normalizedCleanName;
changed = true;
}
const normalizedRemoteState = item.sentToPs3 === true || legacyRemoteEntry;
if(item.sentToPs3 !== normalizedRemoteState)changed = true;
item.sentToPs3 = normalizedRemoteState;
const rawItemCount = Number(item.downloadCount);
const itemCount = getDownloadHistoryItemCount(item);
if(Number.isFinite(rawItemCount)&& rawItemCount > 0 && rawItemCount !== itemCount)changed = true;
item.downloadCount = itemCount;
const cachedIdentity = getCachedDownloadHistoryIdentity(item,rawItem);
const normalizedCategory = cachedIdentity.category;
if(String(item.category || '')!== normalizedCategory)changed = true;
item.category = normalizedCategory;
const identity = typeof normalizedCategory === 'string' ? cachedIdentity:getDownloadHistoryIdentity(item);
const existingIndex = findExistingIndex(identity);
if(existingIndex < 0){
grouped.push(item);
indexGroup(grouped.length - 1,identity);
return;
}
changed = true;
const existing = grouped[existingIndex];
existing.downloadCount = getDownloadHistoryItemCount(existing)+ itemCount;
const previousLastAt = Number(existing.lastDownloadedAt)|| Number(existing.id)|| 0;
const incomingLastAt = Number(item.lastDownloadedAt)|| Number(item.id)|| 0;
if(incomingLastAt > previousLastAt && incomingLastAt > 946684800000){
existing.lastDownloadedAt = incomingLastAt;
if(item.date)existing.date = item.date;
}else if(!Number(existing.lastDownloadedAt)&& previousLastAt > 946684800000){
existing.lastDownloadedAt = previousLastAt;
}
let identityChanged = false;
['titleId','contentId','cleanName','name','cTag','console','region','rawCategory','cover'].forEach(key =>{
if(!existing[key]&& item[key]){
existing[key]= item[key];
if(key !== 'cTag' && key !== 'console' && key !== 'region' && key !== 'cover')identityChanged = true;
}
});
if(item.noBingCover === true)existing.noBingCover = true;
const existingSize = Number(existing.sizeBytes)|| 0;
const itemSize = Number(item.sizeBytes)|| 0;
if(itemSize > existingSize){
existing.sizeBytes = itemSize;
existing.sizeText = typeof formatSizeFromBytes === 'function' ? formatSizeFromBytes(itemSize):(item.sizeText || existing.sizeText);
}else if(!existing.sizeText && item.sizeText){
existing.sizeText = item.sizeText;
}
if(identityChanged)indexGroup(existingIndex);
});
if(grouped.length !== source.length)changed = true;
return{history:grouped,changed};
}
window.normalizeDownloadHistoryRecords = normalizeDownloadHistoryRecords;
function normalizeAndStoreDownloadHistory(username,history,options ={}){
const result = normalizeDownloadHistoryRecords(history);
const activeUser = localStorage.getItem('psn_username');
if(activeUser === username)window.downloadHistory = result.history;
const scoped = username && username !== 'null';
const active = activeUser === username && typeof saveState === 'function';
if(scoped || active){
const serialized = JSON.stringify(result.history);
const stored = scoped ? safeLocalStorageSet(`${username}_${COOKIE_NAME_HISTORY}`,serialized):false;
if(active &&(!scoped || stored === false))saveState(COOKIE_NAME_HISTORY,serialized);
}
if(result.changed && options.markChanged === true && activeUser === username){
const stamp = Date.now();
if(typeof markProfileListChanged === 'function')markProfileListChanged('downloads',stamp);
if(options.broadcast === true && typeof window.broadcastProfileUpdate === 'function'){
clearTimeout(window.__downloadHistoryMigrationBroadcastTimer);
window.__downloadHistoryMigrationBroadcastTimer = setTimeout(()=> window.broadcastProfileUpdate(),350);
}
}
return result;
}
window.normalizeAndStoreDownloadHistory = normalizeAndStoreDownloadHistory;
function getLocalDownloadHistoryForProfile(username){
const activeUser = localStorage.getItem('psn_username');
const rawHistory =(activeUser === username && Array.isArray(window.downloadHistory))
? window.downloadHistory
:parseLocalJsonForAuth(localStorage.getItem(`${username}_${COOKIE_NAME_HISTORY}`),[]);
return normalizeDownloadHistoryRecords(rawHistory).history;
}
function shouldRejectStaleIncomingDownloadHistory(username,userData ={},payload ={}){
if(!Array.isArray(userData.downloadsData))return false;
const clearAt = getDownloadHistoryClearPendingAt(username);
if(!clearAt || userData.downloadsData.length === 0)return false;
const incomingDownloadsUpdatedAt = normalizeProfileListTimestamp(userData.downloadsUpdatedAt || payload.downloadsUpdatedAt || 0);
const incomingDownloadsClearedAt = normalizeProfileListTimestamp(userData.downloadsClearedAt || payload.downloadsClearedAt || 0);
if(incomingDownloadsClearedAt && incomingDownloadsClearedAt >= clearAt)return false;
if(incomingDownloadsUpdatedAt && incomingDownloadsUpdatedAt > clearAt)return false;
return true;
}
function applyIncomingDownloadHistoryForProfile(username,userData ={},payload ={}){
if(!Array.isArray(userData.downloadsData))return false;
if(shouldRejectStaleIncomingDownloadHistory(username,userData,payload)){
const localDownloads = getLocalDownloadHistoryForProfile(username);
if(localStorage.getItem('psn_username')=== username)window.downloadHistory = localDownloads;
safeLocalStorageSet(`${username}_${COOKIE_NAME_HISTORY}`,JSON.stringify(localDownloads));
const pendingClearAt = getDownloadHistoryClearPendingAt(username);
if(pendingClearAt && typeof socketChat !== 'undefined' && socketChat && socketChat.connected && localStorage.getItem('psn_username')=== username){
socketChat.emit('update_profile',{downloads:0,downloadsData:[],downloadsClearedAt:pendingClearAt,downloadsUpdatedAt:pendingClearAt});
}
return true;
}
const incomingResult = normalizeAndStoreDownloadHistory(username,userData.downloadsData,{markChanged:true,broadcast:true});
const incomingDownloads = incomingResult.history;
const incomingDownloadsUpdatedAt = normalizeProfileListTimestamp(userData.downloadsUpdatedAt || payload.downloadsUpdatedAt || userData.profileUpdatedAt || payload.profileUpdatedAt || Date.now());
applyProfileListUpdatedAtFromServer(username,'downloads',incomingResult.changed ? Date.now():incomingDownloadsUpdatedAt);
const incomingDownloadsClearedAt = normalizeProfileListTimestamp(userData.downloadsClearedAt || payload.downloadsClearedAt || 0);
const pendingClearAt = getDownloadHistoryClearPendingAt(username);
if(pendingClearAt &&(incomingDownloads.length === 0 || incomingDownloadsUpdatedAt > pendingClearAt || incomingDownloadsClearedAt >= pendingClearAt))clearDownloadHistoryPendingFlag(username);
return true;
}
function syncRuntimePluginPreferencesToServer(){
if(typeof queueRealtimeSettingsUpdate === 'function')return queueRealtimeSettingsUpdate('runtime_preferences');
return typeof emitRealtimeSettingsUpdate === 'function' ? emitRealtimeSettingsUpdate('runtime_preferences'):false;
}
window.syncRuntimePluginPreferencesToServer = syncRuntimePluginPreferencesToServer;
const avatarPickerCache=new Map();
let avatarPickerRequest=0,avatarPickerShownIndex=0,avatarPickerMotion=null;
function getPickerAvatar(i){
const url=AVAILABLE_AVATARS[i];
let cached=avatarPickerCache.get(url);
if(cached)return cached;
const image=new Image();
cached={image,ready:false,promise:null};
cached.promise=new Promise(resolve=>{
avatarPickerCache.set(url,cached);
image.decoding='async';
let settled=false;
const loaded=()=>{
if(settled)return;
settled=true;image.onload=image.onerror=null;
const finish=()=>{cached.ready=true;resolve(true);};
if(typeof image.decode==='function'){
try{image.decode().then(finish,finish);return;}catch(_){}
}
finish();
};
image.onload=loaded;
image.onerror=()=>{
if(settled)return;
settled=true;image.onload=image.onerror=null;
avatarPickerCache.delete(url);resolve(false);
};
image.src=url;
if(image.complete&&image.naturalWidth)loaded();
});
return cached;
}
function warmPickerNeighbors(index){
const size=AVAILABLE_AVATARS.length;
for(const step of [1,-1,2,-2])getPickerAvatar((index+step+size)%size);
}
function renderAvatarPicker(direction='init'){
const preview=document.getElementById('main-avatar-preview'),indicator=document.getElementById('avatar-indicator');
if(!preview||!indicator)return;
const index=currentAvatarIndex,token=++avatarPickerRequest,entry=getPickerAvatar(index);
const commit=()=>{
if(token!==avatarPickerRequest)return;
avatarPickerShownIndex=index;
selectedAvatarUrl=AVAILABLE_AVATARS[index];
if(preview.getAttribute('src')!==selectedAvatarUrl)preview.src=selectedAvatarUrl;
const count=(index+1)+' / '+AVAILABLE_AVATARS.length;
if(indicator.textContent!==count)indicator.textContent=count;
avatarPickerMotion?.cancel();
if(direction!=='init'&&typeof preview.animate==='function'&&!matchMedia('(prefers-reduced-motion: reduce)').matches){
const x=direction==='next'?24:-24;
avatarPickerMotion=preview.animate([{transform:'translateX('+x+'px) scale(.90)',opacity:.45},{transform:'translateX(0) scale(1)',opacity:1}],{duration:320,easing:'cubic-bezier(.25,.65,.25,1)'});
}
};
if(direction==='init'||entry.ready)commit();
else entry.promise.then(ok=>{if(ok)commit();else if(token===avatarPickerRequest){currentAvatarIndex=avatarPickerShownIndex;}});
warmPickerNeighbors(index);
}
function nextAvatar(){
if(typeof playUiArrow==='function')playUiArrow();
currentAvatarIndex=(currentAvatarIndex+1)%AVAILABLE_AVATARS.length;
renderAvatarPicker('next');
}
function prevAvatar(){
if(typeof playUiArrow==='function')playUiArrow();
currentAvatarIndex=(currentAvatarIndex+AVAILABLE_AVATARS.length-1)%AVAILABLE_AVATARS.length;
renderAvatarPicker('prev');
}
function initializeUserData(){
const activeUser = localStorage.getItem('psn_username');
if(!activeUser)return;
let initStarted=performance.now();
try{
if(window.__serverProfileHydratedUser !== activeUser){
window.userTrophies = JSON.parse(loadState('psn_user_trophies')|| "{}");
window.wishlist = JSON.parse(loadState(STORAGE_KEY_WISHLIST)|| "[]");
window.downloadHistory = JSON.parse(loadState(COOKIE_NAME_HISTORY)|| "[]");
normalizeAndStoreDownloadHistory(activeUser,window.downloadHistory,{markChanged:true,broadcast:true});
window.favoritesLibrary = JSON.parse(loadState(STORAGE_KEY_FAVS)|| "[]");
if(typeof window.bumpLibraryCollectionRevision === 'function')window.bumpLibraryCollectionRevision('favorites');
window.friendsList = JSON.parse(loadState(STORAGE_KEY_FRIENDS)|| "[]");
lastScannedGames = mergeLibraryLastPlayedLists(JSON.parse(loadState('psn_local_library')|| "[]"),[]);
window.lastScannedGames = lastScannedGames;
if(typeof window.bumpLibraryCollectionRevision === 'function')window.bumpLibraryCollectionRevision('library');
}
if(typeof writeCategoryDotPending === 'function'){
const dotSchemaKey = 'psn_category_dot_pending_schema';
if(loadState(dotSchemaKey)!== '2'){
writeCategoryDotPending('wishlist',[]);
writeCategoryDotPending('favorites',[]);
saveState('psn_wish_dot','false');
saveState('psn_fav_dot','false');
saveState(dotSchemaKey,'2');
}
}
const userImg = loadState('psn_avatar')|| AVAILABLE_AVATARS[0];
const sidebarAvatar = document.querySelector('.user-avatar');
if(sidebarAvatar){sidebarAvatar.style.backgroundImage = `url('${userImg}')`;window.PSNAvatarFrames.apply(sidebarAvatar,window.PSNAvatarFrames.selected(activeUser));}
const dotMap ={
'psn_dl_dot':'dl-dot',
'psn_wish_dot':'wish-dot',
'psn_trophy_dot':'trophy-dot',
'psn_fav_dot':'fav-dot',
'psn_play_together_dot':'play-together-dot',
'psn_chat_dot':'chat-dot',
'psn_friend_activity_dot':'activity-dot',
'psn_notifications_dot':'notifications-dot',
};
Object.keys(dotMap).forEach(key =>{
const dotEl = document.getElementById(dotMap[key]);
if(dotEl){
let shouldShow = loadState(key)=== 'true';
if(key === 'psn_trophy_dot' && shouldShow){
const lastColor = loadState('psn_last_trophy_color');
if(lastColor){
dotEl.style.background = lastColor;
}else{
saveState('psn_trophy_dot','false');
shouldShow = false;
}
}
dotEl.style.display = shouldShow ? 'block':'none';
}
});
if(typeof window.refreshCategoryDot === 'function'){
if(typeof window.refreshWishlistSummaryUI !== 'function')window.refreshCategoryDot('wishlist');
if(typeof window.refreshFavoritesSummaryUI !== 'function')window.refreshCategoryDot('favorites');
}
if(typeof window.refreshPlayTogetherNewDot === 'function')window.refreshPlayTogetherNewDot();
}catch(e){console.error("Erro no Sync:",e);}
window.psnReportSlowLayoutTask('User init: data and indicators',initStarted);
initStarted=performance.now();
if(typeof psnMarkTrophyViewsDirty === 'function')psnMarkTrophyViewsDirty();
if(typeof window.refreshTrophiesWithMotion === 'function' && typeof psnIsViewVisible === 'function' && psnIsViewVisible('view-trophies'))window.refreshTrophiesWithMotion({revealNew:false});
if(typeof window.refreshWishlistSummaryUI === 'function')window.refreshWishlistSummaryUI();
if(typeof window.refreshDownloadSummaryUI === 'function')window.refreshDownloadSummaryUI({visibleOnly:true});
if(typeof window.refreshFavoritesSummaryUI === 'function')window.refreshFavoritesSummaryUI();
if(window.updateWishlistUI && isPsnDomSectionVisible('view-wishlist'))window.updateWishlistUI();
if(window.updateDownloadUI && isPsnDomSectionVisible('view-downloads'))window.updateDownloadUI();
if(window.updateFavoritesLibraryUI && isPsnDomSectionVisible('view-library')&& isPsnDomSectionVisible('subview-favs'))window.updateFavoritesLibraryUI();
if(window.renderFriendsList)window.renderFriendsList();
window.psnReportSlowLayoutTask('User init: summaries and visible lists',initStarted);
initStarted=performance.now();
initSettings();
window.psnReportSlowLayoutTask('User init: settings',initStarted);
}
let isEditMode = false;
const psnUserEditAnimations = new Set();
let psnUserEditGhost = null;
function clearPsnUserEditAnimations(){
for(const animation of psnUserEditAnimations)animation.cancel();
psnUserEditAnimations.clear();
psnUserEditGhost?.remove();
psnUserEditGhost = null;
}
function clearPsnUserEditHeight(grid){
if(!grid)return;
grid.style.removeProperty('min-height');
grid.classList.remove('psn-edit-height-locked');
}
function cancelPsnUserEditMotion(){
clearPsnUserEditAnimations();
clearPsnUserEditHeight(document.getElementById('ps5-user-grid'));
}
window.addEventListener('resize',()=>{
// A viewport change invalidates the saved login grid height.
if(isEditMode)clearPsnUserEditHeight(document.getElementById('ps5-user-grid'));
},{passive:true});
function playPsnUserEditAnimation(element,frames,options,onFinish){
if(!element?.isConnected || typeof element.animate !== 'function'){
onFinish?.();
return;
}
let animation;
try{animation = element.animate(frames,options);}
catch(err){onFinish?.();return;}
psnUserEditAnimations.add(animation);
animation.finished.then(()=>{
if(!psnUserEditAnimations.delete(animation))return;
onFinish?.();
},()=>{
psnUserEditAnimations.delete(animation);
});
}
function toggleEditMode(){
const screen = document.getElementById('user-select-screen');
const grid = document.getElementById('ps5-user-grid');
const btn = document.getElementById('manage-profiles-btn');
if(!grid)return;
const enteringEdit = !isEditMode;
const userCards = Array.from(grid.querySelectorAll('.user-profile-card:not(.new-user-card)'));
const newUserCard = grid.querySelector('.new-user-card');
const animate = !!(newUserCard&&userCards.length&&typeof newUserCard.animate==='function'&&!matchMedia('(prefers-reduced-motion: reduce)').matches);
// First geometry: capture current visual positions, including any in-flight
// transition. Do not cancel before sampling, so rapid toggles stay continuous.
const firstRects = animate?userCards.map(card=>card.getBoundingClientRect()):[];
const exitRect = animate&&enteringEdit?newUserCard.getBoundingClientRect():null;
const exitOpacity = exitRect?Number.parseFloat(getComputedStyle(newUserCard).opacity):0.78;
const gridHeight = enteringEdit&&newUserCard?grid.offsetHeight:0;
const scale = animate?(grid.getBoundingClientRect().width/grid.offsetWidth||1):1;
window.dispatchEvent(new Event('psn-login-edit-start'));
const ghost = exitRect?.width&&exitRect?.height?newUserCard.cloneNode(true):null;
clearPsnUserEditAnimations();
isEditMode = enteringEdit;
btn?.classList.toggle('active',enteringEdit);
if(enteringEdit){
if(typeof playUiClick==='function')playUiClick();
}else if(typeof playUiBack==='function')playUiBack();
screen?.classList.add('no-anim');
// Keep the full grid height during edit even if Add User was wrapping onto
// a second row. This pins the title, indicator and gear vertically.
if(enteringEdit&&gridHeight){
grid.style.minHeight=gridHeight+'px';
grid.classList.add('psn-edit-height-locked');
}else clearPsnUserEditHeight(grid);
grid.classList.toggle('edit-mode',enteringEdit);
if(newUserCard)newUserCard.style.display=enteringEdit?'none':'';
// Last geometry in the SAME task. There is no intervening paint or
// ResizeObserver callback; all FLIP animations are installed immediately.
const lastRects=animate?userCards.map(card=>card.getBoundingClientRect()):[];
if(ghost){
ghost.querySelector('#psn-hover-light-fx')?.remove();
ghost.classList.remove('psn-hover-light-control','psn-login-idle-focus');
ghost.removeAttribute('onclick');
ghost.removeAttribute('onmouseenter');
ghost.setAttribute('aria-hidden','true');
ghost.setAttribute('data-psn-transient-visual','1');
const properties={
position:'fixed',left:`${exitRect.left}px`,top:`${exitRect.top}px`,
width:`${exitRect.width}px`,height:`${exitRect.height}px`,
margin:'0',opacity:String(Number.isFinite(exitOpacity)?exitOpacity:0.78),
transform:'scale(1)','transform-origin':'center center',
animation:'none',transition:'none','pointer-events':'none','z-index':'13050'
};
for(const[key,value]of Object.entries(properties))ghost.style.setProperty(key,value,key==='opacity'||key==='transform'?'':'important');
(grid.closest('#ps5-boot-container')||document.body).appendChild(ghost);
psnUserEditGhost=ghost;
playPsnUserEditAnimation(ghost,[
{opacity:Number.isFinite(exitOpacity)?exitOpacity:0.78,transform:'scale(1)'},
{opacity:0,transform:'scale(.78)'}
],{duration:340,easing:'cubic-bezier(.22,1,.36,1)',fill:'forwards'},()=>{
ghost.remove();
if(psnUserEditGhost===ghost)psnUserEditGhost=null;
});
}
if(animate){
userCards.forEach((card,index)=>{
const dx=(firstRects[index].left-lastRects[index].left)/scale;
const dy=(firstRects[index].top-lastRects[index].top)/scale;
if(Math.abs(dx)<.01&&Math.abs(dy)<.01)return;
playPsnUserEditAnimation(card,[
{transform:`translate3d(${dx}px,${dy}px,0)`},{transform:'translate3d(0,0,0)'}
],{duration:380,easing:'cubic-bezier(.22,1,.36,1)',fill:'backwards'});
});
if(!enteringEdit)playPsnUserEditAnimation(newUserCard,[
{opacity:0,transform:'scale(.78)'},{opacity:.78,transform:'scale(1)'}
],{duration:380,easing:'cubic-bezier(.22,1,.36,1)',fill:'backwards'});
}
window.dispatchEvent(new Event('psn-login-edit-end'));
}
document.addEventListener('keydown',function(event){
if((event.key !== 'Escape' && event.keyCode !== 27)|| !isEditMode)return;
const screen = document.getElementById('user-select-screen');
if(!screen || screen.classList.contains('auth-hidden')|| screen.style.visibility === 'hidden')return;
const active = document.activeElement;
if(active &&(active.matches('input, textarea, select')|| active.isContentEditable))return;
if(document.querySelector('#name-input-overlay.is-visible, #login-input-overlay.is-visible, .sys-modal-overlay.show, .modal-overlay.show, .site-disclaimer-overlay.show, .site-disclaimer-overlay.closing'))return;
event.preventDefault();
event.stopImmediatePropagation();
toggleEditMode();
},true);
const PSN_LEGACY_USERNAME_TRIGGER = 'allow_space';
let psnLegacyUsernameUnlock = false;
let psnAddUserExistingLogin=false,psnAddUserAdminLogin=false;
let psnAddUserModeAnimations=[],psnAddUserModeGhost=null;
function cancelPsnAddUserModeAnimation(){
for(const animation of psnAddUserModeAnimations)animation.cancel();
psnAddUserModeAnimations=[];
if(psnAddUserModeGhost){psnAddUserModeGhost.remove();psnAddUserModeGhost=null;}
}
function syncPsnAddUserMode(){
cancelPsnAddUserModeAnimation();
const existing=psnAddUserExistingLogin||psnLegacyUsernameUnlock||psnAddUserAdminLogin;
const description=document.getElementById('add-user-auth-description'),mode=document.getElementById('add-user-auth-mode');
const group=document.getElementById('new-psn-email-group'),email=document.getElementById('new-psn-email'),btn=document.getElementById('btn-create-profile');
if(description)description.textContent=psnAddUserAdminLogin?'Sign in with an existing administrator account.':psnLegacyUsernameUnlock?'Sign in to your account.':existing?'Sign in to your account or':'Create a new account or';
if(mode){mode.hidden=psnAddUserAdminLogin||psnLegacyUsernameUnlock;mode.textContent=existing?'create a new account':'sign in to an existing account';}
if(group)group.hidden=existing;
const country=document.getElementById('new-psn-country-group'),forgot=document.getElementById('psn-existing-forgot');
if(existing)closeNewProfileCountryPicker();
if(country)country.hidden=existing;
if(forgot)forgot.hidden=!existing;
if(email){email.required=!existing;email.disabled=existing;if(existing)email.value='';}
if(btn)btn.textContent=psnAddUserAdminLogin?'Log In as Admin':existing?'Log In':'Confirm';
}
function togglePsnAddUserExistingLogin(){
if(psnAddUserAdminLogin||psnLegacyUsernameUnlock)return;
const form=document.getElementById('psn-create-account-form'),overlay=document.getElementById('name-input-overlay'),group=document.getElementById('new-psn-email-group');
const animate=!!(form&&overlay&&group&&form.animate&&form.getClientRects().length&&!window.matchMedia('(prefers-reduced-motion: reduce)').matches);
const children=animate?Array.from(form.children):[];
const before=new Map(children.filter(el=>!el.hidden).map(el=>[el,el.getBoundingClientRect()]));
const exiting=animate&&!group.hidden&&before.get(group);
const ghost=exiting?group.cloneNode(true):null;
psnAddUserExistingLogin=!psnAddUserExistingLogin;
syncPsnAddUserMode();
if(!animate)return;
// FLIP: commit the new form state immediately, then interpolate the visual positions.
const after=new Map(children.filter(el=>!el.hidden).map(el=>[el,el.getBoundingClientRect()]));
const bounds=overlay.getBoundingClientRect(),scale=bounds.width/overlay.offsetWidth||1;
const scrollLeft=ghost?overlay.scrollLeft:0,scrollTop=ghost?overlay.scrollTop:0;
const timing={duration:300,easing:'cubic-bezier(.22,.75,.25,1)'};
for(const [el,end] of after){
const start=before.get(el);
if(start){
const x=(start.left-end.left)/scale,y=(start.top-end.top)/scale;
const fade=el.id==='add-user-auth-subtitle'||el.classList.contains('ps5-btn-group');
if(Math.abs(x)>.5||Math.abs(y)>.5||fade)psnAddUserModeAnimations.push(el.animate([{transform:'translate('+x+'px,'+y+'px)',opacity:fade?.65:1},{transform:'translate(0,0)',opacity:1}],timing));
}else{
psnAddUserModeAnimations.push(el.animate([{opacity:0,transform:'translateY(-8px)'},{opacity:1,transform:'translateY(0)'}],timing));
}
}
if(ghost){
// Visual-only outgoing field, removed from the form and inaccessible to input/autofill.
ghost.removeAttribute('id');ghost.setAttribute('aria-hidden','true');ghost.setAttribute('inert','');
for(const el of ghost.querySelectorAll('[id],[for],[name]')){el.removeAttribute('id');el.removeAttribute('for');el.removeAttribute('name');}
for(const input of ghost.querySelectorAll('input')){input.value='';input.disabled=true;}
ghost.classList.add('psn-auth-email-ghost');
ghost.setAttribute('data-psn-transient-visual','1');
Object.assign(ghost.style,{left:((exiting.left-bounds.left)/scale+scrollLeft)+'px',top:((exiting.top-bounds.top)/scale+scrollTop)+'px',width:(exiting.width/scale)+'px'});
overlay.appendChild(ghost);psnAddUserModeGhost=ghost;
const animation=ghost.animate([{opacity:1,transform:'translateY(0)'},{opacity:0,transform:'translateY(-8px)'}],{duration:180,easing:'ease-out'});
psnAddUserModeAnimations.push(animation);
animation.onfinish=()=>{ghost.remove();if(psnAddUserModeGhost===ghost)psnAddUserModeGhost=null;};
}
}
function getPsnSignupEmailError(email, existing){
if(existing)return '';
if(!email)return 'Enter your recovery email.';
if(email.length>254||! /^[A-Za-z0-9.!#$%&'*+/=?^_`{|}~-]{1,64}@[A-Za-z0-9](?:[A-Za-z0-9.-]*[A-Za-z0-9])?\.[A-Za-z]{2,63}$/.test(email)||email.includes('..'))return 'Enter a valid recovery email.';
return '';
}
function getPsnOnlineIdDefaultMaxLength(){
return Math.max(16,PSN_LEGACY_USERNAME_TRIGGER.length);
}
function cleanPsnOnlineIdAllowedChars(value){
return String(value || '').replace(/[^A-Za-z0-9_-]/g,'');
}
function enablePsnLegacyUsernameMode(input){
psnLegacyUsernameUnlock = true;
syncPsnAddUserMode();
if(!input)input = document.getElementById('new-psn-id');
if(input){
input.value = '';
input.maxLength = 32;
input.removeAttribute('pattern');
input.placeholder = 'Legacy PSN™ ID enabled';
input.title = 'Legacy login enabled. Spaces are allowed only for existing old accounts.';
input.classList.remove('psn-id-invalid');
}
if(typeof playUiSuccess === 'function')playUiSuccess();
}
function resetPsnLegacyUsernameMode(input){
psnLegacyUsernameUnlock = false;
if(!input)input = document.getElementById('new-psn-id');
if(input){
input.maxLength = getPsnOnlineIdDefaultMaxLength();
input.setAttribute('pattern','[A-Za-z][A-Za-z0-9_-]{2,15}');
input.placeholder = 'Enter your PSN™ ID';
input.title = '3-16 characters. Start with a letter. Use letters, numbers, hyphens, and underscores only.';
input.classList.remove('psn-id-invalid');
}
}
function isPsnLegacyTriggerInProgress(value){
const clean = cleanPsnOnlineIdAllowedChars(value).toLowerCase();
return clean.length > 16 && PSN_LEGACY_USERNAME_TRIGGER.indexOf(clean)=== 0;
}
function sanitizePsnOnlineIdInput(value){
value = String(value || '');
if(psnLegacyUsernameUnlock){
return value.replace(/[<>]/g,'').slice(0,32);
}
const clean = cleanPsnOnlineIdAllowedChars(value);
const cleanLower = clean.toLowerCase();
if(cleanLower === PSN_LEGACY_USERNAME_TRIGGER){
enablePsnLegacyUsernameMode(document.getElementById('new-psn-id'));
return '';
}
if(clean.length > 16 && PSN_LEGACY_USERNAME_TRIGGER.indexOf(cleanLower)=== 0){
return clean.slice(0,PSN_LEGACY_USERNAME_TRIGGER.length);
}
return clean.slice(0,16);
}
function getPsnOnlineIdValidationError(name,password = ''){
name = String(name || '').trim();
password = String(password || '').trim();
if(!name)return 'Enter your PSN™ ID.';
if(!psnLegacyUsernameUnlock && isPsnLegacyTriggerInProgress(name))return '';
if(psnLegacyUsernameUnlock){
if(name.length < 3 || name.length > 32)return 'Legacy Online ID must be 3 to 32 characters.';
if(/[<>]/.test(name))return 'Invalid legacy Online ID.';
if(password && name.toLowerCase()=== password.toLowerCase())return 'Online ID cannot be the same as your password.';
return '';
}
if(name.length < 3 || name.length > 16)return 'Online ID must be 3 to 16 characters.';
if(!/^[A-Za-z]/.test(name))return 'Online ID must start with a letter.';
if(!/^[A-Za-z][A-Za-z0-9_-]{2,15}$/.test(name))return 'Use only letters, numbers, hyphens (-), and underscores (_). No spaces, accents, or symbols.';
if(password && name.toLowerCase()=== password.toLowerCase())return 'Online ID cannot be the same as your password.';
return '';
}
function setPsnOnlineIdInputState(input,message = ''){
if(!input)return;
const invalid=!!message;
if(input.classList.contains('psn-id-invalid')!==invalid)input.classList.toggle('psn-id-invalid',invalid);
const title=psnLegacyUsernameUnlock&&!message
?'Legacy login enabled. Spaces are allowed only for existing old accounts.'
:message||'3-16 characters. Start with a letter. Use letters, numbers, hyphens, and underscores only.';
if(input.title!==title)input.title=title;
}
function wirePsnOnlineIdInput(){
const input = document.getElementById('new-psn-id');
const passInput = document.getElementById('new-psn-pass');
if(!input || input.dataset.psnRulesReady)return;
const validateInput=event=>{
if(event?.isComposing)return;
const before=input.value;
const caret=input.selectionStart;
const clean=sanitizePsnOnlineIdInput(before);
if(input.value!==clean){
input.value=clean;
if(caret!==null){
const position=Math.min(clean.length,psnLegacyUsernameUnlock?before.slice(0,caret).replace(/[<>]/g,'').length:cleanPsnOnlineIdAllowedChars(before.slice(0,caret)).length);
try{input.setSelectionRange(position,position);}catch(e){}
}
}
const message=input.value?getPsnOnlineIdValidationError(input.value,passInput?.value||''):'';
setPsnOnlineIdInputState(input,message);
};
input.addEventListener('input',validateInput);
input.addEventListener('compositionend',validateInput);
input.addEventListener('blur',()=>{
const message = getPsnOnlineIdValidationError(input.value,passInput ? passInput.value:'');
setPsnOnlineIdInputState(input,input.value ? message:'');
});
if(passInput && !passInput.dataset.psnRulesReady){
passInput.addEventListener('input',()=>{
if(!input.value)return;
setPsnOnlineIdInputState(input,getPsnOnlineIdValidationError(input.value,passInput.value));
});
passInput.dataset.psnRulesReady = 'true';
}
input.dataset.psnRulesReady = 'true';
}
let userSelectReturnTimer = null;
let userSelectReturnFrame = 0;
let classicVersionSwitching = false;
let noPayStationDisclaimerOpening = false;
function resetNoPayStationDisclaimerButton(button,content,originalHtml){
if(!button){
noPayStationDisclaimerOpening = false;
return;
}
button.classList.add('is-switching');
setTimeout(()=>{
if(content && originalHtml)content.innerHTML = originalHtml;
button.classList.remove('is-nps-opening');
button.style.removeProperty('width');
requestAnimationFrame(()=> requestAnimationFrame(()=> button.classList.remove('is-switching')));
noPayStationDisclaimerOpening = false;
},180);
}
function openNoPayStationFromDisclaimer(event,button){
if(event)event.preventDefault();
if(!button || noPayStationDisclaimerOpening)return false;
noPayStationDisclaimerOpening = true;
const targetUrl = 'https://nopaystation.com/';
const content = button.querySelector('.site-disclaimer-btn-content');
const originalHtml = content ? content.innerHTML:'';
const width = button.getBoundingClientRect().width;
if(width)button.style.width = `${Math.ceil(width)}px`;
button.classList.add('is-nps-opening','is-switching');
if(typeof playUiClick === 'function')playUiClick();
setTimeout(()=>{
if(content)content.innerHTML = '<i class="fas fa-spinner fa-spin"></i><span>Opening...</span>';
requestAnimationFrame(()=> requestAnimationFrame(()=> button.classList.remove('is-switching')));
},200);
setTimeout(()=>{
let opened = null;
try{
opened = window.open(targetUrl,'_blank');
if(opened){
try{opened.opener = null;}catch(e){}
}
}catch(e){}
if(!opened){
window.location.href = targetUrl;
return;
}
setTimeout(()=> resetNoPayStationDisclaimerButton(button,content,originalHtml),420);
},1000);
return false;
}
function switchToClassicVersion(event,link){
if(event)event.preventDefault();
if(!link || classicVersionSwitching)return false;
classicVersionSwitching = true;
const targetUrl = link.href || 'https://ps3-pro.github.io/PSN-Content/files/website/classic.html';
const content = link.querySelector('.classic-switch-content');
const width = link.getBoundingClientRect().width;
if(width)link.style.width = `${Math.ceil(width)}px`;
link.classList.add('is-classic-switching','is-switching');
if(typeof playUiClick === 'function')playUiClick();
setTimeout(()=>{
if(content)content.innerHTML = '<i class="fas fa-spinner fa-spin"></i><span>Switching...</span>';
requestAnimationFrame(()=> requestAnimationFrame(()=> link.classList.remove('is-switching')));
},220);
setTimeout(()=>{window.location.href = targetUrl;},1500);
return false;
}
function setUserSelectAuthHidden(hidden){
if(hidden)setPsnLoginLayoutLocked(false);
const screen = document.getElementById('user-select-screen');
const classicSwitch = document.querySelector('.classic-site-switch');
const loginVisitCounter = document.getElementById('login-visit-counter');
const manageBtn = document.getElementById('manage-profiles-btn');
if(!screen)return;
if(userSelectReturnTimer){
clearTimeout(userSelectReturnTimer);
userSelectReturnTimer = null;
}
if(userSelectReturnFrame){
cancelAnimationFrame(userSelectReturnFrame);
userSelectReturnFrame = 0;
}
if(hidden){
screen.classList.remove('auth-return-prep','auth-returning');
screen.classList.add('auth-hidden');
if(classicSwitch){
classicSwitch.classList.remove('auth-return-prep','auth-returning','auth-ready');
classicSwitch.classList.add('auth-hidden');
}
if(loginVisitCounter){
loginVisitCounter.classList.remove('auth-return-prep','auth-returning','auth-ready');
loginVisitCounter.classList.add('auth-hidden');
}
if(manageBtn)manageBtn.classList.add('auth-hidden');
return;
}
screen.classList.remove('auth-hidden','auth-returning');
if(manageBtn)manageBtn.classList.remove('auth-hidden');
screen.classList.add('auth-return-prep');
if(classicSwitch){
classicSwitch.classList.remove('auth-hidden','auth-returning','auth-ready');
classicSwitch.classList.add('auth-return-prep');
}
if(loginVisitCounter){
loginVisitCounter.classList.remove('auth-hidden','auth-returning','auth-ready');
loginVisitCounter.classList.add('auth-return-prep');
}
userSelectReturnFrame = requestAnimationFrame(()=>{
userSelectReturnFrame = requestAnimationFrame(function(){
userSelectReturnFrame = 0;
if(!screen.classList.contains('auth-return-prep'))return;
screen.classList.replace('auth-return-prep','auth-returning');
if(classicSwitch && classicSwitch.classList.contains('auth-return-prep'))classicSwitch.classList.replace('auth-return-prep','auth-returning');
if(loginVisitCounter && loginVisitCounter.classList.contains('auth-return-prep'))loginVisitCounter.classList.replace('auth-return-prep','auth-returning');
userSelectReturnTimer = setTimeout(function(){
userSelectReturnTimer = null;
screen.classList.remove('auth-returning');
if(classicSwitch && classicSwitch.classList.contains('auth-returning')){
classicSwitch.classList.remove('auth-returning');
classicSwitch.classList.add('auth-ready');
}
if(loginVisitCounter && loginVisitCounter.classList.contains('auth-returning')){
loginVisitCounter.classList.remove('auth-returning');
loginVisitCounter.classList.add('auth-ready');
}
},1200);
});
});
}
const psnAuthOverlayHideTimers = new WeakMap();
let newUserReturnTimer = 0;
function focusPs5AuthField(overlay,input){
if(!input?.isConnected||!overlay?.classList.contains('is-visible'))return;
input.focus({preventScroll:true});
}
// Native key events should insert/delete text before optional audio work.
// Coalesce only sounds, never keystrokes or validation.
let psnAuthKeySoundFrame=0,psnAuthKeySoundTimer=0,psnAuthKeySound=null;
function cancelPsnAuthKeySound(){
if(psnAuthKeySoundFrame)cancelAnimationFrame(psnAuthKeySoundFrame);
if(psnAuthKeySoundTimer)clearTimeout(psnAuthKeySoundTimer);
psnAuthKeySoundFrame=psnAuthKeySoundTimer=0;
psnAuthKeySound=null;
}
function queuePsnAuthKeySound(input,key){
psnAuthKeySound={input,key};
if(psnAuthKeySoundFrame||psnAuthKeySoundTimer)return;
const play=()=>{
psnAuthKeySoundTimer=0;
const sound=psnAuthKeySound;psnAuthKeySound=null;
if(!sound?.input.isConnected||document.activeElement!==sound.input||
!sound.input.closest('.ps5-overlay-screen.is-visible'))return;
if(sound.key==='Backspace'||sound.key==='Delete')playUiBackspace();
else playUiInput();
};
if(document.hidden)return;
psnAuthKeySoundFrame=requestAnimationFrame(()=>{
psnAuthKeySoundFrame=0;
psnAuthKeySoundTimer=setTimeout(play,0);
});
}
function wirePsnAuthFieldKeys(input,onEnter){
if(!input||input.dataset.soundsReady)return;
input.addEventListener('keydown',event=>{
if(event.isComposing||event.keyCode===229||event.defaultPrevented)return;
if(event.key==='Enter'&&!event.ctrlKey&&!event.metaKey&&!event.altKey){
event.preventDefault();
onEnter();
}
});
input.dataset.soundsReady='true';
}
function wirePsnSavedLoginField(input){
wirePsnAuthFieldKeys(input,()=>confirmLogin());
}
function cancelPs5AuthOverlayHide(overlay){
const timer = psnAuthOverlayHideTimers.get(overlay);
if(timer !== undefined){
clearTimeout(timer);
psnAuthOverlayHideTimers.delete(overlay);
}
}
function showPs5AuthOverlay(overlay){
if(!overlay)return;
cancelPsnAuthKeySound();
cancelPs5AuthOverlayHide(overlay);
if(newUserReturnTimer){
clearTimeout(newUserReturnTimer);
newUserReturnTimer = 0;
}
const passwordInput = overlay.querySelector('#new-psn-pass, #login-psn-pass');
const passwordToggle = overlay.querySelector('.password-toggle-icon');
if(passwordInput)passwordInput.type = 'password';
if(passwordToggle){
passwordToggle.classList.remove('fa-eye-slash');
passwordToggle.classList.add('fa-eye');
passwordToggle.style.color = 'rgba(255,255,255,0.5)';
}
overlay.classList.remove('is-hiding','back-transition');
overlay.classList.remove('is-visible');
overlay.style.visibility = '';
overlay.style.opacity = '';
overlay.style.pointerEvents = '';
overlay.style.transform = '';
overlay.style.display = 'flex';
if(typeof CSSStartingStyleRule === 'undefined')void overlay.offsetHeight;
overlay.classList.add('is-visible');
}
function hidePs5AuthOverlay(overlay,afterHide){
if(!overlay){
if(typeof afterHide === 'function')afterHide();
return;
}
cancelPsnAuthKeySound();
cancelPs5AuthOverlayHide(overlay);
const hideDelay = overlay.classList.contains('back-transition')? 820:300;
overlay.classList.remove('is-visible');
overlay.classList.add('is-hiding');
psnAuthOverlayHideTimers.set(overlay,setTimeout(function(){
psnAuthOverlayHideTimers.delete(overlay);
overlay.classList.remove('is-hiding');
overlay.style.display = 'none';
if(typeof afterHide === 'function')afterHide();
},hideDelay));
}
function closePs5AuthOverlayInstant(overlay){
if(!overlay)return;
cancelPsnAuthKeySound();
cancelPs5AuthOverlayHide(overlay);
if(overlay.id === 'name-input-overlay' && newUserReturnTimer){
clearTimeout(newUserReturnTimer);
newUserReturnTimer = 0;
}
overlay.classList.remove('is-visible','is-hiding','back-transition');
overlay.style.visibility = '';
overlay.style.opacity = '';
overlay.style.pointerEvents = '';
overlay.style.transform = '';
overlay.style.display = 'none';
}
function closeAllPs5AuthOverlaysInstant(){
closePs5AuthOverlayInstant(document.getElementById('name-input-overlay'));
closePs5AuthOverlayInstant(document.getElementById('login-input-overlay'));
}
function promptNewUser(){
const maintenanceBypass = document.body.classList.contains('admin-maintenance-login-bypass');
const allowUrlAdminLogin = maintenanceBypass && typeof adminMaintenanceUrlBypassEnabled === 'function' && adminMaintenanceUrlBypassEnabled()&&(!adminGetLocalAdminUsers || adminGetLocalAdminUsers().length === 0);
if(maintenanceBypass && !allowUrlAdminLogin){
if(typeof playUiError === 'function')playUiError();
alert('Maintenance mode is active. Only a saved admin profile can log in here.');
return;
}
playUiClick();
currentAvatarIndex = 0;
renderAvatarPicker();
const nameOverlay = document.getElementById('name-input-overlay');
const authTitle = nameOverlay ? nameOverlay.querySelector('.ps5-auth-title'):null;
const createBtn = document.getElementById('btn-create-profile');
if(authTitle)authTitle.textContent = allowUrlAdminLogin ? 'Admin Login':'Add User';
psnAddUserExistingLogin=false;psnAddUserAdminLogin=allowUrlAdminLogin;
const inputId = document.getElementById('new-psn-id');
const inputPass = document.getElementById('new-psn-pass');
wirePsnOnlineIdInput();
resetPsnLegacyUsernameMode(inputId);
inputId.value = '';
inputPass.value = '';
const inputEmail=document.getElementById('new-psn-email');if(inputEmail)inputEmail.value='';
syncPsnAddUserMode();
if(!allowUrlAdminLogin)initializeNewProfileCountryPicker();
setPsnOnlineIdInputState(inputId,'');
closeNewProfileCountryPicker();
setUserSelectAuthHidden(true);
showPs5AuthOverlay(nameOverlay);
focusPs5AuthField(nameOverlay,inputId);
[inputId,inputPass,inputEmail].filter(Boolean).forEach(input=>{
wirePsnAuthFieldKeys(input,()=>{
if(input===inputId)inputPass.focus({preventScroll:true});
else if(input===inputPass&&inputEmail&&!inputEmail.disabled)inputEmail.focus({preventScroll:true});
else confirmNewUser();
});
});
}
function closeNewUserModal(){
playUiBack();
avatarPickerRequest++;avatarPickerMotion?.cancel();
const emailField=document.getElementById('new-psn-email');if(emailField)emailField.value='';
resetPsnLegacyUsernameMode(document.getElementById('new-psn-id'));
const nameOverlay = document.getElementById('name-input-overlay');
if(nameOverlay)nameOverlay.classList.add('back-transition');
if(newUserReturnTimer)clearTimeout(newUserReturnTimer);
newUserReturnTimer = setTimeout(function(){
newUserReturnTimer = 0;
setUserSelectAuthHidden(false);
},80);
hidePs5AuthOverlay(nameOverlay,function(){
if(nameOverlay)nameOverlay.classList.remove('back-transition');
if(document.body.classList.contains('admin-maintenance-login-bypass')&& typeof adminGetLocalAdminUsers === 'function' && adminGetLocalAdminUsers().length === 0){
document.body.classList.remove('admin-maintenance-login-bypass');
if(typeof adminUpdateMaintenanceOverlay === 'function')setTimeout(adminUpdateMaintenanceOverlay,0);
}
});
}
function preparePendingNewUserLoginCard(username,avatarUrl){
const grid = document.getElementById('ps5-user-grid');
const safeName = String(username || '').trim();
if(!grid || !safeName)return null;
grid.querySelectorAll('.psn-pending-new-user-login-card').forEach(card => card.remove());
document.getElementById('ps5-empty-profile-hint')?.classList.remove('is-visible');
const card = document.createElement('div');
card.className = 'user-profile-card psn-pending-new-user-login-card';
card.setAttribute('aria-hidden','true');
const inner = document.createElement('div');
inner.style.position = 'relative';
inner.style.display = 'flex';
inner.style.flexDirection = 'column';
inner.style.alignItems = 'center';
const avatar = document.createElement('div');
avatar.className = 'user-avatar-ps5';
const image = document.createElement('img');
image.alt = '';
image.src = String(avatarUrl || AVAILABLE_AVATARS[0]|| '');
const name = document.createElement('p');
name.className = 'profile-login-username';
name.setAttribute('data-no-translate','true');
name.setAttribute('translate','no');
name.style.marginTop = '15px';
name.style.fontWeight = 'bold';
name.style.transition = '0.3s';
name.style.color = 'white';
name.textContent = safeName;
avatar.appendChild(image);
inner.appendChild(avatar);
inner.appendChild(name);
card.appendChild(inner);
const addCard = grid.querySelector('.new-user-card');
if(addCard)addCard.replaceWith(card);
else grid.appendChild(card);
return card;
}
function clearPendingNewUserLoginCard(refreshGrid = false){
const grid = document.getElementById('ps5-user-grid');
if(!grid)return false;
const cards = Array.from(grid.querySelectorAll('.psn-pending-new-user-login-card'));
if(!cards.length)return false;
cards.forEach(card => card.remove());
if(refreshGrid && typeof loadUserGrid === 'function')loadUserGrid();
return true;
}
async function confirmNewUser(){
const inputId = document.getElementById('new-psn-id');
const inputPass = document.getElementById('new-psn-pass');
const inputCountry = document.getElementById('new-psn-country');
const rememberMe = document.getElementById('remember-me-create').checked;
let name = sanitizePsnOnlineIdInput(inputId.value.trim());
let pass = inputPass.value.trim();
const emailInput=document.getElementById('new-psn-email');
const existingLogin=psnAddUserExistingLogin||psnLegacyUsernameUnlock||psnAddUserAdminLogin;
const recoveryEmail=emailInput&&!existingLogin?emailInput.value.trim():'';
const countryCode = existingLogin ? undefined : normalizeProfileCountryCode(inputCountry ? inputCountry.value:'')|| await detectProfileCountryByIp();
inputId.value = name;
const psnIdError = getPsnOnlineIdValidationError(name,pass);
if(psnIdError){
if(typeof playUiError === 'function')playUiError();
setPsnOnlineIdInputState(inputId,psnIdError);
alert(psnIdError);
inputId.focus();
return;
}
if(pass.length < 4){
if(typeof playUiError === 'function')playUiError();
alert("Password is too short. Minimum 4 characters.");
inputPass.focus();
return;
}
const emailError=getPsnSignupEmailError(recoveryEmail,existingLogin);
if(emailError){if(typeof playUiError==='function')playUiError();alert(emailError);emailInput?.focus();return;}
let users = getAllUsers();
if(users.some(user => String(user).toLowerCase()=== name.toLowerCase())){
if(typeof playUiError === 'function')playUiError();
alert("This Online ID already exists in this device.");
inputId.focus();
return;
}
const btnConfirm = document.getElementById('btn-create-profile');
btnConfirm.innerHTML = '<i class="fas fa-spinner fa-spin"></i> Please wait...';
btnConfirm.style.pointerEvents = 'none';
btnConfirm.style.opacity = '0.7';
if(rememberMe){
safeLocalStorageSet(`${name}_psn_password`,pass);
}else{
localStorage.removeItem(`${name}_psn_password`);
}
currentLoginUser = name;
const accountJoinedDate = formatPsnShortDate(new Date());
const accountAvatar =(typeof selectedAvatarUrl === 'string' && selectedAvatarUrl.trim())? selectedAvatarUrl.trim():AVAILABLE_AVATARS[0];
safeLocalStorageSet(`${name}_psn_avatar`,accountAvatar);
safeLocalStorageSet(`${name}_joined_date`,accountJoinedDate);
window.__pendingNewAccountIdentity ={name,avatar:accountAvatar,joined:accountJoinedDate,createdAt:Date.now()};
const authPayload ={
name:name,
password:pass,
isNewAccount:!existingLogin,
...(!existingLogin?{recoveryEmail}:{}),
legacyUsernameLogin:psnLegacyUsernameUnlock,
profileSyncV2:true,
metadataKnownInstanceId:window.__psnMetadataFullBaselineInstance === window.__contentMetadataOverridesServerInstanceId ? String(window.__contentMetadataOverridesServerInstanceId || ''):'',
metadataKnownRevision:Number(window.__contentMetadataOverridesServerRevision ?? -1),
profileSyncAckV1:true,
profileSyncRevisionOnlyV1:true,
presenceDeltaV1:true,
onlineListCompactV1:true,
profileSyncGzipV1:typeof DecompressionStream === 'function',
profileSyncGzipBinaryV1:typeof DecompressionStream === 'function' && typeof ArrayBuffer === 'function',
onlineListDeltaV1:true,
onlineListSinceV1:true,
chatHistoryAckV1:true,
chatHistoryPullV1:true,
adminMaintenanceBypass:document.body.classList.contains('admin-maintenance-login-bypass'),
userData:{
avatar:accountAvatar,
joined:accountJoinedDate,
createdAt:new Date().toISOString(),
countryCode:countryCode,
level:1,
xp:0,
downloads:0,
wishlist:0,
favorites:0,
trophies:0,
library:0,
settingsData:{
audio:"1",
musicVolume:"15",
soundEffectsVolume:"100",
ux:"1",
interfaceBlurV3:"1",
chatSound:"1",
directChatSound:"1",
autoFollowPosts:"1",
chatAutoTranslate:"0",
directChatAutoTranslate:"0",
settingsUpdatedAt:Date.now(),
themeColor:"#0070cc",
themeColorUpdatedAt:Date.now(),
profileCardStyle:"neon",
profileCardEffect:"neon",
profileCardStyleUpdatedAt:Date.now(),
countryCode:countryCode,
ps3Ip:"",
companionPlugin:"1",
fpsCounterPlugin:"0",
automaticLibraryScan:"1",
consoleFanMode:"dynamic",
consoleFanSpeed:"35",
consoleFanTarget:"68",
performanceMode:"balanced",
performanceRsx:"500",
performanceVram:"650"
}
}
};
isLoggingIn = true;
const nameOverlay = document.getElementById('name-input-overlay');
if(nameOverlay)closePs5AuthOverlayInstant(nameOverlay);
preparePendingNewUserLoginCard(name,accountAvatar);
setUserSelectAuthHidden(false);
playLoginAnimation(name);
if(typeof window.sendLoginAuthentication === 'function'){
window.sendLoginAuthentication(authPayload);
}else if(typeof socketChat !== 'undefined' && socketChat && socketChat.connected){
socketChat.emit('authenticate_user',authPayload);
}else if(typeof window.handleLoginServerUnavailable === 'function'){
window.handleLoginServerUnavailable(name,authPayload.isNewAccount ? 'create':'login');
}
}
let isLoggingIn = false;
function setPsnLoginLayoutLocked(locked,geometry = null){
const screen = document.getElementById('user-select-screen');
if(!screen)return;
const fields =[document.getElementById('welcome-msg'),document.getElementById('user-select-subtitle')];
if(!locked){
for(const field of fields){
if(!field || !field.dataset.psnLoginHeightLock)continue;
field.style.removeProperty('height');
delete field.dataset.psnLoginHeightLock;
}
if(screen.dataset.psnLoginHeightLock){
screen.style.removeProperty('height');
delete screen.dataset.psnLoginHeightLock;
}
return;
}
if(screen.dataset.psnLoginHeightLock)return;
const screenHeight = geometry?.screenHeight ?? screen.getBoundingClientRect().height;
if(screenHeight < 1)return;
const fieldHeights = geometry?.fieldHeights ?? fields.filter(Boolean).map(field =>[field,field.getBoundingClientRect().height]);
for(const[field,height]of fieldHeights){
if(height < 1)continue;
field.style.setProperty('height',`${Math.ceil(height)}px`,'important');
field.dataset.psnLoginHeightLock = '1';
}
screen.style.setProperty('height',`${Math.ceil(screenHeight)}px`,'important');
screen.dataset.psnLoginHeightLock = '1';
}
let cancelPendingPsnLoginAnimation = null;
function playLoginAnimation(username){
cancelPendingPsnLoginAnimation?.();
if(!window.psnLabOff?.('sounds')){
for(const id of ['sound-trophy-platinum','sound-trophy-standard','sound-ui-message']){
const sound=document.getElementById(id);
if(sound&&sound.preload==='none')sound.preload='auto';
}
}
const userSelect = document.getElementById('user-select-screen');
if(userSelect){
['userIntroTimer','userIntroEndTimer'].forEach(key =>{
const timer = parseInt(userSelect.dataset[key]|| '',10);
if(timer)clearTimeout(timer);
delete userSelect.dataset[key];
});
userSelect.classList.remove('user-icons-prepare','user-icons-animating','no-anim');
}
const userGrid = document.getElementById('ps5-user-grid');
if(userGrid)userGrid.style.pointerEvents = 'none';
const loginUsername = String(username || '').trim();
const allCards = userGrid ? Array.from(userGrid.querySelectorAll('.user-profile-card')):[];
const chosenIndex = allCards.findIndex(card => String(card.querySelector('.profile-login-username')?.textContent || '').trim()=== loginUsername);
allCards.forEach((card,index)=>{
card.classList.remove('logging-in','fade-out');
card.style.removeProperty('--psn-exit-x');
card.style.animation = 'none';
if(index === chosenIndex){
card.style.opacity = '';
card.style.filter = '';
card.style.setProperty('--move-x','0px');
}
});
let observer = null,fallback = 0,frame = 0,completed = false;
const cancel =()=>{
completed = true;
observer?.disconnect();
clearTimeout(fallback);
if(frame)cancelAnimationFrame(frame);
if(cancelPendingPsnLoginAnimation === cancel)cancelPendingPsnLoginAnimation = null;
};
cancelPendingPsnLoginAnimation = cancel;
const run =()=>{
if(completed)return;
cancel();
if(!isLoggingIn)return;
const viewportWidth = window.innerWidth;
const cardRects = allCards.map(card => card.getBoundingClientRect());
const layout ={
screenHeight:userSelect?.getBoundingClientRect().height ?? 0,
fieldHeights:['welcome-msg','user-select-subtitle'].map(id => document.getElementById(id)).filter(Boolean).map(field =>[field,field.getBoundingClientRect().height])
};
applyPsnLoginAnimation(username,allCards,chosenIndex,viewportWidth,cardRects,layout);
};
if(userGrid && typeof ResizeObserver === 'function' && !document.hidden){
observer = new ResizeObserver(run);
observer.observe(userGrid);
}else if(!document.hidden){
frame = requestAnimationFrame(()=>{frame = requestAnimationFrame(run);});
}
fallback = setTimeout(run,120);
}
function applyPsnLoginAnimation(username,allCards,chosenIndex,viewportWidth,cardRects,layout){
if(localStorage.getItem(`${username}_psn_theme_color`)=== 'rgb')psnRgbAssets.load();
const boot = document.getElementById('ps5-boot-container');
if(boot)boot.style.removeProperty('transition');
setPsnLoginLayoutLocked(true,layout);
if(typeof window.setPsnUserSelectSubtitle === 'function')window.setPsnUserSelectSubtitle('Preparing your session...',{animate:true});
window.__psnWarmTrophyCatalog?.();
const manageBtn = document.getElementById('manage-profiles-btn');
if(manageBtn)manageBtn.classList.add('auth-hidden');
const classicSwitch = document.querySelector('.classic-site-switch');
if(classicSwitch){
classicSwitch.classList.remove('auth-return-prep','auth-returning','auth-ready');
classicSwitch.classList.add('auth-hidden');
}
const loginVisitCounter = document.getElementById('login-visit-counter');
if(loginVisitCounter){
loginVisitCounter.classList.remove('auth-return-prep','auth-returning','auth-ready');
loginVisitCounter.classList.add('auth-hidden');
}
const welcomeMsg = document.getElementById('welcome-msg');
if(welcomeMsg){
const welcomeSymbol = document.getElementById('psn-login-welcome-symbol');
const textSpan = getPsnWelcomeMessageContent();
const messageData = getPsnWelcomeMessageSource('logging',username);
const welcomeToken = String((Number(textSpan?.dataset.psnWelcomeRenderToken || 0)|| 0)+ 1);
if(textSpan)textSpan.dataset.psnWelcomeRenderToken = welcomeToken;
preparePsnWelcomeMessageHost(textSpan,messageData.sourceText,messageData.ownerName);
const translationPromise = typeof window.resolveInterfaceDisplayText === 'function'
? window.resolveInterfaceDisplayText(messageData.sourceText,textSpan)
:Promise.resolve(messageData.sourceText);
if(textSpan){
textSpan.style.transition = 'opacity 0.25s ease';
textSpan.style.opacity = '0';
if(welcomeSymbol)welcomeSymbol.style.opacity = '0';
}
const fadeOutDone = new Promise(resolve => setTimeout(resolve,250));
const translationReady = Promise.race([
translationPromise.catch(()=> messageData.sourceText),
new Promise(resolve => setTimeout(()=> resolve(messageData.sourceText),650))
]);
Promise.all([fadeOutDone,translationReady]).then(([,displayText])=>{
if(!welcomeMsg.isConnected || currentLoginUser !== username || textSpan?.dataset.psnWelcomeRenderToken !== welcomeToken)return;
const updatedSpan = window.setPsnWelcomeMessage('logging',username,{displayText,translate:false});
const updatedToken = updatedSpan?.dataset.psnWelcomeRenderToken;
welcomeMsg.classList.add('logging-text');
requestAnimationFrame(()=>{
if(!updatedSpan || updatedSpan.dataset.psnWelcomeRenderToken !== updatedToken)return;
updatedSpan.style.opacity = '1';
if(welcomeSymbol)welcomeSymbol.style.opacity = '1';
});
});
}
const chosenRect = cardRects[chosenIndex];
const chosenCenter = chosenRect ? chosenRect.left + chosenRect.width / 2:viewportWidth / 2;
allCards.forEach((card,index)=>{
const rect = cardRects[index];
if(index === chosenIndex){
const diffX = viewportWidth / 2 -(rect.left + rect.width / 2);
card.style.setProperty('--move-x',`${diffX}px`);
card.classList.add('logging-in');
const nameText = card.querySelector('p');
if(nameText)nameText.style.opacity = '0';
const avatar = card.querySelector('.user-avatar-ps5');
if(avatar)avatar.classList.add('loading-spin');
}else{
const delta = rect.left + rect.width / 2 - chosenCenter;
const direction = index < chosenIndex ? -1:1;
const distance = Math.min(320,Math.max(110,viewportWidth * .23 + Math.abs(delta)* .16));
card.style.setProperty('--psn-exit-x',`${Math.round(direction * distance)}px`);
card.classList.add('fade-out');
}
});
}
function promptLogin(username){
if(isLoggingIn || isEditMode)return;
if(typeof playUiClick === 'function')playUiClick();
currentLoginUser = username;
if(typeof window.setPasswordResetLoginMode === 'function'){
window.setPasswordResetLoginMode(username,String(window.__psnPasswordResetUser || '')=== String(username || ''));
}
const savedPass = localStorage.getItem(`${username}_psn_password`);
if(savedPass && savedPass !== "null"){
isLoggingIn = true;
playLoginAnimation(username);
setTimeout(()=>{
const btnLogin = document.getElementById('btn-login-profile');
if(btnLogin && btnLogin.classList.contains('is-loading'))return;
if(btnLogin){
btnLogin.classList.add('is-loading');
btnLogin.innerHTML = '<i class="fas fa-spinner fa-spin"></i> Loading...';
btnLogin.style.pointerEvents = 'none';
}
const authPayload ={
name:username,
password:savedPass,
isNewAccount:false,
profileSyncV2:true,
metadataKnownInstanceId:window.__psnMetadataFullBaselineInstance === window.__contentMetadataOverridesServerInstanceId ? String(window.__contentMetadataOverridesServerInstanceId || ''):'',
metadataKnownRevision:Number(window.__contentMetadataOverridesServerRevision ?? -1),
profileSyncAckV1:true,
profileSyncRevisionOnlyV1:true,
presenceDeltaV1:true,
onlineListCompactV1:true,
profileSyncGzipV1:typeof DecompressionStream === 'function',
profileSyncGzipBinaryV1:typeof DecompressionStream === 'function' && typeof ArrayBuffer === 'function',
onlineListDeltaV1:true,
onlineListSinceV1:true,
chatHistoryAckV1:true,
chatHistoryPullV1:true,
adminMaintenanceBypass:document.body.classList.contains('admin-maintenance-login-bypass')
};
if(typeof window.sendLoginAuthentication === 'function'){
window.sendLoginAuthentication(authPayload);
}else if(typeof socketChat !== 'undefined' && socketChat && socketChat.connected){
socketChat.emit('authenticate_user',authPayload);
}else if(typeof window.handleLoginServerUnavailable === 'function'){
window.handleLoginServerUnavailable(username);
}
},800);
}else{
const avatarUrl = localStorage.getItem(`${username}_psn_avatar`)|| AVAILABLE_AVATARS[0];
const avatarPreview = document.getElementById('login-avatar-preview');
const nameDisplay = document.getElementById('login-username-display');
const passInput = document.getElementById('login-psn-pass');
if(avatarPreview)avatarPreview.src = avatarUrl;
if(nameDisplay)nameDisplay.innerText = username;
const usernameField = document.getElementById('login-psn-username');
if(usernameField)usernameField.value = username;
if(passInput)passInput.value = '';
const loginOverlay = document.getElementById('login-input-overlay');
setUserSelectAuthHidden(true);
showPs5AuthOverlay(loginOverlay);
wirePsnSavedLoginField(passInput);
focusPs5AuthField(loginOverlay,passInput);
}
}
function closeLoginModal(){
cancelPendingPsnLoginAnimation?.();
isLoggingIn = false;
setPsnLoginLayoutLocked(false);
const userGrid = document.getElementById('ps5-user-grid');
if(userGrid)userGrid.style.pointerEvents = 'auto';
document.querySelectorAll('.user-profile-card').forEach(card =>{
card.classList.remove('logging-in','fade-out');
card.style.removeProperty('--psn-exit-x');
card.style.transform = '';
const nameText = card.querySelector('p');
if(nameText)nameText.style.opacity = '1';
const avatar = card.querySelector('.user-avatar-ps5');
if(avatar){
avatar.classList.remove('loading-spin');
avatar.style.borderColor = '';
}
});
const welcomeMsg = document.getElementById('welcome-msg');
if(welcomeMsg){
welcomeMsg.classList.remove('logging-text');
const users = getAllUsers();
const textSpan = window.setPsnWelcomeMessage(users.length > 0 ? 'welcome-back':'welcome');
if(textSpan)textSpan.style.opacity = '1';
}
if(typeof window.restorePsnUserSelectSubtitle === 'function')window.restorePsnUserSelectSubtitle();
if(typeof playUiBack === 'function')playUiBack();
const loginOverlay = document.getElementById('login-input-overlay');
hidePs5AuthOverlay(loginOverlay,function(){
setUserSelectAuthHidden(false);
currentLoginUser = null;
});
}
async function confirmLogin(){
const passInput = document.getElementById('login-psn-pass');
const pass = passInput.value.trim();
const rememberMe = document.getElementById('remember-me-login').checked;
const isPasswordResetSubmission = !!currentLoginUser && String(window.__psnPasswordResetUser || '')=== String(currentLoginUser);
let passwordResetCode = '';
if(!pass){
if(typeof playUiError === 'function')playUiError();
passInput.style.borderColor = '#ff4444';
setTimeout(()=> passInput.style.borderColor = '',500);
return;
}
if(isPasswordResetSubmission){
if(pass.length < 4 || new TextEncoder().encode(pass).length > 72){alert('New password must have at least 4 characters and at most 72 UTF-8 bytes.');return;}
passwordResetCode = String(prompt('Enter the private reset code provided by your administrator:')|| '').trim().toLowerCase();
if(!/^[a-f0-9]{32}$/.test(passwordResetCode)){
if(passwordResetCode)alert('Invalid reset code.');
return;
}
}
const btnConfirm = document.getElementById('btn-login-profile');
const originalText = btnConfirm.innerHTML;
btnConfirm.innerHTML = '<i class="fas fa-spinner fa-spin"></i> Please wait...';
btnConfirm.style.pointerEvents = 'none';
btnConfirm.style.opacity = '0.7';
if(rememberMe && !isPasswordResetSubmission){
safeLocalStorageSet(`${currentLoginUser}_psn_password`,pass);
}else{
localStorage.removeItem(`${currentLoginUser}_psn_password`);
}
isLoggingIn = true;
const loginOverlay = document.getElementById('login-input-overlay');
if(loginOverlay){
loginOverlay.classList.remove('is-visible','is-hiding');
loginOverlay.style.display = 'none';
}
setUserSelectAuthHidden(false);
playLoginAnimation(currentLoginUser);
setTimeout(()=>{
const authPayload ={
name:currentLoginUser,
password:pass,
isNewAccount:false,
profileSyncV2:true,
metadataKnownInstanceId:window.__psnMetadataFullBaselineInstance === window.__contentMetadataOverridesServerInstanceId ? String(window.__contentMetadataOverridesServerInstanceId || ''):'',
metadataKnownRevision:Number(window.__contentMetadataOverridesServerRevision ?? -1),
profileSyncAckV1:true,
profileSyncRevisionOnlyV1:true,
presenceDeltaV1:true,
onlineListCompactV1:true,
profileSyncGzipV1:typeof DecompressionStream === 'function',
profileSyncGzipBinaryV1:typeof DecompressionStream === 'function' && typeof ArrayBuffer === 'function',
onlineListDeltaV1:true,
onlineListSinceV1:true,
chatHistoryAckV1:true,
chatHistoryPullV1:true,
passwordResetSubmission:isPasswordResetSubmission,
...(isPasswordResetSubmission ?{passwordResetCode,rememberResetPassword:rememberMe}:{}),
adminMaintenanceBypass:document.body.classList.contains('admin-maintenance-login-bypass')
};
if(typeof window.sendLoginAuthentication === 'function'){
window.sendLoginAuthentication(authPayload);
}else if(typeof socketChat !== 'undefined' && socketChat && socketChat.connected){
socketChat.emit('authenticate_user',authPayload);
}else if(typeof window.handleLoginServerUnavailable === 'function'){
window.handleLoginServerUnavailable(currentLoginUser);
}else{
btnConfirm.innerHTML = originalText;
btnConfirm.style.pointerEvents = 'auto';
btnConfirm.style.opacity = '1';
}
},800);
}
window.togglePasswordVisibility = function(inputId,iconElement){
if(typeof playUiClick === 'function')playUiClick();
const input = document.getElementById(inputId);
if(input.type === 'password'){
input.type = 'text';
iconElement.classList.remove('fa-eye');
iconElement.classList.add('fa-eye-slash');
iconElement.style.color = 'var(--ps-blue)';
}else{
input.type = 'password';
iconElement.classList.remove('fa-eye-slash');
iconElement.classList.add('fa-eye');
iconElement.style.color = 'rgba(255,255,255,0.5)';
}
};
function getCardSkeletonHTML(count = 5,extraClass = '',layout = 'link'){
const classSuffix = extraClass ? ` ${extraClass}`:'';
const hasSize =['grouped','browse','wishlist'].includes(layout);
const meta = layout === 'trending' ? '<div class="trending-count-line">&nbsp;</div>'
:layout === 'revived' ? '<div class="game-id">&nbsp;</div>'
:`<div class="game-meta-info"><span class="game-id">&nbsp;</span>${hasSize ? '<span class="psn-skeleton-size">&nbsp;</span>':''}</div>`;
const head = `<div><h3 class="game-title">&nbsp;</h3>${meta}</div>`;
const body = layout === 'browse' || layout === 'library'
? head + '<div class="btn-group"><span class="btn-mini">&nbsp;</span><span class="btn-mini">&nbsp;</span></div>'
:`<div class="psn-skeleton-info-flow">${head}<div class="grouped-title-action"><span>&nbsp;</span></div></div>`;
return `<div class="skeleton-card psn-card-skeleton${classSuffix}" data-skeleton-layout="${layout}" aria-hidden="true" inert><div class="skeleton-img game-img-container"></div><div class="game-info">${body}</div></div>`.repeat(count);
}
function showExploreBootSkeletons(exploreView){
if(!exploreView)return;
let skeletonHTML = null;
const skeletonRows =[];
exploreView.querySelectorAll('.horizontal-scroll').forEach(container =>{
if(!container.querySelector('.game-card')|| container.querySelector('.explore-login-skeleton'))return;
container.classList.add('explore-login-skeleton-mode');
if(skeletonHTML === null)skeletonHTML = getCardSkeletonHTML(5,'explore-login-skeleton');
container.insertAdjacentHTML('afterbegin',skeletonHTML);
skeletonRows.push(container);
});
return skeletonRows.flatMap(row =>
Array.from(row.querySelectorAll('.skeleton-card, .skeleton-slide, .section-header .pulse-skeleton')));
}
function hideExploreBootSkeletons(exploreView){
if(!exploreView)return;
exploreView.querySelectorAll('.horizontal-scroll.explore-login-skeleton-mode').forEach(container =>{
container.querySelectorAll('.explore-login-skeleton').forEach(skeleton => skeleton.remove());
container.classList.remove('explore-login-skeleton-mode');
});
}
const EXPLORE_VISIBLE_REVEAL_LIMIT = 36;
const EXPLORE_REVEAL_VIEWPORT_MARGIN = 160;
const carouselDesktopMedia = window.matchMedia('(min-width: 1025px)');
function isPsnExplicitPaintSuspended(target){
if(!carouselDesktopMedia.matches || !target?.closest)return false;
if(target.closest('#view-explore .hero-slide[data-psn-hero-far="1"]:not(.active-slide), #view-explore .hero-carousel[data-psn-hero-away="1"] #carousel-track'))return true;
const slot = target.closest('#view-explore .horizontal-scroll > .explore-snap-slot');
if(!slot)return false;
const row = slot.parentElement;
return(slot.dataset.psnCarouselFarX === '1' || row.dataset.psnCarouselFar === '1')&&
document.documentElement.dataset.psnCarouselKeyboard !== '1' &&
!document.body?.classList.contains('psn-keyboard-nav-active')&&
!row.matches(':focus-within');
}
const PSN_VERTICAL_PAINT_MARGIN = 800;
const PSN_VERTICAL_VIRTUAL_PREP_MARGIN = 1100;
let carouselPaintObserver = null;
const carouselPaintRows = new Map();
const explorePromoPaintTargets = new Set();
let exploreHeroPaintTarget = null;
const carouselPaintObservedAt = new WeakMap();
function observeCarouselPaintTarget(target){
if(!carouselPaintObserver){
carouselPaintObserver = new IntersectionObserver(entries =>{
for(const entry of entries){
const target = entry.target;
const observedAt = carouselPaintObservedAt.get(target);
if(observedAt === undefined || entry.time < observedAt)continue;
const key = carouselPaintRows.has(target)? 'psnCarouselFar':
target === exploreHeroPaintTarget ? 'psnHeroAway':
explorePromoPaintTargets.has(target)? 'psnExplorePromoFar':null;
if(!key)continue;
if(entry.isIntersecting){
const wasFar = target.dataset[key]=== '1';
if(wasFar)delete target.dataset[key];
if(wasFar && key === 'psnCarouselFar'){
window.psnRefreshScrollerEdges?.(target);
window.scheduleCarouselArrowSync?.(target);
}
}else if(target.dataset[key]!=='1')target.dataset[key]= '1';
}
},{root:document.getElementById('scroll-area')|| null,rootMargin:`${PSN_VERTICAL_PAINT_MARGIN}px 0px`,threshold:0});
}
carouselPaintObservedAt.set(target,performance.now());
carouselPaintObserver.observe(target);
}
function unobserveCarouselPaintTarget(target){
carouselPaintObservedAt.delete(target);
carouselPaintObserver?.unobserve(target);
}
function clearExploreAuxPaint(){
const recent = document.getElementById('recently-visited-grid');
if(recent)clearCarouselPaintRow(recent);
for(const target of explorePromoPaintTargets){
unobserveCarouselPaintTarget(target);
delete target.dataset.psnExplorePromoFar;
}
explorePromoPaintTargets.clear();
if(exploreHeroPaintTarget){
unobserveCarouselPaintTarget(exploreHeroPaintTarget);
delete exploreHeroPaintTarget.dataset.psnHeroAway;
exploreHeroPaintTarget = null;
}
}
function syncExploreAuxPaint(){
if(!carouselDesktopMedia.matches ||
exploreVirtualViewportObserverPaused || typeof IntersectionObserver !== 'function'){
clearExploreAuxPaint();
return;
}
const recent = document.getElementById('recently-visited-grid');
const recentSection = document.getElementById('recently-visited-section');
if(recent){
if(recentSection?.style.display !== 'none' && recent.children.length)syncCarouselPaintRow(recent);
else clearCarouselPaintRow(recent);
}
const hero = document.querySelector('#view-explore .hero-carousel');
if(hero !== exploreHeroPaintTarget){
if(exploreHeroPaintTarget){
unobserveCarouselPaintTarget(exploreHeroPaintTarget);
delete exploreHeroPaintTarget.dataset.psnHeroAway;
}
exploreHeroPaintTarget = hero;
if(hero)observeCarouselPaintTarget(hero);
}
if(explorePromoPaintTargets.size)return;
for(const target of document.querySelectorAll('#view-explore .explore-right-col > [class^="promo-card"]')){
explorePromoPaintTargets.add(target);
observeCarouselPaintTarget(target);
}
}
function clearCarouselPaintRow(container){
const row = carouselPaintRows.get(container);
if(row){
row.observer.disconnect();
for(const slot of row.slots.keys()){delete slot.dataset.psnCarouselFarX;delete slot.dataset.psnCarouselPaintSlot;}
carouselPaintRows.delete(container);
}
unobserveCarouselPaintTarget(container);
delete container.dataset.psnCarouselFar;
}
function isPsnCarouselPaintSlot(node){
if(!node || node.matches('.skeleton-card,.pulse-skeleton,[class*="virtual-spacer"],[data-psn-carousel-paint="off"]'))return false;
if(node.matches('[data-psn-carousel-slot],.game-card,.featured-screenshot-tile,.promo-card-dark'))return true;
for(const name of node.classList){
if(/(?:^|-)(?:snap-slot|card|tile)(?:$|-)/.test(name))return !node.matches('button,input,select,textarea,[role="tab"],[role="menuitem"]');
}
return false;
}
function syncCarouselPaintRow(container,exploreSlots=null){
const other = otherCarouselPaintScope?.contains(container);
if(!container.isConnected || !carouselDesktopMedia.matches ||(other &&(container.closest('[data-psn-carousel-paint=off],.sys-modal-overlay,[role=dialog]')|| document.hidden))||(!other && exploreVirtualViewportObserverPaused)||
typeof IntersectionObserver !== 'function'){
clearCarouselPaintRow(container);
return;
}
// Explore already reconciled this exact set in the same task. All
// other callers discover their actual slots (including mixed rows).
let next=other?null:exploreSlots;
if(!next){
next=new Set();
for(const node of container.children){
if(other ? isPsnCarouselPaintSlot(node):node.matches('.explore-snap-slot'))next.add(node);
}
}
if(other && !next.size){clearCarouselPaintRow(container);return;}
let row = carouselPaintRows.get(container);
if(!row){
row ={slots:new Map(),pendingFar:new Set(),observer:new IntersectionObserver(entries =>{
const live = carouselPaintRows.get(container);
if(live !== row)return;
for(const entry of entries){
const observedAt = row.slots.get(entry.target);
if(observedAt === undefined || entry.time < observedAt || entry.target.parentElement !== container)continue;
const slot = entry.target;
if(entry.isIntersecting){
row.pendingFar.delete(slot);
if(slot.dataset.psnCarouselFarX === '1')delete slot.dataset.psnCarouselFarX;
}else if(slot.dataset.psnCarouselFarX !== '1'){
if(container.__psnScrollActivityTimer || container.classList.contains('psn-is-scrolling'))row.pendingFar.add(slot);
else slot.dataset.psnCarouselFarX = '1';
}
}
},{root:container,rootMargin:'0px 320px',threshold:0})};
carouselPaintRows.set(container,row);
observeCarouselPaintTarget(container);
}
for(const slot of row.slots.keys()){
if(next.has(slot))continue;
row.observer.unobserve(slot);
row.slots.delete(slot);
row.pendingFar.delete(slot);
delete slot.dataset.psnCarouselFarX;
delete slot.dataset.psnCarouselPaintSlot;
}
for(const slot of next){
if(row.slots.has(slot))continue;
delete slot.dataset.psnCarouselFarX;
if(other)slot.dataset.psnCarouselPaintSlot = '1';
row.slots.set(slot,performance.now());
row.observer.observe(slot);
}
}
function settlePsnCarouselPaintRow(container){
const row=carouselPaintRows.get(container);
if(!row?.pendingFar.size)return;
for(const slot of row.pendingFar){
if(row.slots.has(slot)&&slot.parentElement===container&&slot.dataset.psnCarouselFarX!=='1')slot.dataset.psnCarouselFarX='1';
}
row.pendingFar.clear();
}
let otherCarouselPaintScope = null;
let otherCarouselPaintMutation = null;
const otherCarouselPaintRows = new Set();
function clearOtherCarouselPaintScope(){
if(!otherCarouselPaintScope&&!otherCarouselPaintMutation&&!otherCarouselPaintRows.size)return;
otherCarouselPaintMutation?.disconnect();
otherCarouselPaintMutation = null;
for(const row of otherCarouselPaintRows)clearCarouselPaintRow(row);
otherCarouselPaintRows.clear();
otherCarouselPaintScope = null;
}
function syncOtherCarouselPaintScope(scope){
if(scope?.id === 'view-online'){
const revived = document.getElementById('subview-online-revived');
scope = revived && revived.style.display !== 'none' ? revived:document.getElementById('subview-online-featured');
}
if(!carouselDesktopMedia.matches || !scope ||
scope.id === 'view-explore' || document.hidden || scope.style.display === 'none' ||
typeof IntersectionObserver !== 'function'){
clearOtherCarouselPaintScope();
return;
}
if(scope === otherCarouselPaintScope)return;
clearOtherCarouselPaintScope();
otherCarouselPaintScope = scope;
const syncRow = row =>{
if(!scope.contains(row))return;
otherCarouselPaintRows.add(row);
syncCarouselPaintRow(row);
};
scope.querySelectorAll('.horizontal-scroll').forEach(syncRow);
if(typeof MutationObserver !== 'function')return;
const mutation = new MutationObserver(records =>{
if(otherCarouselPaintMutation !== mutation || otherCarouselPaintScope !== scope)return;
const affected = new Set();
let structureChanged = false;
const hasContent=nodes=>{
 for(const node of nodes)if(node.nodeType===1&&node.getAttribute('data-psn-transient-visual')!=='1')return true;
 return false;
};
for(const record of records){
if(affected.has(record.target))continue;
if(record.target.matches?.('.horizontal-scroll')){
if(hasContent(record.addedNodes)||hasContent(record.removedNodes))affected.add(record.target);
continue;
}
for(const node of record.addedNodes){
if(node.nodeType !== 1 || node.getAttribute('data-psn-transient-visual')==='1'||window.psnIsAccentRevealWrapper?.(node))continue;
if(node.matches('.horizontal-scroll'))affected.add(node);
if(node.firstElementChild)node.querySelectorAll('.horizontal-scroll').forEach(row => affected.add(row));
}
if(!structureChanged)for(const node of record.removedNodes){
if(node.nodeType === 1 && node.getAttribute('data-psn-transient-visual')!=='1'&&!window.psnIsAccentRevealWrapper?.(node) &&(node.matches('.horizontal-scroll')||(node.firstElementChild && node.querySelector('.horizontal-scroll')))){
 structureChanged=true;break;
}
}
}
if(structureChanged){
for(const row of otherCarouselPaintRows){
if(scope.contains(row))continue;
clearCarouselPaintRow(row);
otherCarouselPaintRows.delete(row);
}
}
affected.forEach(syncRow);
});
otherCarouselPaintMutation = mutation;
mutation.observe(scope,{childList:true,subtree:true});
}
document.addEventListener('visibilitychange',()=>{
if(document.hidden)clearOtherCarouselPaintScope();
else syncOtherCarouselPaintScope(getCurrentPsnViewElement());
},{passive:true});
let rewardBannerRuntime = null;
const rewardBannerIdleDelay = 500;
const rewardBannerPrewarmMargin = 240;
function clearRewardBannerRuntime(){
const current = rewardBannerRuntime;
if(!current)return;
rewardBannerRuntime = null;
current.observer.disconnect();
current.nearObserver?.disconnect();
current.scrollRoot.removeEventListener('scroll',current.onScroll);
clearTimeout(current.settleTimer);
for(const[preview,item]of current.targets){
if(item.fragment && preview.isConnected)preview.insertBefore(item.fragment,preview.firstChild);
delete preview.dataset.psnRewardBannerLive;
delete preview.dataset.psnRewardBannerNear;
}
current.targets.clear();
delete current.view.dataset.psnRewardBannerRuntime;
delete current.view.dataset.psnRewardBannerStrategy;
delete current.view.dataset.psnRewardBannerScrolling;
}
function syncRewardBannerParticles(preview,item){
const live = preview.dataset.psnRewardBannerLive === '1' || preview.dataset.psnRewardBannerNear === '1';
if(live && item.fragment){
preview.insertBefore(item.fragment,preview.firstChild);
item.fragment = null;
}else if(!live && !item.fragment){
const particles = Array.from(preview.children).filter(child => !child.classList.contains('preview-fake-bars'));
if(!particles.length)return;
const fragment = document.createDocumentFragment();
for(const child of particles)fragment.appendChild(child);
item.fragment = fragment;
}
}
function syncRewardBannerRuntime(scope){
const scrollRoot = document.getElementById('scroll-area');
if(!carouselDesktopMedia.matches || document.hidden || scope?.id !== 'view-rewards' ||
scope.style.display === 'none' || !scrollRoot || typeof IntersectionObserver !== 'function'){
clearRewardBannerRuntime();
return;
}
if(rewardBannerRuntime && rewardBannerRuntime.view !== scope)clearRewardBannerRuntime();
if(!rewardBannerRuntime){
const current ={view:scope,scrollRoot,targets:new Map(),observer:null,nearObserver:null,settleTimer:0,lastScroll:0,onScroll:null};
current.observer = new IntersectionObserver(entries =>{
if(rewardBannerRuntime !== current)return;
for(const entry of entries){
const preview = entry.target;
const item = current.targets.get(preview);
if(!item || entry.time < item.registeredAt || !preview.isConnected)continue;
if(entry.isIntersecting && entry.intersectionRatio > 0){
if(preview.dataset.psnRewardBannerLive !== '1')preview.dataset.psnRewardBannerLive = '1';
}else if(preview.dataset.psnRewardBannerLive)delete preview.dataset.psnRewardBannerLive;
syncRewardBannerParticles(preview,item);
}
},{root:scrollRoot,rootMargin:'0px',threshold:0.001});
current.nearObserver = new IntersectionObserver(entries =>{
if(rewardBannerRuntime !== current)return;
for(const entry of entries){
const preview = entry.target;
const item = current.targets.get(preview);
if(!item || entry.time < item.registeredAt || !preview.isConnected)continue;
if(entry.isIntersecting)preview.dataset.psnRewardBannerNear = '1';
else delete preview.dataset.psnRewardBannerNear;
syncRewardBannerParticles(preview,item);
}
},{root:scrollRoot,rootMargin:`${rewardBannerPrewarmMargin}px 0px`,threshold:0});
current.onScroll =()=>{
if(rewardBannerRuntime !== current)return;
current.lastScroll = performance.now();
if(!scope.dataset.psnRewardBannerScrolling){
scope.dataset.psnRewardBannerScrolling = '1';
}
if(current.settleTimer)return;
const settle =()=>{
current.settleTimer = 0;
if(rewardBannerRuntime !== current)return;
const remaining = rewardBannerIdleDelay -(performance.now()- current.lastScroll);
if(remaining > 0)current.settleTimer = setTimeout(settle,remaining);
else{
delete scope.dataset.psnRewardBannerScrolling;
}
};
current.settleTimer = setTimeout(settle,rewardBannerIdleDelay);
};
rewardBannerRuntime = current;
scope.dataset.psnRewardBannerRuntime = 'pause';
scope.dataset.psnRewardBannerStrategy = 'hybrid';
scrollRoot.addEventListener('scroll',current.onScroll,{passive:true});
}
const current = rewardBannerRuntime;
const next = new Set(scope.querySelectorAll('.reward-banner-preview'));
for(const preview of current.targets.keys()){
if(next.has(preview))continue;
current.observer.unobserve(preview);
current.nearObserver?.unobserve(preview);
const item = current.targets.get(preview);
if(item?.fragment && preview.isConnected)preview.insertBefore(item.fragment,preview.firstChild);
current.targets.delete(preview);
delete preview.dataset.psnRewardBannerLive;
delete preview.dataset.psnRewardBannerNear;
}
for(const preview of next){
if(current.targets.has(preview))continue;
delete preview.dataset.psnRewardBannerLive;
delete preview.dataset.psnRewardBannerNear;
const item ={registeredAt:performance.now(),fragment:null};
current.targets.set(preview,item);
syncRewardBannerParticles(preview,item);
current.observer.observe(preview);
current.nearObserver?.observe(preview);
}
}
document.addEventListener('visibilitychange',()=>{
if(document.hidden)clearRewardBannerRuntime();
else if(document.getElementById('view-rewards')?.style.display === 'block')syncRewardBannerRuntime(document.getElementById('view-rewards'));
},{passive:true});
carouselDesktopMedia.addEventListener?.('change',()=>{
if(!carouselDesktopMedia.matches)clearCarouselKeyboardMode();
forEachExploreVirtualContainer(syncCarouselPaintRow);
syncExploreAuxPaint();
syncOtherCarouselPaintScope(getCurrentPsnViewElement());
syncRewardBannerRuntime(getCurrentPsnViewElement());
});
const getExploreVirtualBufferCards =()=> carouselDesktopMedia.matches ? 4:8;
function clearCarouselKeyboardMode(){
delete document.documentElement.dataset.psnCarouselKeyboard;
window.removeEventListener('pointermove',clearCarouselKeyboardOnMouseMove,true);
}
function clearCarouselKeyboardOnMouseMove(event){
if(!event.pointerType || event.pointerType === 'mouse')clearCarouselKeyboardMode();
}
window.addEventListener('keydown',event =>{
if(!carouselDesktopMedia.matches || document.documentElement.dataset.psnCarouselKeyboard === '1')return;
const key = event.key || '';
if(key !== 'Tab' && key !== 'Enter' && !key.startsWith('Arrow')&&
!((event.ctrlKey || event.metaKey)&& key.toLowerCase()=== 'f'))return;
document.documentElement.dataset.psnCarouselKeyboard = '1';
window.addEventListener('pointermove',clearCarouselKeyboardOnMouseMove,{passive:true,capture:true});
},true);
window.addEventListener('pointerdown',clearCarouselKeyboardMode,{passive:true,capture:true});
const EXPLORE_VIRTUAL_VERTICAL_MARGIN = PSN_VERTICAL_VIRTUAL_PREP_MARGIN;
const EXPLORE_VIRTUAL_DESKTOP_CARD_WIDTH = 160;
const EXPLORE_VIRTUAL_MOBILE_CARD_WIDTH = 140;
const EXPLORE_VIRTUAL_DEFAULT_GAP = 15;
const EXPLORE_VIRTUAL_SMOOTH_SETTLE_MS = 520;
const exploreVirtualContainers = new Set();
const pendingBootExploreVirtualRows = new Set();
const exploreVirtualView = document.getElementById('view-explore');
let exploreVirtualViewportObserver;
let exploreVirtualViewportObserverPaused = false;
let exploreVirtualMetricsGeneration = 1;
function ensureExploreVirtualViewportObserver(){
if(exploreVirtualViewportObserver !== undefined)return exploreVirtualViewportObserver;
if(typeof IntersectionObserver !== 'function')return(exploreVirtualViewportObserver = null);
const scrollRoot = document.getElementById('scroll-area')|| null;
exploreVirtualViewportObserver = new IntersectionObserver(entries =>{
if(exploreVirtualViewportObserverPaused)return;
entries.forEach(entry =>{
const container = entry.target;
if(!container.isConnected || !container.__exploreVirtualData){
cancelExploreVirtualPendingWork(container);
unobserveExploreVirtualContainer(container);
exploreVirtualContainers.delete(container);
return;
}
if(!container.__exploreVirtualViewportObserved)return;
const wasNear = container.__exploreVirtualNearViewport;
container.__exploreVirtualNearViewport = !!entry.isIntersecting;
const data = container.__exploreVirtualData;
if(entry.isIntersecting && wasNear !== true && exploreVirtualView && exploreVirtualView.style.display !== 'none' &&
(data.viewportWindowDirty !== false || data.viewportWindowGeneration !== exploreVirtualMetricsGeneration || container.__exploreVirtualMetricsGeneration !== exploreVirtualMetricsGeneration)){
scheduleExploreVirtualRender(container,false);
}
});
},{root:scrollRoot,rootMargin:`${EXPLORE_VIRTUAL_VERTICAL_MARGIN}px 0px`,threshold:0});
return exploreVirtualViewportObserver;
}
function observeExploreVirtualContainer(container,syncAux = true){
if(!container || container.__exploreVirtualViewportObserved || exploreVirtualViewportObserverPaused)return;
const observer = ensureExploreVirtualViewportObserver();
if(!observer)return;
container.__exploreVirtualViewportObserved = true;
delete container.__exploreVirtualNearViewport;
observer.observe(container);
syncCarouselPaintRow(container);
if(syncAux && !explorePromoPaintTargets.size)syncExploreAuxPaint();
}
function unobserveExploreVirtualContainer(container){
if(!container)return;
clearCarouselPaintRow(container);
if(exploreVirtualViewportObserver && container.__exploreVirtualViewportObserved){
try{exploreVirtualViewportObserver.unobserve(container);}catch(e){}
}
container.__exploreVirtualViewportObserved = false;
delete container.__exploreVirtualNearViewport;
}
function isExploreVirtualViewportObserverActive(){
return !!exploreVirtualViewportObserver && !exploreVirtualViewportObserverPaused;
}
let exploreColdRenderOwner = null;
function cancelExploreVirtualColdRender(container){
const bootToken = container.__exploreVirtualBootLayoutToken;
container.__exploreVirtualBootLayoutToken = null;
if(bootToken)window.psnReleasePostEntryColdLayout?.(bootToken);
if(container.__exploreVirtualAfterPaint)clearTimeout(container.__exploreVirtualAfterPaint);
container.__exploreVirtualAfterPaint = 0;
container.__exploreVirtualLayoutObserver?.disconnect();
container.__exploreVirtualLayoutObserver = null;
if(exploreColdRenderOwner === container)exploreColdRenderOwner = null;
}
function cancelExploreVirtualReset(container){
const job=container.__exploreVirtualResetJob;
if(job){clearTimeout(job.timer);delete container.__exploreVirtualResetJob;}
if(container.__exploreVirtualResetFrame)cancelAnimationFrame(container.__exploreVirtualResetFrame);
container.__exploreVirtualResetFrame=0;
}
function cancelExploreVirtualPendingWork(container){
pendingBootExploreVirtualRows.delete(container);
const data = container.__exploreVirtualData;
const hadWork = container.__exploreVirtualFrame || container.__exploreVirtualAfterPaint || container.__exploreVirtualLayoutObserver || container.__exploreVirtualBootLayoutToken || container.__exploreVirtualPinTimer ||
container.__exploreVirtualResetJob || container.__exploreVirtualResetFrame || container.__exploreVirtualForcePending || data?.pinnedRange;
if(container.__exploreVirtualFrame)(container.__exploreVirtualSharedFrame?window.psnCancelScrollFrame:cancelAnimationFrame)(container.__exploreVirtualFrame);
cancelExploreVirtualColdRender(container);
if(container.__exploreVirtualResetJob||container.__exploreVirtualResetFrame){
cancelExploreVirtualReset(container);
delete container.dataset.exploreSkipNextReturnReveal;
}
if(container.__exploreVirtualPinTimer)clearTimeout(container.__exploreVirtualPinTimer);
container.__exploreVirtualFrame = container.__exploreVirtualResetFrame = container.__exploreVirtualPinTimer = 0;
if(data){
delete data.pinnedRange;
if(hadWork)data.viewportWindowDirty = true;
}
delete container.dataset.exploreReturnResetting;
container.__exploreVirtualForcePending = false;
}
function pauseExploreVirtualViewportObserver(){
cancelRecentlyVisitedLayout(true);
if(exploreVirtualViewportObserverPaused)return;
exploreVirtualViewportObserverPaused = true;
clearExploreAuxPaint();
if(exploreVirtualViewportObserver){
try{
exploreVirtualViewportObserver.disconnect();
exploreVirtualViewportObserver.takeRecords();
}catch(e){}
}
forEachExploreVirtualContainer(container =>{
cancelExploreVirtualPendingWork(container);
clearCarouselPaintRow(container);
container.__exploreVirtualViewportObserved = false;
delete container.__exploreVirtualNearViewport;
});
}
function resumeExploreVirtualViewportObserver(){
if(!exploreVirtualViewportObserverPaused)return;
exploreVirtualViewportObserverPaused = false;
forEachExploreVirtualContainer(container => observeExploreVirtualContainer(container,false));
syncExploreAuxPaint();
}
function escapeExploreHtmlText(value){
const text=String(value||'');
return /[&<>]/.test(text)?text.replace(/[&<>]/g,psnEscapeHtmlEntity):text;
}
function escapeExploreHtmlAttr(value){
const text=String(value||'');
return /[&<>"]/.test(text)?text.replace(/[&<>"]/g,psnEscapeHtmlEntity):text;
}
function escapeExploreJsValue(value){
return String(value || '').replace(/\\/g,'\\\\').replace(/'/g,"\\'");
}
const PSN_SERVER_CONTENT_LIMITS_CACHE_KEY = 'psn_server_content_limits_v1';
window.__psnServerContentLimits = window.__psnServerContentLimits && typeof window.__psnServerContentLimits === 'object'
? window.__psnServerContentLimits
:Object.create(null);
window.getPsnServerContentLimit = function(key){
const value = Math.floor(Number(window.__psnServerContentLimits && window.__psnServerContentLimits[key])|| 0);
return value > 0 ? value:0;
};
window.trimPsnServerLimitedArray = function(items,key){
const source = Array.isArray(items)? items:[];
const limit = window.getPsnServerContentLimit(key);
return limit > 0 ? source.slice(0,limit):source.slice();
};
window.getPsnServerLimitedArrayView = function(items,key){
const source = Array.isArray(items)? items:[];
const limit = window.getPsnServerContentLimit(key);
return limit > 0 && source.length > limit ? source.slice(0,limit):source;
};
window.applyPsnServerContentLimits = function(rawLimits ={}){
if(!rawLimits || typeof rawLimits !== 'object' || Array.isArray(rawLimits))return false;
const keys =['recentlyVisited','gamePlayersPage','socialHistory','trending','adminReports'];
let changed = false;
keys.forEach(key =>{
const value = Math.floor(Number(rawLimits[key])|| 0);
if(value <= 0 || window.__psnServerContentLimits[key]=== value)return;
window.__psnServerContentLimits[key]= value;
changed = true;
});
if(!changed)return false;
try{
const raw = JSON.stringify(window.__psnServerContentLimits);
if(typeof safeLocalStorageSet === 'function')safeLocalStorageSet(PSN_SERVER_CONTENT_LIMITS_CACHE_KEY,raw);
else localStorage.setItem(PSN_SERVER_CONTENT_LIMITS_CACHE_KEY,raw);
}catch(err){}
if(Array.isArray(window.recentlyVisitedGames))window.recentlyVisitedGames = window.getPsnServerLimitedArrayView(window.recentlyVisitedGames,'recentlyVisited');
if(Array.isArray(window.friendActivityItems))window.friendActivityItems = window.getPsnServerLimitedArrayView(window.friendActivityItems,'socialHistory');
if(Array.isArray(window.userNotificationItems))window.userNotificationItems = window.getPsnServerLimitedArrayView(window.userNotificationItems,'socialHistory');
if(Array.isArray(window.adminReports))window.adminReports = window.getPsnServerLimitedArrayView(window.adminReports,'adminReports');
if(window.__pendingTrendingData && typeof window.__pendingTrendingData === 'object'){
window.__pendingTrendingData.topDownloads = window.getPsnServerLimitedArrayView(window.__pendingTrendingData.topDownloads,'trending');
window.__pendingTrendingData.topWishlist = window.getPsnServerLimitedArrayView(window.__pendingTrendingData.topWishlist,'trending');
}
return true;
};
try{
const cachedLimits = JSON.parse(localStorage.getItem(PSN_SERVER_CONTENT_LIMITS_CACHE_KEY)|| '{}');
window.applyPsnServerContentLimits(cachedLimits);
}catch(err){}
function getRecentlyVisitedStorageKey(username = localStorage.getItem('psn_username')|| ''){
const safeUser = String(username || '').trim();
return safeUser && safeUser !== 'null' && safeUser !== 'undefined' ? `${safeUser}_psn_recently_visited_v1`:'';
}
function migrateRecentlyVisitedLegacyCache(username = localStorage.getItem('psn_username')|| ''){
const safeUser = String(username || '').trim();
const storageKey = getRecentlyVisitedStorageKey(safeUser);
if(!storageKey || localStorage.getItem(storageKey)!== null)return false;
const legacyKey = `${safeUser}_psn_continue_exploring_v1`;
let legacy = null;
try{legacy = JSON.parse(localStorage.getItem(legacyKey)|| 'null');}catch(e){legacy = null;}
if(!Array.isArray(legacy)|| !legacy.length)return false;
const migrated = normalizeRecentlyVisitedGames(legacy);
if(!migrated.length)return false;
safeLocalStorageSet(storageKey,JSON.stringify(migrated));
localStorage.removeItem(legacyKey);
window.recentlyVisitedGames = migrated;
const stamp = Date.now();
safeLocalStorageSet(`${safeUser}_${getProfileListTimestampStorageKey('recentlyvisited')}`,String(stamp));
if(typeof markPersistentProfileSyncPending === 'function')markPersistentProfileSyncPending('recentlyvisited',stamp,safeUser);
return true;
}
function getRecentlyVisitedItemKey(item){
if(!item)return '';
const category = typeof window.normalizeContentCategoryKey === 'function'
? window.normalizeContentCategoryKey(item.category || 'games','games')
:String(item.category || 'games').trim().toLowerCase();
const titleId = String(item.id || item.titleId || '').trim().toUpperCase();
const contentId = String(item.contentId || '').trim().toUpperCase();
const region = String(item.region || '').trim().toUpperCase();
const name = String(item.cleanName || item.name || '').trim().toLowerCase();
return buildRecentlyVisitedItemKey(category,titleId,contentId,region,name);
}
function buildRecentlyVisitedItemKey(category,titleId,contentId,region,name){
if(category !== 'games' && contentId && contentId !== 'MISSING')return `${category}|content:${contentId}`;
if(titleId && titleId !== 'MISSING')return `${category}|title:${titleId}|${region}${category !== 'games' ? `|${name}`:''}`;
if(contentId && contentId !== 'MISSING')return `${category}|content:${contentId}`;
return name ? `${category}|name:${name}|${region}`:'';
}
function getNormalizedRecentlyVisitedItemKey(item){
if(typeof item.category !== 'string')return getRecentlyVisitedItemKey(item);
return buildRecentlyVisitedItemKey(item.category || 'games',item.id,item.contentId,item.region,item.cleanName.toLowerCase());
}
function normalizeRecentlyVisitedGames(items,prepare = null){
const seen = new Set();
const normalized =[];
const source = Array.isArray(items)? items:[];
const limit = window.getPsnServerContentLimit('recentlyVisited');
for(let i = 0;i < source.length;i++){
if(!(i in source))continue;
const raw = prepare ? prepare(source[i]):source[i];
if(!raw || typeof raw !== 'object')continue;
const category = typeof window.normalizeContentCategoryKey === 'function'
? window.normalizeContentCategoryKey(raw.category || raw.rawCategory || 'games','games')
:String(raw.category || raw.rawCategory || 'games').trim().toLowerCase();
const item ={
id:String(raw.id || raw.titleId || '').trim().toUpperCase(),
contentId:String(raw.contentId || '').trim().toUpperCase(),
cleanName:String(raw.cleanName || raw.name || '').trim(),
cTag:String(raw.cTag || '').trim().toLowerCase(),
region:String(raw.region || '').trim().toUpperCase(),
category
};
const key = getNormalizedRecentlyVisitedItemKey(item);
if(!key || !item.cleanName || seen.has(key))continue;
seen.add(key);
normalized.push(item);
if(limit > 0 && normalized.length >= limit)break;
}
return normalized;
}
function restoreRecentlyVisitedServerCategories(serverItems,username){
let cached =[];
try{cached = JSON.parse(localStorage.getItem(getRecentlyVisitedStorageKey(username))|| '[]');}catch(e){}
const known = new Map();
const getKeys = item =>{
const contentId = String(item.contentId || '').trim().toUpperCase();
const id = String(item.id || item.titleId || '').trim().toUpperCase();
const region = String(item.region || '').trim().toUpperCase();
const name = String(item.cleanName || item.name || '').trim().toLowerCase();
return[contentId && contentId !== 'MISSING' ? `content:${contentId}`:'',id && name ? `title:${id}|${region}|${name}`:''].filter(Boolean);
};
for(const item of normalizeRecentlyVisitedGames(cached)){
for(const key of getKeys(item)){
if(!known.has(key))known.set(key,item.category);
else if(known.get(key)!== item.category)known.set(key,null);
}
}
return normalizeRecentlyVisitedGames(serverItems,raw =>{
if(!raw || typeof raw !== 'object')return raw;
const category = window.normalizeContentCategoryKey(raw.category || raw.rawCategory || 'games','games');
if(category !== 'games')return raw;
const keys = getKeys(raw);
const matches = keys.map(key => known.get(key)).filter(Boolean);
const savedCategory = matches.length && matches.every(value => value === matches[0])? matches[0]:null;
return savedCategory && savedCategory !== 'games' ?{...raw,category:savedCategory}:raw;
});
}
function readRecentlyVisitedGames(){
if(Array.isArray(window.recentlyVisitedGames))return normalizeRecentlyVisitedGames(window.recentlyVisitedGames);
const storageKey = getRecentlyVisitedStorageKey();
if(!storageKey)return[];
migrateRecentlyVisitedLegacyCache();
let parsed =[];
try{parsed = JSON.parse(localStorage.getItem(storageKey)|| '[]');}catch(e){parsed =[];}
const normalized = normalizeRecentlyVisitedGames(parsed);
window.recentlyVisitedGames = normalized;
return normalized;
}
function clearRecentlyVisitedVirtualState(container){
if(!container)return;
unobserveExploreVirtualContainer(container);
exploreVirtualContainers.delete(container);
cancelExploreVirtualPendingWork(container);
container.__exploreVirtualData = null;
delete container.dataset.exploreVirtual;
delete container.dataset.exploreVirtualStart;
delete container.dataset.exploreVirtualEnd;
}
function buildRecentlyVisitedPlaceholderHTML(index){
return `<div class="game-card no-anim recently-visited-placeholder" data-recently-visited-placeholder="${index}" aria-hidden="true">
			<div class="game-img-container">
				<div class="recently-visited-placeholder-cover">
					<div class="recently-visited-placeholder-icon"><i class="fas fa-compass"></i></div>
				</div>
			</div>
			<div class="game-info" style="padding: 10px; min-height: 0;">
				<div style="display: flex; flex-direction: column; justify-content: space-between; height: 100%;">
					<div>
						<strong>Keep Exploring</strong>
						<div class="game-meta-info"><span>Explore more content</span></div>
					</div>
					<div style="margin-top: 12px; display: flex; align-items: center; gap: 6px;">
						<span style="font-size: 10px; font-weight: 800; color: rgba(255,255,255,.24); letter-spacing: 1.2px;">RECENTLY VISITED</span>
					</div>
				</div>
			</div>
		</div>`;
}
function syncRecentlyVisitedDiscoverCards(){
const section = document.getElementById('recently-visited-section');
const guidesCard = document.getElementById('recently-visited-guides-card');
const videosCard = document.getElementById('recently-visited-videos-card');
const isDesktopSplit = !(window.matchMedia && window.matchMedia('(max-width: 1024px)').matches);
const sectionVisible = !!(section && section.style.display !== 'none');
const display =(!isDesktopSplit || sectionVisible)? 'flex':'none';
const leftCol = section ? section.closest('.explore-left-col'):null;
const leftActive = isDesktopSplit && sectionVisible;
if(leftCol && leftCol.classList.contains('recently-visited-active')!== leftActive)leftCol.classList.toggle('recently-visited-active',leftActive);
if(guidesCard && guidesCard.style.display !== display)guidesCard.style.display = display;
if(videosCard && videosCard.style.display !== display)videosCard.style.display = display;
}
function syncRecentlyVisitedPlaceholders(){
const container = document.getElementById('recently-visited-grid');
if(!container)return false;
const realCount = Math.max(0,Number(container.dataset.recentlyVisitedRealCount || 0));
const placeholders = container.querySelectorAll(':scope > .recently-visited-placeholder');
if(!realCount){
for(const node of placeholders)node.remove();
if(container.classList.contains('recently-visited-placeholder-filled'))container.classList.remove('recently-visited-placeholder-filled');
delete container.dataset.recentlyVisitedLayoutSignature;
return true;
}
const exploreView = document.getElementById('view-explore');
const exploreVisible = !exploreView || exploreView.style.display !== 'none';
const measuredWidth = exploreVisible ? container.clientWidth:0;
if(!measuredWidth){
window.__recentlyVisitedLayoutDirty = true;
return false;
}
const style = getComputedStyle(container);
const gap = parseFloat(style.columnGap || style.gap)|| EXPLORE_VIRTUAL_DEFAULT_GAP;
const isMobile = window.matchMedia && window.matchMedia('(max-width: 768px)').matches;
const cardWidth = isMobile ? EXPLORE_VIRTUAL_MOBILE_CARD_WIDTH:EXPLORE_VIRTUAL_DESKTOP_CARD_WIDTH;
const step = Math.max(1,cardWidth + gap);
const atStart =(Number(container.scrollLeft)|| 0)<= 2;
const visibleSlots = Math.max(1,Math.ceil((measuredWidth + gap)/ step));
const placeholderCount = Math.max(0,visibleSlots - realCount);
const needsScroll = realCount > visibleSlots;
const layoutSignature = `${realCount}|${visibleSlots}|${placeholderCount}|${needsScroll ? 1:0}`;
if(placeholders.length > placeholderCount){
for(let i = placeholderCount;i < placeholders.length;i++)placeholders[i].remove();
}else if(placeholders.length < placeholderCount){
let html = '';
for(let i = placeholders.length;i < placeholderCount;i++)html += buildRecentlyVisitedPlaceholderHTML(i);
container.insertAdjacentHTML('beforeend',html);
}
const shouldFill = !needsScroll;
if(container.classList.contains('recently-visited-placeholder-filled')!== shouldFill)container.classList.toggle('recently-visited-placeholder-filled',shouldFill);
const wrapper = container.closest('.carousel-wrapper');
if(wrapper){
let leftArrow = null;
let rightArrow = null;
for(const child of wrapper.children){
if(!child?.classList?.contains('scroll-arrow'))continue;
if(child.classList.contains('left-arrow'))leftArrow = child;
else if(child.classList.contains('right-arrow'))rightArrow = child;
}
if(atStart){
if(leftArrow){
if(leftArrow.classList.contains('carousel-arrow-visible'))leftArrow.classList.remove('carousel-arrow-visible');
if(leftArrow.getAttribute('aria-hidden')!== 'true'){
window.releasePsnHiddenArrowFocus?.(leftArrow);
leftArrow.setAttribute('aria-hidden','true');
}
if(leftArrow.tabIndex !== -1)leftArrow.tabIndex = -1;
}
if(rightArrow){
if(rightArrow.classList.contains('carousel-arrow-visible')!== needsScroll)rightArrow.classList.toggle('carousel-arrow-visible',needsScroll);
const hidden = needsScroll ? 'false':'true',tabIndex = needsScroll ? 0:-1;
if(rightArrow.getAttribute('aria-hidden')!== hidden){
if(!needsScroll)window.releasePsnHiddenArrowFocus?.(rightArrow);
rightArrow.setAttribute('aria-hidden',hidden);
}
if(rightArrow.tabIndex !== tabIndex)rightArrow.tabIndex = tabIndex;
}
}
}
if(container.dataset.recentlyVisitedLayoutSignature !== layoutSignature)container.dataset.recentlyVisitedLayoutSignature = layoutSignature;
return{atStart};
}
function syncRecentlyVisitedLayout(){
const layoutReady = syncRecentlyVisitedPlaceholders();
syncRecentlyVisitedDiscoverCards();
syncExploreAuxPaint();
if(!layoutReady){
window.__recentlyVisitedLayoutDirty = true;
return false;
}
window.__recentlyVisitedLayoutDirty = false;
const container = document.getElementById('recently-visited-grid');
if(container && layoutReady.atStart === false && document.body?.classList.contains('psn-home-interactive')&& typeof window.syncCarouselArrowState === 'function'){
requestAnimationFrame(()=>{
if(container.isConnected)window.syncCarouselArrowState(container);
});
}
return true;
}
let recentLayoutObserver = null,recentLayoutFrame = 0,recentLayoutFallback = 0;
function cancelRecentlyVisitedLayout(markDirty=false){
if(recentLayoutObserver){recentLayoutObserver.disconnect();recentLayoutObserver = null;}
if(recentLayoutFrame)cancelAnimationFrame(recentLayoutFrame);
if(recentLayoutFallback)clearTimeout(recentLayoutFallback);
recentLayoutFrame = recentLayoutFallback = 0;
if(markDirty)window.__recentlyVisitedLayoutDirty = true;
}
function scheduleRecentlyVisitedLayout(container){
if(!container)return;
if(document.hidden||window.psnHasHiddenLayoutAncestor(container)){cancelRecentlyVisitedLayout(true);return;}
if(recentLayoutObserver || recentLayoutFrame)return;
const run =()=>{
cancelRecentlyVisitedLayout();
if(!document.hidden&&container.isConnected && !window.psnHasHiddenLayoutAncestor(container))syncRecentlyVisitedLayout();
else window.__recentlyVisitedLayoutDirty = true;
};
if(typeof ResizeObserver === 'function'){
recentLayoutObserver = new ResizeObserver(run);
recentLayoutObserver.observe(container);
recentLayoutFallback = setTimeout(run,150);
}else recentLayoutFrame = requestAnimationFrame(()=>{recentLayoutFrame = requestAnimationFrame(run);});
}
document.addEventListener('visibilitychange',()=>{
if(document.hidden)cancelRecentlyVisitedLayout(true);
else if(window.__recentlyVisitedLayoutDirty){
const container=document.getElementById('recently-visited-grid');
if(container&&!window.psnHasHiddenLayoutAncestor(container))scheduleRecentlyVisitedLayout(container);
}
},{passive:true});
function getLiveRenderComparableRaw(value){
try{return typeof value === 'string' ? value:JSON.stringify(value == null ? null:value);}
catch(err){return String(value == null ? '':value);}
}
window.areLiveRenderValuesEqual = function(left,right){
return left === right || getLiveRenderComparableRaw(left)=== getLiveRenderComparableRaw(right);
};
window.getLiveRenderSignature = function(value){
const raw = getLiveRenderComparableRaw(value);
let hash = 2166136261;
for(let i = 0;i < raw.length;i++){
hash ^= raw.charCodeAt(i);
hash = Math.imul(hash,16777619);
}
return(hash >>> 0).toString(36);
};
const LIVE_RENDER_ATTR_ENTITIES ={'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'};
window.escapeLiveRenderAttr = function(value){
return String(value == null ? '':value).replace(/[&<>"]/g,ch => LIVE_RENDER_ATTR_ENTITIES[ch]);
};
window.captureLiveRenderNodes = function(container,selector = ':scope > [data-live-render-key]',options = {}){
if(!container)return null;
const nodes = new Map();
container.querySelectorAll(selector).forEach(node =>{
const key = String(node.dataset.liveRenderKey || '').trim();
if(key && !nodes.has(key))nodes.set(key,node);
});
// The Wishlist grid is not itself a scroll container; its main ancestor
// owns the scroll position. Other callers retain the original snapshot.
return options.captureScroll === false ? {nodes} : {nodes,scrollTop:container.scrollTop,scrollLeft:container.scrollLeft};
};
window.restoreLiveRenderNodes = function(container,snapshot,selector = ':scope > [data-live-render-key]',options ={}){
if(!container || !snapshot || !(snapshot.nodes instanceof Map)|| !snapshot.nodes.size)return 0;
let reused = 0;
container.querySelectorAll(selector).forEach(nextNode =>{
const key = String(nextNode.dataset.liveRenderKey || '').trim();
const previousNode = key ? snapshot.nodes.get(key):null;
if(!previousNode)return;
const previousSignature = String(previousNode.dataset.liveRenderSignature || '');
const nextSignature = String(nextNode.dataset.liveRenderSignature || '');
let shouldReuse = !!(previousSignature && nextSignature && previousSignature === nextSignature);
if(typeof options.onReuse === 'function'){
const decision = options.onReuse(previousNode,nextNode,key,shouldReuse);
if(decision === true)shouldReuse = true;
else if(decision === false)shouldReuse = false;
}
if(!shouldReuse)return;
const nextTileIndex = nextNode.style && nextNode.style.getPropertyValue ? nextNode.style.getPropertyValue('--tile-idx'):'';
if(nextTileIndex && previousNode.style && previousNode.style.setProperty && previousNode.style.getPropertyValue('--tile-idx')!== nextTileIndex)previousNode.style.setProperty('--tile-idx',nextTileIndex);
if(options.markReused === true && previousNode.dataset.liveRenderReused !== '1')previousNode.dataset.liveRenderReused = '1';
const resolvedSignature = nextSignature || previousSignature;
if(previousNode.dataset.liveRenderSignature !== resolvedSignature)previousNode.dataset.liveRenderSignature = resolvedSignature;
nextNode.replaceWith(previousNode);
reused++;
});
if(options.preserveScroll === true){
container.scrollTop = snapshot.scrollTop;
container.scrollLeft = snapshot.scrollLeft;
}
return reused;
};
window.clearLiveRenderReuseMarks = function(container){
if(!container)return;
container.querySelectorAll('[data-live-render-reused="1"]').forEach(node => delete node.dataset.liveRenderReused);
};
window.getLiveRenderMatches = function(root,selector = '[data-live-render-key]'){
if(!root || typeof root.querySelectorAll !== 'function')return[];
const rawSelector = String(selector || '[data-live-render-key]').trim();
const directMatch = rawSelector.match(/^:scope\s*>\s*(.+)$/);
const query = directMatch ? directMatch[1]:rawSelector;
if(directMatch && root.children && /^(?:[.#][\w-]+|\[[\w-]+\])+$/.test(query)){
const result=[];
if(query==='[data-live-render-key]'){
for(const node of root.children)if(node.hasAttribute('data-live-render-key'))result.push(node);
}else for(const node of root.children)if(node.matches(query))result.push(node);
return result;
}
const matches = Array.from(root.querySelectorAll(query));
return directMatch ? matches.filter(node => node.parentNode === root):matches;
};
window.reconcileLiveRenderFragment = function(container,fragment,selector = '[data-live-render-key]',options ={}){
if(!container || !fragment)return{reused:0,inserted:0,removed:0};
const previousNodes = new Map();
window.getLiveRenderMatches(container,selector).forEach(node =>{
const key = String(node.dataset.liveRenderKey || '').trim();
if(key && !previousNodes.has(key))previousNodes.set(key,node);
});
const oldKeys = new Set(previousNodes.keys());
const nextNodes = window.getLiveRenderMatches(fragment,selector);
const reusedByNextNode = new Map();
let reused = 0;
let inserted = 0;
nextNodes.forEach(nextNode =>{
const key = String(nextNode.dataset.liveRenderKey || '').trim();
const previousNode = key ? previousNodes.get(key):null;
if(!previousNode){if(key)inserted++;return;}
const previousSignature = String(previousNode.dataset.liveRenderSignature || '');
const nextSignature = String(nextNode.dataset.liveRenderSignature || '');
let shouldReuse = !!(previousSignature && nextSignature && previousSignature === nextSignature);
if(typeof options.onReuse === 'function'){
const decision = options.onReuse(previousNode,nextNode,key,shouldReuse);
if(decision === true)shouldReuse = true;
else if(decision === false)shouldReuse = false;
}
if(!shouldReuse)return;
const nextTileIndex = nextNode.style && nextNode.style.getPropertyValue ? nextNode.style.getPropertyValue('--tile-idx'):'';
if(nextTileIndex && previousNode.style && previousNode.style.setProperty && previousNode.style.getPropertyValue('--tile-idx')!== nextTileIndex)previousNode.style.setProperty('--tile-idx',nextTileIndex);
if(options.markReused === true && previousNode.dataset.liveRenderReused !== '1')previousNode.dataset.liveRenderReused = '1';
const resolvedSignature = nextSignature || previousSignature;
if(previousNode.dataset.liveRenderSignature !== resolvedSignature)previousNode.dataset.liveRenderSignature = resolvedSignature;
reusedByNextNode.set(nextNode,previousNode);
oldKeys.delete(key);
reused++;
});
const preserveScroll = options.preserveScroll === true;
// No retained nodes: one fragment write preserves order, emits a single
// insertion/replacement record, and avoids per-row live DOM operations.
if(reused===0&&typeof container.replaceChildren==='function'&&(fragment.nodeType===11||container.ownerDocument?.createDocumentFragment)){
if(!container.firstChild&&!fragment.firstChild)return{reused,inserted,removed:oldKeys.size};
const scrollTop=preserveScroll?container.scrollTop:0;
const scrollLeft=preserveScroll?container.scrollLeft:0;
// Some search paths stage in a detached DIV instead of a DocumentFragment.
let replacement=fragment;
if(fragment.nodeType!==11){
replacement=container.ownerDocument.createDocumentFragment();
while(fragment.firstChild)replacement.appendChild(fragment.firstChild);
}
container.replaceChildren(replacement);
if(preserveScroll){
if(container.scrollTop!==scrollTop)container.scrollTop=scrollTop;
if(container.scrollLeft!==scrollLeft)container.scrollLeft=scrollLeft;
}
return{reused,inserted,removed:oldKeys.size};
}
const desiredNodes =[];
fragment.childNodes.forEach(node => desiredNodes.push(reusedByNextNode.get(node)|| node));
// Reuse callbacks have already run. If the child sequence is identical,
// reconciliation performs no structural writes, so no scroll snapshot or
// restoration is needed. Do not flush layout just to compare offsets.
if(preserveScroll && container.childNodes.length === desiredNodes.length &&
desiredNodes.every((node,index)=>node === container.childNodes[index])){
return{reused,inserted,removed:oldKeys.size};
}
const scrollTop = preserveScroll ? container.scrollTop:0;
const scrollLeft = preserveScroll ? container.scrollLeft:0;
let cursor = container.firstChild;
for(let i=0;i<desiredNodes.length;){
const node=desiredNodes[i++];
if(node===cursor){cursor=cursor.nextSibling;continue;}
// Group consecutive new rows without detaching any retained live node.
if(node.parentNode===fragment&&i<desiredNodes.length&&desiredNodes[i].parentNode===fragment&&container.ownerDocument?.createDocumentFragment){
const group=container.ownerDocument.createDocumentFragment();
group.appendChild(node);
while(i<desiredNodes.length&&desiredNodes[i].parentNode===fragment)group.appendChild(desiredNodes[i++]);
container.insertBefore(group,cursor);
continue;
}
container.insertBefore(node,cursor);
cursor=node.nextSibling;
}
while(cursor){
const next = cursor.nextSibling;
cursor.remove();
cursor = next;
}
if(preserveScroll){
if(container.scrollTop !== scrollTop)container.scrollTop = scrollTop;
if(container.scrollLeft !== scrollLeft)container.scrollLeft = scrollLeft;
}
return{reused,inserted,removed:oldKeys.size};
};
window.reconcileLiveRenderHtml = function(container,html,selector = '[data-live-render-key]',options ={}){
if(!container)return{reused:0,inserted:0,removed:0};
const template = document.createElement('template');
template.innerHTML = String(html || '');
return window.reconcileLiveRenderFragment(container,template.content,selector,options);
};
const RECENT_EXPLORE_CARD_INDEX_INPUT = 13;
let recentBootIdentityCache = new Map();
let recentIdentityRevision=-1,recentIdentitySession=-1;
function resetRecentIdentityCacheIfStale(){
const revision=Number(window.__psnStoreCacheRevision||0);
const session=Number(window.__psnAccountSessionGeneration||0);
if(revision!==recentIdentityRevision||session!==recentIdentitySession){
recentIdentityRevision=revision;recentIdentitySession=session;recentBootIdentityCache.clear();
}
}
function createRecentlyVisitedBootLookup(savedItems){
resetRecentIdentityCacheIfStale();
const revision=recentIdentityRevision,session=recentIdentitySession;
const key=value=>String(value||'').trim().toUpperCase();
const requests=new Map(),jobs=[];
// Catalog rows commonly expose the same ID under two field names.
function capture(raw,wanted,found,entry){
if(!raw||!wanted.size)return;
const id=key(raw);
if(wanted.delete(id))found.set(id,entry);
}
const idsOf=item=>key(item.id||item.titleId||item.titleID||item.titleid);
const contentOf=item=>key(item.contentId||item.contentID);
for(const item of savedItems){
const category=item.category||'games';
let request=requests.get(category);
if(!request)requests.set(category,request={ids:new Set(),contents:new Set()});
const id=idsOf(item),content=contentOf(item);
if(id)request.ids.add(id);if(content)request.contents.add(content);
}
for(const category of recentBootIdentityCache.keys())if(!requests.has(category)||recentBootIdentityCache.get(category).bucket!==window.psnStoreCache?.[category])recentBootIdentityCache.delete(category);
for(const[category,request]of requests){
const bucket=window.psnStoreCache?.[category];
if(!Array.isArray(bucket)||!bucket.length)continue;
const lookup=window.getPsnStoreExactCategoryLookup?.(category);
const signature=JSON.stringify([Array.from(request.ids),Array.from(request.contents)]);
let cache=recentBootIdentityCache.get(category);
if(cache&&cache.bucket===bucket&&cache.length===bucket.length&&cache.signature===signature&&cache.lookup===lookup){
request.cache=cache;continue;
}
const maps=lookup?.peekIdentityMaps?.()||{};
const ids=new Map(),contents=new Map(),wantedIds=new Set(request.ids),wantedContents=new Set(request.contents);
// Retain only overlapping requested IDs from the previous sparse result,
// including known misses. A new visited item needn't rescan the old ones.
if(cache&&cache.bucket===bucket&&cache.length===bucket.length&&cache.lookup===lookup){
for(const id of wantedIds)if(cache.ids.has(id)){ids.set(id,cache.ids.get(id));wantedIds.delete(id);}
for(const id of wantedContents)if(cache.contents.has(id)){contents.set(id,cache.contents.get(id));wantedContents.delete(id);}
}
if(maps.idMap){for(const id of wantedIds)ids.set(id,maps.idMap.get(id)?.item||null);wantedIds.clear();}
if(maps.contentMap){for(const id of wantedContents)contents.set(id,maps.contentMap.get(id)?.item||null);wantedContents.clear();}
cache={bucket,length:bucket.length,signature,lookup,ids,contents};
jobs.push({category,request,cache,wantedIds,wantedContents,cursor:0});
}
let jobIndex=0;
const current=job=>Number(window.__psnStoreCacheRevision||0)===revision&&Number(window.__psnAccountSessionGeneration||0)===session&&window.psnStoreCache?.[job.category]===job.cache.bucket&&job.cache.length===job.cache.bucket.length&&
window.getPsnStoreExactCategoryLookup?.(job.category)===job.cache.lookup;
return{
step(budget=Infinity,maxRows=Infinity){
const timed=Number.isFinite(budget),limited=Number.isFinite(maxRows);
const started=timed?performance.now():0;let rows=0;
while(jobIndex<jobs.length){
const job=jobs[jobIndex],{cache,wantedIds,wantedContents}=job;
if(!current(job)){jobIndex++;continue;}
// A different consumer may have finished these exact maps during a
// yielded boot scan. Adopt completed maps, never request their construction.
const maps=cache.lookup?.peekIdentityMaps?.()||{};
if(maps.idMap&&wantedIds.size){for(const id of wantedIds)cache.ids.set(id,maps.idMap.get(id)?.item||null);wantedIds.clear();}
if(maps.contentMap&&wantedContents.size){for(const id of wantedContents)cache.contents.set(id,maps.contentMap.get(id)?.item||null);wantedContents.clear();}
while(job.cursor<cache.length&&(wantedIds.size||wantedContents.size)){
const entry=cache.bucket[job.cursor++];
if(entry){
if(wantedIds.size){
const id=entry.id,alt=entry.titleId;
capture(id,wantedIds,cache.ids,entry);
if(alt!==id)capture(alt,wantedIds,cache.ids,entry);
if(entry.titleID)capture(entry.titleID,wantedIds,cache.ids,entry);
if(entry.titleid)capture(entry.titleid,wantedIds,cache.ids,entry);
}
if(wantedContents.size){
capture(entry.contentId,wantedContents,cache.contents,entry);
if(entry.contentID&&entry.contentID!==entry.contentId)capture(entry.contentID,wantedContents,cache.contents,entry);
}
}
++rows;
// A synchronous scan has no deadline; avoid calling the clock per
// catalog row. Sliced boot work retains the exact row limit.
if((limited&&rows>=maxRows)||(timed&&(rows&31)===0&&performance.now()-started>=budget))return false;
}
if(current(job)){
// A completed scan proves these remaining requested IDs do not exist.
for(const id of wantedIds)cache.ids.set(id,null);
for(const id of wantedContents)cache.contents.set(id,null);
recentBootIdentityCache.set(job.category,cache);job.request.cache=cache;
}
jobIndex++;
}
return true;
},
resolve(){
return savedItems.map(item=>{
const category=item.category||'games',cache=requests.get(category)?.cache;
if(!cache)return item;
const match=cache.contents.get(contentOf(item))||cache.ids.get(idsOf(item));
return match?Object.assign({},item,match,{category,__storeUnavailable:false}):Object.assign({},item,{__storeUnavailable:true});
});
}
};
}
function resolveRecentlyVisitedBootItems(savedItems){
const job=createRecentlyVisitedBootLookup(savedItems);job.step();return job.resolve();
}
async function prepareRecentlyVisitedBootLookups(session){
if(!isPsnAccountSessionCurrent(session)||!isRecentlyVisitedVisible())return;
const job=createRecentlyVisitedBootLookup(readRecentlyVisitedGames());
while(!job.step(5,400)){
await new Promise(resolve=>setTimeout(resolve,0));
if(!isPsnAccountSessionCurrent(session))return;
}
}
window.addEventListener('psn-main-interactivity-change',resetRecentIdentityCacheIfStale);
window.renderRecentlyVisited = function(){
const section = document.getElementById('recently-visited-section');
const container = document.getElementById('recently-visited-grid');
if(!section || !container)return;
if(typeof isRecentlyVisitedVisible === 'function' && !isRecentlyVisitedVisible()){
section.style.display = 'none';
clearCarouselPaintRow(container);
syncRecentlyVisitedDiscoverCards();
return;
}
const traceRecent = window.psnEntryTraceActive?.()=== true;
const recentStarted = traceRecent ? performance.now():0;
let recentCheckpoint = recentStarted;
const recentStages=[];
const recentMark = name =>{if(traceRecent){const now=performance.now();recentStages.push(name+' '+(now-recentCheckpoint).toFixed(1)+'ms');recentCheckpoint=now;}};
const recentReport =()=>{if(traceRecent&&performance.now()-recentStarted>=40)console.log('[PSN PERF] Recently visited stages: '+recentStages.join(' | '));};
const savedItems = readRecentlyVisitedGames();
const availabilityReady = window.__wishlistCanonicalReady === true;
// Recently Visited needs only its saved exact IDs, not the two full
// category indexes. Reuse the sparse boot lookup for subsequent entries
// as well; fresh markup still reads current title/cover information.
const resolvedItems=availabilityReady&&typeof window.findSavedStoreItemExact==='function'
?resolveRecentlyVisitedBootItems(savedItems):savedItems;
const items =(typeof window.hasStoreContentBlocks === 'function' && window.hasStoreContentBlocks())
? resolvedItems.filter(item => !window.isStoreContentBlocked(item,item &&(item.category || item.rawCategory)|| 'games'))
:resolvedItems;
recentMark('history and catalog resolution');
if(!availabilityReady && savedItems.length && typeof window.ensureWishlistCanonicalDataInBackground === 'function' && !isPsnAccountSessionCurrent(window.__recentlyVisitedAvailabilityRefreshPending)){
const session=capturePsnAccountSession();
const current=()=>window.__recentlyVisitedAvailabilityRefreshPending===session&&isPsnAccountSessionCurrent(session);
const done=()=>{if(window.__recentlyVisitedAvailabilityRefreshPending===session)window.__recentlyVisitedAvailabilityRefreshPending=false;};
window.__recentlyVisitedAvailabilityRefreshPending=session;
window.ensureWishlistCanonicalDataInBackground().then(ready =>{
if(!ready||!current()){done();return;}
const refresh=async()=>{
try{
if(!current())return;
await prepareRecentlyVisitedBootLookups(session);
if(current())window.renderRecentlyVisited?.();
}catch(err){console.warn('[System] Recently visited refresh skipped.',err);}
finally{done();}
};
if(window.psnEntryVisualBusy?.()&&typeof runWhenBootVisualSettled==='function')runWhenBootVisualSettled(refresh);
else refresh();
}).catch(done);
}
if(!items.length){
section.style.display = 'none';
if(container.__recentlyVisitedRenderCache?.length || container.children.length){
clearRecentlyVisitedVirtualState(container);
container.innerHTML = '';
container.scrollLeft = 0;
}
container.__recentlyVisitedRenderCache =[];
container.dataset.recentlyVisitedRealCount = '0';
container.classList.remove('recently-visited-placeholder-filled');
syncRecentlyVisitedDiscoverCards();
return;
}
const previousCache = container.__recentlyVisitedRenderCache ||[];
const nextCache = items.map((item,index)=>{
const key = `recent:${getRecentlyVisitedItemKey(item)}`;
const previous = previousCache[index];
const memo = previous?.key === key ? previous:{key};
buildExploreCardHTML(item,item.category || 'games',index,false,true,false,memo);
return memo;
});
recentMark('card markup');
const slots =[];
for(const child of container.children)if(child.classList.contains('explore-snap-slot'))slots.push(child);
const keepScroll = slots.length === items.length && slots.every((slot,index)=> slot.dataset.liveRenderKey === nextCache[index].key);
const firstBootMount = !document.body?.classList.contains('psn-home-interactive')&& !previousCache.length && !slots.length;
const unchangedRow=keepScroll && previousCache.length === nextCache.length && nextCache.every((memo,index)=> memo === previousCache[index]&& slots[index].firstElementChild?.classList.contains('game-card')&& slots[index].__psnRecentCardHtml === memo.html);
// Only changed rows reconcile or restore scroll. Keep the previous visibility
// check before showing a changed section, but skip it on the retained row.
const preserveRecentScroll = !unchangedRow && keepScroll && !window.psnHasHiddenLayoutAncestor(container);
if(section.style.display !== '')section.style.display = '';
if(container.dataset.recentlyVisitedRealCount !== String(items.length))container.dataset.recentlyVisitedRealCount = String(items.length);
if(unchangedRow){
scheduleRecentlyVisitedLayout(container);
recentMark('unchanged row');recentReport();
return;
}
clearRecentlyVisitedVirtualState(container);
container.querySelectorAll('.recently-visited-placeholder').forEach(node => node.remove());
const recentTemplate = document.createElement('template');
// On a structurally stable, uniquely keyed row the reconciler always reuses
// intact cards with identical markup. Parse only changed cards; keep a keyed
// empty shell for the others. Full markup remains the fallback for other paths.
const canReuseRecentShells = keepScroll && typeof window.reconcileLiveRenderFragment === 'function'
&& new Set(nextCache.map(memo=>memo.key.trim())).size === nextCache.length
&& slots.every(slot=>slot.parentElement === container);
recentTemplate.innerHTML = nextCache.map((memo,index)=>{
const previous = canReuseRecentShells ? slots[index] : null;
const retain = previous?.firstElementChild?.classList.contains('game-card') && previous.__psnRecentCardHtml === memo.html;
return `<div class="explore-snap-slot">${retain ? '' : memo.html}</div>`;
}).join('');
window.getLiveRenderMatches(recentTemplate.content,':scope > .explore-snap-slot').forEach((slot,index)=>{
const item = items[index];
if(!item)return;
slot.dataset.liveRenderKey = nextCache[index].key;
slot.__psnRecentCardHtml = nextCache[index].html;
slot.__psnRecentCardInputs = nextCache[index].inputs;
});
if(typeof window.reconcileLiveRenderFragment === 'function'){
window.reconcileLiveRenderFragment(container,recentTemplate.content,':scope > .explore-snap-slot[data-live-render-key]',{
preserveScroll:preserveRecentScroll,
onReuse:(previous,next)=>{
const card = previous.firstElementChild;
if(!card?.classList.contains('game-card'))return false;
if(previous.__psnRecentCardHtml === next.__psnRecentCardHtml)return true;
const before = previous.__psnRecentCardInputs;
const after = next.__psnRecentCardInputs;
if(!before || !after || before.length !== after.length || !before.every((value,i)=> i === RECENT_EXPLORE_CARD_INDEX_INPUT || value === after[i]))return false;
const index = next.firstElementChild.dataset.exploreIndex;
card.dataset.exploreIndex = index;
card.style.setProperty('--tile-idx',index);
previous.__psnRecentCardHtml = next.__psnRecentCardHtml;
previous.__psnRecentCardInputs = after;
return true;
}
});
}else{
const oldLeft = preserveRecentScroll ? container.scrollLeft:0;
container.replaceChildren(recentTemplate.content);
if(preserveRecentScroll)container.scrollLeft = oldLeft;
}
if(!keepScroll && !firstBootMount)container.scrollLeft = 0;
container.__recentlyVisitedRenderCache = nextCache;
recentMark('row reconciliation');
const loadedCovers = Array.from(container.querySelectorAll('.game-img')).filter(img => img.complete && img.naturalWidth > 0 && !img.hasAttribute('data-loaded'));
if(loadedCovers.length)requestAnimationFrame(()=>{
for(const img of loadedCovers){
if(!img.isConnected || !container.contains(img)|| !img.complete || !img.naturalWidth || img.hasAttribute('data-loaded'))continue;
try{if(typeof markCoverLoaded === 'function')markCoverLoaded(img);}catch(e){}
}
});
scheduleRecentlyVisitedLayout(container);
recentMark('cover and layout scheduling');recentReport();
};
const psnResizeFrameTasks = window.__psnResizeFrameTasks ||(window.__psnResizeFrameTasks = new Set());
const psnResizeTaskNames = new WeakMap();
if(!window.__psnResizeFrameDispatcherAttached){
window.__psnResizeFrameDispatcherAttached = true;
let resizeDirty = false,batch = null,cursor = 0,settleTimer = 0;
const viewportKey =()=>[window.innerWidth,window.innerHeight,window.devicePixelRatio || 1].join('|');
let lastViewport = viewportKey(),batchViewport = '';
const canRun =()=> !document.hidden && !window.psnEntryVisualBusy()&& document.body?.classList.contains('psn-home-interactive');
const run =()=>{
window.__psnResizeFrame = 0;
if(!canRun())return;
if(!batch || batchViewport !== lastViewport){
if(!resizeDirty)return;
batch = Array.from(psnResizeFrameTasks);
cursor = 0;
batchViewport = lastViewport;
resizeDirty = false;
}
const task = batch[cursor++];
if(task){
const started = performance.now();
try{task();}catch(err){console.warn('[Resize]',err);}
finally{
const name='Resize: '+(psnResizeTaskNames.get(task)|| task.name || 'unnamed');
window.psnTraceEntryBootWork?.(name,started,performance.now());
window.psnReportSlowLayoutTask(name,started);
}
}
if(cursor >= batch.length){batch = null;cursor = 0;}
if(batch || resizeDirty)queue();
};
const queue =()=>{
if(!canRun()|| settleTimer || window.__psnResizeFrame ||(!batch && !resizeDirty))return;
window.__psnResizeFrame = requestAnimationFrame(run);
};
const onResize =()=>{
const next = viewportKey();
if(next === lastViewport)return;
lastViewport = next;
resizeDirty = true;
if(window.__psnResizeFrame){cancelAnimationFrame(window.__psnResizeFrame);window.__psnResizeFrame = 0;}
if(settleTimer)clearTimeout(settleTimer);
settleTimer = setTimeout(()=>{settleTimer = 0;queue();},80);
};
window.addEventListener('resize',onResize,{passive:true});
window.addEventListener('psn-entry-visual-settled',queue);
document.addEventListener('visibilitychange',()=>{if(!document.hidden){onResize();queue();}});
window.addEventListener('psn-main-interactivity-change',()=>{
if(document.body?.classList.contains('psn-home-interactive')){onResize();queue();}
else{
resizeDirty = resizeDirty || !!batch;
batch = null;
cursor = 0;
if(window.__psnResizeFrame)cancelAnimationFrame(window.__psnResizeFrame);
window.__psnResizeFrame = 0;
}
});
}
window.registerPsnResizeFrameTask = function(task,name){
if(typeof task === 'function'){
psnResizeFrameTasks.add(task);
if(name)psnResizeTaskNames.set(task,name);
}
return task;
};
if(!window.__recentlyVisitedResizeAttached){
window.__recentlyVisitedResizeAttached = true;
const recentlyVisitedExploreView = document.getElementById('view-explore');
window.registerPsnResizeFrameTask(()=>{
if(!recentlyVisitedExploreView || !recentlyVisitedExploreView.isConnected || recentlyVisitedExploreView.style.display === 'none'){
window.__recentlyVisitedLayoutDirty = true;
return;
}
const container = document.getElementById('recently-visited-grid');
if(container)scheduleRecentlyVisitedLayout(container);
},'Recently Visited');
}
window.recordRecentlyVisitedGame = function(game,category = 'games'){
if(!game)return false;
const storageKey = getRecentlyVisitedStorageKey();
if(!storageKey)return false;
const item ={
id:String(game.id || game.titleId || '').trim().toUpperCase(),
contentId:String(game.contentId || '').trim().toUpperCase(),
cleanName:String(game.cleanName || game.name || game.title || '').trim(),
cTag:String(game.cTag || '').trim().toLowerCase(),
region:String(game.region || '').trim().toUpperCase(),
category:typeof window.normalizeContentCategoryKey === 'function'
? window.normalizeContentCategoryKey(category || game.category || 'games','games')
:String(category || game.category || 'games').trim().toLowerCase()
};
const itemKey = getNormalizedRecentlyVisitedItemKey(item);
if(!itemKey || !item.cleanName)return false;
const history = readRecentlyVisitedGames();
const existingIndex = history.findIndex(entry => getNormalizedRecentlyVisitedItemKey(entry)=== itemKey);
if(existingIndex === 0)return false;
if(existingIndex > 0)history.splice(existingIndex,1);
history.unshift(item);
const normalized = typeof window.normalizeContentCategoryKey === 'function' && history.every(entry => typeof entry.category === 'string' && entry.category !== '')
? window.getPsnServerLimitedArrayView(history,'recentlyVisited')
:normalizeRecentlyVisitedGames(history);
window.recentlyVisitedGames = normalized;
safeLocalStorageSet(storageKey,JSON.stringify(normalized));
const stamp = Date.now();
saveState(getProfileListTimestampStorageKey('recentlyvisited'),String(stamp));
if(typeof markPersistentProfileSyncPending === 'function')markPersistentProfileSyncPending('recentlyvisited',stamp);
window.renderRecentlyVisited();
clearTimeout(window.__recentlyVisitedSyncTimer);
const session = capturePsnAccountSession();
window.__recentlyVisitedSyncTimer = setTimeout(()=>{
window.__recentlyVisitedSyncTimer = null;
if(!isPsnAccountSessionCurrent(session))return;
if(typeof window.replayPersistentProfileSyncPending === 'function'){
Promise.resolve(window.replayPersistentProfileSyncPending('recently-visited')).then(result =>{
if(!result || !Array.isArray(result.remaining)|| !result.remaining.includes('recentlyvisited'))return;
setTimeout(()=>{if(isPsnAccountSessionCurrent(session))window.replayPersistentProfileSyncPending('recently-visited-retry');},250);
});
}
},120);
return true;
};
const COUNT_AWARE_SECTION_TITLES = Object.freeze({
'latest-games-grid':['RECENTLY ADDED GAME','RECENTLY ADDED GAMES'],
'latest-dlcs-grid':['RECENTLY ADDED DLC','RECENTLY ADDED DLCS'],
'latest-avatars-grid':['RECENTLY ADDED AVATAR','RECENTLY ADDED AVATARS'],
'latest-demos-grid':['RECENTLY ADDED DEMO','RECENTLY ADDED DEMOS'],
'trending-dl-grid':['MOST DOWNLOADED GAME','MOST DOWNLOADED GAMES'],
'trending-wish-grid':['MOST WANTED GAME (WISHLIST)','MOST WANTED GAMES (WISHLIST)'],
'home-servers-grid':['AVAILABLE SERVER','AVAILABLE SERVERS']
});
window.formatUiCount = function(count,singular = 'item',plural = 'items'){
const n = Number(count || 0);
return `${n} ${n === 1 ? singular:plural}`;
};
const EXPLORE_UPDATE_DAY_MS = 24 * 60 * 60 * 1000;
const EXPLORE_LATEST_GRID_IDS =['latest-games-grid','latest-dlcs-grid','latest-avatars-grid','latest-demos-grid'];
const EXPLORE_CONSOLE_TAGS = new Set(['ps3','ps2','psx','psp','minis','pce','neogeo']);
let exploreLatestUpdateDay = 0;
let exploreCatalogCommitDate = null;
let exploreCatalogCommitRequested = false;
function getExploreUpdateTooltip(count,isActive){
const date = exploreCatalogCommitDate;
const latestItemDate = exploreLatestUpdateDay > 0
? formatPsnShortDate(new Date(exploreLatestUpdateDay * EXPLORE_UPDATE_DAY_MS))
:'';
const stamp = date ? `Last catalog update: ${date}. `
:(latestItemDate ? `Latest item added: ${latestItemDate}. `:'');
return `${stamp}${count > 0
? `${count} new ${count === 1 ? 'item':'items'}. Click to ${isActive ? 'remove':'show'} highlights.`
:'No new items in this category from the latest catalog update.'}`;
}
function setExploreUpdateTooltip(pill,text){
if((pill.hasAttribute('title')|| !pill.hasAttribute('data-psn-tooltip-title'))&& pill.title !== text)pill.title = text;
if(pill.hasAttribute('data-psn-tooltip-title')&& pill.dataset.psnTooltipTitle !== text)pill.dataset.psnTooltipTitle = text;
if(pill.getAttribute('aria-label')!== text)pill.setAttribute('aria-label',text);
}
function loadExploreCatalogCommitDate(){
if(exploreCatalogCommitRequested)return;
exploreCatalogCommitRequested = true;
Promise.resolve(window.psnReadCatalogRevision?.()).then(data=>data || fetch('https://raw.githubusercontent.com/PS3-Pro/PSN-Content/refs/heads/main/resources/database/content/latest/catalog-update.json',{cache:'default'}).then(response=>response.ok?response.json():null))
.then(manifest =>{
const raw = manifest?.version === 1 && typeof manifest.updatedAt === 'string' ? manifest.updatedAt:null;
const timestamp = raw ? Date.parse(raw):NaN;
if(!Number.isFinite(timestamp))return;
exploreCatalogCommitDate = formatPsnShortDate(new Date(timestamp));
document.querySelectorAll('.explore-update-pill[data-container-id]').forEach(pill =>{
const section = pill.closest('.explore-section');
const container = document.getElementById(pill.dataset.containerId);
if(!container || !section)return;
setExploreUpdateTooltip(pill,getExploreUpdateTooltip(Number(container.dataset.newSinceUpdateCount || 0),section.classList.contains('show-update-highlights')));
});
}).catch(()=>{});
}
function getExploreUpdateDay(value){
const timestamp = Number(value)|| 0;
return Number.isFinite(timestamp)&& timestamp > 0 ? Math.floor(timestamp / EXPLORE_UPDATE_DAY_MS):0;
}
function syncExploreUpdateCardClasses(container){
const data = container && container.__exploreVirtualData;
if(!data || !Array.isArray(data.items))return;
const update = card =>{
if(!card)return;
const index = Number(card.dataset.exploreIndex);
const isNew = Number.isInteger(index)&& index >= 0 && index < data.items.length && !!data.items[index].__newSinceUpdate;
if(card.classList.contains('explore-card-new-since-update')!== isNew)card.classList.toggle('explore-card-new-since-update',isNew);
if(isNew){
if(card.dataset.newSinceUpdate !== '1')card.dataset.newSinceUpdate = '1';
const rank=String(data.items[index].__newSinceUpdateRank||0);if(card.dataset.psnUpdateRank!==rank)card.dataset.psnUpdateRank=rank;
}else {if(card.hasAttribute('data-new-since-update'))delete card.dataset.newSinceUpdate;if(card.hasAttribute('data-psn-update-rank'))delete card.dataset.psnUpdateRank;}
};
data.cardCache.forEach(update);
}
function refreshExploreUpdatePillsFromCurrentData(){
EXPLORE_LATEST_GRID_IDS.forEach(containerId =>{
const container = document.getElementById(containerId);
const data = container && container.__exploreVirtualData;
if(!data || !Array.isArray(data.items))return;
window.updateExploreUpdatePill(containerId,data.items);
});
}
function syncExploreLatestUpdateDay(){
let newestDay = 0;
for(const containerId of EXPLORE_LATEST_GRID_IDS){
const container = document.getElementById(containerId);
const items = container && container.__exploreVirtualData && container.__exploreVirtualData.items;
if(!Array.isArray(items))continue;
for(const item of items){
const day = getExploreUpdateDay(item && item.dateValue);
if(day > newestDay)newestDay = day;
}
}
if(exploreLatestUpdateDay === newestDay)return false;
exploreLatestUpdateDay = newestDay;
refreshExploreUpdatePillsFromCurrentData();
return true;
}
function getExploreUpdatePillElement(containerId){
const container = document.getElementById(containerId);
if(!container)return null;
const section = container.closest('.explore-section');
const header = section ? section.querySelector('.section-header'):null;
if(!header)return null;
let meta = header.querySelector('.section-header-meta');
if(!meta){
meta = document.createElement('div');
meta.className = 'section-header-meta';
header.appendChild(meta);
}
let pill = meta.querySelector(`.explore-update-pill[data-container-id="${containerId}"]`);
if(!pill){
let host = meta.querySelector('.explore-update-filter-host');
if(!host){
host = document.createElement('span');
host.className = 'explore-update-filter-host filter-checkboxes';
meta.appendChild(host);
}
pill = document.createElement('label');
pill.className = 'explore-update-pill is-hidden';
pill.dataset.containerId = containerId;
pill.setAttribute('role','button');
pill.setAttribute('tabindex','0');
pill.setAttribute('aria-pressed','false');
pill.innerHTML = '<input type="checkbox" disabled aria-hidden="true"><span class="explore-update-pill-value"><span class="explore-update-pill-full">0 NEW SINCE LAST UPDATE</span><span class="explore-update-pill-compact" data-no-translate="true" translate="no">0 NEW</span></span>';
pill.onclick = event =>{event.preventDefault();window.toggleExploreUpdateHighlights(containerId);};
pill.onkeydown = event =>{if(event.key === 'Enter' || event.key === ' '){event.preventDefault();window.toggleExploreUpdateHighlights(containerId);}};
host.appendChild(pill);
loadExploreCatalogCommitDate();
}
return pill;
}
window.toggleExploreUpdateHighlights = function(containerId,forceState = null){
const container = document.getElementById(containerId);
if(!container)return false;
const section = container.closest('.explore-section');
const pill = getExploreUpdatePillElement(containerId);
if(!section || !pill || pill.classList.contains('is-hidden')|| Number(container.dataset.newSinceUpdateCount || 0)< 1)return false;
const shouldActivate = forceState === null ? !section.classList.contains('show-update-highlights'):!!forceState;
section.classList.toggle('show-update-highlights',shouldActivate);
pill.classList.toggle('is-active',shouldActivate);
pill.setAttribute('aria-pressed',shouldActivate ? 'true':'false');
const checkbox = pill.querySelector('input[type="checkbox"]');
if(checkbox)checkbox.checked = shouldActivate;
setExploreUpdateTooltip(pill,getExploreUpdateTooltip(Number(container.dataset.newSinceUpdateCount || 0),shouldActivate));
if(!shouldActivate)return true;
if(container.__exploreVirtualData){
delete container.dataset.exploreReturnResetting;
delete container.dataset.exploreSkipNextReturnReveal;
try{container.scrollTo({left:0,behavior:'smooth'});}catch(e){container.scrollLeft = 0;}
renderExploreVirtualWindow(container,true);
}else{
try{container.scrollTo({left:0,behavior:'smooth'});}catch(e){container.scrollLeft = 0;}
}
return true;
};
window.resetExploreUpdateHighlights = function(){
const view = document.getElementById('view-explore');
if(!view)return;
view.querySelectorAll('.explore-section.show-update-highlights .explore-update-pill[data-container-id]').forEach(pill =>{
window.toggleExploreUpdateHighlights(pill.dataset.containerId,false);
});
};
window.updateExploreUpdatePill = function(containerId,items =[]){
const pill = getExploreUpdatePillElement(containerId);
const container = document.getElementById(containerId);
const section = container ? container.closest('.explore-section'):null;
if(!pill || !container || !section)return 0;
const latestUpdateDay = exploreLatestUpdateDay;
let count = 0;
if(Array.isArray(items)){
items.forEach(item =>{
const isNew = latestUpdateDay > 0 && getExploreUpdateDay(item && item.dateValue)=== latestUpdateDay;
if(isNew)count++;
if(item){item.__newSinceUpdate = isNew;item.__newSinceUpdateRank=isNew?count:0;}
});
}
const countText = String(count);
if(container.dataset.newSinceUpdateCount !== countText)container.dataset.newSinceUpdateCount = countText;
syncExploreUpdateCardClasses(container);
if(count < 1)section.classList.remove('show-update-highlights');
const isActive = count > 0 && section.classList.contains('show-update-highlights');
pill.classList.toggle('is-active',isActive);
pill.setAttribute('aria-pressed',isActive ? 'true':'false');
const checkbox = pill.querySelector('input[type="checkbox"]');
if(checkbox)checkbox.checked = isActive;
const text = `${count} NEW SINCE LAST UPDATE`;
const valueNode = pill.querySelector('.explore-update-pill-value');
if(valueNode){
const fullNode = valueNode.querySelector('.explore-update-pill-full');
const compactNode = valueNode.querySelector('.explore-update-pill-compact');
if(fullNode && fullNode.textContent !== text)fullNode.textContent = text;
const compactText = `${count} NEW`;
if(compactNode && compactNode.textContent !== compactText)compactNode.textContent = compactText;
}
setExploreUpdateTooltip(pill,getExploreUpdateTooltip(count,isActive));
pill.setAttribute('aria-disabled',count > 0 ? 'false':'true');
pill.tabIndex = count > 0 ? 0:-1;
pill.classList.remove('is-hidden');
return count;
};
window.updateCountAwareSectionTitle = function(containerId,explicitCount = null){
const config = COUNT_AWARE_SECTION_TITLES[containerId];
const container = document.getElementById(containerId);
if(!config || !container)return;
let count = explicitCount;
if(count === null || count === undefined){
const stored = container.dataset.countAwareTotal;
if(stored !== undefined && stored !== '')count = Number(stored);
}
if(!Number.isFinite(Number(count))){
if(containerId === 'home-servers-grid')count = container.querySelectorAll('.promo-card-dark').length;
else count = container.querySelectorAll('.game-card').length;
}
count = Number(count || 0);
container.dataset.countAwareTotal = String(count);
const title = container.closest('.explore-section')?.querySelector('.section-header h2');
if(title){
const sourceTitle = count === 1 ? config[0]:config[1];
if(title.dataset.countAwareSourceTitle !== sourceTitle){
title.dataset.countAwareSourceTitle = sourceTitle;
title.textContent = sourceTitle;
}
}
};
window.refreshStaticCountAwareSections = function(){
window.updateCountAwareSectionTitle('home-servers-grid',document.querySelectorAll('#home-servers-grid .promo-card-dark').length);
};
if(document.readyState === 'loading'){
document.addEventListener('DOMContentLoaded',window.refreshStaticCountAwareSections,{once:true});
}else{
window.refreshStaticCountAwareSections();
}
function buildExploreCardHTML(game,cat,idx,animateCards,showCategoryBadge = false,imageOnly = false,memo = null){
const coverKey = typeof window.getStoreCardCoverKey === 'function'
? window.getStoreCardCoverKey(cat,game.id || game.titleId,game.contentId)
:'';
const githubCoverUrl = getGithubItemCover(game,cat);
const preferredCoverUrl = getItemCover(game,cat,githubCoverUrl);
const cachedCoverUrl = coverKey && typeof window.getCachedCardCoverSrc === 'function'
? window.getCachedCardCoverSrc(coverKey,cat,preferredCoverUrl)
:'';
const imgUrl = cachedCoverUrl || preferredCoverUrl;
const rawExploreName = game.cleanName || game.title || game.name || '';
const effectiveExploreName = typeof window.getEffectiveContentTitle === 'function'
?(window.getEffectiveContentTitle(game,cat,rawExploreName)|| rawExploreName)
:rawExploreName;
const categoryBadgeHtml = !imageOnly && showCategoryBadge && typeof window.getDownloadTypeTagHtml === 'function'
? window.getDownloadTypeTagHtml(cat,{...game,category:cat}).replace('dl-type-chip','dl-type-chip wish-type-chip-cover')
:'';
if(memo){
const inputs =[coverKey,imgUrl,githubCoverUrl,effectiveExploreName,game.region,cat,game.cTag,game.id,game.titleId,game.contentId,game.date,game.__storeUnavailable === true,categoryBadgeHtml,idx,animateCards,showCategoryBadge,imageOnly];
if(memo.inputs?.length === inputs.length && inputs.every((value,i)=> value === memo.inputs[i]))return memo.html;
memo.inputs = inputs;
}
const safeName = escapeExploreHtmlText(effectiveExploreName);
const safeNameAttr=safeName.includes('"')?safeName.replace(/"/g,'&quot;'):safeName;
const safeRegion = escapeExploreHtmlText(game.region || '');
const safeCat = escapeExploreJsValue(cat);
const safeCoverKeyAttr = escapeExploreHtmlAttr(coverKey);
const coverHtml = `<img src="${imgUrl}" alt="${imageOnly ? '':'Cover'}" class="game-img" loading="${imageOnly ? 'lazy':'eager'}" decoding="async" data-cover-key="${safeCoverKeyAttr}" data-cover-category="${escapeExploreHtmlAttr(cat)}" data-name="${safeNameAttr}" data-console="${escapeExploreHtmlAttr(game.cTag)}" data-github-cover="${escapeExploreHtmlAttr(githubCoverUrl)}" data-title-id="${escapeExploreHtmlAttr(game.id || '')}" data-content-id="${escapeExploreHtmlAttr(game.contentId || '')}" data-region="${safeRegion}" onload="markCoverLoaded(this)" onerror="handleCoverError(this, '${safeCat}')">`;
if(imageOnly)return coverHtml;
const tagClass = EXPLORE_CONSOLE_TAGS.has(game.cTag)? `tag-${game.cTag}`:'tag-default';
const consoleName = String(game.cTag || '').toUpperCase();
const safeDate = escapeExploreHtmlText(game.date || '');
const safeIdText = escapeExploreHtmlText(game.id || '');
const safeId = escapeExploreJsValue(showCategoryBadge ?(game.id || game.titleId || effectiveExploreName):(game.id || ''));
const safeContentId = escapeExploreJsValue(game.contentId || '');
const dateHtml = game.date ? `<div class="date-tag"><i class="far fa-clock"></i> ${safeDate}</div>`:'';
const isStoreUnavailable = game.__storeUnavailable === true;
const unavailableClass = isStoreUnavailable ? ' store-item-unavailable':'';
const cardClickAction = isStoreUnavailable
? 'playUiError();'
:`playUiClick(); switchAndSearch('${safeCat}', '${safeId}', true, '${safeContentId}', this)`;
const cardFooterHtml = isStoreUnavailable
? '<span class="store-unavailable-action" style="font-size:10px;font-weight:800;letter-spacing:1.2px;"><i class="fas fa-ban" style="font-size:8px;margin-right:5px;"></i>UNAVAILABLE</span>'
:'<span style="font-size: 10px; font-weight: 800; color: var(--ps-blue); letter-spacing: 1.2px;">GO TO STORE</span><i class="fas fa-chevron-right" style="font-size: 8px; color: var(--ps-blue); opacity: 0.8;"></i>';
const html = `
			<div class="game-card ${animateCards ? 'anim-reveal':'no-anim'}${unavailableClass}" data-explore-index="${idx}" style="--tile-idx: ${idx};" onclick="${cardClickAction}" onmouseenter="window.psnPlayCardHoverSound(this,event); if(typeof settleExploreRevealCardForInteraction === 'function') settleExploreRevealCardForInteraction(this); else { this.classList.remove('anim-reveal'); this.classList.add('no-anim'); }">
				<div class="game-img-container">
					<div class="console-tag ${tagClass}">${consoleName}</div>
					<div class="region-tag">${safeRegion}</div>
					${dateHtml}
					${categoryBadgeHtml}
					${coverHtml}
				</div>
				<div class="game-info" style="padding: 10px; min-height: 0;">
					<div style="display: flex; flex-direction: column; justify-content: space-between; height: 100%;">
						<div>
							<h3 class="game-title" title="${safeNameAttr}">${safeName}</h3>
							<div class="game-meta-info">
								<span class="game-id">${safeIdText}</span>
							</div>
						</div>
						<div style="margin-top: 12px; display: flex; align-items: center; gap: 6px;">
							${cardFooterHtml}
						</div>
					</div>
				</div>
			</div>
		`;
if(memo)memo.html = html;
return html;
}
function invalidateExploreVirtualMetrics(container){
if(!container)return;
container.__exploreVirtualMetrics = null;
container.__exploreVirtualMetricsGeneration = 0;
}
function getExploreVirtualMetrics(container){
if(container.__exploreVirtualMetrics && container.__exploreVirtualMetricsGeneration === exploreVirtualMetricsGeneration)return container.__exploreVirtualMetrics;
const style = window.getComputedStyle ? getComputedStyle(container):null;
const cssGap = style ? parseFloat(style.columnGap || style.gap || style.gridColumnGap):0;
const gap = Number.isFinite(cssGap)&& cssGap > 0 ? cssGap:EXPLORE_VIRTUAL_DEFAULT_GAP;
let cardWidth = 0;
const first=container.firstElementChild;
const sampleCard = first?.classList.contains('explore-snap-slot')?first:container.querySelector('.explore-snap-slot')||container.querySelector('.game-card');
if(sampleCard)cardWidth = sampleCard.offsetWidth || 0;
if(!cardWidth || !Number.isFinite(cardWidth)){
const isMobile = window.matchMedia && window.matchMedia('(max-width: 768px)').matches;
cardWidth = isMobile ? EXPLORE_VIRTUAL_MOBILE_CARD_WIDTH:EXPLORE_VIRTUAL_DESKTOP_CARD_WIDTH;
}
container.__exploreVirtualMetricsGeneration = exploreVirtualMetricsGeneration;
return(container.__exploreVirtualMetrics ={cardWidth,gap,step:cardWidth + gap});
}
function getPsnVirtualVisibleCount(viewportWidth,step){
return Math.max(4,Math.ceil((viewportWidth || 0)/ Math.max(1,step))+ 1);
}
function getPsnVirtualSpacerWidth(count,step,gap){
return count > 0 ? Math.max(0,count * step - gap):0;
}
function getPsnVirtualWindow(count,scrollLeft,viewportWidth,step,buffer,fillWindow = true){
const visible = getPsnVirtualVisibleCount(viewportWidth,step);
const raw = Math.max(0,Math.floor(Math.max(0,scrollLeft || 0)/ Math.max(1,step)));
const first = fillWindow ? raw:Math.min(Math.max(0,count-1),raw);
const start0 = Math.max(0,first - buffer);
const size = visible + buffer * 2;
const end = Math.min(count,fillWindow ? start0 + size:first + visible + buffer);
const start = fillWindow && end === count ? Math.max(0,end - size):start0;
return{start:Math.min(start,end),end,visible,firstNeeded:raw,lastNeeded:Math.min(count,raw+visible)};
}
function isPsnVirtualWindowBuffered(start,end,count,range,buffer){
const margin = Math.max(1,Math.floor(buffer/2));
return start >= 0 && end >= 0 && range.firstNeeded >= start +(start===0?0:margin)&&
range.lastNeeded <= end -(end===count?0:margin);
}
function reconcilePsnVirtualCarouselNodes(container,desired,onRemove){
// Most geometry-only updates retain the exact mounted sequence.
if(container.childNodes.length===desired.length){
let same=true,node=container.firstChild;
for(let i=0;i<desired.length;i++,node=node.nextSibling){
if(node!==desired[i]){same=false;break;}
}
if(same)return;
}
const keep = new Set(desired);
for(let node=container.firstChild;node;){
const next=node.nextSibling;
if(!keep.has(node)){onRemove?.(node);node.remove();}
node=next;
}
let cursor=container.firstChild;
for(let i=0;i<desired.length;){
const node=desired[i++];
if(node===cursor){cursor=node.nextSibling;continue;}
// Insert a run of detached cards in one mutation without moving retained
// snap targets or focused nodes. Live nodes still take the original path.
if(!node.isConnected && node.parentNode!==container && i<desired.length &&
!desired[i].isConnected && desired[i].parentNode!==container){
const fragment=container.ownerDocument.createDocumentFragment();
fragment.appendChild(node);
while(i<desired.length && !desired[i].isConnected && desired[i].parentNode!==container)
fragment.appendChild(desired[i++]);
container.insertBefore(fragment,cursor);
continue;
}
container.insertBefore(node,cursor);
cursor=node.nextSibling;
}
return keep;
}
const psnMountedVirtualCarousels = new WeakMap();
window.createPsnInteractiveVerticalListManager = function(options={}){
const pinned=new Map(),interactions=new Map();
let visibility=null;
function eligible(list){return interactions.has(list)&&options.canPin?.(list)!==false;}
function pin(list,held=false){
if(!eligible(list))return false;
if(pinned.has(list)){if(held)pinned.get(list).held=true;return true;}
const height=list.clientHeight;
if(height<=0||list.scrollHeight<=height+8)return false;
const state={last:performance.now(),releaseTimer:0,held};pinned.set(list,state);
options.onPin?.(list);
visibility?.observe(list);
return true;
}
function release(list,immediate=false){
const entry=pinned.get(list);if(!entry)return;
clearTimeout(entry.releaseTimer);entry.releaseTimer=0;
if(!immediate){
if(entry.held)return;
entry.releaseTimer=setTimeout(()=>{
entry.releaseTimer=0;if(pinned.get(list)!==entry)return;
if(list.matches(':hover')||list.contains(document.activeElement))return;
if(performance.now()-entry.last<650){release(list);return;}
release(list,true);
},750);return;
}
pinned.delete(list);visibility?.unobserve(list);options.onRelease?.(list);
}
function add(list){
if(!list||interactions.has(list))return;
if(!visibility&&typeof IntersectionObserver==='function'){
visibility=new IntersectionObserver(entries=>{
for(const e of entries)if(!e.isIntersecting&&pinned.has(e.target))release(e.target);
},{root:options.root?.()||null,threshold:0});
}
const e={warm:0};
const engage=()=>{clearTimeout(e.warm);e.warm=0;if(pin(list)){const entry=pinned.get(list);entry.last=performance.now();clearTimeout(entry.releaseTimer);entry.releaseTimer=0;return true;}return false;};
e.enter=()=>{if(!eligible(list))return;clearTimeout(e.warm);e.warm=setTimeout(engage,80);};
e.leave=()=>{clearTimeout(e.warm);e.warm=0;release(list);};
e.begin=()=>{const entry=pinned.get(list);if(entry){entry.last=performance.now();return;}engage();};
e.scroll=()=>{if(!pinned.has(list)&&!engage())return;const entry=pinned.get(list);if(!entry)return;entry.last=performance.now();if(!entry.releaseTimer)release(list);};
list.addEventListener('pointerenter',e.enter,{passive:true});
list.addEventListener('pointerleave',e.leave,{passive:true});
list.addEventListener('pointerdown',e.begin,{capture:true,passive:true});
list.addEventListener('wheel',e.begin,{capture:true,passive:true});
list.addEventListener('focusin',e.begin,true);
list.addEventListener('focusout',e.leave,true);
list.addEventListener('scroll',e.scroll,{capture:true,passive:true});
interactions.set(list,e);
}
function reset(list){
const e=interactions.get(list);if(e){clearTimeout(e.warm);e.warm=0;}release(list,true);
}
function remove(list){
const e=interactions.get(list);if(!e)return;
interactions.delete(list);reset(list);clearTimeout(e.warm);
list.removeEventListener('pointerenter',e.enter);list.removeEventListener('pointerleave',e.leave);
list.removeEventListener('pointerdown',e.begin,true);list.removeEventListener('wheel',e.begin,true);
list.removeEventListener('focusin',e.begin,true);list.removeEventListener('focusout',e.leave,true);
list.removeEventListener('scroll',e.scroll,true);
if(!interactions.size){visibility?.disconnect();visibility=null;}
}
function releaseAll(){for(const list of interactions.keys())reset(list);}
function destroy(){for(const list of[...interactions.keys()])remove(list);}
return{add,remove,reset,pin,releaseAll,destroy,has:list=>pinned.has(list),keys:()=>[...pinned.keys()]};
};
(function installPsnVerticalListVirtualization(){
const slots = new WeakSet(),activeMounts = new WeakMap();
function mount(list,options ={}){
if(!list?.isConnected || activeMounts.has(list)|| list.children.length < 12)return null;
const height=list.clientHeight;
if(!height)return null;
const originalHeight=list.scrollHeight;
if(originalHeight<=height+8)return null;
const width=list.clientWidth,clientTop=list.clientTop;
const rect = list.getBoundingClientRect(),initialScroll = list.scrollTop;
const rows =[];
for(const row of list.children){
if(slots.has(row)||(options.rowSelector&&!row.matches(options.rowSelector))|| options.isProtected?.(row))return null;
const r = row.getBoundingClientRect(),css = getComputedStyle(row);
if(r.height <= 0 || r.width <= 0)return null;
rows.push({row,top:r.top-rect.top-clientTop+initialScroll,bottom:r.bottom-rect.top-clientTop+initialScroll,
block:row.offsetHeight,inline:row.offsetWidth,width:r.width,height:r.height,margin:css.margin,order:css.order,gridColumn:css.gridColumn,gridRow:css.gridRow,alignSelf:css.alignSelf,horizontalWriting:css.writingMode==='horizontal-tb'});
}
// Allocate placeholders only for rows that actually leave the mounted window.
function getSpacer(item){
if(item.spacer)return item.spacer;
const spacer = document.createElement('div');
spacer.setAttribute('aria-hidden','true');spacer.setAttribute('data-psn-virtual-vertical-slot','');
spacer.style.cssText='box-sizing:border-box;visibility:hidden;pointer-events:none;flex:0 0 auto;min-width:0;width:'+item.width+'px;height:'+item.height+'px;min-height:'+item.height+'px;max-height:'+item.height+'px;margin:'+item.margin+';order:'+item.order+';grid-column:'+item.gridColumn+';grid-row:'+item.gridRow+';align-self:'+item.alignSelf+';';
slots.add(spacer);item.spacer=spacer;return spacer;
}
const rowMap = new Map(rows.map(item=>[item.row,item]));
let closed=false,frame=0,resizeObserver=null,mutationObserver=null,lastWindowTop=NaN;
// Monotonic, unprotected lists can update only the old/new viewport ranges.
const rangeIndexed=typeof MutationObserver==='function'&&!options.isProtected&&rows.every((item,i)=>!i||(item.top>=rows[i-1].top&&item.bottom>=rows[i-1].bottom));
let mountedIndices=rangeIndexed?rows.map((_,i)=>i):null;
let pendingSwaps=[];
function swapRow(from,to){
if(mutationObserver)pendingSwaps.push([from,to]);
from.replaceWith(to);
}
const invalidate =()=>{if(!closed){destroy();options.onInvalidate?.();}};
function destroy(mode){
if(closed)return;
closed=true;
activeMounts.delete(list);
if(frame)cancelAnimationFrame(frame);
frame=0;
list.removeEventListener('scroll',schedule);
resizeObserver?.disconnect();mutationObserver?.disconnect();
// A caller replacing the whole list synchronously does not need its old rows.
if(mode==='replace')return;
// A top-buffered trophy list already has every visible row mounted.
// During its exit animation retain that window; the caller clears it only
// after the overlay is hidden. Changed dimensions or a non-top window
// retain the normal exact restoration path.
if(mode==='close'&&lastWindowTop===0&&list.clientHeight===height&&list.clientWidth===width){
list.scrollTop=0;return;
}
const reset=mode==='reset'||mode==='close';
const scroll=reset?0:list.scrollTop;
for(const item of rows)if(item.spacer?.parentNode===list)item.spacer.replaceWith(item.row);
if(list.isConnected&&(reset||Math.abs(list.scrollTop-scroll)>1))list.scrollTop=scroll;
}
function apply(initial=false){
if(closed||!list.isConnected)return;
const scroll=initial?initialScroll:list.scrollTop;
if(scroll===lastWindowTop&&resizeObserver)return;
if(!initial&&(list.clientHeight!==height||list.clientWidth!==width)){invalidate();return;}
if(scroll===lastWindowTop)return;
lastWindowTop=scroll;
const buffer=Math.max(260,height*(options.bufferScale||1));
const from=scroll-buffer,to=scroll+height+buffer;
let changed=false;
const remounted=[];
const active=document.activeElement;
const focusedInside=!!active&&list.contains(active);
function updateItem(item){
const mounted=item.row.parentNode===list;
const inRange=item.bottom>=from&&item.top<=to;
const keep=inRange||(mounted&&focusedInside&&item.row.contains(active))||options.isProtected?.(item.row);
if(keep&&item.spacer?.parentNode===list){
swapRow(item.spacer,item.row);resizeObserver?.observe(item.row);remounted.push(item.row);changed=true;
}else if(!keep&&mounted){
resizeObserver?.unobserve(item.row);swapRow(item.row,getSpacer(item));changed=true;
}
return item.row.parentNode===list;
}
if(rangeIndexed){
let lo=0,hi=rows.length;
while(lo<hi){const mid=(lo+hi)>>>1;if(rows[mid].bottom<from)lo=mid+1;else hi=mid;}
const start=lo;
hi=rows.length;
while(lo<hi){const mid=(lo+hi)>>>1;if(rows[mid].top<=to)lo=mid+1;else hi=mid;}
const end=lo;
const next=[];
let i=0,j=start;
// Stable union: preserve DOM-order changes and onMount ordering.
while(i<mountedIndices.length||j<end){
const previous=i<mountedIndices.length?mountedIndices[i]:Infinity;
const current=j<end?j:Infinity;
const index=Math.min(previous,current);
if(previous===index)i++;
if(current===index)j++;
if(updateItem(rows[index]))next.push(index);
}
mountedIndices=next;
}else for(const item of rows)updateItem(item);
if(!changed)return;
if(Math.abs(list.scrollHeight-originalHeight)>2){invalidate();return;}
if(Math.abs(list.scrollTop-scroll)>1)list.scrollTop=scroll;
if(remounted.length)options.onMount?.(remounted);
}
function schedule(){
if(closed||frame)return;
frame=requestAnimationFrame(()=>{frame=0;apply();});
}
apply(true);
if(closed)return null;
list.addEventListener('scroll',schedule,{passive:true});
if(typeof ResizeObserver==='function'){
resizeObserver=new ResizeObserver(entries=>{
if(closed)return;
for(const entry of entries){
const el=entry.target,item=rowMap.get(el);
if(el===list){
if(list.clientHeight!==height||list.clientWidth!==width){invalidate();break;}
}else if(item&&el.parentNode===list){
// ResizeObserver already reports border-box geometry. When it matches the
// original rounded offsets, avoid synchronous DOM reads; unusual boxes or
// actual changes retain the exact legacy offset validation.
const boxes=entry.borderBoxSize;
const box=boxes?.length===1?boxes[0]:null;
if(item.horizontalWriting&&box&&Math.round(box.blockSize)===item.block&&Math.round(box.inlineSize)===item.inline)continue;
if(Math.abs(el.offsetHeight-item.block)>1||Math.abs(el.offsetWidth-item.inline)>1){invalidate();break;}
}
}
});
resizeObserver.observe(list);
for(const item of rows)if(item.row.parentNode===list)resizeObserver.observe(item.row);
}
if(typeof MutationObserver==='function'){
mutationObserver=new MutationObserver(records=>{
if(closed)return;
const swaps=pendingSwaps;pendingSwaps=[];
if(swaps.length&&records.length===swaps.length&&records.every((record,i)=>
record.target===list&&record.addedNodes.length===1&&record.removedNodes.length===1&&
record.removedNodes[0]===swaps[i][0]&&record.addedNodes[0]===swaps[i][1]))return;
const kids=list.children;
if(kids.length!==rows.length||!rows.every((item,i)=>kids[i]===item.row||kids[i]===item.spacer)){invalidate();return;}
if(rangeIndexed){
mountedIndices=[];
for(let i=0;i<rows.length;i++)if(rows[i].row.parentNode===list)mountedIndices.push(i);
}
});
mutationObserver.observe(list,{childList:true});
}
const controller={destroy,stats:()=>({id:list.id,rows:rows.length,mounted:rows.filter(x=>x.row.parentNode===list).length,detached:rows.filter(x=>x.spacer?.parentNode===list).length,originalScrollHeight:originalHeight,currentScrollHeight:list.scrollHeight,closed})};
activeMounts.set(list,controller);return controller;
}
window.mountPsnVirtualVerticalList=mount;
const registered = new Map();
const interaction=window.createPsnInteractiveVerticalListManager({
canPin:list=>{const e=registered.get(list);return !!e&&e.options.adaptiveInteraction!==false&&!e.keyboard&&visible(e)&&(!!e.controller||list.children.length>=12);},
onPin:list=>{const e=registered.get(list);if(e){const hadController=!!e.controller;cancel(e);restore(e);if(hadController)e.options.onMount?.([...list.children]);}},
onRelease:list=>{const e=registered.get(list);if(e)schedule(e,e.options.settleMs||450);}
});
const pauseKeys = new Set(['Tab','ArrowUp','ArrowDown','ArrowLeft','ArrowRight','Home','End','PageUp','PageDown']);
const hasPad=()=>{try{return Array.from(navigator.getGamepads?.()||[]).some(p=>p?.connected);}catch(e){return false;}};
function visible(entry){
const{list,scope,options}=entry;
if(document.hidden||!list.isConnected||!scope?.isConnected||scope.style.display==='none'||scope.inert||scope.getAttribute('aria-hidden')==='true')return false;
return typeof options.isActive==='function'?options.isActive(scope,list):scope.classList.contains('show')||scope.classList.contains('is-open');
}
function restore(entry,mode){
const c=entry.controller;entry.controller=null;c?.destroy(mode);
return !!c;
}
function cancel(entry){if(entry.timer)clearTimeout(entry.timer);entry.timer=0;}
function schedule(entry,delay=450){
cancel(entry);
if(!visible(entry)||entry.keyboard||interaction.has(entry.list))return;
entry.timer=setTimeout(()=>{
entry.timer=0;
if(!visible(entry)||entry.keyboard||entry.controller||interaction.has(entry.list))return;
if(entry.list.classList.contains('psn-is-scrolling')){schedule(entry,260);return;}
if(entry.options.beforeMount?.(entry.list)===false){schedule(entry,300);return;}
let building=true,invalid=false;
const c=mount(entry.list,{
bufferScale:entry.options.bufferScale||1,
rowSelector:entry.options.rowSelector,
isProtected:entry.options.isProtected,
onMount:entry.options.onMount,
onInvalidate:()=>{
if(building){invalid=true;return;}
restore(entry);schedule(entry,700);
}
});
building=false;
if(c&&!invalid)entry.controller=c;
},delay);
}
function watchEntryVisibility(entry,now){
if(!entry.observer||entry.observedVisible===now)return;
entry.observedVisible=now;
entry.observer.disconnect();
const attributes={attributes:true,attributeFilter:['class','style','inert','aria-hidden']};
if(entry.scope===entry.list)entry.observer.observe(entry.scope,{...attributes,childList:now});
else{entry.observer.observe(entry.scope,attributes);if(now)entry.observer.observe(entry.list,{childList:true});}
}
function sync(entry){
const now=visible(entry);
watchEntryVisibility(entry,now);
if(!now){interaction.reset(entry.list);cancel(entry);restore(entry);}
else if(!entry.controller&&!entry.timer)schedule(entry,entry.options.settleMs||450);
entry.wasVisible=now;
}
function register(list,options={}){
if(!list?.isConnected)return null;
const scope=options.scope||list.closest('.sys-modal-overlay,.modal-overlay,.view-section');
if(!scope)return null;
let entry=registered.get(list);
if(entry){entry.options={...entry.options,...options};sync(entry);return entry;}
entry={list,scope,options,controller:null,timer:0,keyboard:hasPad(),wasVisible:false,observer:null};
registered.set(list,entry);interaction.add(list);
if(typeof MutationObserver==='function'){
entry.observer=new MutationObserver(records=>{
if(!list.isConnected||!scope.isConnected){unregister(list);return;}
const scopeChanged=records.some(r=>r.target===scope&&r.type==='attributes');
if(scopeChanged){
if(!entry.wasVisible&&visible(entry)&&!scope.inert)entry.keyboard=hasPad();
sync(entry);
}
if(records.some(r=>r.target===list&&r.type==='childList')&&!entry.controller&&!entry.timer)schedule(entry,options.settleMs||450);
});

}
sync(entry);return entry;
}
function unregister(list,mode){
const entry=registered.get(list);
if(!entry)return false;
registered.delete(list);interaction.remove(list);cancel(entry);entry.observer?.disconnect();return restore(entry,mode);
}
function beforeWrite(list,delay){
const entry=registered.get(list);if(!entry)return;
restore(entry);schedule(entry,delay??entry.options.settleMs??450);
}
function refresh(){
for(const entry of registered.values()){
if(!entry.list.isConnected||!entry.scope.isConnected){unregister(entry.list);continue;}
if(!visible(entry)){sync(entry);continue;}
restore(entry);schedule(entry,entry.options.settleMs||450);
}
}
function pauseForKeyboard(){
for(const entry of registered.values())if(visible(entry)){entry.keyboard=true;interaction.reset(entry.list);cancel(entry);restore(entry);}
}
if(typeof window.registerPsnResizeFrameTask==='function')window.registerPsnResizeFrameTask(refresh,'Open vertical lists');
else window.addEventListener('resize',refresh,{passive:true});
window.addEventListener('gamepadconnected',pauseForKeyboard,{passive:true});
document.addEventListener('visibilitychange',()=>{for(const entry of registered.values())sync(entry);});
document.addEventListener('keydown',event=>{
const key=event.key;
if(key==='Tab'||((event.ctrlKey||event.metaKey)&&key?.toLowerCase()==='f')){pauseForKeyboard();return;}
if(!pauseKeys.has(key))return;
if(!event.target?.closest?.('input,textarea,select,[contenteditable=true]'))pauseForKeyboard();
},true);
window.psnVirtualVerticalLists={register,unregister,beforeWrite,refresh,stats:()=>[...registered.values()].filter(e=>e.controller).map(e=>e.controller.stats())};
})();
(function installPsnDataBackedVerticalLists(){
const controllers=new Map(),scopes=new WeakMap(),interactive=new WeakSet();
const adaptive=window.createPsnInteractiveVerticalListManager({
canPin:list=>{const c=controllers.get(list);return !!c&&c.scope.isConnected&&scopeState(c.scope).active&&scopeState(c.scope).enabled&&!document.hidden;},
onPin:list=>setListInteractive(list,true),onRelease:list=>setListInteractive(list,false)
});
const scopeState=scope=>{let s=scopes.get(scope);if(!s){s={active:true,enabled:true};scopes.set(scope,s);}return s;};
function makeController(list,opts){
let options=opts,items=[],keys=[],heights=[],prefix=[0],nodes=new Map(),measured=new Map(),frame=0,observer=null;
const rowIndices=new WeakMap(),pendingRows=new Map();
let recheckMounted=false;
const rowTemplate=document.createElement('template');
let width=0,height=0,gap=0,padTop=0,padBottom=0,start=0,end=0,active=false,enabled=true,closed=false,updates=0,built=0,needsMeasure=false;
const top=document.createElement('div'),bottom=document.createElement('div');
for(const spacer of[top,bottom]){
spacer.setAttribute('aria-hidden','true');spacer.setAttribute('data-psn-lazy-vertical-spacer','');
spacer.style.cssText='flex:0 0 auto;min-width:0;width:100%;padding:0;margin:0;border:0;visibility:hidden;pointer-events:none;';
}
const previousAnchor=list.style.overflowAnchor;
const dataGap=()=>Math.max(0,Number(options.gap)||0);
function readLayout(){
const w=list.clientWidth,h=list.clientHeight;
if(w<=0||h<=0)return false;
const css=getComputedStyle(list),g=parseFloat(css.rowGap),p=parseFloat(css.paddingTop);
width=w;height=h;gap=Number.isFinite(g)?g:dataGap();padTop=Number.isFinite(p)?p:0;padBottom=parseFloat(css.paddingBottom)||0;return true;
}
function estimate(item){return Math.max(16,Number(options.estimateHeight?.(item,width))||Number(options.rowHeight)||60);}
function rebuild(from=0){
// Only offsets following the first changed height need recalculating.
prefix.length=heights.length+1;
for(let i=from;i<heights.length;i++)prefix[i+1]=prefix[i]+heights[i]+gap;
}
function locate(y){
let lo=0,hi=items.length;
while(lo<hi){const mid=(lo+hi)>>>1;if(prefix[mid+1]<=y)lo=mid+1;else hi=mid;}
return Math.min(Math.max(0,items.length-1),lo);
}
function offset(){return Math.max(0,list.scrollTop-padTop);}
function makeKeys(data){
if(options.getKey==null)return data.map((_,i)=>String(i)+'\u001f0');
const counts=new Map();
return data.map((item,i)=>{const base=String(options.getKey?.(item,i)??i);const count=counts.get(base)||0;counts.set(base,count+1);return base+'\u001f'+count;});
}
function makeRow(index){
rowTemplate.innerHTML=options.renderRow(items[index],index);
const row=rowTemplate.content.firstElementChild;
if(!row)throw Error('Lazy list renderer must produce one row element');
row.style.flexShrink='0';rowIndices.set(row,index);built++;return row;
}
function setSpacers(){
const a=Math.max(0,prefix[start]-gap),b=Math.max(0,prefix[items.length]-prefix[end]-gap);
const topDisplay=start?'block':'none',bottomDisplay=end<items.length?'block':'none',topHeight=a+'px',bottomHeight=b+'px';
if(top.style.display!==topDisplay)top.style.display=topDisplay;
if(top.style.height!==topHeight)top.style.height=topHeight;
if(bottom.style.display!==bottomDisplay)bottom.style.display=bottomDisplay;
if(bottom.style.height!==bottomHeight)bottom.style.height=bottomHeight;
}
function measure(knownOffset=null,subset=null){
if(!active||!enabled||!width||!items.length)return;
let firstChange=items.length;
if(!subset)recheckMounted=false;
for(const[i,row]of subset??nodes){
if(nodes.get(i)!==row)continue;
const h=row.offsetHeight;
if(h>0){
measured.set(keys[i],h);
if(Math.abs(h-heights[i])>.5){heights[i]=h;firstChange=Math.min(firstChange,i);}
}
}
if(firstChange<items.length){
// Prefixes still describe the previous layout. Only a change needs an anchor.
const oldOffset=knownOffset??offset(),anchor=locate(oldOffset),within=oldOffset-prefix[anchor];
rebuild(firstChange);setSpacers();
const next=prefix[anchor]+Math.max(0,Math.min(within,Math.max(0,heights[anchor]+gap-1)))+padTop;
const currentTop=list.scrollTop;
if(currentTop>padTop&&Math.abs(currentTop-next)>1)list.scrollTop=next;
}
}
function apply(force=false){
if(closed||!enabled)return;
if(!items.length){start=end=0;setSpacers();return;}
const h=height||Number(options.viewportHeight)||220;
const y=offset(),buffer=Math.max(260,h*(options.bufferScale||1));
if(!force&&end>start&&(start===0||y>=prefix[start]+buffer*.33)&&(end===items.length||y+h<=prefix[end]-buffer*.33))return;
let a=locate(Math.max(0,y-buffer)),b=Math.min(items.length,locate(y+h+buffer)+1);
if(document.activeElement&&list.contains(document.activeElement)){for(const[i,row]of nodes){if(row.contains(document.activeElement)){a=Math.min(a,i);b=Math.max(b,i+1);break;}}}
if(!force&&a===start&&b===end)return;
start=a;end=b;updates++;
for(const[i,row]of nodes)if(i<a||i>=b){observer?.unobserve(row);row.remove();nodes.delete(i);}
const unknown=[];
for(let i=a;i<b;i++)if(!nodes.has(i)){
const row=makeRow(i);nodes.set(i,row);observer?.observe(row);
if(!measured.has(keys[i]))unknown.push([i,row]);
// A remounted row may have changed off screen before its observer
// delivers the initial size. Revalidate the window on the next change.
else if(observer)recheckMounted=true;
}
// Batch consecutive new rows. Retained rows, including the focused one,
// stay attached and keep their identity and observers.
let cursor=top.nextSibling;
for(let i=a;i<b;){
const row=nodes.get(i++);
if(row===cursor){cursor=row.nextSibling;continue;}
if(row.parentNode!==list&&i<b&&nodes.get(i).parentNode!==list){
const fragment=document.createDocumentFragment();
fragment.appendChild(row);
while(i<b&&nodes.get(i).parentNode!==list)fragment.appendChild(nodes.get(i++));
list.insertBefore(fragment,cursor||bottom);
continue;
}
list.insertBefore(row,cursor||bottom);
cursor=row.nextSibling;
}
setSpacers();
// The offset was obtained before DOM writes. In the presence of the live
// observer, retained and previously measured rows do not need a full scan.
if(!observer)measure(y);
else if(unknown.length)measure(y,unknown);
}
function schedule(measureOnly=false){
if(!active||!enabled||closed)return;
needsMeasure=needsMeasure||measureOnly;
if(frame)return;
frame=requestAnimationFrame(()=>{
frame=0;
if(needsMeasure||pendingRows.size){
const subset=needsMeasure||recheckMounted?null:pendingRows;
needsMeasure=false;measure(null,subset);pendingRows.clear();
}
apply();
});
}
function disconnect(){
if(frame)cancelAnimationFrame(frame);frame=0;needsMeasure=false;pendingRows.clear();recheckMounted=false;
list.removeEventListener('scroll',onScroll);observer?.disconnect();observer=null;
}
function onScroll(){schedule();}
function connect(){
disconnect();
if(!active||!enabled||closed)return;
list.addEventListener('scroll',onScroll,{passive:true});
if(typeof ResizeObserver==='function'){
observer=new ResizeObserver(entries=>{
if(!active||!enabled||closed)return;
const listEntry=entries.find(e=>e.target===list);
if(listEntry){
const oldW=width,oldH=height,oldGap=gap;
if(!readLayout())return;
if(width!==oldW||gap!==oldGap){
const y=offset(),anchor=locate(y),within=y-prefix[anchor];
measured.clear();heights=items.map(estimate);rebuild();setSpacers();
if(list.scrollTop>padTop)list.scrollTop=prefix[anchor]+Math.min(within,Math.max(0,(heights[anchor]||0)+gap-1))+padTop;
apply(true);
}else if(height!==oldH)apply(true);
}
// A list resize can affect every row. For row-only notifications,
 // coalesce changed targets until the next frame, and still measure live
 // offsets. The node identity check in measure rejects recycled rows.
if(listEntry){schedule(true);return;}
for(const entry of entries){
const i=rowIndices.get(entry.target);
if(i===undefined||nodes.get(i)!==entry.target)continue;
const box=entry.borderBoxSize?.[0]||entry.borderBoxSize;
if(!box||!Number.isFinite(box.blockSize)){schedule(true);return;}
if(!measured.has(keys[i])||Math.abs(Math.round(box.blockSize)-heights[i])>.5)pendingRows.set(i,entry.target);
}
if(pendingRows.size)schedule();
});
observer.observe(list);
for(const row of nodes.values())observer.observe(row);
}
}
function renderAll(scroll,reuse=false){
disconnect();
const anchor=items.length?locate(Math.max(0,scroll-padTop)):0,within=Math.max(0,scroll-padTop)-(prefix[anchor]||0);
if(reuse){
let fragment=null;
for(let i=0;i<items.length;i++){
const existing=nodes.get(i);
if(existing){
if(fragment){list.insertBefore(fragment,existing);fragment=null;}
}else{
const row=makeRow(i);nodes.set(i,row);
(fragment??=document.createDocumentFragment()).appendChild(row);
}
}
if(fragment)list.insertBefore(fragment,bottom.parentNode===list?bottom:null);
top.remove();bottom.remove();
}else{
nodes.clear();const fragment=document.createDocumentFragment();
for(let i=0;i<items.length;i++){const row=makeRow(i);nodes.set(i,row);fragment.appendChild(row);}
list.replaceChildren(fragment);
}
list.style.overflowAnchor=previousAnchor;start=0;end=items.length;
if(readLayout()&&items.length){
for(const[i,row]of nodes){const h=row.offsetHeight;if(h>0){heights[i]=h;measured.set(keys[i],h);}}
rebuild();
if(scroll>padTop)scroll=prefix[anchor]+Math.min(within,Math.max(0,heights[anchor]+gap-1))+padTop;
}
list.scrollTop=Math.min(scroll,Math.max(0,list.scrollHeight-list.clientHeight));
}
function resetWindow(scroll){
disconnect();nodes.clear();start=end=0;
list.style.overflowAnchor='none';list.replaceChildren(top,bottom);
top.style.display='none';bottom.style.display='block';bottom.style.height=Math.max(0,prefix[items.length]-gap)+'px';
list.scrollTop=scroll;
apply(true);connect();
}
function setData(data,nextOptions){
const scroll=list.scrollTop,oldY=Math.max(0,scroll-padTop),oldIndex=items.length?locate(oldY):0,oldKey=keys[oldIndex],within=oldY-(prefix[oldIndex]||0);
options=nextOptions;items=Array.from(data||[]);keys=makeKeys(items);
const oldW=width,oldGap=gap;gap=dataGap();readLayout();
if(oldW!==width||oldGap!==gap)measured.clear();
// Retain measurements only for rows still present. The measured window
// is usually much smaller than a full list of keys.
if(measured.size){
const retained=new Map();
heights=items.map((item,i)=>{
const key=keys[i],height=measured.get(key);
if(!height)return estimate(item);
retained.set(key,height);return height;
});
measured=retained;
}else heights=items.map(estimate);
rebuild();
const nextIndex=scroll>padTop&&oldKey!==undefined?keys.indexOf(oldKey):-1;
const nextScroll=scroll>padTop&&nextIndex>=0?prefix[nextIndex]+Math.max(0,Math.min(within,Math.max(0,heights[nextIndex]+gap-1)))+padTop:scroll;
if(enabled)resetWindow(nextScroll);else renderAll(nextScroll);
}
function setActive(value){
const next=!!value;if(active===next)return;active=next;
if(!active){disconnect();return;}
if(!enabled)return;
const oldW=width,oldGap=gap;
if(readLayout()&&(oldW!==width||oldGap!==gap)){measured.clear();heights=items.map(estimate);rebuild();setSpacers();}
apply(true);connect();
}
function setEnabled(value){
const next=!!value;if(enabled===next)return;enabled=next;
const scroll=list.scrollTop;
if(enabled){
readLayout();heights=items.map((item,i)=>measured.get(keys[i])||estimate(item));rebuild();
if(nodes.size===items.length&&items.length){
list.style.overflowAnchor='none';list.insertBefore(top,list.firstChild);list.appendChild(bottom);
start=0;end=items.length;setSpacers();list.scrollTop=scroll;apply(true);connect();
}else resetWindow(scroll);
}else renderAll(scroll,true);
}
function destroy(){closed=true;disconnect();nodes.clear();measured.clear();list.style.overflowAnchor=previousAnchor;list.replaceChildren();}
return{list,scope:opts.scope,setData,setActive,setEnabled,destroy,stats:()=>({id:list.id,rows:items.length,mounted:nodes.size,detached:Math.max(0,items.length-nodes.size),built,windowUpdates:updates,estimatedScrollHeight:Math.max(0,Math.round(prefix[items.length]-gap+padTop+padBottom)),currentScrollHeight:list.scrollHeight,active,enabled})};
}
function setData(list,items,options){
if(!list||!options?.scope||typeof options.renderRow!=='function')return false;
let c=controllers.get(list);
if(!c){c=makeController(list,options);controllers.set(list,c);}
const state=scopeState(options.scope);
if(options.adaptiveInteraction!==false)adaptive.add(list);else adaptive.remove(list);
c.setActive(state.active&&!document.hidden);c.setEnabled(state.enabled&&!interactive.has(list));c.setData(items,options);
return true;
}
function clear(list){const c=controllers.get(list);if(!c)return;controllers.delete(list);adaptive.remove(list);c.destroy();}
function setScopeActive(scope,value){if(!scope)return;scopeState(scope).active=!!value;for(const c of controllers.values())if(c.scope===scope){c.setActive(value&&!document.hidden);if(!value)adaptive.reset(c.list);}}
function setScopeEnabled(scope,value){if(!scope)return;scopeState(scope).enabled=!!value;for(const c of controllers.values())if(c.scope===scope){c.setEnabled(value&&!interactive.has(c.list));if(!value)adaptive.reset(c.list);}}
function setListInteractive(list,value){
if(!list)return;
if(value)interactive.add(list);else interactive.delete(list);
const c=controllers.get(list);
if(c)c.setEnabled(scopeState(c.scope).enabled&&!interactive.has(list));
}
document.addEventListener('visibilitychange',()=>{for(const c of controllers.values())c.setActive(scopeState(c.scope).active&&!document.hidden);if(document.hidden)adaptive.releaseAll();});
window.psnLazyVerticalLists={setData,clear,setScopeActive,setScopeEnabled,setListInteractive,has:list=>controllers.has(list),stats:scope=>[...controllers.values()].filter(c=>!scope||c.scope===scope).map(c=>c.stats())};
})();
window.mountPsnVirtualCarousel = function(container,options){
if(!container?.isConnected || !container.classList?.contains('horizontal-scroll')|| !options || typeof options.renderItem !== 'function' ||
!(Number(options.cardWidth)> 0 || typeof options.cardWidth === 'function')||
container.__exploreVirtualData || container.__revivedVirtualData || !Array.isArray(options.items))return null;
psnMountedVirtualCarousels.get(container)?.destroy();
let items = options.items,frame = 0,dead = false,start = -1,end = -1,lastStep = 0;
let nodes = new Map(),keyboardMode = false,keyboardAttached = false,resize = null,observer = null;
const buffer = Math.max(1,Math.min(20,Math.floor(Number(options.buffer)|| 4)));
const threshold = Math.max(16,Math.floor(Number(options.threshold)|| 32));
let left = null,right = null;
const makeSpacer =()=>{
const el = document.createElement('div');
el.className = 'psn-virtual-carousel-spacer';
el.setAttribute('aria-hidden','true');
return el;
};
const setSize =(el,width)=>{const value=width+'px';if(el.style.width!==value){el.style.width=value;el.style.flexBasis=value;}};
const schedule =()=>{if(!dead && !frame && !document.hidden)frame=requestAnimationFrame(()=>{frame=0;refresh();});};
const dispose = node =>{if(typeof options.disposeItem === 'function')options.disposeItem(node);};
function refresh(){
if(dead || !container.isConnected || document.hidden || window.psnLabOff('rows'))return false;
const viewport = container.clientWidth;
if(!viewport)return false;
const width = Number(typeof options.cardWidth==='function'?options.cardWidth(container):options.cardWidth);
const cssGap = options.gap == null ? parseFloat(getComputedStyle(container).columnGap):Number(options.gap);
const gap = Number.isFinite(cssGap)? Math.max(0,cssGap):0;
if(!Number.isFinite(width)||width<=0)return false;
const step=width+gap,oldScroll=container.scrollLeft;
const full=items.length<threshold || keyboardMode || container.contains(document.activeElement);
const range=full?{start:0,end:items.length}:getPsnVirtualWindow(items.length,oldScroll,viewport,step,buffer);
if(lastStep===step&&(start===range.start&&end===range.end ||
!full&&isPsnVirtualWindowBuffered(start,end,items.length,range,buffer)))return false;
const desired=[],next=new Map(),w=width+'px';
if(range.start){left ||= makeSpacer();setSize(left,getPsnVirtualSpacerWidth(range.start,step,gap));desired.push(left);}
for(let i=range.start;i<range.end;i++){
let node=nodes.get(i);
if(!node){node=options.renderItem(items[i],i);if(!node||node.nodeType!==1)throw new TypeError('renderItem must return an Element');}
if(node.style.width!==w)node.style.width=w;
if(node.style.flexBasis!==w||node.style.flexGrow!=='0'||node.style.flexShrink!=='0')node.style.flex='0 0 '+w;
if(node.dataset.psnCarouselSlot!=='1')node.dataset.psnCarouselSlot='1';
if(node.dataset.psnVirtualItemIndex!==String(i))node.dataset.psnVirtualItemIndex=String(i);
desired.push(node);next.set(i,node);
}
if(range.end<items.length){right ||= makeSpacer();setSize(right,getPsnVirtualSpacerWidth(items.length-range.end,step,gap));desired.push(right);}
reconcilePsnVirtualCarouselNodes(container,desired);
for(const[i,node]of nodes)if(!next.has(i))dispose(node);
nodes=next;start=range.start;end=range.end;lastStep=step;
if(container.dataset.countAwareTotal!==String(items.length))container.dataset.countAwareTotal=String(items.length);
if(container.dataset.psnVirtualStart!==String(start))container.dataset.psnVirtualStart=String(start);
if(container.dataset.psnVirtualEnd!==String(end))container.dataset.psnVirtualEnd=String(end);
if(Math.abs(container.scrollLeft-oldScroll)>1){
const before=container.style.scrollBehavior;
container.style.scrollBehavior='auto';container.scrollLeft=oldScroll;container.style.scrollBehavior=before;
}
window.scheduleCarouselArrowSync?.(container);
return true;
}
const onKey = e =>{if(['Tab','ArrowLeft','ArrowRight','Home','End'].includes(e.key)&&container.isConnected&&container.clientWidth&&!keyboardMode){keyboardMode=true;refresh();}};
const onPointer =()=>{if(keyboardMode){keyboardMode=false;schedule();}};
const onVisible =()=>{if(!document.hidden)schedule();};
function attachGlobal(){
if(keyboardAttached)return;keyboardAttached=true;
document.addEventListener('keydown',onKey,true);
document.addEventListener('pointerdown',onPointer,true);
document.addEventListener('visibilitychange',onVisible);
}
function detachGlobal(){
if(!keyboardAttached)return;keyboardAttached=false;
document.removeEventListener('keydown',onKey,true);
document.removeEventListener('pointerdown',onPointer,true);
document.removeEventListener('visibilitychange',onVisible);
}
const api={
refresh:schedule,
update(nextItems){
if(dead||!Array.isArray(nextItems))return;
for(const node of nodes.values())dispose(node);
nodes.clear();items=nextItems;start=end=-1;container.replaceChildren();refresh();schedule();
},
destroy(){
if(dead)return;dead=true;if(frame)cancelAnimationFrame(frame);
resize?.disconnect();observer?.disconnect();detachGlobal();
container.removeEventListener('scroll',schedule);container.removeEventListener('focusout',schedule);
for(const node of nodes.values())dispose(node);nodes.clear();container.replaceChildren();
delete container.dataset.psnVirtualStart;delete container.dataset.psnVirtualEnd;
delete container.dataset.countAwareTotal;container.classList.remove('psn-universal-virtual-carousel');
if(psnMountedVirtualCarousels.get(container)===api)psnMountedVirtualCarousels.delete(container);
}
};
psnMountedVirtualCarousels.set(container,api);
container.classList.add('psn-universal-virtual-carousel');
container.replaceChildren();container.addEventListener('scroll',schedule,{passive:true});
container.addEventListener('focusout',schedule);
if(typeof IntersectionObserver==='function'){
observer=new IntersectionObserver(entries=>{
if(!container.isConnected){api.destroy();return;}
for(const entry of entries){if(entry.isIntersecting){attachGlobal();schedule();}else{detachGlobal();keyboardMode=false;}}
},{rootMargin:`${PSN_VERTICAL_VIRTUAL_PREP_MARGIN}px 0px`});
observer.observe(container);
}else attachGlobal();
if(typeof ResizeObserver==='function'){resize=new ResizeObserver(()=>{if(!container.isConnected)api.destroy();else schedule();});resize.observe(container);}
refresh();return api;
};
function getExploreVirtualSpacerWidth(count,metrics){
return getPsnVirtualSpacerWidth(count,metrics.step,metrics.gap);
}
function isExploreVirtualContainerNearViewport(container,rootSnapshot=null,rowSnapshot=null){
if(!container || !container.isConnected)return false;
if(container.__exploreVirtualViewportObserved)return container.__exploreVirtualNearViewport !== false;
const rootRect = rootSnapshot||getExploreRevealRootRect();
const rect = rowSnapshot||container.getBoundingClientRect();
return rect.bottom > rootRect.top - EXPLORE_VIRTUAL_VERTICAL_MARGIN && rect.top < rootRect.bottom + EXPLORE_VIRTUAL_VERTICAL_MARGIN;
}
function createExploreVirtualSpacer(width,role = ''){
const spacer = document.createElement('div');
spacer.className = 'explore-virtual-spacer';
if(role)spacer.dataset.exploreVirtualSpacerRole = role;
const size = `${width}px`;
spacer.style.flexBasis = size;
spacer.style.width = size;
return spacer;
}
function getExploreVirtualSpacer(container,role,width){
let spacer = role === 'right' ? container.lastElementChild:container.firstElementChild;
if(!spacer || !spacer.classList.contains('explore-virtual-spacer')|| spacer.dataset.exploreVirtualSpacerRole !== role){
spacer = container.querySelector(`:scope > .explore-virtual-spacer[data-explore-virtual-spacer-role="${role}"]`);
}
if(!spacer)spacer = createExploreVirtualSpacer(width,role);
const size = `${width}px`;
if(spacer.style.flexBasis !== size)spacer.style.flexBasis = size;
if(spacer.style.width !== size)spacer.style.width = size;
return spacer;
}
function createExploreCardElement(game,cat,idx,animateCards,template,loadedImages){
template.innerHTML = buildExploreCardHTML(game,cat,idx,animateCards).trim();
const card = template.content.firstElementChild;
if(card && game && game.__newSinceUpdate){
card.classList.add('explore-card-new-since-update');
card.dataset.newSinceUpdate = '1';
card.dataset.psnUpdateRank=String(game.__newSinceUpdateRank||0);
}
const img = card ? card.querySelector('.game-img'):null;
if(img && img.complete && img.naturalWidth > 0)loadedImages.push(img);
return card;
}
function getExploreSnapSlot(card){
const parent = card.parentElement;
if(parent && parent.classList.contains('explore-snap-slot'))return parent;
const slot = document.createElement('div');
slot.className = 'explore-snap-slot';
slot.appendChild(card);
return slot;
}
function getExploreVirtualVisibleCount(container,metrics){
return getPsnVirtualVisibleCount(container.clientWidth,metrics.step);
}
function pinExploreVirtualRange(container,start,end,settleMs = EXPLORE_VIRTUAL_SMOOTH_SETTLE_MS,keepBufferedWindow = false,resetGeometry=null,arrowGeometry=null){
if(!container || !container.__exploreVirtualData)return;
const data = container.__exploreVirtualData;
const items = data.items ||[];
if(!items.length)return;
start = Math.max(0,Math.min(items.length,Math.floor(start || 0)));
end = Math.max(start + 1,Math.min(items.length,Math.ceil(end || start + 1)));
data.pinnedRange ={start,end};
data.viewportWindowDirty = true;
if(container.dataset.exploreVirtualStart !== String(start)|| container.dataset.exploreVirtualEnd !== String(end)){
// Arrow clicks already read the exact live width/offset before any
// pin writes. Reset ownership remains distinct from reusable geometry.
renderExploreVirtualWindow(container,true,resetGeometry||arrowGeometry);
}
if(container.__exploreVirtualPinTimer)clearTimeout(container.__exploreVirtualPinTimer);
container.__exploreVirtualPinTimer=0;
// The Home reset already owns a guarded RAF completion/900ms deadline.
// A second pin timer would mount at a possibly intermediate offset.
if(resetGeometry)return;
container.__exploreVirtualPinTimer = setTimeout(()=>{
container.__exploreVirtualPinTimer = 0;
if(container.__exploreVirtualData !== data)return;
delete data.pinnedRange;
if(exploreVirtualViewportObserverPaused){
data.viewportWindowDirty = true;
return;
}
renderExploreVirtualWindow(container,!keepBufferedWindow);
},settleMs);
}
const exploreSnapFinePointer=window.matchMedia('(hover: hover) and (pointer: fine)');
const exploreVirtualRestoreAudit=PSN_PERF_DIAGNOSTICS && new URLSearchParams(location.search).get('psnrestoreaudit')==='1';
function getExploreStableSnapTargets(container,data,metrics,width,currentStart,currentEnd,start,end,left,force,geometry){
const mounted=data.mountedGeometry;
const snap=container.__exploreNativeSnap;
if(force || (geometry && !geometry.sharedFrame) || data.pinnedRange || !data.initialRevealDone || data.bootCompactWindow ||
!carouselDesktopMedia.matches || !exploreSnapFinePointer.matches || !mounted || !snap?.settled ||
!document.body.classList.contains('psn-home-interactive') || document.body.classList.contains('psn-keyboard-nav-active') ||
document.documentElement.dataset.psnCarouselKeyboard==='1' || container.contains(document.activeElement) ||
container.dataset.exploreReturnResetting==='1' || mounted.keyboard ||
mounted.metrics!==metrics || mounted.width!==width || mounted.generation!==exploreVirtualMetricsGeneration ||
mounted.start!==currentStart || mounted.end!==currentEnd || metrics.cardWidth!==160 || metrics.gap!==15 || width<=0)return null;
const first=Math.floor(left/metrics.step);
const last=Math.ceil((left+width)/metrics.step);
const overlapStart=Math.max(currentStart,start),overlapEnd=Math.min(currentEnd,end);
// Only an interior window with all visible slots retained. Never rely on
// rounding or clamping at either end of the logical scroll extent.
if(left<=metrics.step || left+width>=data.items.length*metrics.step-metrics.step ||
first<overlapStart || last>overlapEnd)return null;
const targets=snap.pending && snap.pending!==snap.settled ? [snap.settled,snap.pending]:[snap.settled];
for(const slot of targets){
if(slot.parentNode!==container || !slot.classList.contains('explore-snap-slot'))return null;
}
return targets;
}
function isExplorePinMounted(container,data){
const pin=data?.pinnedRange;
return !!pin&&container.dataset.exploreVirtualStart===String(pin.start)&&container.dataset.exploreVirtualEnd===String(pin.end);
}
function renderExploreVirtualWindow(container,force = false,geometry = null,mark = null){
if(!container || !container.__exploreVirtualData)return;
if(container.__exploreVirtualRendering)return;
const data = container.__exploreVirtualData;
const items = data.items ||[];
if(!items.length){
if(container.firstChild)container.replaceChildren();
else if(container.dataset.exploreVirtualEnd === '0')return;
container.dataset.exploreVirtualStart = container.dataset.exploreVirtualEnd = '0';
container.dataset.exploreCardsReady = '1';
data.viewportWindowDirty = false;
data.viewportWindowGeneration = exploreVirtualMetricsGeneration;
syncCarouselPaintRow(container);
return;
}
// An already mounted pin has a fixed range. The timer/return job still
// owns settlement, including the normal unpinned resize/scroll check.
if(isExplorePinMounted(container,data)){
if(container.dataset.exploreCardsReady!=='1')container.dataset.exploreCardsReady='1';
return;
}
const nearViewport = force ||(geometry?.nearViewport ?? isExploreVirtualContainerNearViewport(container));
const currentStart = parseInt(container.dataset.exploreVirtualStart || '-1',10);
const currentEnd = parseInt(container.dataset.exploreVirtualEnd || '-1',10);
if(!data.pinnedRange && !nearViewport && currentStart >= 0 && currentEnd >= 0){
if(container.dataset.exploreCardsReady !== '1')container.dataset.exploreCardsReady = '1';
return;
}
const metrics = geometry?.metrics || getExploreVirtualMetrics(container);
const scrollLeft = geometry?.scrollLeft ?? Math.max(0,container.scrollLeft || 0);
const viewportWidth = geometry?.width ?? container.clientWidth;
mark?.('geometry');
let start = 0;
let end = 0;
if(data.pinnedRange){
start = data.pinnedRange.start;
end = data.pinnedRange.end;
}else if(nearViewport){
const coldNarrowBoot = geometry?.bootFirstMount === true && !carouselDesktopMedia.matches;
const buffer = coldNarrowBoot ? 2:getExploreVirtualBufferCards();
const range = getPsnVirtualWindow(items.length,scrollLeft,viewportWidth,metrics.step,buffer);
data.viewportWindowDirty = false;
data.viewportWindowGeneration = exploreVirtualMetricsGeneration;
const expandColdWindow = !coldNarrowBoot && data.bootCompactWindow === true;
data.bootCompactWindow = coldNarrowBoot &&(range.end - range.start < items.length);
if(!force && !expandColdWindow && isPsnVirtualWindowBuffered(currentStart,currentEnd,items.length,range,buffer)){
return;
}
start = range.start;
end = range.end;
}else{
start = 0;
end = Math.min(items.length,getPsnVirtualVisibleCount(viewportWidth,metrics.step)+(getExploreVirtualBufferCards()* 2));
}
if(container.dataset.exploreVirtualStart === String(start)&& container.dataset.exploreVirtualEnd === String(end)){
if(container.dataset.exploreCardsReady !== '1')container.dataset.exploreCardsReady = '1';
return;
}
mark?.('range');
container.__exploreVirtualRendering = true;
const previousScroll = scrollLeft;
const stableSnapTargets=getExploreStableSnapTargets(container,data,metrics,viewportWidth,currentStart,currentEnd,start,end,previousScroll,force,geometry);
const cardCache = data.cardCache;
const desiredNodes =[],loadedImages =[];
let template = null;
const leftWidth = getExploreVirtualSpacerWidth(start,metrics);
const rightCount = Math.max(0,items.length - end);
const rightWidth = getExploreVirtualSpacerWidth(rightCount,metrics);
if(leftWidth > 0)desiredNodes.push(getExploreVirtualSpacer(container,'left',leftWidth));
const suppressReveal = container.dataset.exploreReturnResetting === '1';
const handoff = !data.initialRevealDone && data.animateCards && !container.classList.contains('explore-login-skeleton-mode')&& consumePsnSkeletonHandoff(container);
if(handoff)psnCompletedExploreSkeletonHandoffs.add(container);
const coldBoot = !document.body?.classList.contains('psn-home-interactive');
const narrowBoot = coldBoot && window.matchMedia?.('(max-width: 768px)').matches;
const earlyBootRow = coldBoot &&(container.id === 'latest-games-grid' || container.id === 'recently-visited-grid' ||
(!narrowBoot && container.id === 'latest-dlcs-grid'));
const earlyBootEnd = earlyBootRow ? start+Math.max(1,getPsnVirtualVisibleCount(viewportWidth,metrics.step))+1:start;
for(let i = start;i < end;i++){
const key = String(i);
let card = cardCache.get(key);
if(!card){
template ||= document.createElement('template');
card = createExploreCardElement(items[i],data.cat,i,data.animateCards && !data.initialRevealDone && !suppressReveal,template,loadedImages);
if(coldBoot && i >= earlyBootEnd){
const image = card.querySelector('.game-img');
if(image){image.loading = 'lazy';image.fetchPriority = 'low';}
}
if(handoff&&card.classList.contains('anim-reveal'))card.setAttribute('data-psn-skeleton-handoff','1');
cardCache.set(key,card);
}else if(suppressReveal){
resetExploreRevealCard(card,false);
}else if(data.initialRevealDone && !card.classList.contains('anim-reveal')){
if(!card.classList.contains('no-anim'))card.classList.add('no-anim');
if(card.style.opacity)card.style.opacity = '';
if(card.style.animation)card.style.animation = '';
}
desiredNodes.push(getExploreSnapSlot(card));
}
if(rightWidth > 0)desiredNodes.push(getExploreVirtualSpacer(container,'right',rightWidth));
data.initialRevealDone = true;
// Snap targets retain their original nodes and fixed logical offsets.
const stableSnap=stableSnapTargets && stableSnapTargets.every(slot=>desiredNodes.includes(slot));
mark?.('card build/reuse');
// Reuse the temporary membership set after reconciliation, excluding
// the two optional spacers. It is never stored on the row.
const paintSlots=reconcilePsnVirtualCarouselNodes(container,desiredNodes);
if(paintSlots){
 if(leftWidth>0)paintSlots.delete(desiredNodes[0]);
 if(rightWidth>0)paintSlots.delete(desiredNodes[desiredNodes.length-1]);
}
mark?.('DOM reconcile');
if(loadedImages.length)requestAnimationFrame(()=>{
if(typeof markCoverLoaded!=='function')return;
for(const img of loadedImages)try{markCoverLoaded(img);}catch(e){}
});
if(currentStart!==start)container.dataset.exploreVirtualStart = String(start);
if(currentEnd!==end)container.dataset.exploreVirtualEnd = String(end);
if(container.dataset.exploreCardsReady!=='1')container.dataset.exploreCardsReady = '1';
// Finish paint-slot attribute mutations before the exact native layout check.
syncCarouselPaintRow(container,paintSlots);
mark?.('paint observer sync');
if(previousScroll > 0){
if(stableSnap && !exploreVirtualRestoreAudit){
if(PSN_PERF_DIAGNOSTICS)window.psnRecordExploreVirtualRestore?.(container.id,previousScroll,null,currentStart,currentEnd,start,end,true);
}else{
const actualScroll=container.scrollLeft || 0;
const delta=actualScroll-previousScroll;
if(Math.abs(delta)>1)container.scrollLeft=previousScroll;
if(PSN_PERF_DIAGNOSTICS)window.psnRecordExploreVirtualRestore?.(container.id,previousScroll,actualScroll,currentStart,currentEnd,start,end,!!stableSnap);
}
}
data.mountedGeometry={metrics,width:viewportWidth,generation:exploreVirtualMetricsGeneration,start,end,
keyboard:document.documentElement.dataset.psnCarouselKeyboard==='1'||document.body.classList.contains('psn-keyboard-nav-active')};
mark?.('scroll restore');
container.__exploreVirtualRendering = false;
}
function ensureExploreVirtualStartWindow(container,prepared=null){
if(!container || !container.__exploreVirtualData)return false;
const data = container.__exploreVirtualData;
const items = data.items ||[];
if(!items.length)return false;
const valid=prepared?.data===data&&prepared.generation===exploreVirtualMetricsGeneration;
const metrics = valid?prepared.metrics:getExploreVirtualMetrics(container);
const width = valid?prepared.width:container.clientWidth;
const targetEnd = Math.min(items.length,getPsnVirtualVisibleCount(width,metrics.step)+(getExploreVirtualBufferCards()* 2));
const currentStart = parseInt(container.dataset.exploreVirtualStart || '-1',10);
const currentEnd = parseInt(container.dataset.exploreVirtualEnd || '-1',10);
if(currentStart === 0 && currentEnd >= targetEnd)return false;
// Preserve native scrollLeft after the reset, including any snap/clamp.
// The independent width/metrics have already been sampled once.
renderExploreVirtualWindow(container,true,{metrics,width,nearViewport:true});
return true;
}
function smoothResetExploreVirtualCarouselToStart(container,measuredLeft,measuredGeometry=null){
if(!container || !container.__exploreVirtualData)return;
cancelExploreVirtualColdRender(container);
if(container.__exploreVirtualFrame){
(container.__exploreVirtualSharedFrame?window.psnCancelScrollFrame:cancelAnimationFrame)(container.__exploreVirtualFrame);
container.__exploreVirtualFrame = 0;
}
const previousReturn=!!container.__exploreVirtualResetJob;
cancelExploreVirtualReset(container);
const startLeft = measuredLeft ?? (container.scrollLeft || 0);
if(startLeft <= 1){
const data=container.__exploreVirtualData;
const prepared=measuredGeometry?.data===data&&measuredGeometry.generation===exploreVirtualMetricsGeneration?
measuredGeometry:(data.items?.length?{data,generation:exploreVirtualMetricsGeneration,metrics:getExploreVirtualMetrics(container),width:container.clientWidth}:null);
if(previousReturn&&container.__exploreVirtualData.pinnedRange){
delete container.__exploreVirtualData.pinnedRange;
container.__exploreVirtualData.viewportWindowDirty=true;
}
delete container.dataset.exploreReturnResetting;
delete container.dataset.exploreSkipNextReturnReveal;
// The explicit assignment also cancels any in-flight native smooth scroll.
container.scrollLeft = 0;
ensureExploreVirtualStartWindow(container,prepared);
return;
}
const data=container.__exploreVirtualData;
const items=data.items||[];
// Read before resetting animations, not after invalidating those styles.
const valid=measuredGeometry?.data===data&&measuredGeometry.generation===exploreVirtualMetricsGeneration;
const metrics=valid?measuredGeometry.metrics:getExploreVirtualMetrics(container);
const width=valid?measuredGeometry.width:container.clientWidth;
const resetGeometry={metrics,width,scrollLeft:startLeft,nearViewport:true};
const rawStart=Math.floor(startLeft/Math.max(1,metrics.step));
const baseVisibleCount=getPsnVirtualVisibleCount(width,metrics.step);
container.dataset.exploreReturnResetting = '1';
container.dataset.exploreSkipNextReturnReveal = '1';
container.querySelectorAll('.game-card').forEach(card => resetExploreRevealCard(card,false));
const neededEnd=Math.min(items.length,rawStart+baseVisibleCount+getExploreVirtualBufferCards()+2);
const currentStart=Number(container.dataset.exploreVirtualStart??-1),currentEnd=Number(container.dataset.exploreVirtualEnd??-1);
// Retain the existing buffered nodes when they already cover the full
// return trajectory. Shrinking and re-expanding them is pure churn.
const pinnedEnd=currentStart===0&&currentEnd>=neededEnd?currentEnd:neededEnd;
pinExploreVirtualRange(container,0,pinnedEnd,900,false,resetGeometry);
try{
container.scrollTo({left:0,behavior:'smooth'});
}catch(e){
container.scrollLeft = 0;
delete data.pinnedRange;
renderExploreVirtualWindow(container,true);
delete container.dataset.exploreReturnResetting;
return;
}
// The browser already dispatches native scroll events during the smooth
// return. Reuse their shared offset and only schedule a completion check
// when zero is reached. A deadline preserves the original timeout fallback.
const job={timer:0,queue:null};
const finishReset=(force=false)=>{
container.__exploreVirtualResetFrame=0;
if(container.__exploreVirtualResetJob!==job)return;
if(!container.isConnected||container.__exploreVirtualData!==data||exploreVirtualViewportObserverPaused){cancelExploreVirtualReset(container);return;}
const left=container.scrollLeft||0;
if(left>1&&!force)return;
// For the deadline fallback, capture independent dimensions before
// writing the offset. Still read back the live x in render if nonzero.
const geometry={width:container.clientWidth,metrics:getExploreVirtualMetrics(container),nearViewport:true};
if(left===0)geometry.scrollLeft=0;
else container.scrollLeft=0;
cancelExploreVirtualReset(container);
if(container.__exploreVirtualPinTimer){clearTimeout(container.__exploreVirtualPinTimer);container.__exploreVirtualPinTimer=0;}
delete data.pinnedRange;
renderExploreVirtualWindow(container,true,geometry);
delete container.dataset.exploreReturnResetting;
};
job.queue=()=>{
if(container.__exploreVirtualResetJob!==job||container.__exploreVirtualResetFrame)return;
container.__exploreVirtualResetFrame=requestAnimationFrame(()=>finishReset(false));
};
container.__exploreVirtualResetJob=job;
job.timer=setTimeout(()=>{
if(container.__exploreVirtualResetJob!==job)return;
if(container.__exploreVirtualResetFrame)cancelAnimationFrame(container.__exploreVirtualResetFrame);
finishReset(true);
},900);
// Once, in case the browser snapped immediately with no scroll event.
job.queue();
}
let exploreRenderFrameStamp = -1;
let exploreRenderFrameCount = 0;
function deferBootExploreVirtualRender(container,force){
if(document.body?.classList.contains('psn-home-interactive')&& !window.psnEntryVisualBusy())return false;
if(force)container.__exploreVirtualForcePending = true;
container.__exploreVirtualData.viewportWindowDirty = true;
pendingBootExploreVirtualRows.add(container);
return true;
}
function resumeBootExploreVirtualRows(){
if(!document.body?.classList.contains('psn-home-interactive')){
pendingBootExploreVirtualRows.clear();
return;
}
if(window.psnEntryVisualBusy())return;
const pending = Array.from(pendingBootExploreVirtualRows);
pendingBootExploreVirtualRows.clear();
for(const container of pending){
if(!container.isConnected || !container.__exploreVirtualData)continue;
const data = container.__exploreVirtualData;
if(data.viewportWindowDirty === false && !container.__exploreVirtualForcePending)continue;
if(container.__exploreVirtualViewportObserved && container.__exploreVirtualNearViewport === false && container.dataset.exploreVirtualStart != null){
container.__exploreVirtualForcePending = false;
continue;
}
scheduleExploreVirtualRender(container);
}
}
window.addEventListener('psn-main-interactivity-change',resumeBootExploreVirtualRows);
window.addEventListener('psn-entry-visual-settled',()=> setTimeout(resumeBootExploreVirtualRows,32));
window.addEventListener('psn-lab-change',e=>{
 if(!e.detail.changed.includes('rows')||window.psnLabOff('rows'))return;
 refreshExploreVirtualCarousels(true);
 document.querySelectorAll('.psn-universal-virtual-carousel').forEach(row=>psnMountedVirtualCarousels.get(row)?.refresh());
});
function scheduleExploreVirtualRender(container,force = false){
if(window.psnLabOff('rows'))return;
if(!container || !container.__exploreVirtualData)return;
if(exploreVirtualViewportObserverPaused){
container.__exploreVirtualData.viewportWindowDirty = true;
return;
}
if(deferBootExploreVirtualRender(container,force))return;
if(!force && !container.__exploreVirtualForcePending && !container.__exploreVirtualData.pinnedRange &&
container.__exploreVirtualViewportObserved && container.__exploreVirtualNearViewport === false && container.dataset.exploreVirtualStart != null)return;
if(force)container.__exploreVirtualForcePending = true;
if(container.__exploreVirtualFrame)return;
if(container.__exploreVirtualAfterPaint || container.__exploreVirtualLayoutObserver || container.__exploreVirtualBootLayoutToken){
if(window.psnVisualScrollBusy?.()!== true && !container.__exploreVirtualData.pinnedRange)return;
cancelExploreVirtualColdRender(container);
}
const renderScheduled =(geometry=null)=>{
const bootToken=container.__exploreVirtualBootLayoutToken;
container.__exploreVirtualBootLayoutToken=null;
cancelExploreVirtualColdRender(container);
try{
if(exploreVirtualViewportObserverPaused||!container.isConnected||!container.__exploreVirtualData)return;
if(deferBootExploreVirtualRender(container,false))return;
if(!container.__exploreVirtualForcePending && !container.__exploreVirtualData.pinnedRange &&
container.__exploreVirtualViewportObserved && container.__exploreVirtualNearViewport===false && container.dataset.exploreVirtualStart!=null)return;
const forceNow=container.__exploreVirtualForcePending===true;
container.__exploreVirtualForcePending=false;
const started=performance.now();
const trace = window.psnEntryTraceActive?.()&& window.psnVisualScrollBusy?.()!== true ?[]:null;
let stageStarted=started;
const mark=trace ? name=>{const now=performance.now();trace.push(name+' '+(now-stageStarted).toFixed(1)+'ms');stageStarted=now;}:null;
renderExploreVirtualWindow(container,forceNow,geometry,mark);
const rowName=container.id||container.__exploreVirtualData?.cat||'row';
if(trace&&performance.now()-started>=65){mark('finish');console.log('[PSN PERF] Explore stages: '+rowName+' | '+trace.join(' | '));}
if(trace)window.psnTraceEntryBootWork?.('Explore virtual: '+rowName,started,performance.now());
window.psnReportSlowLayoutTask('Explore virtual: '+rowName,started);
}finally{
if(bootToken)window.psnReleasePostEntryColdLayout?.(bootToken);
}
};
const startColdLayout =()=>{
exploreColdRenderOwner=container;
if(typeof ResizeObserver==='function' && container.isConnected && !document.hidden){
try{
const observer=container.__exploreVirtualLayoutObserver=new ResizeObserver(()=>{
if(container.__exploreVirtualLayoutObserver===observer)renderScheduled();
});
observer.observe(container);
container.__exploreVirtualAfterPaint=setTimeout(renderScheduled,100);
return;
}catch(e){
container.__exploreVirtualLayoutObserver?.disconnect();
container.__exploreVirtualLayoutObserver=null;
}
}
container.__exploreVirtualAfterPaint=setTimeout(renderScheduled,0);
};
const enqueue=()=>{
if(window.psnVisualScrollBusy?.()===true || container.__exploreVirtualData?.pinnedRange){
container.__exploreVirtualSharedFrame=true;
container.__exploreVirtualFrame=window.psnQueueScrollFrame('carousel-virtual',frame=>run(frame.stamp,frame));
}else{
container.__exploreVirtualSharedFrame=false;
container.__exploreVirtualFrame=requestAnimationFrame(run);
}
};
const run = (stamp,frame=null) =>{
if(exploreVirtualViewportObserverPaused || !container.isConnected || !container.__exploreVirtualData){
container.__exploreVirtualFrame = 0;
container.__exploreVirtualForcePending = false;
if(container.__exploreVirtualData)container.__exploreVirtualData.viewportWindowDirty = true;
return;
}
if(deferBootExploreVirtualRender(container,false)){
container.__exploreVirtualFrame = 0;
return;
}
if(exploreRenderFrameStamp !== stamp){exploreRenderFrameStamp = stamp;exploreRenderFrameCount = 0;}
const interactive = window.psnVisualScrollBusy?.()===true || !!container.__exploreVirtualData.pinnedRange;
if(exploreRenderFrameCount >= 1 ||(!interactive && exploreColdRenderOwner)){
enqueue();return;
}
container.__exploreVirtualFrame = 0;
exploreRenderFrameCount++;
if(interactive){
if(!frame){renderScheduled();return;}
const data=container.__exploreVirtualData;
const mountedPin=isExplorePinMounted(container,data);
const nearViewport=!mountedPin&&(container.__exploreVirtualForcePending===true||isExploreVirtualContainerNearViewport(container));
const geometry=!mountedPin&&data.items?.length ? {
metrics:getExploreVirtualMetrics(container),
scrollLeft:Math.max(0,frame.read(container,'scrollLeft')||0),
width:frame.read(container,'clientWidth'),nearViewport,sharedFrame:true
}:null;
return()=>{
if(container.__exploreVirtualData!==data || !container.isConnected)return;
renderScheduled(geometry);
if(PSN_PERF_DIAGNOSTICS)window.psnRecordCarouselScrollCoalesced?.('virtual-shared-frame',container.id);
};
}
if(frame)return()=>runCold();
return runCold();
};
const runCold=()=>{
if(container.dataset.exploreVirtualStart != null && typeof window.psnQueuePostEntryColdLayout==='function'){
const token={};
container.__exploreVirtualBootLayoutToken=token;
if(window.psnQueuePostEntryColdLayout(token,()=>{
if(container.__exploreVirtualBootLayoutToken!==token)return false;
if(exploreVirtualViewportObserverPaused || !container.isConnected || !container.__exploreVirtualData){
cancelExploreVirtualColdRender(container);
if(container.__exploreVirtualData)container.__exploreVirtualData.viewportWindowDirty=true;
return false;
}
if(deferBootExploreVirtualRender(container,false)){
cancelExploreVirtualColdRender(container);
return false;
}
if(window.psnVisualScrollBusy?.()===true || container.__exploreVirtualData.pinnedRange || exploreColdRenderOwner){
cancelExploreVirtualColdRender(container);
scheduleExploreVirtualRender(container);
return false;
}
if(!container.__exploreVirtualForcePending && container.__exploreVirtualViewportObserved && container.__exploreVirtualNearViewport===false){
cancelExploreVirtualColdRender(container);
return false;
}
startColdLayout();
return true;
}))return;
container.__exploreVirtualBootLayoutToken=null;
}
startColdLayout();
};
enqueue();
}
function forEachExploreVirtualContainer(callback){
exploreVirtualContainers.forEach(container =>{
if(!container || !container.isConnected || !container.__exploreVirtualData){
if(container)cancelExploreVirtualPendingWork(container);
unobserveExploreVirtualContainer(container);
exploreVirtualContainers.delete(container);
return;
}
callback(container);
});
}
function refreshExploreVirtualCarousels(force = false){
if(!exploreVirtualView || exploreVirtualView.style.display === 'none')return;
forEachExploreVirtualContainer(container => scheduleExploreVirtualRender(container,force));
}
function refreshExploreVirtualCarouselsNow(force = false,deferFar=false,stableHomeOffsets=null){
if(window.psnLabOff('rows'))return;
if(!exploreVirtualView || exploreVirtualView.style.display === 'none')return;
const jobs =[];
const prewarmRoot=deferFar&&isExploreVirtualViewportObserverActive()&&!document.body.classList.contains('psn-keyboard-nav-active')&&!document.documentElement.classList.contains('psn-input-keyboard')?getExploreRevealRootRect():null;
forEachExploreVirtualContainer(container =>{
if(container.__exploreVirtualFrame){
(container.__exploreVirtualSharedFrame?window.psnCancelScrollFrame:cancelAnimationFrame)(container.__exploreVirtualFrame);
container.__exploreVirtualFrame = 0;
}
cancelExploreVirtualColdRender(container);
pendingBootExploreVirtualRows.delete(container);
let forceNow = force || container.__exploreVirtualForcePending === true;
container.__exploreVirtualForcePending = false;
const data = container.__exploreVirtualData;
const alreadyMounted = Number(container.dataset.exploreVirtualStart ?? -1)>= 0 && Number(container.dataset.exploreVirtualEnd ?? -1)>= 0;
if(alreadyMounted&&data.items?.length&&isExplorePinMounted(container,data)&&
container.__exploreVirtualMetricsGeneration===exploreVirtualMetricsGeneration){
if(container.dataset.exploreCardsReady!=='1')container.dataset.exploreCardsReady='1';
return;
}
if(window.psnEntryVisualBusy()&& alreadyMounted && !data.pinnedRange){
deferBootExploreVirtualRender(container,forceNow);
return;
}
if(!force && alreadyMounted && !data.pinnedRange && container.__exploreVirtualViewportObserved && container.__exploreVirtualNearViewport === false){
forceNow = false;
data.viewportWindowDirty = true;
}
let rowSnapshot=null;
if(prewarmRoot&&alreadyMounted&&!data.pinnedRange){
const rect=rowSnapshot=container.getBoundingClientRect();
if(rect.bottom<=prewarmRoot.top-EXPLORE_VIRTUAL_VERTICAL_MARGIN||rect.top>=prewarmRoot.bottom+EXPLORE_VIRTUAL_VERTICAL_MARGIN){
data.viewportWindowDirty=true;container.__exploreVirtualForcePending=forceNow;
return;
}
}
const nearViewport = forceNow || isExploreVirtualContainerNearViewport(container,prewarmRoot,rowSnapshot);
const needsGeometry = data.items?.length &&(nearViewport || data.pinnedRange || !alreadyMounted);
const geometry = needsGeometry ?{
metrics:getExploreVirtualMetrics(container),
scrollLeft:stableHomeOffsets?.get(container)??Math.max(0,container.scrollLeft || 0),
width:container.clientWidth,
nearViewport
}:{nearViewport};
jobs.push({container,forceNow,geometry});
});
for(const{container,forceNow,geometry}of jobs)renderExploreVirtualWindow(container,forceNow,geometry);
}
function attachExploreVirtualHandlers(container){
if(!container)return;
observeExploreVirtualContainer(container);
if(container.__exploreVirtualHandlersAttached)return;
container.__exploreVirtualHandlersAttached = true;
// Unsupported browsers retain the exact native scroll restoration path.
if('onscrollsnapchange' in container && 'onscrollsnapchanging' in container){
container.addEventListener('scrollsnapchanging',event=>{
if(!event.isTrusted || event.target!==container)return;
const snap=container.__exploreNativeSnap|| (container.__exploreNativeSnap={});
snap.pending=event.snapTargetInline;
},{passive:true});
container.addEventListener('scrollsnapchange',event=>{
if(!event.isTrusted || event.target!==container)return;
const snap=container.__exploreNativeSnap|| (container.__exploreNativeSnap={});
snap.settled=event.snapTargetInline;snap.pending=null;
},{passive:true});
}
const markIntent =()=>{container.__exploreUserIntentUntil = Date.now()+ 1800;};
let pointerOrigin = null;
container.addEventListener('pointerdown',event =>{
pointerOrigin ={x:event.clientX,y:event.clientY,id:event.pointerId};
},{passive:true});
container.addEventListener('pointermove',event =>{
if(!pointerOrigin || event.pointerId !== pointerOrigin.id)return;
if(Math.abs(event.clientX - pointerOrigin.x)> 7 &&
Math.abs(event.clientX - pointerOrigin.x)> Math.abs(event.clientY - pointerOrigin.y)){
markIntent();
pointerOrigin = null;
}
},{passive:true});
container.addEventListener('pointerup',()=>{pointerOrigin = null;},{passive:true});
container.addEventListener('pointercancel',()=>{pointerOrigin = null;},{passive:true});
container.addEventListener('wheel',event =>{if(event.deltaX || event.shiftKey)markIntent();},{passive:true});
container.addEventListener('keydown',event =>{
if(['ArrowLeft','ArrowRight','Home','End'].includes(event.key))markIntent();
});
container.addEventListener('scroll',event =>{
const data = container.__exploreVirtualData;
const userIntent = Date.now()<= Number(container.__exploreUserIntentUntil || 0);
// Reuse only the position captured during this native scroll dispatch.
const returning=container.__exploreVirtualResetJob;
const left = userIntent || data?.pinnedRange || returning ? Math.max(0,window.psnHorizontalScrollEventLeft(event) || 0):0;
if(returning&&left<=1)returning.queue();
if(userIntent && left > 2)container.__exploreWasUserScrolled = true;
if(!data)return;
const pin=data.pinnedRange;
if(pin){
// A pin through the last item has no right boundary to measure. Even
// after a resize, a fully mounted row contains every possible viewport.
const toEnd=pin.end>=data.items.length;
if(toEnd&&pin.start===0)return;
const step=getExploreVirtualMetrics(container).step;
const first=Math.floor(left/Math.max(1,step));
if(first>=pin.start&&(toEnd||first+getPsnVirtualVisibleCount(container.clientWidth,step)<=pin.end))return;
clearTimeout(container.__exploreVirtualPinTimer);
container.__exploreVirtualPinTimer = 0;
delete data.pinnedRange;
data.viewportWindowDirty = true;
}
// The minimum normal window is four visible cards plus the two buffers.
// A clean, fully mounted small row cannot change its range at any scroll
// position or viewport width. Keep resize, boot and pin work on the normal path.
if(data.viewportWindowDirty === false && data.viewportWindowGeneration === exploreVirtualMetricsGeneration &&
container.__exploreVirtualMetricsGeneration === exploreVirtualMetricsGeneration &&
!data.bootCompactWindow && !container.__exploreVirtualForcePending &&
container.dataset.exploreVirtualStart === '0' && container.dataset.exploreVirtualEnd === String(data.items.length) &&
data.items.length <= 4 + 2 * getExploreVirtualBufferCards())return;
data.viewportWindowDirty = true;
scheduleExploreVirtualRender(container);
},{passive:true});
if(!window.__exploreVirtualResizeAttached){
window.__exploreVirtualResizeAttached = true;
let lastExploreViewport = `${window.innerWidth}|${window.innerHeight}|${window.devicePixelRatio || 1}`;
window.addEventListener('resize',()=>{
const next = `${window.innerWidth}|${window.innerHeight}|${window.devicePixelRatio || 1}`;
if(next === lastExploreViewport)return;
lastExploreViewport = next;
exploreVirtualMetricsGeneration++;
},{passive:true});
window.registerPsnResizeFrameTask(()=>{
if(!exploreVirtualView || !exploreVirtualView.isConnected || exploreVirtualView.style.display === 'none')return;
forEachExploreVirtualContainer(current =>{
if(current.__exploreVirtualData)current.__exploreVirtualData.viewportWindowDirty = true;
if(!current.__exploreVirtualViewportObserved || current.__exploreVirtualNearViewport !== false || current.dataset.exploreVirtualStart == null)scheduleExploreVirtualRender(current,true);
});
},'Explore virtual rows');
}
}
function reconcileExploreCardCache(previousData,cat,items){
const oldCache = previousData?.cardCache;
if(!oldCache || previousData.cat !== cat)return new Map();
const oldItems = previousData.items;
if(oldItems === items ||(oldItems.length === items.length && items.every((item,index)=> item === oldItems[index])))return oldCache;
const next = new Map();
for(const[key,card]of oldCache){
const index = Number(key);
if(index < items.length && oldItems[index]=== items[index])next.set(key,card);
}
return next;
}
function setExploreVirtualData(container,cat,items,animateCards){
if(!container)return;
const previousData = container.__exploreVirtualData;
const firstMount = !previousData;
const bootFirstMount = firstMount && !document.body?.classList.contains('psn-home-interactive');
if(!firstMount)cancelExploreVirtualPendingWork(container);
if(firstMount){
container.__exploreWasUserScrolled = false;
container.__exploreUserIntentUntil = 0;
if(!bootFirstMount)container.scrollLeft = 0;
}
const sourceItems = Array.isArray(items)? items:[];
const visibleItems =(typeof window.hasStoreContentBlocks === 'function' && window.hasStoreContentBlocks())
? sourceItems.filter(item => !window.isStoreContentBlocked(item,cat))
:sourceItems;
invalidateExploreVirtualMetrics(container);
container.__exploreNativeSnap=null;
exploreVirtualContainers.add(container);
const cardCache = reconcileExploreCardCache(previousData,cat,visibleItems);
container.__exploreVirtualData ={cat,items:visibleItems,animateCards:!!animateCards,initialRevealDone:false,cardCache};
container.dataset.exploreCat = cat;
container.dataset.countAwareTotal = String(visibleItems.length);
if(typeof window.updateCountAwareSectionTitle === 'function')window.updateCountAwareSectionTitle(container.id,visibleItems.length);
if(typeof window.updateExploreUpdatePill === 'function')window.updateExploreUpdatePill(container.id,visibleItems);
container.dataset.exploreVirtual = '1';
delete container.dataset.exploreVirtualStart;
delete container.dataset.exploreVirtualEnd;
attachExploreVirtualHandlers(container);
if(bootFirstMount){
const geometry ={metrics:getExploreVirtualMetrics(container),scrollLeft:0,width:container.clientWidth,bootFirstMount:true};
container.__exploreBootPreloadGeometry ={metrics:geometry.metrics,width:geometry.width,generation:exploreVirtualMetricsGeneration};
renderExploreVirtualWindow(container,true,geometry);
if(!carouselDesktopMedia.matches){
container.__exploreVirtualData.viewportWindowDirty = true;
pendingBootExploreVirtualRows.add(container);
}
}else{
renderExploreVirtualWindow(container,true);
if(firstMount && container.scrollLeft !== 0)container.scrollLeft = 0;
}
if(typeof window.scheduleCarouselArrowSync === 'function')window.scheduleCarouselArrowSync(container);
}
function getExploreRevealViewportRect(){
const viewport = window.visualViewport;
const left = viewport?.offsetLeft || 0;
const top = viewport?.offsetTop || 0;
const right = left +(viewport?.width || window.innerWidth || document.documentElement.clientWidth || 0);
const bottom = top +(viewport?.height || window.innerHeight || document.documentElement.clientHeight || 0);
return{top,left,right,bottom};
}
function intersectExploreRevealRoot(viewport,rect){
if(!rect)return viewport;
return{top:Math.max(viewport.top,rect.top),left:Math.max(viewport.left,rect.left),
right:Math.min(viewport.right,rect.right),bottom:Math.min(viewport.bottom,rect.bottom)};
}
function getExploreRevealRootRect(){
const main=document.getElementById('scroll-area')|| document.querySelector('.main-content');
return intersectExploreRevealRoot(getExploreRevealViewportRect(),main?.getBoundingClientRect());
}
function getExploreRevealCardTarget(card){
const slot=card.parentElement;
return slot?.classList.contains('explore-snap-slot')? slot:card;
}
function getExploreRevealCardRect(card){
return getExploreRevealCardTarget(card).getBoundingClientRect();
}
function isExploreCardVisibleForReveal(card,containerRect,rootRect,margin = EXPLORE_REVEAL_VIEWPORT_MARGIN){
if(!card || !card.isConnected || !containerRect || !rootRect || isPsnExplicitPaintSuspended(card))return false;
return isExploreRevealRectVisible(getExploreRevealCardRect(card),containerRect,rootRect,margin);
}
function isExploreRevealRectVisible(cardRect,containerRect,rootRect,margin){
return(
cardRect.right > containerRect.left - margin &&
cardRect.left < containerRect.right + margin &&
cardRect.bottom > rootRect.top - margin &&
cardRect.top < rootRect.bottom + margin
);
}
const psnExploreQueuedRevealCards = new Set();
let psnExploreQueuedRevealFrame = 0;
function forgetExploreQueuedReveal(card){
psnExploreQueuedRevealCards.delete(card);
if(!psnExploreQueuedRevealCards.size && psnExploreQueuedRevealFrame){
cancelAnimationFrame(psnExploreQueuedRevealFrame);
psnExploreQueuedRevealFrame = 0;
}
}
function cancelExploreRevealWork(){
const hadReplayFrame = !!window.__exploreRevealReplayFrame || !!window.__exploreRevealLayoutObserver;
window.__exploreRevealLayoutObserver?.disconnect();
window.__exploreRevealLayoutObserver = null;
if(window.__exploreRevealReplayTimer)clearTimeout(window.__exploreRevealReplayTimer);
if(hadReplayFrame)cancelAnimationFrame(window.__exploreRevealReplayFrame);
window.__exploreRevealReplayTimer = window.__exploreRevealReplayFrame = 0;
if(psnExploreQueuedRevealFrame)cancelAnimationFrame(psnExploreQueuedRevealFrame);
psnExploreQueuedRevealFrame = 0;
for(const card of psnExploreQueuedRevealCards)resetExploreRevealCard(card,false);
psnExploreQueuedRevealCards.clear();
const view = document.getElementById('view-explore');
if(view &&(hadReplayFrame || window.__exploreBootRevealActive)){
for(const card of view.querySelectorAll('.game-card[data-explore-reveal-pending="1"]'))resetExploreRevealCard(card,false);
}
if(view?.classList.contains('explore-return-reveal-prep'))view.classList.remove('explore-return-reveal-prep');
}
document.addEventListener('visibilitychange',()=>{
if(document.hidden)cancelExploreRevealWork();
});
function detachExploreRevealCleanup(card){
const cleanup = card?.__psnExploreRevealCleanup;
if(!cleanup)return;
card.removeEventListener('animationend',cleanup);
card.removeEventListener('animationcancel',cleanup);
delete card.__psnExploreRevealCleanup;
}
function resetExploreRevealCard(card,markPending = false){
if(!card)return;
forgetExploreQueuedReveal(card);
detachExploreRevealCleanup(card);
if(card.hasAttribute('data-psn-skeleton-handoff'))card.removeAttribute('data-psn-skeleton-handoff');
if(card.classList.contains('anim-reveal'))card.classList.remove('anim-reveal');
if(!card.classList.contains('no-anim'))card.classList.add('no-anim');
if(card.style.animation||card.style.getPropertyPriority('animation'))card.style.animation='';
if(card.style.opacity||card.style.getPropertyPriority('opacity'))card.style.opacity='';
if(card.style.getPropertyValue('--tile-idx'))card.style.removeProperty('--tile-idx');
if(markPending){
if(card.dataset.exploreRevealInteractionLock!==undefined)delete card.dataset.exploreRevealInteractionLock;
if(card.dataset.exploreRevealPending!=='1')card.dataset.exploreRevealPending='1';
}else if(card.dataset.exploreRevealPending!==undefined){
delete card.dataset.exploreRevealPending;
}
}
function prepareExploreBootRevealCard(card,seamless = false){
if(!card)return;
const alreadyPrepared = card.dataset.exploreRevealPending === '1' &&
card.dataset.exploreRevealInteractionLock === undefined &&
!card.__psnExploreRevealCleanup && !psnExploreQueuedRevealCards.has(card)&&
!card.hasAttribute('data-psn-skeleton-handoff')&&
!card.classList.contains('anim-reveal')&& card.classList.contains('no-anim')&&
card.style.opacity === '0' && !card.style.getPropertyValue('--tile-idx')&&
(card.style.animation === '' || card.style.animation === 'none');
if(!alreadyPrepared)resetExploreRevealCard(card,true);
const nextAnimation = seamless ? 'none':'';
if(card.style.animation !== nextAnimation)card.style.animation = nextAnimation;
if(card.style.opacity !== '0')card.style.opacity = '0';
}
function settleExploreRevealCardForInteraction(card){
if(!card)return;
forgetExploreQueuedReveal(card);
detachExploreRevealCleanup(card);
card.dataset.exploreRevealInteractionLock = '1';
card.removeAttribute('data-psn-skeleton-handoff');
delete card.dataset.exploreRevealPending;
card.classList.remove('anim-reveal');
card.classList.add('no-anim');
card.style.animation = '';
card.style.opacity = '';
card.style.removeProperty('--tile-idx');
}
function classifyExploreRevealCards(cards,view = null){
const decisions =[];
for(const card of cards){
if(!card || !card.isConnected ||(view && !view.contains(card)))continue;
const mode = isPsnExplicitPaintSuspended(card)? 'suspended':
(card.dataset.exploreRevealInteractionLock === '1')? 'interaction':'reveal';
decisions.push({card,mode});
}
return decisions;
}
function startExploreQueuedReveals(cards,knownDecisions = null){
const view = document.getElementById('view-explore');
if(!view || view.style.display === 'none' || document.hidden || browseMotionReduced()){
for(const card of cards)resetExploreRevealCard(card,false);
return;
}
const decisions = knownDecisions || classifyExploreRevealCards(cards,view);
for(const{card,mode}of decisions){
if(!card.isConnected || !view.contains(card))continue;
if(mode === 'suspended'){
resetExploreRevealCard(card,false);
continue;
}
if(mode === 'interaction'){
settleExploreRevealCardForInteraction(card);
continue;
}
card.style.animation = '';
card.style.opacity = '';
card.classList.add('anim-reveal');
detachExploreRevealCleanup(card);
const cleanup = event =>{
if(event.target !== card || event.pseudoElement ||(event.animationName !== 'tileReveal' && event.animationName !== 'psnFeaturedServerRise' && event.animationName !== 'psnSkeletonHandoff'))return;
if(event.type === 'animationcancel' && card.classList.contains('anim-reveal')&&
!isPsnExplicitPaintSuspended(card)&& card.getAnimations?.().some(a => a.animationName === event.animationName &&(a.pending || a.playState === 'running')))return;
detachExploreRevealCleanup(card);
card.removeAttribute('data-psn-skeleton-handoff');
card.classList.remove('anim-reveal');
card.classList.add('no-anim');
};
card.__psnExploreRevealCleanup = cleanup;
card.addEventListener('animationend',cleanup);
card.addEventListener('animationcancel',cleanup);
}
}
function runExploreRevealBatch(cards,options ={}){
if(!cards || !cards.length)return;
if(document.hidden || browseMotionReduced()){
cards.forEach(card => resetExploreRevealCard(card,false));
return;
}
const decisions=classifyExploreRevealCards(cards);
const carouselIndexes = new Map(),carouselHandoffs=new Map(),prepared =[];
for(const{card,mode}of decisions){
if(mode === 'suspended'){
resetExploreRevealCard(card,false);
continue;
}
if(mode === 'interaction'){
settleExploreRevealCardForInteraction(card);
continue;
}
const carousel = card.closest('.horizontal-scroll');
if(!carouselHandoffs.has(carousel))carouselHandoffs.set(carousel,consumePsnSkeletonHandoff(carousel));
card.toggleAttribute('data-psn-skeleton-handoff',carouselHandoffs.get(carousel));
const index = carouselIndexes.get(carousel)|| 0;
carouselIndexes.set(carousel,index + 1);
delete card.dataset.exploreRevealPending;
detachExploreRevealCleanup(card);
card.classList.remove('anim-reveal','no-anim');
card.style.animation = 'none';
card.style.opacity = carouselHandoffs.get(carousel)? '.65':'0';
card.style.setProperty('--tile-idx',Math.min(index,10));
psnExploreQueuedRevealCards.add(card);
prepared.push(card);
}
if(!prepared.length)return;
if(options.freshLayout){
for(const card of prepared)forgetExploreQueuedReveal(card);
const lockedEntry = options.bootReveal === true &&
(!document.body?.classList.contains('psn-home-interactive')||
document.body.classList.contains('site-disclaimer-input-lock'));
startExploreQueuedReveals(prepared,lockedEntry ? prepared.map(card=>({card,mode:'reveal'})):null);
}else if(!psnExploreQueuedRevealFrame){
psnExploreQueuedRevealFrame = requestAnimationFrame(()=>{
psnExploreQueuedRevealFrame = 0;
const ready = Array.from(psnExploreQueuedRevealCards);
psnExploreQueuedRevealCards.clear();
startExploreQueuedReveals(ready);
});
}
}
function collectExploreVisibleRevealCards(containers,limit){
const visibleCards =[];
const rootRect = getExploreRevealRootRect();
const margin = EXPLORE_REVEAL_VIEWPORT_MARGIN;
for(const container of containers){
if(visibleCards.length >= limit)break;
if(!container || !container.isConnected)continue;
const containerRect = container.getBoundingClientRect();
if(containerRect.bottom <= rootRect.top - margin || containerRect.top >= rootRect.bottom + margin)continue;
for(const card of container.querySelectorAll('.game-card[data-explore-reveal-pending="1"]')){
if(visibleCards.length >= limit)break;
if(isExploreCardVisibleForReveal(card,containerRect,rootRect,margin))visibleCards.push(card);
}
}
return visibleCards;
}
function collectExploreVisibleRevealCardsFromCloak(containers,limit){
const visibleCards =[];
const rootRect = getExploreRevealRootRect();
const margin = EXPLORE_REVEAL_VIEWPORT_MARGIN;
for(let c = 0;c < containers.length && visibleCards.length < limit;c++){
const container = containers[c];
if(!container || !container.isConnected)continue;
const containerRect = container.getBoundingClientRect();
if(containerRect.bottom <= rootRect.top - margin || containerRect.top >= rootRect.bottom + margin)continue;
const cards = container.querySelectorAll('.game-card');
const count = cards.length;
if(!count)continue;
let start = 0;
let end = count;
if(count > 16){
const leftEdge = containerRect.left - margin;
const rightEdge = containerRect.right + margin;
let lo = 0;
let hi = count;
while(lo < hi){
const mid =(lo + hi)>> 1;
const rect = getExploreRevealCardRect(cards[mid]);
if(rect.right > leftEdge)hi = mid;
else lo = mid + 1;
}
start = Math.max(0,lo - 2);
lo = start;
hi = count;
while(lo < hi){
const mid =(lo + hi)>> 1;
const rect = getExploreRevealCardRect(cards[mid]);
if(rect.left >= rightEdge)hi = mid;
else lo = mid + 1;
}
end = Math.min(count,lo + 2);
}
for(let i = start;i < end && visibleCards.length < limit;i++){
const card = cards[i];
if(isExploreCardVisibleForReveal(card,containerRect,rootRect,margin))visibleCards.push(card);
}
}
return visibleCards;
}
let exploreBootBridgeViewportRevision=0;
function invalidateExploreBootBridgeViewport(){exploreBootBridgeViewportRevision++;}
window.addEventListener('resize',invalidateExploreBootBridgeViewport,{passive:true});
window.visualViewport?.addEventListener('resize',invalidateExploreBootBridgeViewport,{passive:true});
window.visualViewport?.addEventListener('scroll',invalidateExploreBootBridgeViewport,{passive:true});
function captureExploreBootSkeletonBridge(view,geometryCache = null){
if(!view || typeof IntersectionObserver!=='function' || document.hidden)return null;
const viewport=getExploreRevealViewportRect();
const rows=[];
for(const row of view.querySelectorAll('.horizontal-scroll.explore-login-skeleton-mode')){
const nodes=Array.from(row.querySelectorAll(':scope > .explore-login-skeleton'));
if(!nodes.length)continue;
const rowRect=row.getBoundingClientRect(),width=row.offsetWidth,height=row.offsetHeight;
geometryCache?.horizontalRects.set(row,rowRect);
if(!width || !height || !rowRect.width || !rowRect.height){
rows.push({row,boxes:nodes.map(node=>({node})),hidden:true});continue;
}
const sx=rowRect.width/width,sy=rowRect.height/height;
const ox=row.scrollLeft-row.clientLeft,oy=row.scrollTop-row.clientTop;
const boxes=[];
for(const node of nodes){
const rect=node.getBoundingClientRect();
geometryCache?.rects.set(node,rect);
if(!rect.width || !rect.height)return null;
boxes.push({node,left:(rect.left-rowRect.left)/sx+ox,top:(rect.top-rowRect.top)/sy+oy,
width:rect.width/sx,height:rect.height/sy});
}
rows.push({row,boxes,staticPosition:window.getComputedStyle(row).position==='static'});
}
return rows.length ?{viewport,rows,revision:exploreBootBridgeViewportRevision}:null;
}
function startExploreBootSkeletonBridge(view,snapshot){
if(!snapshot || snapshot.revision!==exploreBootBridgeViewportRevision || document.hidden)return null;
const currentRows=Array.from(view.querySelectorAll('.horizontal-scroll.explore-login-skeleton-mode'));
if(currentRows.length!==snapshot.rows.length ||
snapshot.rows.some(({row,boxes})=> !row.isConnected || !currentRows.includes(row)||
row.querySelectorAll(':scope > .explore-login-skeleton').length!==boxes.length ||
boxes.some(({node})=>node.parentElement!==row)))return null;
const positioned=[];
for(const{row,boxes,staticPosition,hidden}of snapshot.rows){
if(hidden){
for(const{node}of boxes)node.remove();
row.classList.remove('explore-login-skeleton-mode');
continue;
}
if(staticPosition){
positioned.push({row,position:row.style.getPropertyValue('position'),priority:row.style.getPropertyPriority('position')});
row.style.setProperty('position','relative');
}
for(const{node,left,top,width,height}of boxes){
node.style.position='absolute';
node.style.left=left+'px';node.style.top=top+'px';
node.style.width=width+'px';node.style.height=height+'px';
node.style.boxSizing='border-box';node.style.margin='0';
node.style.scrollSnapAlign='none';node.style.scrollSnapStop='normal';
}
row.classList.remove('explore-login-skeleton-mode');
}
let active=true;
return{release(){
if(!active)return;active=false;
for(const{row,boxes}of snapshot.rows)for(const{node}of boxes)if(node.parentElement===row)node.remove();
for(const{row,position,priority}of positioned)if(row.style.getPropertyValue('position')==='relative'){
if(position)row.style.setProperty('position',position,priority);
else row.style.removeProperty('position');
}
}};
}
function collectExploreBootNativeVisibleCards(containers,rects,viewport,main,limit){
const mainRect=main ? rects.get(main):null;
if(main &&(!mainRect || !mainRect.width || !mainRect.height))return null;
const rootRect=intersectExploreRevealRoot(viewport,mainRect);
if(rootRect.bottom<=rootRect.top || rootRect.right<=rootRect.left)return null;
const visible=[],margin=EXPLORE_REVEAL_VIEWPORT_MARGIN;
for(const container of containers){
if(visible.length>=limit)break;
if(!container.isConnected)continue;
const rect=rects.get(container);
if(!rect)return null;
if(rect.bottom<=rootRect.top-margin || rect.top>=rootRect.bottom+margin)continue;
for(const card of container.querySelectorAll('.game-card[data-explore-reveal-pending="1"]')){
if(visible.length>=limit)break;
if(!card.isConnected || isPsnExplicitPaintSuspended(card))continue;
const cardRect=rects.get(getExploreRevealCardTarget(card));
if(!cardRect)return null;
if(isExploreRevealRectVisible(cardRect,rect,rootRect,margin))visible.push(card);
}
}
return visible;
}
function observeExploreBootNativeReveal(containers,snapshot,bridge,onReady,onFallback){
const main=document.getElementById('scroll-area')|| document.querySelector('.main-content');
const targets=new Set(main?[main]:[]);
for(const container of containers){
if(!container.isConnected)continue;
targets.add(container);
for(const card of container.querySelectorAll('.game-card[data-explore-reveal-pending="1"]'))targets.add(getExploreRevealCardTarget(card));
}
if(!targets.size)return false;
const rects=new Map();
let observer=null,timer=0,active=true;
const state={disconnect:()=>finish(false)};
function stop(){
active=false;observer?.disconnect();clearTimeout(timer);
window.removeEventListener('resize',fallback);
window.visualViewport?.removeEventListener('resize',fallback);
window.visualViewport?.removeEventListener('scroll',fallback);
if(window.__exploreRevealLayoutObserver===state)window.__exploreRevealLayoutObserver=null;
}
function finish(ready,visible){
if(!active)return;
stop();
try{if(ready)onReady(visible);}
finally{bridge.release();}
}
function fallback(){
if(!active)return;
stop();
try{onFallback();}
finally{bridge.release();}
}
function receiveEntries(entries){
if(!active || window.__exploreRevealLayoutObserver!==state)return;
if(snapshot.revision!==exploreBootBridgeViewportRevision || document.hidden){fallback();return;}
const started=performance.now();
for(const entry of entries)if(targets.has(entry.target))rects.set(entry.target,entry.boundingClientRect);
for(const target of targets)if(target.isConnected && !rects.has(target))return;
const visible=collectExploreBootNativeVisibleCards(containers,rects,snapshot.viewport,main,EXPLORE_VISIBLE_REVEAL_LIMIT);
const ended=performance.now();
window.psnTraceEntryBootWork?.('Explore boot native card snapshot',started,ended);
window.psnReportSlowLayoutTask('Explore boot native card snapshot',started,ended);
if(!visible || !visible.length){fallback();return;}
finish(true,visible);
}
try{
observer=new IntersectionObserver(receiveEntries,{threshold:0});
window.__exploreRevealLayoutObserver=state;
for(const target of targets)observer.observe(target);
window.addEventListener('resize',fallback,{passive:true});
window.visualViewport?.addEventListener('resize',fallback,{passive:true});
window.visualViewport?.addEventListener('scroll',fallback,{passive:true});
timer=setTimeout(()=>{
if(!active)return;
const queued=observer.takeRecords?.()||[];
if(queued.length)receiveEntries(queued);
if(active)fallback();
},1000);
return true;
}catch(error){stop();return false;}
}
function replayExploreCardsReveal(options ={}){
const exploreView = document.getElementById('view-explore');
if(!exploreView || exploreView.style.display === 'none')return;
if(window.__exploreBootRevealActive && !options.allowDuringBoot)return;
const seamlessBootReveal = !!options.allowDuringBoot && !!exploreView.querySelector('.horizontal-scroll.explore-login-skeleton-mode');
const bootReveal = !!options.allowDuringBoot &&(!!window.__exploreBootRevealActive || seamlessBootReveal);
const preArmedReturnReveal = options.preArmed === true;
const returnRevealCloaked = preArmedReturnReveal && exploreView.classList.contains('explore-return-reveal-prep');
if(typeof refreshExploreVirtualCarouselsNow === 'function')refreshExploreVirtualCarouselsNow(!bootReveal,!!options.preArmed&&!bootReveal,options.stableHomeOffsets||null);
if(!seamlessBootReveal)hideExploreBootSkeletons(exploreView);
const containers = Array.from(exploreView.querySelectorAll('.horizontal-scroll')).filter(container => container.querySelector('.game-card'));
if(!containers.length){
if(seamlessBootReveal)hideExploreBootSkeletons(exploreView);
if(returnRevealCloaked)exploreView.classList.remove('explore-return-reveal-prep');
return;
}
if(window.__exploreRevealReplayTimer)clearTimeout(window.__exploreRevealReplayTimer);
if(window.__exploreRevealReplayFrame)cancelAnimationFrame(window.__exploreRevealReplayFrame);
window.__exploreRevealLayoutObserver?.disconnect();
window.__exploreRevealLayoutObserver = null;
const revealContainers =[];
containers.forEach(container =>{
const completedHandoff = psnCompletedExploreSkeletonHandoffs.delete(container);
if(completedHandoff && !bootReveal)return;
const skipReturnReveal = container.dataset.exploreSkipNextReturnReveal === '1';
delete container.dataset.exploreSkipNextReturnReveal;
if(skipReturnReveal && !bootReveal){
Array.from(container.querySelectorAll('.game-card')).forEach(card => resetExploreRevealCard(card,false));
return;
}
revealContainers.push(container);
if(!preArmedReturnReveal || bootReveal){
const cards = container.querySelectorAll('.game-card');
if(seamlessBootReveal)cards.forEach(card => prepareExploreBootRevealCard(card,true));
else cards.forEach(card => resetExploreRevealCard(card,true));
}
});
if(!revealContainers.length){
if(seamlessBootReveal)hideExploreBootSkeletons(exploreView);
if(returnRevealCloaked)exploreView.classList.remove('explore-return-reveal-prep');
return;
}
const bridge=seamlessBootReveal && startExploreBootSkeletonBridge(exploreView,options.bootSkeletonBridge);
if(seamlessBootReveal && !bridge)hideExploreBootSkeletons(exploreView);
let attempts = 0;
const revealAfterLayout =(freshLayout = false,nativeVisible = null)=>{
window.__exploreRevealReplayFrame = 0;
if(!exploreView.isConnected || exploreView.style.display === 'none')return;
const revealReadStarted=performance.now();
const firstVisibleCards = nativeVisible ||(returnRevealCloaked
? collectExploreVisibleRevealCardsFromCloak(revealContainers,EXPLORE_VISIBLE_REVEAL_LIMIT)
:collectExploreVisibleRevealCards(revealContainers,EXPLORE_VISIBLE_REVEAL_LIMIT));
const revealReadEnded=performance.now();
if(bootReveal){
const label=nativeVisible?'Explore boot native selection':'Explore boot visible-card read (fallback)';
window.psnTraceEntryBootWork?.(label,revealReadStarted,revealReadEnded);
window.psnReportSlowLayoutTask(label,revealReadStarted,revealReadEnded);
}
if(!firstVisibleCards.length && attempts < 4){
attempts++;
window.__exploreRevealReplayFrame = requestAnimationFrame(()=> revealAfterLayout(false));
return;
}
if(returnRevealCloaked){
firstVisibleCards.forEach(card =>{
if(card?.dataset?.exploreRevealInteractionLock === '1')delete card.dataset.exploreRevealInteractionLock;
});
const staleCards = exploreView.querySelectorAll(
'.horizontal-scroll .game-card.anim-reveal,' +
'.horizontal-scroll .game-card[data-explore-reveal-pending="1"],' +
'.horizontal-scroll .game-card[style*="opacity: 0"]'
);
staleCards.forEach(card => resetExploreRevealCard(card,false));
runExploreRevealBatch(firstVisibleCards,{freshLayout,bootReveal});
exploreView.classList.remove('explore-return-reveal-prep');
}else{
runExploreRevealBatch(firstVisibleCards,{freshLayout,bootReveal});
revealContainers.forEach(container =>{
Array.from(container.querySelectorAll('.game-card[data-explore-reveal-pending="1"]')).forEach(card => resetExploreRevealCard(card,false));
});
}
if(bootReveal){
window.psnTraceEntryBootWork?.('Explore boot card reveal commit',revealReadEnded,performance.now());
window.psnReportSlowLayoutTask('Explore boot card reveal commit',revealReadEnded);
}
window.__exploreRevealReplayTimer = setTimeout(()=>{
window.__exploreRevealReplayTimer = 0;
for(const card of firstVisibleCards){
if(card.isConnected && card.__psnExploreRevealCleanup)resetExploreRevealCard(card,false);
}
},1800);
};
if(bridge){
if(observeExploreBootNativeReveal(revealContainers,options.bootSkeletonBridge,bridge,
visible=>revealAfterLayout(true,visible),()=>{
if(document.hidden){
for(const container of revealContainers)for(const card of container.querySelectorAll('.game-card[data-explore-reveal-pending="1"]'))resetExploreRevealCard(card,false);
return;
}
revealAfterLayout(true);
}))return;
bridge.release();
}
if(seamlessBootReveal && typeof ResizeObserver === 'function' && !document.hidden){
const observer = new ResizeObserver(()=>{
observer.disconnect();
if(window.__exploreRevealLayoutObserver !== observer)return;
window.__exploreRevealLayoutObserver = null;
if(window.__exploreRevealReplayFrame)cancelAnimationFrame(window.__exploreRevealReplayFrame);
revealAfterLayout(true);
});
window.__exploreRevealLayoutObserver = observer;
observer.observe(exploreView);
window.__exploreRevealReplayFrame = requestAnimationFrame(()=>{
window.__exploreRevealReplayFrame = requestAnimationFrame(()=>{
if(window.__exploreRevealLayoutObserver !== observer)return;
observer.disconnect();
window.__exploreRevealLayoutObserver = null;
revealAfterLayout(true);
});
});
return;
}
window.__exploreRevealReplayFrame = requestAnimationFrame(()=>{
window.__exploreRevealReplayFrame = requestAnimationFrame(()=> revealAfterLayout(false));
});
}
const SITE_DISCLAIMER_SESSION_PREFIX = 'psn_site_disclaimer_seen_session_v5_2_';
const SITE_DISCLAIMER_DAILY_PREFIX = 'psn_site_disclaimer_skip_today_v1_';
const SITE_DISCLAIMER_HOME_DELAY_MS = 500;
let siteDisclaimerInputCleanup = null;
let siteDisclaimerTransition = 0;
function setSiteDisclaimerPadPending(active){
document.body?.classList.toggle('ps3-pad-disclaimer-pending',!!active);
if(active)lockSiteDisclaimerInput();
else{unlockSiteDisclaimerInput();window.PSNAvatarFrames?.flushSeasonalPopup();}
}
function lockSiteDisclaimerInput(){
const body = document.body,modal = document.getElementById('site-disclaimer-modal');
if(!body || !modal || siteDisclaimerInputCleanup)return;
window.clearPsnItemFocus?.();
const locked = new Set(),controller = new AbortController();
const opts ={capture:true,passive:false,signal:controller.signal};
const sync =()=>{
for(const child of body.children){
if(child === modal || child.matches('script,style,link,template,audio')|| child.hasAttribute('inert'))continue;
child.setAttribute('inert','');
locked.add(child);
}
};
const observer = new MutationObserver(sync);
siteDisclaimerInputCleanup =()=>{
observer.disconnect();
controller.abort();
for(const child of locked)child.removeAttribute('inert');
body.classList.remove('site-disclaimer-input-lock');
siteDisclaimerInputCleanup = null;
};
body.classList.add('site-disclaimer-input-lock');
sync();
observer.observe(body,{childList:true});
if(typeof clearPsnStableHover === 'function')clearPsnStableHover();
if(document.activeElement !== body && !modal.contains(document.activeElement))document.activeElement?.blur();
const block = event =>{
if(event.cancelable)event.preventDefault();
event.stopImmediatePropagation();
};
const isReady =()=> modal.classList.contains('show')&& !window.__siteDisclaimerOpening;
const blockOutside = event =>{
if(!isReady()|| !modal.contains(event.target))block(event);
};
for(const type of['pointerdown','pointerup','pointerover','mouseover','click','dblclick','contextmenu','wheel','touchstart','touchmove','touchend'])window.addEventListener(type,blockOutside,opts);
for(const type of['keydown','keyup','keypress'])window.addEventListener(type,event =>{if(!isReady())block(event);},opts);
}
function unlockSiteDisclaimerInput(){
siteDisclaimerInputCleanup?.();
document.body?.classList.remove('site-disclaimer-input-lock');
}
function getSiteDisclaimerTodayStamp(){
const d = new Date();
const y = d.getFullYear();
const m = String(d.getMonth()+ 1).padStart(2,'0');
const day = String(d.getDate()).padStart(2,'0');
return `${y}-${m}-${day}`;
}
function getSiteDisclaimerDailyKey(username){
return SITE_DISCLAIMER_DAILY_PREFIX + String(username || localStorage.getItem('psn_username')|| 'guest');
}
function getStoredSiteDisclaimerSkipToday(username){
try{return localStorage.getItem(getSiteDisclaimerDailyKey(username))|| '';}catch(e){return '';}
}
function shouldShowSiteDisclaimerForUser(username){
const safeName = String(username || localStorage.getItem('psn_username')|| '');
if(!safeName || safeName === 'null' || safeName === 'undefined')return false;
try{if(document.body && document.body.classList.contains('is-banned-user'))return false;}catch(e){}
if(getStoredSiteDisclaimerSkipToday(safeName)=== getSiteDisclaimerTodayStamp())return false;
try{if(sessionStorage.getItem(SITE_DISCLAIMER_SESSION_PREFIX + safeName)=== '1')return false;}catch(e){}
return true;
}
function setStoredSiteDisclaimerSkipToday(username,stamp){
const safeName = String(username || localStorage.getItem('psn_username')|| 'guest');
const safeStamp = String(stamp || getSiteDisclaimerTodayStamp());
try{safeLocalStorageSet(getSiteDisclaimerDailyKey(safeName),safeStamp);}catch(e){}
}
function hideSiteDisclaimerModalSilently(){
const modal = document.getElementById('site-disclaimer-modal');
if(modal && modal.contains(document.activeElement))document.activeElement.blur();
++siteDisclaimerTransition;
clearTimeout(window.__siteDisclaimerOpenTimer);
window.__siteDisclaimerOpening = false;
if(modal){
modal.classList.remove('show','is-visible','closing');
modal.setAttribute('aria-hidden','true');
}
setSiteDisclaimerPadPending(false);
if(document.body?.classList.contains('psn-home-interactive'))window.psnSettleEntryVisualAfter(250);
}
function applySiteDisclaimerSkipTodayFromSettings(username,stamp){
const safeStamp = String(stamp || '').trim();
if(!/^\d{4}-\d{2}-\d{2}$/.test(safeStamp))return false;
setStoredSiteDisclaimerSkipToday(username,safeStamp);
if(safeStamp === getSiteDisclaimerTodayStamp())hideSiteDisclaimerModalSilently();
return true;
}
function syncSiteDisclaimerSkipTodayToServer(){
try{
if(typeof markProfileSettingsChanged === 'function'){markProfileSettingsChanged();return true;}
return typeof queueRealtimeSettingsUpdate === 'function' ? queueRealtimeSettingsUpdate('site_disclaimer'):false;
}catch(e){return false;}
}
function isSiteDisclaimerOpenOrOpening(){
const modal = document.getElementById('site-disclaimer-modal');
return !!(modal &&(modal.classList.contains('show')||(modal.classList.contains('is-visible')&& !modal.classList.contains('closing'))|| window.__siteDisclaimerOpening));
}
function showSiteDisclaimerModal(username){
const modal = document.getElementById('site-disclaimer-modal');
if(!modal){
setSiteDisclaimerPadPending(false);
window.psnSettleEntryVisualAfter(300);
return;
}
if(isSiteDisclaimerOpenOrOpening()|| modal.classList.contains('closing')){
setSiteDisclaimerPadPending(true);
return;
}
const safeName = String(username || localStorage.getItem('psn_username')|| 'guest');
const sessionKey = SITE_DISCLAIMER_SESSION_PREFIX + safeName;
const todayStamp = getSiteDisclaimerTodayStamp();
if(!shouldShowSiteDisclaimerForUser(safeName)){
setSiteDisclaimerPadPending(false);
window.psnSettleEntryVisualAfter(300);
return;
}
setSiteDisclaimerPadPending(true);
window.psnTraceEntryPhase?.('disclaimer opening');
window.__pendingSiteDisclaimerKey = sessionKey;
window.__pendingSiteDisclaimerDailyStamp = todayStamp;
window.__pendingSiteDisclaimerUser = safeName;
window.__siteDisclaimerOpening = true;
clearTimeout(window.__siteDisclaimerOpenTimer);
modal.classList.remove('show','closing');
modal.style.pointerEvents = '';
modal.style.visibility = '';
modal.style.opacity = '';
modal.classList.add('is-visible');
modal.setAttribute('aria-hidden','true');
lockSiteDisclaimerInput();
const skipTodayCheckbox = document.getElementById('site-disclaimer-skip-today');
if(skipTodayCheckbox)skipTodayCheckbox.checked = false;
const transition = ++siteDisclaimerTransition;
window.__siteDisclaimerOpenTimer = setTimeout(()=>{
if(transition !== siteDisclaimerTransition || !window.__siteDisclaimerOpening)return;
modal.classList.remove('show','closing');
requestAnimationFrame(()=>{
requestAnimationFrame(()=>{
if(transition !== siteDisclaimerTransition || !window.__siteDisclaimerOpening)return;
window.psnTraceEntryPhase?.('disclaimer animating');
modal.setAttribute('aria-hidden','false');
modal.classList.add('show');
lockSiteDisclaimerInput();
window.__siteDisclaimerOpening = false;
window.psnSettleEntryVisualAfter(1400);
if(typeof playUiToggle === 'function')playUiToggle();
});
});
},SITE_DISCLAIMER_HOME_DELAY_MS);
}
function closeSiteDisclaimerModal(){
const modal = document.getElementById('site-disclaimer-modal');
if(!modal){setSiteDisclaimerPadPending(false);return;}
if(!modal.classList.contains('show'))return;
lockSiteDisclaimerInput();
try{if(window.__pendingSiteDisclaimerKey)sessionStorage.setItem(window.__pendingSiteDisclaimerKey,'1');}catch(e){}
const skipTodayCheckbox = document.getElementById('site-disclaimer-skip-today');
if(skipTodayCheckbox && skipTodayCheckbox.checked){
const activeName = String(window.__pendingSiteDisclaimerUser || localStorage.getItem('psn_username')|| 'guest');
const activeStamp = window.__pendingSiteDisclaimerDailyStamp || getSiteDisclaimerTodayStamp();
setStoredSiteDisclaimerSkipToday(activeName,activeStamp);
syncSiteDisclaimerSkipTodayToServer();
}
clearTimeout(window.__siteDisclaimerOpenTimer);
window.__siteDisclaimerOpening = false;
if(typeof playUiClick === 'function')playUiClick();
if(modal.contains(document.activeElement))document.activeElement.blur();
modal.classList.remove('show');
modal.classList.add('closing');
modal.setAttribute('aria-hidden','true');
const transition = ++siteDisclaimerTransition;
setTimeout(()=>{
if(transition === siteDisclaimerTransition && !modal.classList.contains('show')){
modal.classList.remove('is-visible','closing');
setSiteDisclaimerPadPending(false);
window.psnSettleEntryVisualAfter(150);
}
},320);
}
window.showSiteDisclaimerModal = showSiteDisclaimerModal;
window.closeSiteDisclaimerModal = closeSiteDisclaimerModal;
window.lockSiteDisclaimerInput = lockSiteDisclaimerInput;
window.unlockSiteDisclaimerInput = unlockSiteDisclaimerInput;
window.shouldShowSiteDisclaimerForUser = shouldShowSiteDisclaimerForUser;
window.getStoredSiteDisclaimerSkipToday = getStoredSiteDisclaimerSkipToday;
window.applySiteDisclaimerSkipTodayFromSettings = applySiteDisclaimerSkipTodayFromSettings;
function ensureHomeEntryBlurLayerStyle(){
if(document.getElementById('psn-home-entry-blur-layer-style'))return;
const style = document.createElement('style');
style.id = 'psn-home-entry-blur-layer-style';
style.textContent = `
			@keyframes psnHomeEntryBlurLayerFade {
				0%, 46% { opacity: 1; }
				100% { opacity: 0; }
			}
			#psn-home-entry-blur-layer {
				position: fixed;
				inset: 0;
				z-index: 9997;
				pointer-events: none !important;
				touch-action: none;
				background: rgba(2, 5, 12, 0.18);
				-webkit-backdrop-filter: blur(8px);
				backdrop-filter: blur(8px);
				will-change: opacity;
				animation: psnHomeEntryBlurLayerFade 480ms cubic-bezier(0.2, 0.8, 0.2, 1) forwards;
			}
		`;
document.head.appendChild(style);
}
function removeHomeEntryBlurLayer(hard = false){
const layer = document.getElementById('psn-home-entry-blur-layer');
if(!layer)return;
if(hard){
layer.remove();
return;
}
layer.style.opacity = '0';
setTimeout(()=>{
if(layer && layer.parentNode)layer.remove();
},180);
}
function showHomeEntryBlurLayer(){
ensureHomeEntryBlurLayerStyle();
removeHomeEntryBlurLayer(true);
const layer = document.createElement('div');
layer.id = 'psn-home-entry-blur-layer';
layer.setAttribute('aria-hidden','true');
layer.addEventListener('animationend',()=> removeHomeEntryBlurLayer(true),{once:true});
document.body.appendChild(layer);
}
function forceClearHomeEntryBlur(options ={}){
const hard = !!options.hard;
const mainLayout = document.querySelector('.app-main-layout');
const header = document.querySelector('.global-main-header');
const sidebar = document.querySelector('.sidebar');
const clearEl =(el,transformValue)=>{
if(!el)return;
el.style.opacity = '1';
el.style.filter = 'none';
if(transformValue !== null)el.style.transform = hard ? '':transformValue;
if(hard)el.style.transition = '';
};
clearEl(mainLayout,'scale(1) translateY(0px)');
clearEl(header,'translateY(0px)');
clearEl(sidebar,null);
if(hard)removeHomeEntryBlurLayer(true);
}
function cancelHomeEntryBlurSafetyClear(){
clearTimeout(window.__homeEntryBlurSafetyTimer2);
window.__homeEntryBlurSafetyTimer2=0;
}
function armHomeEntryBlurSafetyClear(){
cancelHomeEntryBlurSafetyClear();
const session=window.__psnAccountSessionGeneration;
window.__homeEntryBlurSafetyTimer2=setTimeout(()=>{
window.__homeEntryBlurSafetyTimer2=0;
if(session===window.__psnAccountSessionGeneration)forceClearHomeEntryBlur({hard:true});
},1350);
}
function scheduleHomeEntryBlurSafetyClear(paused = false){
cancelHomeEntryBlurSafetyClear();
showHomeEntryBlurLayer();
const layer = document.getElementById('psn-home-entry-blur-layer');
if(paused && layer){
layer.style.animationPlayState = 'paused';
return;
}
armHomeEntryBlurSafetyClear();
}
function resumeHomeEntryBlurSafetyClear(){
const layer = document.getElementById('psn-home-entry-blur-layer');
if(layer && layer.style.animationPlayState !== 'running')layer.style.animationPlayState = 'running';
armHomeEntryBlurSafetyClear();
}
function psnForceUnlockHomeInteraction(reason = 'home-ready'){
const wasInteractive = document.body?.classList.contains('psn-home-interactive');
try{
if(document.body){
document.body.style.pointerEvents = 'auto';
document.body.style.touchAction = '';
document.body.classList.add('psn-home-interactive');
if(!wasInteractive){
psnStaticWindowColor.syncScene();
if(typeof window.runPsnAfterHomeInteractive === 'function')window.runPsnAfterHomeInteractive(()=> window.__psnWarmTrophyCatalog?.());
if(typeof window.__psnFlushHomeDeferredWork === 'function')window.__psnFlushHomeDeferredWork();
}
}
if(document.documentElement)document.documentElement.style.pointerEvents = 'auto';
const bootContainer = document.getElementById('ps5-boot-container');
if(bootContainer && !bootContainer.classList.contains('psn-login-revealing')&& !bootContainer.classList.contains('psn-login-reveal-open')){
bootContainer.classList.add('psn-boot-released');
bootContainer.style.pointerEvents = 'none';
bootContainer.style.touchAction = 'none';
bootContainer.style.opacity = '0';
bootContainer.style.visibility = 'hidden';
bootContainer.style.transform = 'none';
bootContainer.style.filter = 'none';
bootContainer.style.display = 'none';
}
if(!wasInteractive)applyCardBlurSetting();
const blurLayer = document.getElementById('psn-home-entry-blur-layer');
if(blurLayer){
blurLayer.style.pointerEvents = 'none';
blurLayer.style.touchAction = 'none';
}
const disclaimer = document.getElementById('site-disclaimer-modal');
if(disclaimer && !disclaimer.classList.contains('show')&& !disclaimer.classList.contains('closing')&& !window.__siteDisclaimerOpening){
if(disclaimer.contains(document.activeElement))document.activeElement.blur();
disclaimer.classList.remove('is-visible');
disclaimer.setAttribute('aria-hidden','true');
}
const mainLayout = document.querySelector('.app-main-layout');
const header = document.querySelector('.global-main-header');
const sidebar = document.querySelector('.sidebar');
const mainContent = document.querySelector('.main-content');
[mainLayout,header,sidebar,mainContent].forEach(el =>{
if(!el)return;
el.style.pointerEvents = '';
el.style.touchAction = '';
el.style.filter = 'none';
});
window.__loginRevealBusy = false;
window.__exploreBootRevealActive = false;
isLoggingIn = false;
if(!document.body?.classList.contains('ps3-pad-disclaimer-pending'))window.psnSettleEntryVisualAfter(300);
}catch(e){
console.warn('[Boot] Could not force-unlock Home interaction:',e);
}finally{
if(!wasInteractive && document.body?.classList.contains('psn-home-interactive'))window.dispatchEvent(new Event('psn-main-interactivity-change'));
}
}
window.psnForceUnlockHomeInteraction = psnForceUnlockHomeInteraction;
function resetPsnSessionEntryScroll(skipAtOrigin = false){
const scrollArea = document.getElementById('scroll-area');
if(scrollArea &&(!skipAtOrigin || scrollArea.scrollTop !== 0 || scrollArea.scrollLeft !== 0)){
try{scrollArea.scrollTo({top:0,left:0,behavior:'instant'});}
catch(err){
const oldBehavior = scrollArea.style.scrollBehavior;
scrollArea.style.scrollBehavior = 'auto';
scrollArea.scrollTop = scrollArea.scrollLeft = 0;
scrollArea.style.scrollBehavior = oldBehavior;
}
}
if(skipAtOrigin && window.scrollX === 0 && window.scrollY === 0)return;
try{window.scrollTo({top:0,left:0,behavior:'instant'});}
catch(err){
const root = document.documentElement,previous = root.style.scrollBehavior;
root.style.scrollBehavior = 'auto';
window.scrollTo(0,0);
root.style.scrollBehavior = previous;
}
}
window.resetPsnSessionEntryScroll = resetPsnSessionEntryScroll;
function startPsnLoginCircleReveal(boot,onComplete,geometry = null){
if(!boot || typeof CSS === 'undefined' || typeof CSS.registerProperty !== 'function' ||
(window.matchMedia && window.matchMedia('(prefers-reduced-motion: reduce)').matches)||
(!CSS.supports('mask-image','radial-gradient(circle, transparent 10px, black 12px)')&&
!CSS.supports('-webkit-mask-image','radial-gradient(circle, transparent 10px, black 12px)'))){
onComplete();
return;
}
const ring = geometry ? geometry.ring:boot.querySelector('#ps5-user-grid .user-profile-card.logging-in .user-avatar-ps5')?.getBoundingClientRect();
const bounds = geometry?.bounds ?? boot.getBoundingClientRect();
if(!bounds.width || !bounds.height){onComplete();return;}
const x = ring ? ring.left + ring.width / 2 - bounds.left:bounds.width / 2;
const y = ring ? ring.top + ring.height / 2 - bounds.top:bounds.height / 2;
const radius = Math.hypot(Math.max(x,bounds.width - x),Math.max(y,bounds.height - y))+ 10;
const revealViewportWidth = window.innerWidth,revealViewportHeight = window.innerHeight;
const circleSession=window.__psnAccountSessionGeneration;
boot.style.setProperty('--psn-login-x',`${x}px`);
boot.style.setProperty('--psn-login-y',`${y}px`);
boot.style.setProperty('--psn-login-ring-radius',`${ring ? ring.width / 2:45}px`);
boot.style.setProperty('--psn-login-full-radius',`${radius}px`);
window.psnTraceEntryPhase?.('circle reveal');
boot.classList.remove('psn-login-mask-retired');
boot.classList.add('psn-login-revealing');
const blurSyncTimer = setTimeout(function resumeCircleBlur(){
if(circleSession!==window.__psnAccountSessionGeneration)return;
const started=performance.now();
resumeHomeEntryBlurSafetyClear();
window.psnTraceEntryBootWork?.('Circle blur resume',started,performance.now());
},300);
let ended = false;
let timer;
const finish =()=>{
if(ended)return;
ended = true;
clearTimeout(timer);
clearTimeout(blurSyncTimer);
const circleFinishStarted=performance.now();
boot.removeEventListener('animationend',onEnd);
if(circleSession!==window.__psnAccountSessionGeneration)return;
boot.classList.add('psn-login-reveal-open');
boot.classList.remove('psn-login-revealing');
psnStaticWindowColor.syncScene();
removeHomeEntryBlurLayer(true);
window.psnTraceEntryBootWork?.('Circle reveal finish',circleFinishStarted,performance.now());
window.psnReportSlowLayoutTask('Circle reveal finish',circleFinishStarted);
onComplete(window.innerWidth === revealViewportWidth && window.innerHeight === revealViewportHeight);
};
const onEnd = event =>{
if(event.target === boot && event.animationName === 'psnLoginCircleReveal')finish();
};
boot.addEventListener('animationend',onEnd);
timer = setTimeout(finish,900);
}
function finishBoot(username){
let bootStageStarted = performance.now();
window.psnBeginEntryVisual();
const entryListenersEnded=performance.now();
window.psnTraceEntryBootWork?.('Entry start listeners',bootStageStarted,entryListenersEnded);
window.psnReportSlowLayoutTask('Entry start listeners',bootStageStarted,entryListenersEnded);
window.__loginRevealBusy = true;
clearTimeout(window.__loginRevealBusyTimer);
isLoggingIn = false;
setSiteDisclaimerPadPending(
typeof shouldShowSiteDisclaimerForUser === 'function' &&
shouldShowSiteDisclaimerForUser(username)
);
const entryLockEnded=performance.now();
window.psnTraceEntryBootWork?.('Entry disclaimer lock',entryListenersEnded,entryLockEnded);
window.psnReportSlowLayoutTask('Entry disclaimer lock',entryListenersEnded,entryLockEnded);
const lastUser = localStorage.getItem('psn_username');
if(lastUser !== username){
localStorage.removeItem('psn_admin_secret');
}
safeLocalStorageSet('psn_username',username,lastUser);
safeLocalStorageSet('psn_last_login_user',username);
const sidebarName = document.getElementById('sidebar-user-name');
if(sidebarName && sidebarName.textContent !== username)sidebarName.textContent = username;
window.psnTraceEntryBootWork?.('Entry identity storage',entryLockEnded,performance.now());
window.psnReportSlowLayoutTask('Entry identity storage',entryLockEnded);
window.psnReportSlowLayoutTask('Finish boot: entry preparation',bootStageStarted);
bootStageStarted = performance.now();
initializeUserData();
window.psnReportSlowLayoutTask('Finish boot: initializeUserData',bootStageStarted);
bootStageStarted = performance.now();
window.scheduleProfileNotificationStateMigration?.();
const mainLayout = document.querySelector('.app-main-layout');
const header = document.querySelector('.global-main-header');
const sidebar = document.querySelector('.sidebar');
const btnLoginProfile = document.getElementById('btn-login-profile');
if(btnLoginProfile){
btnLoginProfile.classList.remove('is-loading');
btnLoginProfile.innerHTML = 'Log In';
btnLoginProfile.style.pointerEvents = '';
btnLoginProfile.style.opacity = '';
}
const btnCreateProfile = document.getElementById('btn-create-profile');
if(btnCreateProfile){
btnCreateProfile.innerHTML = 'Create User';
btnCreateProfile.style.pointerEvents = '';
btnCreateProfile.style.opacity = '';
}
const allLoginBtns = document.querySelectorAll('#login-button');
allLoginBtns.forEach(btn =>{
btn.classList.remove('loading','active','disabled','is-loading');
btn.disabled = false;
btn.innerText = 'Log In';
btn.style.pointerEvents = '';
btn.style.opacity = '';
});
if(mainLayout){
mainLayout.style.transition = 'none';
mainLayout.style.transform = 'scale(0.88) translateY(20px)';
mainLayout.style.filter = 'none';
mainLayout.style.opacity = '0';
}
if(header){
header.style.transition = 'none';
header.style.transform = 'translateY(-20px)';
header.style.filter = 'none';
header.style.opacity = '0';
}
if(sidebar){
sidebar.style.transition = 'none';
sidebar.style.opacity = '0';
sidebar.style.filter = 'none';
}
const exploreView = document.getElementById('view-explore');
let bootSkeletonTargets =[];
let bootSkeletonBridge=null;
if(exploreView){
window.__exploreBootRevealActive = true;
window.scheduleNavigationLightsUpdate?.({sidebar:true,profile:true,nav:true});
window.psnReportSlowLayoutTask('Finish boot: prepare Home',bootStageStarted);
bootStageStarted = performance.now();
bootSkeletonTargets = showExploreBootSkeletons(exploreView)||[];
window.psnReportSlowLayoutTask('Finish boot: skeleton insert',bootStageStarted);
const cards = exploreView.querySelectorAll('.horizontal-scroll .game-card');
cards.forEach(card => prepareExploreBootRevealCard(card));
}
psnSeasonalBackgroundMusic.begin(isPsnUiSoundEnabled());
if(typeof playUiLogin === 'function')playUiLogin();
const bootContainer = document.getElementById('ps5-boot-container');
let startOriginalBootExit;
if(bootContainer){
bootContainer.style.pointerEvents = 'none';
startOriginalBootExit =(fullyMasked = false)=>{
window.psnTraceEntryPhase?.('boot fade');
resumeHomeEntryBlurSafetyClear();
const exitTransition = 'all 0.6s cubic-bezier(0.2, 0.8, 0.2, 1)';
if(fullyMasked && bootContainer.classList.contains('psn-login-reveal-open')){
const started=performance.now();
bootContainer.style.transition = 'none';
bootContainer.style.opacity = '0';
bootContainer.classList.add('psn-login-mask-retired');
window.psnTraceEntryBootWork?.('Boot fade: masked overlay retired',started,performance.now());
}else{
bootContainer.style.transition = exitTransition;
requestAnimationFrame(()=>{
bootContainer.style.opacity = '0';
bootContainer.style.transform = 'scale(1.2)';
bootContainer.style.filter = 'blur(calc(10px * var(--psn-ui-blur-scale,1)))';
});
}
setTimeout(function finishHomeBootExit(){
if(revealSession !== window.__psnAccountSessionGeneration)return;
const stageStart=performance.now();
bootContainer.style.display = 'none';
if(fullyMasked)bootContainer.style.transition = exitTransition;
bootContainer.classList.remove('psn-login-reveal-open','psn-login-theme-released','psn-login-mask-retired');
for(const prop of['--psn-login-x','--psn-login-y','--psn-login-ring-radius','--psn-login-full-radius'])bootContainer.style.removeProperty(prop);
bootContainer.style.pointerEvents = 'none';
bootContainer.style.transform = 'none';
bootContainer.style.filter = 'none';
if(typeof psnForceUnlockHomeInteraction === 'function')psnForceUnlockHomeInteraction('boot-container-hidden');
if(typeof showSiteDisclaimerModal === 'function')showSiteDisclaimerModal(username);
if(typeof window.adminRestoreAnnouncementForSessionEntry === 'function')window.adminRestoreAnnouncementForSessionEntry();
if(typeof adminUpdateMaintenanceOverlay === 'function')setTimeout(adminUpdateMaintenanceOverlay,0);
bootContainer.querySelectorAll('.user-profile-card').forEach(c =>{
c.classList.remove('logging-in','fade-out');
c.style.removeProperty('--psn-exit-x');
c.style.removeProperty('--move-x');
c.style.removeProperty('--move-y');
c.style.transform = '';
const av = c.querySelector('.user-avatar-ps5');
if(av)av.classList.remove('loading-spin');
});
if(typeof clearPendingNewUserLoginCard === 'function')clearPendingNewUserLoginCard(false);
const welcomeMsg = document.getElementById('welcome-msg');
if(welcomeMsg){
window.setPsnWelcomeMessage('text','Welcome back to PlayStation',{animate:false});
welcomeMsg.classList.remove('logging-text');
}
if(typeof closeAllPs5AuthOverlaysInstant === 'function')closeAllPs5AuthOverlaysInstant();
if(typeof window.tryOpenPendingContentDeepLink === 'function')setTimeout(()=> window.tryOpenPendingContentDeepLink({reason:'boot-ready'}),80);
window.__allowBackgroundMusicPlayback = true;
setTimeout(()=>{
if(revealSession === window.__psnAccountSessionGeneration && typeof initAudioSettings === 'function')initAudioSettings({forcePlay:true});
},450);
window.psnTraceEntryBootWork?.('Home boot exit',stageStart,performance.now());
window.psnReportSlowLayoutTask('Home boot exit',stageStart);
},650);
};
}
const revealSession = window.__psnAccountSessionGeneration;
requestAnimationFrame(()=>{
let observer = null,fallbackFrame = 0,started = false;
const beginReveal =()=>{
if(started)return;
started = true;
observer?.disconnect();
if(fallbackFrame)cancelAnimationFrame(fallbackFrame);
if(revealSession !== window.__psnAccountSessionGeneration)return;
const layoutStarted = performance.now();
resetPsnSessionEntryScroll(true);
const circleGeometry = bootContainer ?{
ring:bootContainer.querySelector('#ps5-user-grid .user-profile-card.logging-in .user-avatar-ps5')?.getBoundingClientRect(),
bounds:bootContainer.getBoundingClientRect()
}:null;
window.psnTraceEntryBootWork?.('Entry circle geometry',layoutStarted,performance.now());
window.psnReportSlowLayoutTask('Finish boot: scroll and circle geometry',layoutStarted);
if(bootSkeletonTargets.length && typeof setupSkeletonAnimations === 'function'){
const skeletonStarted = performance.now();
const geometryCache={rects:new WeakMap(),horizontalRects:new WeakMap()};
bootSkeletonBridge=captureExploreBootSkeletonBridge(exploreView,geometryCache);
const bridgeCaptured=performance.now();
window.psnTraceEntryBootWork?.('Entry skeleton bridge capture',skeletonStarted,bridgeCaptured);
window.psnReportSlowLayoutTask('Entry skeleton bridge capture',skeletonStarted,bridgeCaptured);
setupSkeletonAnimations(exploreView,{targets:bootSkeletonTargets,geometryCache});
bootSkeletonTargets =[];
window.psnTraceEntryBootWork?.('Entry skeleton geometry',skeletonStarted,performance.now());
window.psnReportSlowLayoutTask('Finish boot: skeleton geometry',skeletonStarted);
}
const revealWritesStarted=performance.now();
scheduleHomeEntryBlurSafetyClear(true);
if(mainLayout){
mainLayout.style.transition = 'opacity 0.44s cubic-bezier(0.2, 0.8, 0.2, 1) 0.02s, transform 0.55s cubic-bezier(.55,0,.7,.45) 0.23s';
mainLayout.style.opacity = '1';
mainLayout.style.filter = 'none';
mainLayout.style.transform = 'scale(1) translateY(0px)';
}
if(header){
header.style.transition = 'opacity 0.44s cubic-bezier(0.2, 0.8, 0.2, 1) 0.06s, transform 0.44s cubic-bezier(0.2, 0.8, 0.2, 1) 0.06s';
header.style.opacity = '1';
header.style.filter = 'none';
header.style.transform = 'translateY(0px)';
}
if(sidebar){
sidebar.style.transition = 'opacity 0.44s cubic-bezier(0.2, 0.8, 0.2, 1) 0.04s';
sidebar.style.opacity = '1';
sidebar.style.filter = 'none';
}
if(document.body)document.body.classList.remove('ps3-pad-session-exiting');
const userTheme = getSelectableThemeColor(localStorage.getItem(`${username}_psn_theme_color`));
bootContainer?.classList.add('psn-login-theme-released');
applyThemeColorPreview(userTheme === 'rgb' && !psnRgbAssets.isReady()? '#0070cc':userTheme);
rememberCommittedThemeColor(userTheme);
window.psnTraceEntryBootWork?.('Entry reveal style and theme',revealWritesStarted,performance.now());
window.psnReportSlowLayoutTask('Entry reveal style and theme',revealWritesStarted);
startPsnLoginCircleReveal(bootContainer,fullyMasked =>{
if(startOriginalBootExit)startOriginalBootExit(fullyMasked);
else{
resumeHomeEntryBlurSafetyClear();
if(typeof showSiteDisclaimerModal === 'function')showSiteDisclaimerModal(username);
if(typeof window.adminRestoreAnnouncementForSessionEntry === 'function')window.adminRestoreAnnouncementForSessionEntry();
}
setTimeout(function cleanupHomeReveal(){
if(revealSession !== window.__psnAccountSessionGeneration)return;
const stageStart=performance.now();
if(mainLayout){
mainLayout.style.transition = '';
mainLayout.style.transform = '';
mainLayout.style.filter = '';
}
if(header){
header.style.transition = '';
header.style.transform = '';
header.style.filter = '';
}
if(sidebar){
sidebar.style.transition = '';
sidebar.style.opacity = '';
sidebar.style.filter = '';
}
cancelHomeEntryBlurSafetyClear();
removeHomeEntryBlurLayer(true);
if(typeof psnForceUnlockHomeInteraction === 'function')psnForceUnlockHomeInteraction('post-home-cleanup');
if(typeof adminUpdateMaintenanceOverlay === 'function')adminUpdateMaintenanceOverlay();
if(typeof scheduleSavedPs3Reconnect === 'function')scheduleSavedPs3Reconnect(username,500);
if(typeof markMobilePadCapability === 'function')markMobilePadCapability();
clearTimeout(window.__loginRevealBusyTimer);
window.__loginRevealBusyTimer = setTimeout(()=>{window.__loginRevealBusy = false;},650);
window.psnTraceEntryBootWork?.('Home reveal cleanup',stageStart,performance.now());
window.psnReportSlowLayoutTask('Home reveal cleanup',stageStart);
},1000);
},circleGeometry);
setTimeout(function startExploreBootReveal(){
if(revealSession !== window.__psnAccountSessionGeneration)return;
const stageStart=performance.now();
if(exploreView && exploreView.style.display !== 'none'){
if(typeof resetTimer === 'function')resetTimer();
if(typeof replayExploreCardsReveal === 'function'){
replayExploreCardsReveal({allowDuringBoot:true,bootSkeletonBridge});
bootSkeletonBridge=null;
}
if(typeof window.refreshInterfaceTranslationContext === 'function'){
runWhenBootVisualSettled(()=>{
if(revealSession === window.__psnAccountSessionGeneration && exploreView.style.display !== 'none')window.refreshInterfaceTranslationContext(exploreView,{immediate:true,scan:true});
});
}
setTimeout(()=>{
if(revealSession !== window.__psnAccountSessionGeneration)return;
window.__exploreBootRevealActive = false;
window.__loginRevealBusy = false;
if(typeof initAudioSettings === 'function')initAudioSettings({forcePlay:true});
},1800);
}
window.psnTraceEntryBootWork?.('Explore boot reveal',stageStart,performance.now());
window.psnReportSlowLayoutTask('Explore boot reveal',stageStart);
},150);
};
if(bootContainer && typeof ResizeObserver === 'function' && !document.hidden){
observer = new ResizeObserver(beginReveal);
observer.observe(bootContainer);
}
fallbackFrame = requestAnimationFrame(beginReveal);
});
}
function restartUserSelectIntroAnimation(userSelect,options ={}){
if(!userSelect)return;
const reduceMotion = window.matchMedia && window.matchMedia('(prefers-reduced-motion: reduce)').matches;
const cards = Array.from(userSelect.querySelectorAll('.user-profile-card'));
const manageBtn = userSelect.querySelector('.manage-btn-round');
const delay = Math.max(0,Number(options.delay || 0));
const clearTimer =(key)=>{
const timer = parseInt(userSelect.dataset[key]|| '',10);
if(timer)clearTimeout(timer);
delete userSelect.dataset[key];
};
clearTimer('userIntroTimer');
clearTimer('userIntroEndTimer');
userSelect.classList.remove('user-icons-prepare','user-icons-animating');
userSelect.classList.add('no-anim');
if(!reduceMotion)userSelect.classList.add('user-icons-prepare');
for(const card of cards){
card.style.animation = '';
card.style.animationDelay = '';
card.style.opacity = '';
card.style.filter = '';
}
if(manageBtn){
manageBtn.style.animation = '';
manageBtn.style.animationDelay = '';
manageBtn.style.filter = '';
}
if(reduceMotion)return;
const startTimer = setTimeout(()=>{
requestAnimationFrame(()=> requestAnimationFrame(()=>{
if(userSelect.dataset.userIntroTimer !== String(startTimer))return;
delete userSelect.dataset.userIntroTimer;
userSelect.classList.remove('user-icons-prepare','no-anim');
}));
},delay);
userSelect.dataset.userIntroTimer = String(startTimer);
}
let psnIntroSymbolFlight = null;
function finishPsnIntroSymbolFlight(handoff = false){
if(!psnIntroSymbolFlight)return;
const flight = psnIntroSymbolFlight;
const cleanup =()=>{
if(psnIntroSymbolFlight !== flight)return;
psnIntroSymbolFlight = null;
flight.animation.cancel();
flight.icon.remove();
flight.boot.classList.remove('psn-intro-symbol-flying','psn-intro-symbol-handoff');
};
if(handoff && flight.boot.classList.contains('boot-intro-finished')){
flight.boot.classList.add('psn-intro-symbol-handoff');
flight.boot.classList.remove('psn-intro-symbol-flying');
requestAnimationFrame(()=> requestAnimationFrame(cleanup));
}else cleanup();
}
function measurePsnIntroSymbolFlight(boot,onMeasured){
const source = boot.querySelector('#ps5-boot-intro .particle-core-mark--icon');
const destination = boot.querySelector('#psn-login-welcome-symbol');
if(!source || !destination || typeof destination.animate !== 'function'){
onMeasured(null);
return()=>{};
}
let observer = null,timer = 0,settled = false;
const rects = new Map();
const cancel =()=>{
settled = true;
observer?.disconnect();
if(timer)clearTimeout(timer);
};
const finish =(geometry)=>{
if(settled)return;
cancel();
onMeasured(geometry);
};
const fallback =()=>{
if(settled)return;
if(document.hidden){finish(null);return;}
finish({from:source.getBoundingClientRect(),to:destination.getBoundingClientRect()});
};
if(typeof IntersectionObserver === 'function' && !document.hidden){
try{
observer = new IntersectionObserver(entries =>{
for(const entry of entries)rects.set(entry.target,entry.boundingClientRect);
const from = rects.get(source),to = rects.get(destination);
if(from && to)finish({from,to});
});
observer.observe(source);
observer.observe(destination);
timer = setTimeout(fallback,160);
}catch(error){fallback();}
}else fallback();
return cancel;
}
function startPsnIntroSymbolFlight(boot,geometry){
finishPsnIntroSymbolFlight();
const from = geometry?.from,to = geometry?.to;
if(!from?.width || !from.height || !to?.width || !to.height)return;
const dx = from.left + from.width / 2 - to.left - to.width / 2;
const dy = from.top + from.height / 2 - to.top - to.height / 2;
const scale = from.height / to.height;
const icon = document.createElement('i');
icon.className = 'fab fa-playstation psn-intro-symbol-flight';
icon.setAttribute('aria-hidden','true');
icon.style.left = `${to.left}px`;
icon.style.top = `${to.top}px`;
icon.style.width = `${to.width}px`;
icon.style.height = `${to.height}px`;
boot.appendChild(icon);
boot.classList.add('psn-intro-symbol-flying');
const animation = icon.animate([
{transform:`translate3d(${dx}px,${dy}px,0) scale(${scale})`},
{transform:'translate3d(0,0,0) scale(1)'}
],{duration:770,easing:'cubic-bezier(.22,.8,.22,1)',fill:'both'});
psnIntroSymbolFlight ={boot,icon,animation};
}
let cancelActiveBootIntro = null;
function startInitialBootIntro(force = false){
const bootContainer = document.getElementById('ps5-boot-container');
const bootIntro = document.getElementById('ps5-boot-intro');
const userSelect = document.getElementById('user-select-screen');
if(!bootContainer || !userSelect)return;
if(!force &&['true','running','transitioning'].includes(bootContainer.dataset.introCompleted))return;
if(cancelActiveBootIntro)cancelActiveBootIntro();
finishPsnIntroSymbolFlight();
bootContainer.dataset.introCompleted = 'running';
bootContainer.classList.add('boot-intro-pending');
bootContainer.classList.remove('boot-intro-finished','boot-intro-transitioning');
userSelect.classList.add('no-anim','user-icons-prepare');
userSelect.style.opacity = '';
userSelect.style.pointerEvents = '';
if(bootIntro){
bootIntro.style.display = 'flex';
bootIntro.classList.remove('is-exiting');
}
let preloadPromise;
try{
preloadPromise = typeof startBootPreloads === 'function'
? startBootPreloads('intro-starting-screen')
:Promise.resolve();
}catch(error){
console.warn('[System] Starting preloads unavailable.',error);
preloadPromise = Promise.resolve();
}
const reduceMotion = window.matchMedia && window.matchMedia('(prefers-reduced-motion: reduce)').matches;
const introClockNow =(window.performance && typeof performance.now === 'function')? performance.now():Date.now();
const introClockStartedAt =(!force && Number.isFinite(Number(window.__psnStartingShownAt)))? Number(window.__psnStartingShownAt):introClockNow;
const introElapsed = Math.max(0,introClockNow - introClockStartedAt);
// One complete psnBootBarSweep, including time already spent loading scripts.
// The grid is local. Neither Store prefetch nor reduced motion needs a fixed wait.
const introDelay = Math.max(0,1850 - introElapsed);
let finished = false;
let safetyTimer = null;
let delayTimer = null;
let cancelFlightMeasurement = null;
const cleanup =()=>{
cancelFlightMeasurement?.();
cancelFlightMeasurement = null;
if(safetyTimer !== null)clearTimeout(safetyTimer);
if(delayTimer !== null)clearTimeout(delayTimer);
bootIntro?.removeEventListener('animationend',finishIntro);
userSelect.removeEventListener('animationend',finishUserReveal);
if(cancelActiveBootIntro === cancelIntro)cancelActiveBootIntro = null;
};
const cancelIntro =()=>{finished = true;cleanup();};
cancelActiveBootIntro = cancelIntro;
const revealUserSelectOnce =()=>{
if(finished)return;
finished = true;
cleanup();
if(bootIntro)bootIntro.style.display = 'none';
bootContainer.classList.remove('boot-intro-pending','boot-intro-transitioning');
bootContainer.classList.add('boot-intro-finished');
finishPsnIntroSymbolFlight(true);
bootContainer.dataset.introCompleted = 'true';
window.__psnUserSelectRevealedAt = Date.now();
if(typeof window.adminMaintenanceUserSelectRevealed === 'function')window.adminMaintenanceUserSelectRevealed();
};
function finishIntro(event){
if(finished || event.target !== bootIntro || event.animationName !== 'psnConceptIntroOut')return;
bootIntro.style.display = 'none';
bootIntro.removeEventListener('animationend',finishIntro);
}
function finishUserReveal(event){
if(event.target !== userSelect || event.animationName !== 'psnBootUserCrossfade')return;
revealUserSelectOnce();
}
const transitionToUserSelect =(geometry = null)=>{
if(finished || bootContainer.dataset.introCompleted !== 'running')return;
bootContainer.dataset.introCompleted = 'transitioning';
bootContainer.classList.remove('boot-intro-pending');
bootContainer.classList.add('boot-intro-transitioning');
restartUserSelectIntroAnimation(userSelect,{delay:reduceMotion ? 0:130});
if(!reduceMotion && bootIntro)startPsnIntroSymbolFlight(bootContainer,geometry);
if(reduceMotion || !bootIntro){
revealUserSelectOnce();
return;
}
bootIntro.classList.add('is-exiting');
bootIntro.addEventListener('animationend',finishIntro);
userSelect.addEventListener('animationend',finishUserReveal);
safetyTimer = setTimeout(revealUserSelectOnce,1200);
};
Promise.resolve(preloadPromise).catch(error =>{
console.warn('[System] Starting preloads failed.',error);
});
if(reduceMotion){
transitionToUserSelect();
}else{
delayTimer = setTimeout(()=>{
delayTimer = null;
if(finished)return;
if(bootIntro)cancelFlightMeasurement = measurePsnIntroSymbolFlight(bootContainer,transitionToUserSelect);
else transitionToUserSelect();
},introDelay);
}
}
warmPsnLoginAvatars();
document.addEventListener('DOMContentLoaded',()=>{
if(!window.__userGridLoadedOnce && typeof loadUserGrid === 'function'){
window.__userGridLoadedOnce = true;
loadUserGrid();
}
startInitialBootIntro();
});

/* PSN-Content boot asset recovery: refresh immutable distribution URL; code unchanged. */
