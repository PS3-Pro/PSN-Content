
window.globalTrophyStats ={};
if(!window.userTrophies)window.userTrophies ={};
const TROPHY_DATA ={
platinum:{id:'platinum',title:'PlayStation™ Master',desc:'Unlock all non-optional trophies.',type:'platinum',max:1,group:'Platinum'},
usage_1:{id:'usage_1',title:'First of Many',desc:'Access the store for 1 day.',type:'bronze',max:1,group:'System & Usage'},
usage_7:{id:'usage_7',title:'Loyal Customer',desc:'Access the store on 7 different days.',type:'silver',max:7,group:'System & Usage'},
usage_14:{id:'usage_14',title:'PSN Resident',desc:'Access the store on 14 different days.',type:'gold',max:14,group:'System & Usage'},
night_owl:{id:'night_owl',title:'Night Owl',desc:'Access the database after midnight.',type:'bronze',max:1,group:'System & Usage'},
connect_ps3:{id:'connect_ps3',title:'Connection Established',desc:'Successfully connect the site to your PS3™.',type:'bronze',max:1,group:'System & Usage'},
play_game_connected:{id:'play_game_connected',title:'Now Playing',desc:'Play a game on your PS3™ while connected to the site.',type:'bronze',max:1,group:'System & Usage'},
case_3d:{id:'case_3d',title:'A Closer Look',desc:'Open a game’s 3D case from its cover.',type:'bronze',max:1,group:'System & Usage'},
trophy_guide:{id:'trophy_guide',title:'Need a Hand?',desc:'View a trophy guide.',type:'bronze',max:1,group:'System & Usage'},
sync_db:{id:'sync_db',title:'Always Updated',desc:'Manually sync the database in settings.',type:'bronze',max:1,group:'System & Usage'},
unlock_all:{id:'unlock_all',title:"Gotta Unlock 'em All!",desc:'Unlock all games by installing the License Pack.',type:'gold',max:1,group:'System & Usage'},
avatar_premium:{id:'avatar_premium',title:'Premium Identity',desc:'Equip an exclusive reward avatar.',type:'silver',max:1,group:'System & Usage'},
frame_first:{id:'frame_first',title:'Picture Perfect',desc:'Equip your first avatar frame.',type:'bronze',max:1,group:'System & Usage'},
level_3:{id:'level_3',title:'Rising Star',desc:'Reach player level 3.',type:'bronze',max:3,group:'Level Progression'},
level_5:{id:'level_5',title:'Making Progress',desc:'Reach player level 5.',type:'bronze',max:5,group:'Level Progression'},
level_8:{id:'level_8',title:'Seasoned Player',desc:'Reach player level 8.',type:'silver',max:8,group:'Level Progression'},
public_figure:{id:'public_figure',title:'Public Figure',desc:'Reach player level 10.',type:'silver',max:10,group:'Level Progression'},
level_12:{id:'level_12',title:'Veteran',desc:'Reach player level 12.',type:'silver',max:12,group:'Level Progression'},
level_15:{id:'level_15',title:'Elite Player',desc:'Reach player level 15.',type:'gold',max:15,group:'Level Progression'},
level_18:{id:'level_18',title:'Living Legend',desc:'Reach player level 18.',type:'gold',max:18,group:'Level Progression'},
site_supporter:{id:'site_supporter',title:'A Brighter Future',desc:'Support NoPayStation™ Network Database with a donation.',type:'gold',max:1,group:'System & Usage',optional:true,serverOnly:true},
banner_swap:{id:'banner_swap',title:'Fresh Look',desc:'Change your profile banner for the first time.',type:'bronze',max:1,group:'System & Usage'},
social_first_post:{id:'social_first_post',title:'Community Voice',desc:'Publish your first post in Social.',type:'bronze',max:1,group:'Social & Chat'},
share_playing:{id:'share_playing',title:'On My Screen',desc:'Share the game you’re playing in a chat, post, comment or reply.',type:'bronze',max:1,group:'Social & Chat'},
dm_first:{id:'dm_first',title:'Just Between Us',desc:'Send a private message to another player.',type:'bronze',max:1,group:'Social & Chat'},
group_first:{id:'group_first',title:'Squad Up',desc:'Create a group chat with other players.',type:'bronze',max:1,group:'Social & Chat'},
chat_first:{id:'chat_first',title:'Breaking the Ice',desc:'Send your first message in Global or Private Chat.',type:'bronze',max:1,group:'Social & Chat'},
chat_active:{id:'chat_active',title:'Chatterbox',desc:'Send a total of 50 messages across Global and Private Chat.',type:'silver',max:50,group:'Social & Chat'},
chat_media:{id:'chat_media',title:'Paparazzi',desc:'Share 10 images or GIFs across Global and Private Chat.',type:'silver',max:10,group:'Social & Chat'},
chat_mention:{id:'chat_mention',title:'Attention Grabber',desc:'Mention another user using the @ symbol in Global or Private Chat.',type:'bronze',max:1,group:'Social & Chat'},
chat_reaction_first:{id:'chat_reaction_first',title:'Thumbs Up!',desc:'React to a message from another user.',type:'bronze',max:1,group:'Social & Chat'},
chat_reaction:{id:'chat_reaction',title:'Expressive',desc:'React to 20 messages from other users.',type:'silver',max:20,group:'Social & Chat'},
chat_popular:{id:'chat_popular',title:'Center of Attention',desc:'Receive 5 reactions from others on one Global or group chat message, Social post or comment.',type:'gold',max:5,group:'Social & Chat'},
friend_1:{id:'friend_1',title:'Socializing',desc:'Add your first friend to the list.',type:'bronze',max:1,group:'Social & Chat'},
friend_10:{id:'friend_10',title:'Popular',desc:'Have 10 friends on your list.',type:'silver',max:10,group:'Social & Chat'},
friend_25:{id:'friend_25',title:'Networker',desc:'Have 25 friends on your list.',type:'gold',max:25,group:'Social & Chat'},
play_together:{id:'play_together',title:'Better Together',desc:'Enable Play Together for a game.',type:'bronze',max:1,group:'Social & Chat'},
shared_link_sent:{id:'shared_link_sent',title:'Spread the Word',desc:'Share a Store item using a private content link.',type:'bronze',max:1,group:'Social & Chat'},
shared_link_received:{id:'shared_link_received',title:'Special Delivery',desc:'Open a private content link shared by another user.',type:'bronze',max:1,group:'Social & Chat'},
profile_view_first:{id:'profile_view_first',title:'Curious Mind',desc:"View another player's profile for the first time.",type:'bronze',max:1,group:'Social & Chat'},
wishlist_1:{id:'wishlist_1',title:'Window Shopper',desc:'Add 1 game to your Wishlist.',type:'bronze',max:1,group:'Store & Wishlist'},
wishlist_10:{id:'wishlist_10',title:'Wish Collector',desc:'Have 10 games in your Wishlist simultaneously.',type:'silver',max:10,group:'Store & Wishlist'},
wishlist_50:{id:'wishlist_50',title:'Relic Hunter',desc:'Have 50 games in your Wishlist simultaneously.',type:'gold',max:50,group:'Store & Wishlist'},
trailer_10:{id:'trailer_10',title:'Popcorn Session',desc:'Watch 10 game trailers in the store.',type:'silver',max:10,group:'Store & Wishlist'},
trailer_50:{id:'trailer_50',title:'Cinephile',desc:'Watch 50 game trailers in the store.',type:'gold',max:50,group:'Store & Wishlist'},
download_1:{id:'download_1',title:'First Drop',desc:'Download 1 file.',type:'bronze',max:1,group:'Downloads & Content'},
download_10:{id:'download_10',title:'Heavy Traffic',desc:'Download a total of 10 files.',type:'silver',max:10,group:'Downloads & Content'},
download_50:{id:'download_50',title:'Dedicated Server',desc:'Download a total of 50 files.',type:'gold',max:50,group:'Downloads & Content'},
download_50gb:{id:'download_50gb',title:'Heavyweight',desc:'Download a total of 50 GB of data.',type:'silver',max:53687091200,group:'Downloads & Content'},
download_500gb:{id:'download_500gb',title:'Extreme Broadband',desc:'Download a total of 500 GB of data.',type:'gold',max:536870912000,group:'Downloads & Content'},
globe_trotter:{id:'globe_trotter',title:'Globe Trotter',desc:'Download at least one item from each region (US, EU, JP, ASIA).',type:'gold',max:4,group:'Downloads & Content'},
dl_ps1:{id:'dl_ps1',title:'Retro Roots',desc:'Download a PS1™ Classic.',type:'bronze',max:1,group:'Downloads & Content'},
dl_ps2:{id:'dl_ps2',title:'The Golden Era',desc:'Download a PS2™ Classic.',type:'bronze',max:1,group:'Downloads & Content'},
dl_psp:{id:'dl_psp',title:'Portable Power',desc:'Download a PSP™ game.',type:'bronze',max:1,group:'Downloads & Content'},
dl_minis:{id:'dl_minis',title:'Mini Games',desc:'Download a miniS™ game.',type:'bronze',max:1,group:'Downloads & Content'},
dl_pce:{id:'dl_pce',title:'Turbo Power',desc:'Download a PC Engine™ game.',type:'bronze',max:1,group:'Downloads & Content'},
dl_neogeo:{id:'dl_neogeo',title:'Arcade Perfect',desc:'Download a NeoGeo™ Station game.',type:'bronze',max:1,group:'Downloads & Content'},
dl_homebrew:{id:'dl_homebrew',title:'Homebrew Hero',desc:'Download 5 Homebrew games or ports.',type:'silver',max:5,group:'Downloads & Content'},
dl_avatar_10:{id:'dl_avatar_10',title:'Digital Persona',desc:'Download 10 different avatars for your profile.',type:'silver',max:10,group:'Downloads & Content'},
dl_dlc_10:{id:'dl_dlc_10',title:'Expanding Horizons',desc:'Download 10 DLC packs for your games.',type:'silver',max:10,group:'Downloads & Content'},
dl_theme:{id:'dl_theme',title:'Decorator',desc:'Download 5 PS3™ Themes.',type:'bronze',max:5,group:'Downloads & Content'},
lib_50:{id:'lib_50',title:'Full HDD',desc:'Have 50 games listed in your Local Library.',type:'gold',max:50,group:'Local Library'},
fav_1:{id:'fav_1',title:'Favoritism',desc:'Favorite 1 game in the local library.',type:'bronze',max:1,group:'Local Library'},
fav_10:{id:'fav_10',title:'Curator',desc:'Favorite 10 games in the local library.',type:'silver',max:10,group:'Local Library'}
};
const TROPHY_COLORS ={
bronze:'#cd7f32',
silver:'#c0c0c0',
gold:'#ffcc00',
platinum:'#00f0ff'
};
const TROPHY_WEIGHT ={platinum:1,gold:2,silver:3,bronze:4};
window.__trophyViewsDirty = true;
window.__rewardsViewDirty = true;
window.__lastTrophyRenderSignature = '';
window.__lastRewardsRenderSignature = '';
window.__rewardRequirementSetCache ={source:null,length:-1,set:new Set()};
window.__rewardDefinitionSignatureCache ={source:null,length:-1,signature:'[]'};
window.__trophyIdCache ={source:null,ids:[]};
window.__trophyRewardByReqCache ={source:null,length:-1,map:new Map()};
window.__trophyGradeInputsCache = null;
function psnGetTrophyIds(){
const source = typeof TROPHY_DATA !== 'undefined' ? TROPHY_DATA:{};
const cached = window.__trophyIdCache;
if(cached && cached.source === source)return cached.ids;
const ids = Object.keys(source);
window.__trophyIdCache ={source,ids};
return ids;
}
function psnGetRewardByRequirementMap(){
const rewards = Array.isArray(window.REWARDS_DATA)? window.REWARDS_DATA:[];
const cached = window.__trophyRewardByReqCache;
if(cached && cached.source === rewards && cached.length === rewards.length)return cached.map;
const map = new Map();
for(let i = 0;i < rewards.length;i++){
const reward = rewards[i];
if(reward && reward.req && !map.has(reward.req))map.set(reward.req,reward);
}
window.__trophyRewardByReqCache ={source:rewards,length:rewards.length,map};
return map;
}
function getTrophyRarityMeta(realPercent){
const pct = Math.max(0,Number(realPercent)|| 0.1);
let rarityText = 'Common';
let t1Color = 'rgba(255,255,255,0.15)',t2Color = 'rgba(255,255,255,0.15)',t3Color = 'rgba(255,255,255,0.15)',t4Color = 'rgba(255,255,255,0.15)';
if(pct <= 5){rarityText = 'Ultra Rare';t1Color = '#00f0ff';}
else if(pct <= 15){rarityText = 'Very Rare';t2Color = '#ffcc00';}
else if(pct <= 35){rarityText = 'Rare';t3Color = '#c0c0c0';}
else t4Color = '#cd7f32';
return{pct,rarityText,t1Color,t2Color,t3Color,t4Color};
}
function getTrophyRarityHtml(realPercent){
const meta = getTrophyRarityMeta(realPercent);
const earnedPercent = meta.pct > 0 && meta.pct < 0.1 ? '&lt;0.1':meta.pct.toFixed(1);
return `<svg viewBox="0 0 24 24" width="14" height="14" style="margin-right: 4px; transform: translateY(2px); flex-shrink: 0;"><path d="M12,1 L15,7 L9,7 Z" fill="${meta.t1Color}" /><path d="M8.5,8 L15.5,8 L17.5,12 L6.5,12 Z" fill="${meta.t2Color}" /><path d="M6,13 L18,13 L20,17 L4,17 Z" fill="${meta.t3Color}" /><path d="M3.5,18 L20.5,18 L23,23 L1,23 Z" fill="${meta.t4Color}" /></svg>${meta.rarityText}<span style="opacity: 0.3; margin: 0 6px; transform: translateY(-1px);">|</span>Earned by ${earnedPercent}% of players`;
}
function psnGetRewardRequirementSet(){
const rewards = Array.isArray(window.REWARDS_DATA)? window.REWARDS_DATA:[];
const cached = window.__rewardRequirementSetCache;
if(cached && cached.source === rewards && cached.length === rewards.length)return cached.set;
const set = new Set();
for(const reward of rewards)if(reward && reward.req)set.add(reward.req);
window.__rewardRequirementSetCache ={source:rewards,length:rewards.length,set};
return set;
}
function psnGetRewardDefinitionSignature(){
const rewards = Array.isArray(window.REWARDS_DATA)? window.REWARDS_DATA:[];
const cached = window.__rewardDefinitionSignatureCache;
if(cached && cached.source === rewards && cached.length === rewards.length)return cached.signature;
const signature = JSON.stringify(rewards.map(r =>[r.id,r.req,r.kind || 'avatar',r.styleId || '',r.img || '',r.themeColor || '',r.frameId || '']));
window.__rewardDefinitionSignatureCache ={source:rewards,length:rewards.length,signature};
return signature;
}
function psnIsViewVisible(viewId){
const view = document.getElementById(viewId);
if(!view)return false;
if(view.classList.contains('view-section')){
const display=view.style.display;
if(display==='none')return false;
if(display==='block'||display==='flex')return true;
if(!display && view.parentElement?.id === 'scroll-area')return false;
}
return window.getComputedStyle(view).display !== 'none';
}
function psnMarkTrophyViewsDirty(){
window.__trophyViewsDirty = true;
window.__rewardsViewDirty = true;
}
function readPsnTrophyRenderFilters(){
const filterSelect = document.getElementById('trophy-filter-select');
const sortSelect = document.getElementById('trophy-sort-select');
if(!Array.isArray(window.__trophyGradeInputsCache)|| window.__trophyGradeInputsCache.some(input => !input || !input.isConnected))window.__trophyGradeInputsCache = Array.from(document.querySelectorAll('#trophy-grade-filters input'));
const grades =[];
for(let i = 0;i < window.__trophyGradeInputsCache.length;i++){const input = window.__trophyGradeInputsCache[i];if(input && input.checked)grades.push(input.value);}
return{filter:filterSelect ? filterSelect.value:'all',grades,
sort:sortSelect ? sortSelect.value:'default',order:(window.sortOrders && window.sortOrders.trophy)|| 'desc'};
}
function psnTrophyRenderSignature(filters = readPsnTrophyRenderFilters()){
try{
return JSON.stringify({
trophies:window.userTrophies ||{},
stats:window.globalTrophyStats ||{},
filter:filters.filter,
grades:filters.grades,
sort:filters.sort,
order:filters.order,
dateLocale:typeof getChatDateLocale === 'function' ? getChatDateLocale():'en'
});
}catch(e){
return String(Date.now());
}
}
function psnRewardsRenderSignature(){
try{
const states =[];
const trophies = window.userTrophies ||{};
for(const req of psnGetRewardRequirementSet()){
const state = trophies[req];
const trophy = typeof TROPHY_DATA !== 'undefined' ? TROPHY_DATA[req]:null;
states.push([req,state?.unlocked,state?.progress,trophy?.max,trophy?.title,trophy?.type]);
}
return JSON.stringify({
states,
rgbUnlocked:isRgbThemeUnlocked(),seasonal:window.PSNAvatarFrames.seasonalSignature(),
rewards:psnGetRewardDefinitionSignature()
});
}catch(e){
return String(Date.now());
}
}
function queueTrophyProfileSync(reason = 'trophies'){
if(window.__applyingRemoteProfileSync || window.__applyingRealtimeSettingsSync || window.__applyingSyncedProfileSettings)return;
if(typeof markProfileSyncDirty === 'function')markProfileSyncDirty('trophies');
if(window.__trophyProfileSyncTimer)clearTimeout(window.__trophyProfileSyncTimer);
window.__trophyProfileSyncTimer = setTimeout(()=>{
window.__trophyProfileSyncTimer = null;
if(window.__applyingRemoteProfileSync || window.__applyingRealtimeSettingsSync || window.__applyingSyncedProfileSettings)return;
if(typeof window.broadcastProfileUpdate === 'function')window.broadcastProfileUpdate();
},320);
}
window.queueTrophyProfileSync = queueTrophyProfileSync;
function saveTrophies(options ={}){
saveState('psn_user_trophies',JSON.stringify(window.userTrophies));
if(typeof window.refreshTrophyRewardSidebarCounts === 'function')window.refreshTrophyRewardSidebarCounts();
if(typeof psnMarkTrophyViewsDirty === 'function')psnMarkTrophyViewsDirty();
if(typeof window.refreshTrophiesWithMotion === 'function' && psnIsViewVisible('view-trophies'))window.refreshTrophiesWithMotion({revealNew:false});
if(typeof renderRewardsView === 'function' && psnIsViewVisible('view-rewards'))renderRewardsView();
if(!options || options.sync !== false)queueTrophyProfileSync('saveTrophies');
}
window.showPsnTopPopup = function(options ={}){
const container = document.getElementById('trophy-container');
if(!container)return null;
const popup = document.createElement('div');
popup.className = 'trophy-popup';
const icon = document.createElement(options.iconTag === 'span' ? 'span':'i');
icon.className = `${String(options.iconClass || 'fas fa-bell').trim()} trophy-popup-icon`;
icon.setAttribute('aria-hidden','true');
if(options.color)icon.style.color = String(options.color);
const copy = document.createElement('div');
copy.className = 'trophy-popup-text';
const title = document.createElement('h4');
title.textContent = String(options.title || 'Notification');
if(options.color)title.style.color = String(options.color);
const body = document.createElement('p');
const lead = String(options.lead || '').trim();
if(lead){
const strong = document.createElement('b');
strong.textContent = lead;
body.appendChild(strong);
body.appendChild(document.createTextNode(` ${String(options.text || '')}`));
}else{
body.textContent = String(options.text || '');
}
copy.append(title,body);
popup.append(icon,copy);
if(typeof options.onClick === 'function'){
popup.classList.add('psn-top-popup-actionable');
popup.setAttribute('role','button');
popup.setAttribute('tabindex','0');
popup.setAttribute('aria-label',`${String(options.lead || '').trim()} ${String(options.text || options.title || 'Notification')}`.trim());
popup.addEventListener('click',options.onClick);
popup.addEventListener('keydown',function(event){
if(event.key === 'Enter' || event.key === ' '){event.preventDefault();options.onClick();}
});
}
container.appendChild(popup);
requestAnimationFrame(()=>{requestAnimationFrame(()=>{
if(!popup.isConnected)return;
if(typeof options.canShow==='function'&&!options.canShow()){popup.remove();options.onCancelled?.();return;}
popup.classList.add('show');
options.onShown?.(popup);
});});
setTimeout(()=>{
popup.classList.remove('show');
setTimeout(()=>{popup.remove();options.onClosed?.();},500);
},Math.max(1000,Number(options.duration)|| 4000));
return popup;
};
function showTrophyPopup(trophy,trophyId = '',session = null){
const normalizedTrophyId = String(trophyId || '').trim();
const trophyType = String(trophy && trophy.type || '').trim().toLowerCase();
const trophyTitle = String(trophy && trophy.title || '').trim().toLowerCase();
if(typeof window.recordUserNotificationSurfaceToken === 'function'){
if(normalizedTrophyId)window.recordUserNotificationSurfaceToken('trophy:id:' + normalizedTrophyId);
if(trophyTitle)window.recordUserNotificationSurfaceToken('trophy:title:' + trophyType + '|' + trophyTitle);
}
if(isUserNotificationSurfaceActuallyVisible()){
const matchingIds =(Array.isArray(window.userNotificationItems)? window.userNotificationItems:[]).filter(function(item){
if(!item || item.type !== 'trophy')return false;
const data = item.data ||{};
if(normalizedTrophyId && String(data.trophyId || '').trim()=== normalizedTrophyId)return true;
return trophyTitle && String(data.title || '').trim().toLowerCase()=== trophyTitle && String(data.trophyType || '').trim().toLowerCase()=== trophyType;
}).map(function(item){return String(item.id || '');}).filter(Boolean);
if(matchingIds.length && typeof window.markUserNotificationsSeen === 'function')window.markUserNotificationsSeen(matchingIds);
}
if(trophy.type === 'platinum'){
playSystemSound('sound-trophy-platinum',1.0);
if(typeof playNotificationHaptic === 'function')playNotificationHaptic('heavy');
}else{
playSystemSound('sound-trophy-standard',1);
if(typeof playNotificationHaptic === 'function')playNotificationHaptic('success');
}
const trophyPopupDuration = 4000;
const popup = window.showPsnTopPopup({
iconTag:'span',
iconClass:`ps-trophy-icon ps-trophy-${trophy.type}`,
title:'Trophy Earned!',
text:trophy.title,
duration:trophyPopupDuration
});
if(popup)window.psnRevealAccentText(popup.querySelector('.trophy-popup-text p'),{color:getPsnTrophyTransferColor(trophy.type)});
if(popup && typeof window.runTrophyTransferMotion === 'function' && !isPsnSharedMotionReduced()){
setTimeout(()=>{
if(session && !isPsnAccountSessionCurrent(session))return;
const icon = popup.querySelector('.trophy-popup-icon');
if(icon?.isConnected)window.runTrophyTransferMotion(icon,normalizedTrophyId,trophy.type);
else releasePsnTrophyDotVisual(getPsnTrophyTransferColor(trophy.type));
},trophyPopupDuration - 500);
}else if(popup){
setTimeout(()=>{
if(!session || isPsnAccountSessionCurrent(session))releasePsnTrophyDotVisual(getPsnTrophyTransferColor(trophy.type));
},trophyPopupDuration - 40);
}else{
releasePsnTrophyDotVisual(getPsnTrophyTransferColor(trophy.type));
}
return popup;
}
window.__psnAccountSessionGeneration = Number(window.__psnAccountSessionGeneration || 0);
function capturePsnAccountSession(){
return{name:String(localStorage.getItem('psn_username')|| ''),generation:window.__psnAccountSessionGeneration};
}
function isPsnAccountSessionCurrent(session){
return !!session?.name && session.name !== 'null' && session.generation === window.__psnAccountSessionGeneration &&
String(localStorage.getItem('psn_username')|| '')=== session.name;
}
window.invalidatePsnAccountSessionCallbacks = function(){
window.__psnAccountSessionGeneration++;
++rgbThemePreviewRequest;
stopPsnThemeReveal();
if(psnDonation.session)closeSupportDonationModal();
pendingTrophyUnlockVisualRefresh = false;
trophyUnlockVisualToken++;
};
let pendingTrophyUnlockVisualRefresh = false;
let trophyUnlockVisualOwner = '';
let trophyUnlockVisualToken = 0;
function scheduleTrophyUnlockVisualRefresh(){
const session = capturePsnAccountSession();
const owner = session.name;
if(pendingTrophyUnlockVisualRefresh && trophyUnlockVisualOwner === owner)return;
pendingTrophyUnlockVisualRefresh = true;
trophyUnlockVisualOwner = owner;
const token = ++trophyUnlockVisualToken;
const flush =()=>{
if(!pendingTrophyUnlockVisualRefresh || token !== trophyUnlockVisualToken)return;
pendingTrophyUnlockVisualRefresh = false;
if(!isPsnAccountSessionCurrent(session))return;
if(typeof window.refreshTrophiesWithMotion === 'function')window.refreshTrophiesWithMotion({revealNew:false});
if(typeof checkPlatinum === 'function')checkPlatinum();
};
if(document.hidden)setTimeout(flush,32);
else{
requestAnimationFrame(flush);
setTimeout(flush,80);
}
}
const LEVEL_TROPHY_IDS=['level_3','level_5','level_8','public_figure','level_12','level_15','level_18'];
let checkingLevelTrophies=false;
window.checkPublicFigureProgress=function(){
if(checkingLevelTrophies||window.__trophiesHydrated!==true||typeof calculateMyXp!=='function'||LEVEL_TROPHY_IDS.every(id=>window.userTrophies?.[id]?.unlocked))return;
checkingLevelTrophies=true;
try{
let level=Math.floor(calculateMyXp()/100)+1;
for(const id of LEVEL_TROPHY_IDS){
 if(window.userTrophies?.[id]?.unlocked)continue;
 window.checkTrophyProgress(id,level);
 if(window.userTrophies?.[id]?.unlocked)level=Math.floor(calculateMyXp()/100)+1;
}
}finally{checkingLevelTrophies=false;}
};
window.checkTrophyProgress = function(trophyId,currentAmount){
if(window.userTrophies?.[trophyId]?.unlocked)return;
const trophySession = capturePsnAccountSession();
if(!isPsnAccountSessionCurrent(trophySession)|| !window.userTrophies || window.__trophiesHydrated !== true)return;
const trophy = TROPHY_DATA[trophyId];
if(!trophy || trophy.serverOnly)return;
const priorProgress = window.userTrophies[trophyId];
const nextProgress = Math.min(currentAmount,trophy.max);
if(priorProgress && Object.is(priorProgress.progress,nextProgress)&& !(nextProgress >= trophy.max))return;
if(!priorProgress)window.userTrophies[trophyId]={unlocked:false,progress:0,isNew:false};
window.userTrophies[trophyId].progress = nextProgress;
if(window.userTrophies[trophyId].progress >= trophy.max){
window.userTrophies[trophyId].unlocked = true;
window.userTrophies[trophyId].isNew = true;
recordPsnRewardUnlock(trophyId);
const now = new Date();
const datePart = formatPsnShortDate(now);
const timePart = now.getHours().toString().padStart(2,'0')+ ':' + now.getMinutes().toString().padStart(2,'0');
window.userTrophies[trophyId].unlockDate = `${datePart} - ${timePart}`;
window.userTrophies[trophyId].unlockAt = now.getTime();
saveState('psn_user_trophies',JSON.stringify(window.userTrophies));
saveState('psn_trophy_dot_items',JSON.stringify(collectTrophyNotificationPendingItems()));
const trophyViewAlreadyVisible = document.getElementById('view-trophies')?.style.display === 'block';
if(!trophyViewAlreadyVisible){
holdPsnTrophyDotVisual(TROPHY_COLORS[trophy.type]);
saveState('psn_trophy_dot','true');
}
if(typeof window.refreshTrophyRewardSidebarCounts === 'function')window.refreshTrophyRewardSidebarCounts();
if(typeof markProfileSyncDirty === 'function')markProfileSyncDirty('trophies');
if(typeof window.emitFriendTrophyActivity === 'function')window.emitFriendTrophyActivity(trophyId,trophy);
if(typeof window.broadcastProfileUpdate === 'function'){
window.broadcastProfileUpdate();
}
if(trophyId==='public_figure'&&typeof refreshCustomAvatarUploadOption==='function')refreshCustomAvatarUploadOption();
window.checkPublicFigureProgress();
setTimeout(()=>{
if(!isPsnAccountSessionCurrent(trophySession))return;
if(typeof showTrophyPopup === 'function')showTrophyPopup(trophy,trophyId);
scheduleTrophyUnlockVisualRefresh();
saveState('psn_last_trophy_color',TROPHY_COLORS[trophy.type]);
const isTrophyView = document.getElementById('view-trophies')?.style.display === 'block';
if(!isTrophyView && loadState('psn_trophy_dot')=== 'true'){
const dot = document.getElementById('trophy-dot');
if(dot){
dot.style.display = 'block';
dot.style.background = TROPHY_COLORS[trophy.type];
}
}
},800);
}else{
saveState('psn_user_trophies',JSON.stringify(window.userTrophies));
}
};
const STORAGE_KEY_DOWNLOAD_TROPHY_STATS = 'psn_download_trophy_stats';
const DOWNLOAD_TROPHY_REGIONS = new Set(['US','EU','JP','ASIA']);
const DOWNLOAD_TROPHY_CONSOLE_TYPES = new Set(['ps1','psx','ps2','psp','minis','neogeo','pce']);
const DOWNLOAD_TROPHY_CONSOLE_ACHIEVEMENTS =[['ps1','dl_ps1'],['ps2','dl_ps2'],['psp','dl_psp'],['minis','dl_minis'],['neogeo','dl_neogeo'],['pce','dl_pce']];
function normalizeTrophyCounter(value){
const number = Number(value);
return Number.isFinite(number)&& number > 0 ? Math.floor(number):0;
}
function parseAccessedTrophyDays(value){
const normalize = days =>{
const unique = new Set();
for(const day of days){
const key = String(day || '').trim();
if(key)unique.add(key);
}
return Array.from(unique);
};
if(Array.isArray(value))return normalize(value);
try{
const parsed = JSON.parse(String(value || '[]'));
return Array.isArray(parsed)? normalize(parsed):[];
}catch(e){
return[];
}
}
function getLocalTrophyDayKey(date = new Date()){
const year = date.getFullYear();
const month = String(date.getMonth()+ 1).padStart(2,'0');
const day = String(date.getDate()).padStart(2,'0');
return `${year}-${month}-${day}`;
}
window.getLocalTrophyDayKey = getLocalTrophyDayKey;
function normalizeDownloadTrophyStats(value ={}){
let source = value;
if(typeof source === 'string'){
try{source = JSON.parse(source);}catch(e){source ={};}
}
if(!source || typeof source !== 'object' || Array.isArray(source))source ={};
const regionSet = new Set();
if(Array.isArray(source.regions)){
for(const region of source.regions){
const key = String(region || '').trim().toUpperCase();
if(DOWNLOAD_TROPHY_REGIONS.has(key))regionSet.add(key);
}
}
const regions = Array.from(regionSet);
return{
count:normalizeTrophyCounter(source.count),
bytes:Math.max(0,Number(source.bytes)|| 0),
regions
};
}
const defaultDownloadTrophyGameLookups = new WeakSet();
function createDownloadTrophyGameLookup(){
let indexedGames = null;
let earlyMatches = null;
let catalog = null;
const lookup = titleId =>{
if(!titleId || typeof currentData === 'undefined' || !Array.isArray(currentData))return null;
if(catalog !== currentData){
catalog = currentData;
indexedGames = null;
earlyMatches = new Map();
}
if(indexedGames)return indexedGames.get(titleId)|| null;
if(earlyMatches.has(titleId))return earlyMatches.get(titleId);
if(earlyMatches.size < 2){
const match = currentData.find(entry => String(entry && entry.id || '').trim()=== titleId)|| null;
earlyMatches.set(titleId,match);
return match;
}
indexedGames = new Map();
for(const game of currentData){
const id = String(game && game.id || '').trim();
if(!indexedGames.has(id))indexedGames.set(id,game);
}
earlyMatches = null;
return indexedGames.get(titleId)|| null;
};
defaultDownloadTrophyGameLookups.add(lookup);
return lookup;
}
function deriveDownloadTrophyStatsFromHistory(history = window.downloadHistory,gameLookup = createDownloadTrophyGameLookup(),dependencies = null){
const source = Array.isArray(history)? history:[];
let count = 0;
let bytes = 0;
const regions = new Set();
for(const item of source){
if(!item || typeof item !== 'object')continue;
const itemCount = typeof getDownloadHistoryItemCount === 'function' ? getDownloadHistoryItemCount(item):Math.max(1,normalizeTrophyCounter(item.downloadCount));
const sizeBytes = Math.max(0,Number(item.sizeBytes)|| 0);
count += itemCount;
bytes += sizeBytes * itemCount;
if(regions.size === DOWNLOAD_TROPHY_REGIONS.size)continue;
let region = String(item.region || '').trim().toUpperCase();
if(!DOWNLOAD_TROPHY_REGIONS.has(region)){
if(dependencies)dependencies.usesCatalog = true;
if(typeof currentData !== 'undefined' && Array.isArray(currentData)){
const titleId = String(item.titleId || item.id || '').trim();
const game = gameLookup(titleId);
region = String(game && game.region || '').trim().toUpperCase();
}
}
if(DOWNLOAD_TROPHY_REGIONS.has(region))regions.add(region);
}
return{count,bytes,regions:Array.from(regions)};
}
let downloadTrophyDerivedCache = null;
window.invalidateDownloadTrophyStatsCache = function(){downloadTrophyDerivedCache = null;};
function getCachedDownloadTrophyStatsFromHistory(gameLookup){
const history = window.downloadHistory;
const catalog = typeof currentData !== 'undefined' && Array.isArray(currentData)? currentData:null;
const catalogRevision = Number(window.__psnStoreCacheRevision || 0);
const length = Array.isArray(history)? history.length:0;
const cached = downloadTrophyDerivedCache;
if(cached && cached.history === history && cached.length === length &&
(!cached.usesCatalog ||(cached.catalog === catalog && cached.catalogLength ===(catalog?.length || 0)&& cached.catalogRevision === catalogRevision)))return cached.stats;
const dependencies ={usesCatalog:false};
const stats = deriveDownloadTrophyStatsFromHistory(history,gameLookup,dependencies);
downloadTrophyDerivedCache ={
history,length,stats,usesCatalog:dependencies.usesCatalog,
catalog:dependencies.usesCatalog ? catalog:null,
catalogLength:catalog?.length || 0,catalogRevision
};
return stats;
}
function mergeDownloadTrophyStats(...values){
let count = 0;
let bytes = 0;
const regions = new Set();
for(const value of values){
const stats = normalizeDownloadTrophyStats(value);
count = Math.max(count,stats.count);
bytes = Math.max(bytes,stats.bytes);
stats.regions.forEach(region => regions.add(region));
}
return{count,bytes,regions:Array.from(regions)};
}
window.getDownloadTrophyStats = function(options ={}){
const stored = loadState(STORAGE_KEY_DOWNLOAD_TROPHY_STATS)|| '{}';
const derived = options.gameLookup === undefined || defaultDownloadTrophyGameLookups.has(options.gameLookup)
? getCachedDownloadTrophyStatsFromHistory(options.gameLookup)
:deriveDownloadTrophyStatsFromHistory(window.downloadHistory,options.gameLookup);
const merged = mergeDownloadTrophyStats(stored,derived,options.extra ||{});
if(options.persist !== false){
const nextSerialized = JSON.stringify(merged);
if(loadState(STORAGE_KEY_DOWNLOAD_TROPHY_STATS)!== nextSerialized)saveState(STORAGE_KEY_DOWNLOAD_TROPHY_STATS,nextSerialized);
}
return merged;
};
window.mergeIncomingDownloadTrophyStats = function(username,incomingStats){
const name = String(username || '').trim();
if(!name || name === 'null')return normalizeDownloadTrophyStats(incomingStats);
const storageKey = `${name}_${STORAGE_KEY_DOWNLOAD_TROPHY_STATS}`;
const localRaw = localStorage.getItem(storageKey);
const localStats = localRaw || '{}';
const derived = name === String(localStorage.getItem('psn_username')|| '').trim()? getCachedDownloadTrophyStatsFromHistory():{};
const merged = mergeDownloadTrophyStats(localStats,incomingStats,derived);
safeLocalStorageSet(storageKey,JSON.stringify(merged),localRaw);
return merged;
};
window.mergeIncomingTrophyCountersForUser = function(username,counters ={}){
const name = String(username || '').trim();
if(!name || name === 'null' || !counters || typeof counters !== 'object')return false;
let shouldSyncBack = false;
const mergeNumericCounter =(suffix,incomingValue)=>{
const key = `${name}_${suffix}`;
const localRaw = localStorage.getItem(key);
const localValue = normalizeTrophyCounter(localRaw);
const incoming = normalizeTrophyCounter(incomingValue);
const merged = Math.max(localValue,incoming);
if(merged > incoming)shouldSyncBack = true;
safeLocalStorageSet(key,String(merged),localRaw);
};
mergeNumericCounter('psn_chat_msgs_sent',counters.msgs);
mergeNumericCounter('psn_chat_imgs_sent',counters.imgs);
mergeNumericCounter('psn_chat_reactions_given',counters.reactions);
mergeNumericCounter('psn_trailers_watched',counters.trailers);
const dayKey = `${name}_psn_accessed_days`;
const localDaysRaw = localStorage.getItem(dayKey);
const localDays = parseAccessedTrophyDays(localDaysRaw);
const incomingDays = parseAccessedTrophyDays(counters.days);
const mergedDaySet = new Set(localDays);
for(const day of incomingDays)mergedDaySet.add(day);
const mergedDays = Array.from(mergedDaySet);
if(mergedDays.length > incomingDays.length)shouldSyncBack = true;
safeLocalStorageSet(dayKey,JSON.stringify(mergedDays),localDaysRaw);
if(typeof window.mergeIncomingDownloadTrophyStats === 'function'){
const incomingDownloadStats = normalizeDownloadTrophyStats(counters.downloadStats ||{});
const mergedDownloadStats = window.mergeIncomingDownloadTrophyStats(name,incomingDownloadStats);
if(mergedDownloadStats.count > incomingDownloadStats.count || mergedDownloadStats.bytes > incomingDownloadStats.bytes || mergedDownloadStats.regions.some(region => !incomingDownloadStats.regions.includes(region)))shouldSyncBack = true;
}
if(counters.lastChatRead){
const readKey = `${name}_psn_last_chat_read`;
const localReadRaw = localStorage.getItem(readKey);
const localRead = Math.max(0,Number(localReadRaw)|| 0);
const incomingRead = Math.max(0,Number(counters.lastChatRead)|| 0);
const mergedRead = Math.max(localRead,incomingRead);
if(mergedRead > incomingRead)shouldSyncBack = true;
safeLocalStorageSet(readKey,String(mergedRead),localReadRaw);
}
if(shouldSyncBack && name === String(localStorage.getItem('psn_username')|| '').trim())window.__pendingTrophyCounterSyncAfterHydration = true;
return true;
};
window.checkCumulativeTrophyProgress = function(trophyId,currentAmount){
if(typeof window.checkTrophyProgress !== 'function')return false;
const existing = Math.max(0,Number(window.userTrophies && window.userTrophies[trophyId]&& window.userTrophies[trophyId].progress)|| 0);
window.checkTrophyProgress(trophyId,Math.max(existing,Math.max(0,Number(currentAmount)|| 0)));
return true;
};
function getCurrentLibraryGamesForTrophies(){
return Array.isArray(window.lastScannedGames)
? window.lastScannedGames
:((typeof lastScannedGames !== 'undefined' && Array.isArray(lastScannedGames))? lastScannedGames:[]);
}
window.checkLocalLibraryTrophyProgress = function(){
if(window.__trophiesHydrated !== true || typeof window.checkTrophyProgress !== 'function')return false;
window.checkTrophyProgress('lib_50',getCurrentLibraryGamesForTrophies().length);
return true;
};
window.reconcileDeterministicTrophyProgress = function(){
if(window.__trophiesHydrated !== true || typeof window.checkTrophyProgress !== 'function')return false;
const myName = String(localStorage.getItem('psn_username')|| '').trim();
if(!myName || myName === 'null')return false;
const wishlistCount = Array.isArray(window.wishlist)? window.wishlist.length:0;
window.checkTrophyProgress('wishlist_1',wishlistCount);
window.checkTrophyProgress('wishlist_10',wishlistCount);
window.checkTrophyProgress('wishlist_50',wishlistCount);
const favoriteCount = Array.isArray(window.favoritesLibrary)? window.favoritesLibrary.length:0;
window.checkTrophyProgress('fav_1',favoriteCount);
window.checkTrophyProgress('fav_10',favoriteCount);
window.checkTrophyProgress('lib_50',getCurrentLibraryGamesForTrophies().length);
const friendCount = Array.isArray(window.friendsList)? window.friendsList.length:0;
window.checkTrophyProgress('friend_1',friendCount);
window.checkTrophyProgress('friend_10',friendCount);
window.checkTrophyProgress('friend_25',friendCount);
const needsTrophy = id => !window.userTrophies?.[id]?.unlocked;
if(needsTrophy('chat_first')|| needsTrophy('chat_active')){
const messageCount = normalizeTrophyCounter(localStorage.getItem(`${myName}_psn_chat_msgs_sent`));
window.checkCumulativeTrophyProgress('chat_first',messageCount);
window.checkCumulativeTrophyProgress('chat_active',messageCount);
}
if(needsTrophy('chat_media')){
const mediaCount = normalizeTrophyCounter(localStorage.getItem(`${myName}_psn_chat_imgs_sent`));
window.checkCumulativeTrophyProgress('chat_media',mediaCount);
}
if(needsTrophy('chat_reaction_first')|| needsTrophy('chat_reaction')){
const reactionCount = normalizeTrophyCounter(localStorage.getItem(`${myName}_psn_chat_reactions_given`));
window.checkCumulativeTrophyProgress('chat_reaction_first',reactionCount);
window.checkCumulativeTrophyProgress('chat_reaction',reactionCount);
}
if(needsTrophy('trailer_10')|| needsTrophy('trailer_50')){
const trailerCount = normalizeTrophyCounter(localStorage.getItem(`${myName}_psn_trailers_watched`));
window.checkCumulativeTrophyProgress('trailer_10',trailerCount);
window.checkCumulativeTrophyProgress('trailer_50',trailerCount);
}
if(needsTrophy('usage_1')|| needsTrophy('usage_7')|| needsTrophy('usage_14')){
const accessedDays = parseAccessedTrophyDays(localStorage.getItem(`${myName}_psn_accessed_days`));
window.checkCumulativeTrophyProgress('usage_1',accessedDays.length);
window.checkCumulativeTrophyProgress('usage_7',accessedDays.length);
window.checkCumulativeTrophyProgress('usage_14',accessedDays.length);
}
const gameLookup = createDownloadTrophyGameLookup();
const downloadStats = window.getDownloadTrophyStats({persist:true,gameLookup});
window.checkCumulativeTrophyProgress('download_1',downloadStats.count);
window.checkCumulativeTrophyProgress('download_10',downloadStats.count);
window.checkCumulativeTrophyProgress('download_50',downloadStats.count);
window.checkCumulativeTrophyProgress('download_50gb',downloadStats.bytes);
window.checkCumulativeTrophyProgress('download_500gb',downloadStats.bytes);
window.checkCumulativeTrophyProgress('globe_trotter',downloadStats.regions.length);
const history = Array.isArray(window.downloadHistory)? window.downloadHistory:[];
const needDlc = needsTrophy('dl_dlc_10'),needAvatar = needsTrophy('dl_avatar_10'),
needHomebrew = needsTrophy('dl_homebrew'),needTheme = needsTrophy('dl_theme');
const needCategories = needDlc || needAvatar || needHomebrew || needTheme;
const pendingConsoles = new Set();
for(const[type,id]of DOWNLOAD_TROPHY_CONSOLE_ACHIEVEMENTS)if(needsTrophy(id))pendingConsoles.add(type);
const foundConsoles = new Set();
let dlcs = 0,avatars = 0,homebrews = 0,themes = 0;
if(needCategories || pendingConsoles.size)for(const item of history){
if(!item)continue;
if(needCategories){
const category = String(item.category || '').toLowerCase();
if(needDlc && category === 'dlcs')dlcs++;
else if(needAvatar && category === 'avatars')avatars++;
else if(needHomebrew &&(category === 'homebrew_games' || category === 'ports'))homebrews++;
else if(needTheme && category === 'themes')themes++;
}
if(!pendingConsoles.size)continue;
let type = String(item.cTag || item.console || '').trim().toLowerCase();
if(!DOWNLOAD_TROPHY_CONSOLE_TYPES.has(type)&& typeof currentData !== 'undefined' && Array.isArray(currentData)){
const titleId = String(item.titleId || item.id || '').trim();
const game = gameLookup(titleId);
type = String(game && game.cTag || '').trim().toLowerCase();
}
if(type === 'psx')type = 'ps1';
if(pendingConsoles.delete(type))foundConsoles.add(type);
if(!needCategories && !pendingConsoles.size)break;
}
if(needDlc)window.checkCumulativeTrophyProgress('dl_dlc_10',dlcs);
if(needAvatar)window.checkCumulativeTrophyProgress('dl_avatar_10',avatars);
if(needHomebrew)window.checkCumulativeTrophyProgress('dl_homebrew',homebrews);
if(needTheme)window.checkCumulativeTrophyProgress('dl_theme',themes);
for(const[type,id]of DOWNLOAD_TROPHY_CONSOLE_ACHIEVEMENTS)if(foundConsoles.has(type))window.checkCumulativeTrophyProgress(id,1);
return true;
};
window.scheduleDeterministicTrophyReconciliation = function(delay = 0){
const expectedUser = String(localStorage.getItem('psn_username')|| '').trim();
if(!expectedUser || expectedUser === 'null')return false;
if(window.__deterministicTrophyReconcileTimer)clearTimeout(window.__deterministicTrophyReconcileTimer);
window.__deterministicTrophyReconcileTimer = setTimeout(()=>{
window.__deterministicTrophyReconcileTimer = null;
if(String(localStorage.getItem('psn_username')|| '').trim()!== expectedUser)return;
window.reconcileDeterministicTrophyProgress();
if(window.__pendingTrophyCounterSyncAfterHydration === true){
window.__pendingTrophyCounterSyncAfterHydration = false;
if(typeof window.queueTrophyCounterProfileSync === 'function')window.queueTrophyCounterProfileSync();
}
},Math.max(0,Number(delay)|| 0));
return true;
};
window.queueTrophyCounterProfileSync = function(){
if(window.__applyingRemoteProfileSync || window.__applyingRealtimeSettingsSync || window.__applyingSyncedProfileSettings)return false;
if(window.__trophyCounterProfileSyncTimer)clearTimeout(window.__trophyCounterProfileSyncTimer);
const expectedUser = String(localStorage.getItem('psn_username')|| '').trim();
if(!expectedUser || expectedUser === 'null')return false;
window.__trophyCounterProfileSyncTimer = setTimeout(()=>{
window.__trophyCounterProfileSyncTimer = null;
if(String(localStorage.getItem('psn_username')|| '').trim()!== expectedUser)return;
if(typeof window.broadcastProfileUpdate === 'function')window.broadcastProfileUpdate();
},320);
return true;
};
window.recordChatMessageTrophyProgress = function(options ={}){
const myName = String(localStorage.getItem('psn_username')|| '').trim();
if(!myName || myName === 'null')return 0;
const text = String(options.text || '');
const mediaCount = Math.max(0,Number(options.mediaCount)|| 0);
const messageCounterKey = `${myName}_psn_chat_msgs_sent`;
const mediaCounterKey = `${myName}_psn_chat_imgs_sent`;
const messagesSent = normalizeTrophyCounter(localStorage.getItem(messageCounterKey))+ 1;
safeLocalStorageSet(messageCounterKey,String(messagesSent));
if(typeof checkTrophyProgress === 'function'){
checkTrophyProgress('chat_first',messagesSent);
checkTrophyProgress('chat_active',messagesSent);
if(options.mention === true && text.includes('@'))checkTrophyProgress('chat_mention',1);
}
if(mediaCount > 0){
const imagesSent = normalizeTrophyCounter(localStorage.getItem(mediaCounterKey))+ mediaCount;
safeLocalStorageSet(mediaCounterKey,String(imagesSent));
if(typeof checkTrophyProgress === 'function')checkTrophyProgress('chat_media',imagesSent);
}
if(typeof window.queueTrophyCounterProfileSync === 'function')window.queueTrophyCounterProfileSync();
return messagesSent;
};
window.recordChatReactionGivenTrophyProgress = function(){
const myName = String(localStorage.getItem('psn_username')|| '').trim();
if(!myName)return 0;
const counterKey = `${myName}_psn_chat_reactions_given`;
const reactionsGiven = Math.max(0,parseInt(localStorage.getItem(counterKey)|| '0',10)|| 0)+ 1;
safeLocalStorageSet(counterKey,String(reactionsGiven));
if(typeof checkTrophyProgress === 'function'){
checkTrophyProgress('chat_reaction_first',reactionsGiven);
checkTrophyProgress('chat_reaction',reactionsGiven);
}
if(typeof window.queueTrophyCounterProfileSync === 'function')window.queueTrophyCounterProfileSync();
return reactionsGiven;
};
// Each item stands alone. A lower count on a different item must not reset the best result.
window.checkChatPopularTrophyFromMessage = function(message){
if(!message?.reactions?.length || !Array.isArray(message.reactions) || window.userTrophies?.chat_popular?.unlocked)return 0;
const owner=String(message.author||message.user||message.from||'').trim();
if(!owner || owner!==localStorage.getItem('psn_username'))return 0;
let total=0,ownIncluded=false;
for(const row of message.reactions){
if(!row)continue;
const users=Array.isArray(row.users)?new Set(row.users.map(String).filter(Boolean)):null;
const count=Math.max(users?.size||0,parseInt(row.count,10)||0);
const own=!!users?.has(owner);
if(own)ownIncluded=true;
total+=count-(own?1:0);
}
if(message.myReaction&&!ownIncluded)total=Math.max(0,total-1);
if(total>0)window.checkCumulativeTrophyProgress('chat_popular',total);
return total;
};
function checkPlatinum(){
if(window.userTrophies['platinum']?.unlocked)return;
const allIds = Object.keys(TROPHY_DATA).filter(id => id !== 'platinum' && !TROPHY_DATA[id].optional);
const allUnlocked = allIds.every(id => window.userTrophies[id]?.unlocked);
if(allUnlocked){
const now = new Date();
const datePart = formatPsnShortDate(now);
const timePart = now.getHours().toString().padStart(2,'0')+ ':' + now.getMinutes().toString().padStart(2,'0');
window.userTrophies['platinum']={
unlocked:true,
progress:1,
isNew:true,
unlockAt:now.getTime(),
unlockDate:`${datePart} - ${timePart}`
};
recordPsnRewardUnlock('platinum');
saveState('psn_trophy_dot_items',JSON.stringify(collectTrophyNotificationPendingItems()));
if(document.getElementById('view-trophies')?.style.display !== 'block'){
holdPsnTrophyDotVisual(TROPHY_COLORS['platinum']);
saveState('psn_trophy_dot','true');
}
if(typeof window.emitFriendTrophyActivity === 'function')window.emitFriendTrophyActivity('platinum',TROPHY_DATA['platinum']);
saveState('psn_last_trophy_color',TROPHY_COLORS['platinum']);
showTrophyPopup(TROPHY_DATA['platinum'],'platinum');
saveTrophies();
window.checkPublicFigureProgress();
}
}
window.checkDailyTrophies = function(){
const expectedUser = localStorage.getItem('psn_username');
if(!expectedUser || expectedUser === "null")return;
window.PSNAvatarFrames?.checkEquippedTrophy();
window.checkPublicFigureProgress();
const today = getLocalTrophyDayKey(new Date());
const accessedDays = parseAccessedTrophyDays(loadState('psn_accessed_days'));
let accessedDayAdded = false;
if(!accessedDays.includes(today)){
accessedDays.push(today);
saveState('psn_accessed_days',JSON.stringify(accessedDays));
accessedDayAdded = true;
}
if(accessedDayAdded && typeof window.queueTrophyCounterProfileSync === 'function')window.queueTrophyCounterProfileSync();
const daysCount = accessedDays.length;
const hour = new Date().getHours();
if(window.dailyTrophyDelay)clearTimeout(window.dailyTrophyDelay);
window.dailyTrophyDelay = setTimeout(()=>{
window.dailyTrophyDelay = null;
const currentUser = localStorage.getItem('psn_username');
if(currentUser !== expectedUser)return;
window.checkCumulativeTrophyProgress('usage_1',daysCount);
window.checkCumulativeTrophyProgress('usage_7',daysCount);
window.checkCumulativeTrophyProgress('usage_14',daysCount);
if(hour >= 0 && hour < 5)window.checkTrophyProgress('night_owl',1);
},1500);
};
function psnGetTrophyUnlockTime(state){
if(!state || !state.unlocked)return 0;
const exact = Number(state.unlockAt);
if(Number.isFinite(exact)&& exact >= 946684800000)return exact;
const raw = String(state.unlockDate || '').trim();
if(!raw)return 0;
const match = raw.match(/^([A-Za-z]{3})\s+(\d{1,2}),\s+(\d{4})\s+-\s+(\d{1,2}):(\d{2})$/);
if(match){
const months ={Jan:0,Feb:1,Mar:2,Apr:3,May:4,Jun:5,Jul:6,Aug:7,Sep:8,Oct:9,Nov:10,Dec:11};
const month = months[match[1]];
if(month !== undefined){
const time = new Date(Number(match[3]),month,Number(match[2]),Number(match[4]),Number(match[5]),0,0).getTime();
if(Number.isFinite(time))return time;
}
}
const fallback = Date.parse(raw);
return Number.isFinite(fallback)? fallback:0;
}
window.renderTrophiesView = function(isSilent = false,options ={}){
isSilent = isSilent || !!window.isRestoringHistory;
const grid = document.getElementById('trophy-grid-container');
if(!grid)return;
if(typeof psnIsViewVisible === 'function' && !psnIsViewVisible('view-trophies')){
if(typeof psnMarkTrophyViewsDirty === 'function')psnMarkTrophyViewsDirty();
return;
}
if(!window.userTrophies)window.userTrophies ={};
if(!window.globalTrophyStats)window.globalTrophyStats ={};
const allIds = psnGetTrophyIds();
const toolbar = document.getElementById('trophy-toolbar');
if(allIds.length)showPsnFilterToolbar(toolbar,'');
else if(toolbar)toolbar.style.display = 'none';
const filters = readPsnTrophyRenderFilters();
const currentFilter = filters.filter;
const currentSort = filters.sort;
const currentOrder = filters.order;
const sortMultiplier = currentOrder === 'asc' ? -1:1;
const renderSignature =(typeof psnTrophyRenderSignature === 'function')? psnTrophyRenderSignature(filters):'';
const trophyWasDirty = !!window.__trophyViewsDirty;
if(!options.force && grid.dataset.rendered === '1' && !trophyWasDirty && window.__lastTrophyRenderSignature === renderSignature){
if(!isSilent && options.replayEntry !== false && typeof setupRevealAnimations === 'function'){
setupRevealAnimations('trophy-grid-container',{selector:'.trophy-card'});
}
return;
}
window.__lastTrophyRenderSignature = renderSignature;
window.__trophyViewsDirty = false;
const selectedGrades = new Set(filters.grades);
const rewardRequirementSet = currentFilter === 'reward' ? psnGetRewardRequirementSet():null;
const filteredIds = allIds.filter(id =>{
const trophy = TROPHY_DATA[id];
if(!trophy || !selectedGrades.has(String(trophy.type || '').toLowerCase()))return false;
const state = window.userTrophies[id]||{unlocked:false,progress:0};
if(currentFilter === 'unlocked')return state.unlocked === true;
if(currentFilter === 'locked')return state.unlocked !== true && Math.max(0,Number(state.progress)|| 0)<= 0;
if(currentFilter === 'progress')return state.unlocked !== true && Math.max(0,Number(state.progress)|| 0)> 0;
if(currentFilter === 'reward')return rewardRequirementSet.has(id);
return true;
});
const trophyGroupOrder ={'Platinum':1,'System & Usage':2,'Level Progression':3,'Social & Chat':4,'Store & Wishlist':5,'Downloads & Content':6,'Local Library':7};
const trophySortMeta = [];
if(filteredIds.length > 1)for(let i = 0;i < filteredIds.length;i++){
const id = filteredIds[i];
const trophy = TROPHY_DATA[id]||{};
const state = window.userTrophies[id]||{unlocked:false,progress:0};
trophySortMeta.push({
id,state,
pct:currentSort === 'rarity' ? Number(window.globalTrophyStats[id]|| 0.1):0,
unlockTime:currentSort === 'date' && state.unlocked === true ? psnGetTrophyUnlockTime(state):0,
groupWeight:currentSort !== 'date' && currentSort !== 'rarity' && currentSort !== 'grade' ? trophyGroupOrder[trophy.group]|| 999:0,
gradeWeight:currentSort !== 'date' && currentSort !== 'rarity' ? TROPHY_WEIGHT[trophy.type]|| 999:0
});
}
if(trophySortMeta.length > 1)trophySortMeta.sort((aMeta,bMeta)=>{
let result = 0;
if(currentSort === 'date'){
const aUnlocked = aMeta.state.unlocked === true;
const bUnlocked = bMeta.state.unlocked === true;
if(aUnlocked !== bUnlocked)return aUnlocked ? -1:1;
if(!aUnlocked)return 0;
return currentOrder === 'asc'
? aMeta.unlockTime - bMeta.unlockTime
:bMeta.unlockTime - aMeta.unlockTime;
}
if(currentSort === 'rarity')result = aMeta.pct - bMeta.pct;
else if(currentSort === 'grade')result = aMeta.gradeWeight - bMeta.gradeWeight;
else result = aMeta.groupWeight !== bMeta.groupWeight ? aMeta.groupWeight - bMeta.groupWeight:aMeta.gradeWeight - bMeta.gradeWeight;
return result * sortMultiplier;
});
for(let i = 0;i < trophySortMeta.length;i++)filteredIds[i] = trophySortMeta[i].id;
const sortedIds = filteredIds;
const trophyVisibleSignature = getProgressiveGridSignature([
sortedIds.join('|'),
renderSignature,
psnGetRewardDefinitionSignature()
]);
if(!options.force && !trophyWasDirty && grid.dataset.rendered === '1' &&
grid.querySelectorAll(':scope > .trophy-card').length === sortedIds.length &&
grid.__trophyVisibleSignature === trophyVisibleSignature){
return;
}
const counts ={bronze:0,silver:0,gold:0,platinum:0};
let totalUnlocked = 0;
for(const id of allIds){
const state = window.userTrophies[id];
if(!state || !state.unlocked)continue;
const trophy = TROPHY_DATA[id];
if(trophy){
counts[trophy.type]=(counts[trophy.type]|| 0)+ 1;
totalUnlocked++;
}
}
const rewardByRequirement = psnGetRewardByRequirementMap();
const rgbColors ={bronze:'205, 127, 50',silver:'192, 192, 192',gold:'255, 204, 0',platinum:'0, 240, 255'};
let html = '';
sortedIds.forEach((id,index)=>{
const t = TROPHY_DATA[id];
const state = window.userTrophies[id]||{unlocked:false,progress:0,isNew:false};
const isLocked = !state.unlocked;
const lockClass = isLocked ? 'locked':'';
const newClass =(state.unlocked && state.isNew)? 'is-new':'';
const animClass = 'no-anim';
const animIndex = index % 15;
const progressPct = isLocked ? Math.min((state.progress / t.max)* 100,100):0;
const unlockDateText = isLocked ? '':window.formatPsnLocalEventDate(state.unlockAt,state.unlockDate || '');
const realPercent = Number(window.globalTrophyStats[id]|| 0.1);
const rarityMarkup = getTrophyRarityHtml(realPercent);
const typeText = t.type.charAt(0).toUpperCase()+ t.type.slice(1);
const tierIconMarkup = isLocked ? '<i class="fas fa-lock" style="color: rgba(255,255,255,0.2); font-size: 24px;"></i>':`<span class="ps-trophy-icon ps-trophy-${t.type}" aria-hidden="true"></span>`;
const tierMiniIconMarkup = isLocked ? '<i class="fas fa-lock" style="color: rgba(255,255,255,0.2); font-size: 10px;"></i>':`<span class="ps-trophy-icon ps-trophy-${t.type} trophy-tier-mini-icon" aria-hidden="true"></span>`;
const cardRgb = rgbColors[t.type]|| '255, 255, 255';
const associatedReward = rewardByRequirement.get(id)|| null;
html += `
				<div id="trophy-card-${id}" class="trophy-card ${lockClass} ${newClass} ${animClass}" data-trophy-id="${id}" data-psn-new-at="${psnGetTrophyUnlockTime(state)}" data-filter-motion-key="trophy:${id}"
					style="--tile-idx: ${animIndex}; --trophy-rgb: ${cardRgb}; display: flex; align-items: stretch; width: 100%; border-radius: 8px; cursor: default; overflow: hidden; padding: 0;"
					onmouseenter="if(typeof playUiHover === 'function') playUiHover(); this.classList.remove('anim-reveal'); this.classList.add('no-anim');">
					
					<div style="flex: 0 0 55%; display: flex; align-items: center; padding: 15px;">
						<div class="trophy-card-icon" style="min-width: 60px; height: 60px; background: rgba(0,0,0,0.4); border-radius: 4px; display: flex; align-items: center; justify-content: center; margin-right: 15px; border: 1px solid rgba(255,255,255,0.05);">
							${tierIconMarkup}
						</div>
						
						<div class="trophy-card-info" style="flex: 1; display: flex; flex-direction: column; justify-content: center; padding-right: 10px;">
							<h3 style="margin: 0; font-size: 15px; color: #fff; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; max-width: 100%;">${t.title}</h3>
							
							<div style="margin-top: 5px; color: #ccc; font-size: 11px; display: flex; align-items: center; gap: 6px; font-weight: bold;">
								${tierMiniIconMarkup} 
								${typeText}
							</div>
							
							<div class="trophy-rarity-meta" style="margin-top: 5px; color: #8b96a8; font-size: 11px; display: flex; align-items: center; font-weight: 500;">${rarityMarkup}</div>
						</div>
					</div>
					
					<div style="width: 1px; background: rgba(255, 255, 255, 0.1); margin: 15px 0;"></div>
					
					<div${t.optional ? ' class="trophy-optional-details"':''} style="flex: 1; display: flex; flex-direction: column; justify-content: center; padding: 15px; position: relative;">
						${!isLocked ? `<span style="position: absolute; top: 15px; right: 15px; font-size: 11px; color: #888; white-space: nowrap;"><i class="far fa-clock" style="margin-right: 3px;"></i>${unlockDateText}</span>`:''}

						<p style="margin: 0; color: #ccc; font-size: 12px; text-align: left; line-height: 1.4; padding-top: ${!isLocked ? '12px':'0'}; padding-right: 10px;">${id === 'site_supporter' ? t.desc.replace(/\bdonation\b/,`<a class="trophy-donation-link" href="#support-project-setting" onclick="openSupportDonationSetting(event)" onmouseenter="if(typeof playUiHover === 'function') playUiHover()">donation</a>`):t.desc}</p>
						
						${isLocked ? `
						<div class="trophy-progress-bar" style="margin-top: 12px; width: 100%; max-width: 250px; height: 4px; background: rgba(255,255,255,0.1); border-radius: 2px;">
							<div class="trophy-progress-fill" style="width: ${progressPct}%; height: 100%; background: ${TROPHY_COLORS[t.type]}; border-radius: 2px; opacity: 0.5;"></div>
						</div>
						`:''}

						${associatedReward ? `
						<div class="trophy-reward-link" style="margin-top: 10px; color: #ccc; font-size: 11px; font-weight: bold; text-transform: uppercase; letter-spacing: 0.5px; display: flex; align-items: center; gap: 5px; cursor: pointer; transition: 0.2s;" 
							onmouseenter="if(typeof playUiHover === 'function') playUiHover(); this.style.textShadow='0 0 8px var(--ps-blue)';" 
							onmouseleave="this.style.textShadow='none';" 
							onclick="playUiClick(); window.openPsnRewardFromNotification('${associatedReward.id}', 3000);">
							<i class="fas fa-gift" style="color: ${isLocked ? '#888':'var(--ps-blue)'};"></i>
							<span class="trophy-reward-label">REWARD:</span>
							<span class="trophy-reward-state" style="color: ${isLocked ? '#ff4444':'#4caf50'}; text-decoration: underline;">${isLocked ? 'LOCKED':'UNLOCKED'}</span>
						</div>
						`:''}
						${t.optional ? '<div class="guide-badge trophy-optional-badge" title="Not required to unlock the Platinum trophy">Optional</div>':''}
					</div>
				</div>
			`;
});
if(!html){
const noMatches = allIds.length > 0;
html = `<div class="psn-page-empty-state" style="width:100%; text-align:center; color:#888; padding:80px 30px; background:rgba(0,0,0,.2); border:1px dashed rgba(255,255,255,.06); border-radius:12px; box-sizing:border-box;">
				<i class="fas fa-trophy" style="font-size:42px; margin-bottom:16px; opacity:.22;"></i>
				<div style="font-size:17px; color:#fff; font-weight:500;">${noMatches ? 'No trophies match this filter.':'No trophies available.'}</div>
				<p style="font-size:12px; color:var(--text-muted); margin:7px 0 0;">${noMatches ? 'Choose another trophy filter to see more results.':'Trophies will appear here when they become available.'}</p>
			</div>`;
}
grid.innerHTML = html;
if(grid.firstElementChild?.classList.contains('psn-page-empty-state')&& typeof window.registerPsnPageEmptyStates === 'function')window.registerPsnPageEmptyStates(grid.firstElementChild);
grid.dataset.rendered = '1';
grid.__trophyVisibleSignature = trophyVisibleSignature;
if(!isSilent && options.replayEntry !== false && typeof setupRevealAnimations === 'function'){
setupRevealAnimations('trophy-grid-container',{selector:'.trophy-card'});
}
const totalTrophies = allIds.length;
const progressPct = totalTrophies ? Math.floor((totalUnlocked / totalTrophies)* 100):0;
const elProgressPct = document.getElementById('trophy-progress-pct');
const elProgressFill = document.getElementById('trophy-progress-fill');
const elEarned = document.getElementById('trophy-earned-count');
if(elProgressPct)elProgressPct.innerText = progressPct + '%';
if(elProgressFill)elProgressFill.style.width = progressPct + '%';
if(elEarned)elEarned.innerText = totalUnlocked + '/' + totalTrophies;
const elGold = document.getElementById('count-gold');
const elSilv = document.getElementById('count-silver');
const elBron = document.getElementById('count-bronze');
if(elGold)elGold.innerText = counts.gold;
if(elSilv)elSilv.innerText = counts.silver;
if(elBron)elBron.innerText = counts.bronze;
const mainIcon = document.querySelector('.summary-plat-icon .ps-trophy-icon');
if(mainIcon){
if(window.userTrophies['platinum']?.unlocked){
mainIcon.style.opacity = '1';
mainIcon.style.filter = 'drop-shadow(0 0 15px rgba(0, 188, 255, 0.82)) brightness(1.08)';
}else{
mainIcon.style.opacity = '0.78';
mainIcon.style.filter = 'grayscale(0.15) brightness(0.88)';
}
}
};
window.unlockAllTrophiesHacker = function(){
const now = new Date();
const datePart = formatPsnShortDate(now);
const timePart = now.getHours().toString().padStart(2,'0')+ ':' + now.getMinutes().toString().padStart(2,'0');
const dateTime = `${datePart} - ${timePart}`;
const newlyUnlockedRewardTrophies =[];
Object.keys(TROPHY_DATA).forEach(id =>{
const t = TROPHY_DATA[id];
if(t.serverOnly)return;
if(!window.userTrophies[id]){
window.userTrophies[id]={unlocked:false,progress:0};
}
if(!window.userTrophies[id].unlocked){
window.userTrophies[id].progress = t.max;
window.userTrophies[id].unlocked = true;
window.userTrophies[id].isNew = true;
window.userTrophies[id].unlockDate = dateTime;
window.userTrophies[id].unlockAt = now.getTime();
newlyUnlockedRewardTrophies.push(id);
}
});
// A successful platinum redemption points the notification at the platinum card even on repeat redemption.
if(window.userTrophies.platinum?.unlocked)window.userTrophies.platinum.isNew = true;
recordPsnRewardUnlock(newlyUnlockedRewardTrophies);
saveTrophies();
saveState('psn_trophy_dot_items',JSON.stringify(collectTrophyNotificationPendingItems()));
const trophyBulkViewVisible = typeof psnIsViewVisible === 'function'
? psnIsViewVisible('view-trophies')
:document.getElementById('view-trophies')?.style.display === 'block';
if(!trophyBulkViewVisible)holdPsnTrophyDotVisual(TROPHY_COLORS['platinum']);
showTrophyPopup(TROPHY_DATA['platinum'],'platinum');
saveState('psn_last_trophy_color',TROPHY_COLORS['platinum']);
const trophyViewVisible = typeof psnIsViewVisible === 'function'
? psnIsViewVisible('view-trophies')
:document.getElementById('view-trophies')?.style.display === 'block';
const dot = document.getElementById('trophy-dot');
if(trophyViewVisible){
if(dot)dot.style.display = 'none';
saveState('psn_trophy_dot','false');
}else{
if(dot){
dot.style.display = 'block';
dot.style.background = TROPHY_COLORS['platinum'];
}
saveState('psn_trophy_dot','true');
}
};
const PSN_REWARD_NOTICE_STATE_KEY = 'psn_reward_unlock_notices_v1';
let psnRewardNoticeOwner = '';
let psnRewardNoticeItems =[];
const PSN_REWARD_SYNC_QUEUE_KEY = 'psn_reward_notice_pending_sync_v1';
// Reimport the existing local reward history once to recover frame notices rejected by the previous server.
const PSN_REWARD_MIGRATED_KEY = 'psn_reward_notice_migrated_v2';
let psnRewardSyncOwner = '';
let psnRewardSyncQueue =[];
let psnRewardSyncBusy = false;
let psnRewardSyncReady = false;
let psnRewardSyncRefreshPending = false;
let psnRewardSyncRetryTimer = null;
let psnRewardSyncRequestToken = 0;
function getPsnRewardSyncOwner(){
return String(localStorage.getItem('psn_username')|| '').trim();
}
function ensurePsnRewardSyncOwner(){
const owner = getPsnRewardSyncOwner();
if(owner === psnRewardSyncOwner)return owner;
psnRewardSyncOwner = owner;
psnRewardSyncQueue =[];
psnRewardSyncBusy = false;
psnRewardSyncReady = false;
psnRewardSyncRefreshPending = false;
psnRewardSyncRequestToken++;
if(psnRewardSyncRetryTimer)clearTimeout(psnRewardSyncRetryTimer);
psnRewardSyncRetryTimer = null;
if(!owner || owner === 'null')return owner;
try{
const queue = JSON.parse(loadState(PSN_REWARD_SYNC_QUEUE_KEY)|| '[]');
if(Array.isArray(queue))psnRewardSyncQueue = queue.filter(item => item && typeof item.op === 'string').slice(0,150);
}catch(err){}
return owner;
}
function applyPsnRewardServerSnapshot(items,owner){
if(ensurePsnRewardSyncOwner()!== owner || !Array.isArray(items))return;
if(psnRewardSyncQueue.length)return;
const normalized = items.filter(item => item && item.type === 'reward' && /^reward:rew_(?:[0-9]{1,3}|banner_[0-9]{1,3}|theme_1|frame_(?:bronze|silver|neon|gold|cosmic|diamond|platinum|christmas|newyear|spring|halloween|easter|anniversary))$/.test(String(item.id || ''))).slice(0,100);
const current = getPsnRewardNotices();
if(JSON.stringify(current)=== JSON.stringify(normalized))return;
psnRewardNoticeItems = normalized;
savePsnRewardNotices();
if(psnIsViewVisible('view-rewards'))markPsnRewardNotices({seen:true,visited:true});
else if(typeof window.isNotificationCenterVisible === 'function' && window.isNotificationCenterVisible()&&
(typeof isUserNotificationSurfaceActuallyVisible !== 'function' || isUserNotificationSurfaceActuallyVisible())){
markPsnRewardNotices({seen:true});
}
}
function schedulePsnRewardSyncRetry(owner,retryAfterMs = 0){
if(psnRewardSyncRetryTimer || owner !== getPsnRewardSyncOwner())return;
psnRewardSyncRetryTimer = setTimeout(()=>{
psnRewardSyncRetryTimer = null;
if(owner === getPsnRewardSyncOwner())window.bootstrapPsnRewardNoticesRealtime();
},Math.max(9000,Math.min(15000,Math.max(0,Number(retryAfterMs)|| 0))+ 250)+ Math.floor(Math.random()* 250));
}
window.bootstrapPsnRewardNoticesRealtime = function(options ={}){
const owner = ensurePsnRewardSyncOwner();
if(!owner || owner === 'null' || !window.isProfileLoaded || typeof socketChat === 'undefined' || !socketChat || !socketChat.connected || socketChat.__psnGlobalAuthenticatedName !== owner)return false;
if(options.force === true){
psnRewardSyncReady = false;
if(psnRewardSyncBusy)psnRewardSyncRefreshPending = true;
}
if(psnRewardSyncBusy || psnRewardSyncRetryTimer !== null)return false;
const migrated = loadState(PSN_REWARD_MIGRATED_KEY)=== '1';
let operation = null;
let isQueued = false;
let isMigration = false;
if(!migrated){
operation ={op:'import',items:getPsnRewardNotices().slice(0,100)};
isMigration = true;
}else if(psnRewardSyncQueue.length){
operation = psnRewardSyncQueue[0];
isQueued = true;
}else if(!psnRewardSyncReady)operation ={op:'load'};
else return true;
psnRewardSyncBusy = true;
const activeSocket = socketChat;
const socketId = activeSocket.id;
const requestToken = ++psnRewardSyncRequestToken;
const complete =(error,response)=>{
if(requestToken !== psnRewardSyncRequestToken || owner !== getPsnRewardSyncOwner()|| activeSocket !== socketChat || activeSocket.id !== socketId || !activeSocket.connected || activeSocket.__psnGlobalAuthenticatedName !== owner)return;
psnRewardSyncBusy = false;
if(error || !response || response.ok !== true){
schedulePsnRewardSyncRetry(owner,response?.retryAfterMs);
return;
}
if(psnRewardSyncRetryTimer)clearTimeout(psnRewardSyncRetryTimer);
psnRewardSyncRetryTimer = null;
if(isMigration)saveState(PSN_REWARD_MIGRATED_KEY,'1');
if(isQueued){
psnRewardSyncQueue.shift();
saveState(PSN_REWARD_SYNC_QUEUE_KEY,JSON.stringify(psnRewardSyncQueue));
}
if(isMigration || isQueued){
psnRewardSyncReady = false;
window.bootstrapPsnRewardNoticesRealtime();
}else{
const needsRefresh = psnRewardSyncRefreshPending;
psnRewardSyncRefreshPending = false;
psnRewardSyncReady = !needsRefresh;
if(!needsRefresh)applyPsnRewardServerSnapshot(response.items,owner);
if(needsRefresh || psnRewardSyncQueue.length)window.bootstrapPsnRewardNoticesRealtime();
}
};
if(typeof activeSocket.timeout === 'function')activeSocket.timeout(operation.op === 'load' ? 25000:8500).emit('reward_notices_sync',operation,complete);
else activeSocket.emit('reward_notices_sync',operation,response => complete(null,response));
return true;
};
function queuePsnRewardServerChange(operation){
const owner = ensurePsnRewardSyncOwner();
if(!owner || owner === 'null' || !operation)return;
psnRewardSyncQueue.push(operation);
if(psnRewardSyncQueue.length > 150)psnRewardSyncQueue = psnRewardSyncQueue.slice(-150);
saveState(PSN_REWARD_SYNC_QUEUE_KEY,JSON.stringify(psnRewardSyncQueue));
psnRewardSyncReady = false;
window.bootstrapPsnRewardNoticesRealtime();
}
window.installPsnRewardSocketListeners = function(socket){
if(!socket || socket.__psnRewardNoticesBound)return;
socket.__psnRewardNoticesBound = true;
const resetRewardConnection =()=>{
clearTimeout(psnRewardSyncRetryTimer);
psnRewardSyncRetryTimer = null;
psnRewardSyncBusy = false;
psnRewardSyncRequestToken++;
psnRewardSyncReady = false;
psnRewardSyncRefreshPending = false;
};
socket.on('disconnect',resetRewardConnection);
socket.on('connect',resetRewardConnection);
socket.on('reward_notices_changed',()=>{
psnRewardSyncReady = false;
if(psnRewardSyncBusy)psnRewardSyncRefreshPending = true;
else window.bootstrapPsnRewardNoticesRealtime();
});
};
function getPsnRewardNotices(){
const owner = String(localStorage.getItem('psn_username')|| '').trim();
if(owner === psnRewardNoticeOwner)return psnRewardNoticeItems;
psnRewardNoticeOwner = owner;
psnRewardNoticeItems =[];
if(!owner || owner === 'null')return psnRewardNoticeItems;
try{
const stored = JSON.parse(loadState(PSN_REWARD_NOTICE_STATE_KEY)|| '[]');
if(Array.isArray(stored))psnRewardNoticeItems = stored.filter(item => item && item.type === 'reward' && /^reward:[a-zA-Z0-9_-]+$/.test(String(item.id || ''))).slice(0,100);
}catch(e){}
return psnRewardNoticeItems;
}
function savePsnRewardNotices(options ={}){
window.invalidateRealtimeFeedPagingPage?.(window.userNotificationItems);
if(!psnRewardNoticeOwner || psnRewardNoticeOwner === 'null')return;
psnRewardNoticeItems = psnRewardNoticeItems.slice(0,100);
saveState(PSN_REWARD_NOTICE_STATE_KEY,JSON.stringify(psnRewardNoticeItems));
if(typeof window.refreshNotificationCenterIndicators === 'function')window.refreshNotificationCenterIndicators();
else refreshPsnRewardNoticeDots();
if(options.render !== false && typeof window.isNotificationCenterVisible === 'function' && window.isNotificationCenterVisible()&& typeof window.renderNotificationCenter === 'function')window.renderNotificationCenter(true);
}
window.ingestPsnSeasonalRewardNotices=function(owner,items){
if(owner!==ensurePsnRewardSyncOwner()||!Array.isArray(items)||!window.isProfileLoaded)return false;
if(window.__psnPendingUndoAction||psnRewardSyncQueue.some(op=>op.op==='clear'||op.op==='dismiss'||op.op==='restore'))return false;
const current=getPsnRewardNotices(),known=new Set(current.map(item=>item.id));
const fresh=items.filter(item=>item?.type==='reward'&&item.user===owner&&
 /^reward:rew_frame_(?:christmas|newyear|spring|halloween|easter|anniversary)$/.test(item.id)&&
 item.id==='reward:'+item.data?.rewardId&&item.data.kind==='frame'&&!known.has(item.id));
if(fresh.length){
psnRewardNoticeItems=[...fresh,...current].sort((a,b)=>Number(b.createdAt)-Number(a.createdAt)).slice(0,100);
savePsnRewardNotices();
window.bootstrapPsnRewardNoticesRealtime({force:true});
}
return true;
};
function getPsnRewardNoticeCount(onlyUnread = false,onlyUnvisited = false){
return getPsnRewardNotices().reduce((count,item)=> count +((!onlyUnread || !item.seen)&&(!onlyUnvisited || !item.visited)? 1:0),0);
}
function getPsnRewardNoticeCounts(){
const counts ={total:0,unread:0,unvisited:0};
for(const item of getPsnRewardNotices()){
counts.total++;
if(!item.seen)counts.unread++;
if(!item.visited)counts.unvisited++;
}
return counts;
}
function refreshPsnRewardNoticeDots(unvisitedCount = null){
const dot = document.getElementById('rewards-dot');
if(!dot)return;
const hasUnvisited = unvisitedCount == null ? getPsnRewardNotices().some(item => !item.visited):unvisitedCount > 0;
const nextDisplay = hasUnvisited && !psnIsViewVisible('view-rewards')? 'block':'none';
if(dot.style.display !== nextDisplay)dot.style.display = nextDisplay;
}
window.refreshPsnRewardNoticeDots = refreshPsnRewardNoticeDots;
function markPsnRewardNotices(options ={}){
const rewardId = String(options.rewardId || '');
let changed = false;
const ids =[];
for(const item of getPsnRewardNotices()){
if(rewardId && String(item.data && item.data.rewardId || '')!== rewardId)continue;
if(options.seen && !item.seen){item.seen = true;changed = true;}
if(options.visited && !item.visited){item.visited = true;changed = true;}
if((options.seen && item.seen)||(options.visited && item.visited))ids.push(item.id);
}
if(changed){
savePsnRewardNotices();
queuePsnRewardServerChange({op:'mark',ids,seen:options.seen === true,visited:options.visited === true});
}
else refreshPsnRewardNoticeDots();
return changed;
}
window.markPsnRewardNotices = markPsnRewardNotices;
function recordPsnRewardUnlock(trophyId){
const owner = String(localStorage.getItem('psn_username')|| '').trim();
if(!owner || owner === 'null')return;
const ids = new Set(Array.isArray(trophyId)? trophyId:[trophyId]);
const matching =(window.REWARDS_DATA ||[]).filter(reward => reward && ids.has(reward.req));
if(!matching.length)return;
const stored = getPsnRewardNotices();
const knownIds = new Set(stored.map(item => item.id));
let changed = false;
const added =[];
let visiting,notificationsVisible;
for(const reward of matching){
const id = 'reward:' + String(reward.id || '').replace(/[^a-zA-Z0-9_-]/g,'');
if(id === 'reward:' || knownIds.has(id))continue;
knownIds.add(id);
if(visiting === undefined){
visiting = psnIsViewVisible('view-rewards');
notificationsVisible = typeof window.isNotificationCenterVisible === 'function' && window.isNotificationCenterVisible()&&
(typeof isUserNotificationSurfaceActuallyVisible !== 'function' || isUserNotificationSurfaceActuallyVisible());
}
const notice ={id,type:'reward',user:owner,createdAt:Date.now(),seen:visiting || notificationsVisible,visited:visiting,
data:{rewardId:String(reward.id),trophyId:String(reward.req),title:String(reward.title || 'Reward'),kind:String(reward.kind || 'avatar'),img:String(reward.img || '')}};
stored.unshift(notice);
added.push(notice);
changed = true;
}
if(changed){
savePsnRewardNotices();
queuePsnRewardServerChange({op:'unlock_batch',items:added});
}
}
function showLockedRewardToast(title,rewardId,modalId){
const reward =(window.REWARDS_DATA ||[]).find(item => item.id === rewardId);
if(!reward || typeof showToastNotification !== 'function')return;
const trophyTitle = TROPHY_DATA[reward.req]?.title || 'Required Trophy';
showToastNotification(title,`Earn the ${trophyTitle} trophy to unlock ${reward.title}.`,{
linkText:trophyTitle,
onLink:()=>{
closeSysModal(null,modalId,{silent:true});
if(modalId !== 'modal-sys-theme' && document.getElementById('modal-sys-profile')?.classList.contains('show'))closeSysModal(null,'modal-sys-profile',{silent:true});
window.openPsnRewardFromNotification(reward.id);
}
});
}
window.openPsnTrophyEvidence = function(trophyId,duration = 5000){
const reveal =()=>{
const epoch = window.getPsnNavigationEpoch();
let attempts = 0;
const focusCard =()=>{
if(!window.isPsnNavigationEpochCurrent(epoch)|| !psnIsViewVisible('view-trophies'))return;
const card = document.getElementById('trophy-card-' + String(trophyId || ''));
if(card?.getClientRects().length)window.focusPsnNotificationDestination(card,{duration,preserveExisting:!!window.userTrophies?.[trophyId]?.isNew});
else if(++attempts < 30)setTimeout(focusCard,100);
};
setTimeout(focusCard,380);
};
if(psnIsViewVisible('view-trophies'))reveal();
else window.switchView('view-trophies',false,false,reveal);
};
window.openPsnRewardFromNotification = function(rewardId,duration = 5000){
const id = String(rewardId || '').trim();
if(!id || !(window.REWARDS_DATA ||[]).some(reward => String(reward.id)=== id))return;
markPsnRewardNotices({seen:true,visited:true});
let attempts = 0;
const focusCard = function(){
if(!psnIsViewVisible('view-rewards'))return;
const card = document.getElementById('reward-card-' + id);
if(card && card.getClientRects().length){
if(typeof window.focusPsnNotificationDestination === 'function')window.focusPsnNotificationDestination(card,{duration});
else card.scrollIntoView({behavior:'smooth',block:'center'});
return;
}
if(++attempts < 180)requestAnimationFrame(focusCard);
};
if(psnIsViewVisible('view-rewards'))requestAnimationFrame(focusCard);
else if(typeof window.switchView === 'function')window.switchView('view-rewards',false,false,()=> requestAnimationFrame(focusCard));
};
window.REWARDS_DATA =[
{id:'rew_1',req:'connect_ps3',title:'Linked Avatar',kind:'avatar',img:'https://raw.githubusercontent.com/PS3-Pro/PSN-Content/main/resources/interface/modern/images/avatars/13.png'},
{id:'rew_2',req:'usage_7',title:'Loyal Avatar',kind:'avatar',img:'https://raw.githubusercontent.com/PS3-Pro/PSN-Content/main/resources/interface/modern/images/avatars/14.png'},
{id:'rew_3',req:'friend_10',title:'Friendly Avatar',kind:'avatar',img:'https://raw.githubusercontent.com/PS3-Pro/PSN-Content/main/resources/interface/modern/images/avatars/15.png'},
{id:'rew_4',req:'fav_10',title:'Curator Avatar',kind:'avatar',img:'https://raw.githubusercontent.com/PS3-Pro/PSN-Content/main/resources/interface/modern/images/avatars/16.png'},
{id:'rew_5',req:'chat_active',title:'Socialite Avatar',kind:'avatar',img:'https://raw.githubusercontent.com/PS3-Pro/PSN-Content/main/resources/interface/modern/images/avatars/17.png'},
{id:'rew_6',req:'usage_14',title:'Resident Avatar',kind:'avatar',img:'https://raw.githubusercontent.com/PS3-Pro/PSN-Content/main/resources/interface/modern/images/avatars/18.png'},
{id:'rew_7',req:'friend_25',title:'Networker Avatar',kind:'avatar',img:'https://raw.githubusercontent.com/PS3-Pro/PSN-Content/main/resources/interface/modern/images/avatars/19.png'},
{id:'rew_8',req:'wishlist_50',title:'Relic Hunter Avatar',kind:'avatar',img:'https://raw.githubusercontent.com/PS3-Pro/PSN-Content/main/resources/interface/modern/images/avatars/20.png'},
{id:'rew_9',req:'unlock_all',title:'Unlocked Avatar',kind:'avatar',img:'https://raw.githubusercontent.com/PS3-Pro/PSN-Content/main/resources/interface/modern/images/avatars/21.png'},
{id:'rew_10',req:'chat_popular',title:'Superstar Avatar',kind:'avatar',img:'https://raw.githubusercontent.com/PS3-Pro/PSN-Content/main/resources/interface/modern/images/avatars/22.png'},
{id:'rew_11',req:'download_50',title:'Downloader Avatar',kind:'avatar',img:'https://raw.githubusercontent.com/PS3-Pro/PSN-Content/main/resources/interface/modern/images/avatars/23.png'},
{id:'rew_12',req:'globe_trotter',title:'Explorer Avatar',kind:'avatar',img:'https://raw.githubusercontent.com/PS3-Pro/PSN-Content/main/resources/interface/modern/images/avatars/24.png'},
{id:'rew_13',req:'lib_50',title:'Collector Avatar',kind:'avatar',img:'https://raw.githubusercontent.com/PS3-Pro/PSN-Content/main/resources/interface/modern/images/avatars/25.png'},
{id:'rew_14',req:'download_500gb',title:'Heavyweight Avatar',kind:'avatar',img:'https://raw.githubusercontent.com/PS3-Pro/PSN-Content/main/resources/interface/modern/images/avatars/26.png'},
{id:'rew_15',req:'trailer_50',title:'Cinephile Avatar',kind:'avatar',img:'https://raw.githubusercontent.com/PS3-Pro/PSN-Content/main/resources/interface/modern/images/avatars/27.png'},
{id:'rew_16',req:'platinum',title:'Platinum Avatar',kind:'avatar',img:'https://raw.githubusercontent.com/PS3-Pro/PSN-Content/main/resources/interface/modern/images/avatars/28.png'},
{id:'rew_17',req:'public_figure',title:'Custom Avatar',kind:'custom_avatar'},
...window.PSNAvatarFrames.frames.filter(f=>f.req||f.seasonal).map(f=>({id:'rew_frame_'+f.id,req:f.req||'',title:f.name,kind:'frame',frameId:f.id,seasonal:!!f.seasonal})),
{id:'rew_banner_1',req:'night_owl',title:'Matrix Banner',kind:'banner',styleId:'matrix'},
{id:'rew_banner_2',req:'sync_db',title:'Lovely Hearts Banner',kind:'banner',styleId:'lovely'},
{id:'rew_banner_3',req:'wishlist_10',title:'Aqua Bubbles Banner',kind:'banner',styleId:'wave'},
{id:'rew_banner_4',req:'chat_media',title:'Holo Scan Banner',kind:'banner',styleId:'scan'},
{id:'rew_banner_5',req:'download_50gb',title:'Night Grid Banner',kind:'banner',styleId:'nightgrid'},
{id:'rew_banner_6',req:'avatar_premium',title:'Prism Glass Banner',kind:'banner',styleId:'glass'},
{id:'rew_banner_7',req:'dl_homebrew',title:'Cosmic Nebula Banner',kind:'banner',styleId:'nebula'},
{id:'rew_banner_8',req:'trailer_10',title:'Inferno Banner',kind:'banner',styleId:'spotlight'},
{id:'rew_theme_1',req:'site_supporter',title:'RGB Glass Theme',kind:'theme',themeColor:'rgb'}
];
if(typeof window.refreshTrophyRewardSidebarCounts === 'function')window.refreshTrophyRewardSidebarCounts();
function psnRewardCardStateSignature(reward){
const trophy = typeof TROPHY_DATA !== 'undefined' ? TROPHY_DATA[reward.req]:null;
const state = window.userTrophies && window.userTrophies[reward.req]||{};
return JSON.stringify([
(reward.seasonal ? window.PSNAvatarFrames.unlocked(reward.frameId):reward.kind === 'theme' ? isRgbThemeUnlocked():state.unlocked === true),reward.seasonal?window.PSNAvatarFrames.seasonalLabel(reward.frameId):'',Number(state.progress)|| 0,
trophy && trophy.max,trophy && trophy.title,trophy && trophy.type
]);
}
// Selection, feedback and actual profile state are independent of the cached reward cards.
const psnRewardApplyLabels = {avatar:'Apply',frame:'Apply Frame',banner:'Apply Banner',theme:'Apply Theme'};
const psnRewardApplyPending = new Map();
function psnRewardCurrentValue(kind){
const user = localStorage.getItem('psn_username') || '';
if(!user || user === 'null' || user === 'Guest')return '';
if(kind === 'frame')return window.PSNAvatarFrames.selected(user);
if(kind === 'banner')return readProfileCardStyleLocalValue(user,'default');
if(kind === 'theme')return normalizeSystemTheme(localStorage.getItem(user+'_psn_theme_color') || localStorage.getItem('psn_theme_color') || '#0070cc');
return localStorage.getItem(user+'_psn_avatar') || '';
}
function psnSetRewardApplyButton(button,state){
if(button.dataset.rewardApplyState === state)return;
button.dataset.rewardApplyState = state;
button.classList.toggle('applying',state === 'applying');
button.classList.toggle('applied',state === 'applied');
button.setAttribute('aria-disabled',String(state !== 'idle'));
button.setAttribute('aria-busy',String(state === 'applying'));
button.innerHTML = state === 'applying' ? '<i class="fas fa-spinner fa-spin" aria-hidden="true"></i> APPLYING...'
:state === 'applied' ? '<i class="fas fa-check-double" aria-hidden="true"></i> APPLIED!'
:'<i class="fas fa-check" aria-hidden="true"></i> ' + psnRewardApplyLabels[button.dataset.rewardApplyKind];
}
window.syncPsnRewardApplyButtons = function(kind = ''){
if(!psnIsViewVisible('view-rewards'))return;
const grid = document.getElementById('rewards-grid-container');
if(!grid)return;
const current = {};
for(const button of grid.querySelectorAll('[data-reward-apply-kind]')){
const type = button.dataset.rewardApplyKind;
if(kind && type !== kind)continue;
const pending = psnRewardApplyPending.get(type+':'+button.dataset.rewardApplyValue);
const active = pending && isPsnAccountSessionCurrent(pending.session);
psnSetRewardApplyButton(button,active ? pending.state : 'idle');
if(!Object.prototype.hasOwnProperty.call(current,type))current[type] = psnRewardCurrentValue(type);
const pressed = String(current[type] === button.dataset.rewardApplyValue);
if(button.getAttribute('aria-pressed')!==pressed)button.setAttribute('aria-pressed',pressed);
}
};
function psnApplyReward(button,kind,value,event,commit){
event?.stopPropagation();
const session = capturePsnAccountSession();
if(!isPsnAccountSessionCurrent(session))return;
const key = kind+':'+value;
const previous = psnRewardApplyPending.get(key);
if(previous && isPsnAccountSessionCurrent(previous.session))return;
if(previous)clearTimeout(previous.timer);
const pending = {session,state:'applying',timer:0};
psnRewardApplyPending.set(key,pending);
psnSetRewardApplyButton(button,'applying');
if(typeof playUiClick === 'function')playUiClick();
const reset = ()=>{
if(psnRewardApplyPending.get(key)!==pending)return;
psnRewardApplyPending.delete(key);
psnSetRewardApplyButton(button,'idle');
window.syncPsnRewardApplyButtons(kind);
};
const finish = success =>{
if(psnRewardApplyPending.get(key)!==pending)return;
if(!isPsnAccountSessionCurrent(session) || !success || psnRewardCurrentValue(kind)!==value){reset();return;}
pending.state='applied';
psnSetRewardApplyButton(button,'applied');
window.syncPsnRewardApplyButtons(kind);
pending.timer=setTimeout(reset,2000);
};
pending.timer=setTimeout(()=>{
if(psnRewardApplyPending.get(key)!==pending)return;
if(!isPsnAccountSessionCurrent(session)){reset();return;}
try{
const result = commit();
if(result && typeof result.then === 'function')result.then(value=>finish(value!==false),()=>finish(false));
else finish(result!==false);
}catch(error){finish(false);console.warn('[Rewards] Could not apply reward',error);}
},800);
}
let rewardsRevealPrepToken = 0;
function replayRewardsEntryAnimation(){
const rewardsView = document.getElementById('view-rewards');
const rewardsGrid = document.getElementById('rewards-grid-container');
if(window.isRestoringHistory){
if(rewardsView)rewardsView.classList.remove('rewards-reveal-prep');
if(rewardsGrid)rewardsGrid.querySelectorAll('.reward-card').forEach(card => resetRevealTargetToStatic(card,'anim-reveal'));
return;
}
const token = ++rewardsRevealPrepToken;
if(rewardsView)rewardsView.classList.add('rewards-reveal-prep');
if(typeof setupRevealAnimations === 'function'){
setupRevealAnimations('rewards-grid-container',{selector:'.reward-card'});
}
if(rewardsView){
requestAnimationFrame(()=>{
requestAnimationFrame(()=>{
if(token === rewardsRevealPrepToken)rewardsView.classList.remove('rewards-reveal-prep');
});
});
}
}
window.renderRewardsView = function(options ={}){
window.PSNAvatarFrames.syncSeasonal();
if(typeof psnIsViewVisible === 'function' && !psnIsViewVisible('view-rewards')){
window.__rewardsViewDirty = true;
return;
}
const grid = document.getElementById('rewards-grid-container');
if(!grid)return;
const renderSignature =(typeof psnRewardsRenderSignature === 'function')? psnRewardsRenderSignature():'';
if(!options.force && grid.dataset.rendered === '1' && !window.__rewardsViewDirty && window.__lastRewardsRenderSignature === renderSignature){
window.syncPsnRewardApplyButtons();
if(options.replayEntry === true)replayRewardsEntryAnimation();
return;
}
window.__lastRewardsRenderSignature = renderSignature;
window.__rewardsViewDirty = false;
grid.className = 'games-grid';
grid.style.display = '';
grid.style.gridTemplateColumns = '';
grid.style.gap = '';
let html = '';
const rewardBuckets =[[],[],[],[],[]];
for(const reward of window.REWARDS_DATA ||[]){
const kind = reward.kind || 'avatar';
rewardBuckets[kind === 'avatar'||kind==='custom_avatar' ? 0:kind === 'frame' ? (reward.seasonal?2:1):kind === 'banner' ? 3:4].push(reward);
}
const groupedRewards = rewardBuckets.flat();
const definitionSignature = psnGetRewardDefinitionSignature();
const previousCards = Array.from(grid.querySelectorAll(':scope > .reward-card'));
const previousStates = grid.__psnRewardCardStates;
const canReuseCards = !options.force && grid.dataset.rendered === '1' &&
grid.__psnRewardDefinitionSignature === definitionSignature && previousStates instanceof Map &&
previousCards.length === groupedRewards.length &&
groupedRewards.every((reward,index)=> previousCards[index].id === 'reward-card-' + reward.id);
const nextStates = new Map();
let currentRewardGroup = '';
groupedRewards.forEach((reward,index)=>{
const rewardId = String(reward.id);
const nextState = psnRewardCardStateSignature(reward);
nextStates.set(rewardId,nextState);
const rewardKindForGroup = reward.seasonal?'seasonal':reward.kind==='custom_avatar'?'avatar':reward.kind || 'avatar';
if(rewardKindForGroup !== currentRewardGroup){
currentRewardGroup = rewardKindForGroup;
if(!canReuseCards){
const groupMeta = currentRewardGroup === 'seasonal'?['fa-calendar-alt','Seasonal Frames','Sign in during the event to unlock permanently']:currentRewardGroup === 'theme' ?['fa-palette','System Theme Rewards','Exclusive system themes']:currentRewardGroup === 'banner' ?['fa-panorama','Profile Banner Rewards','Exclusive profile banners']:currentRewardGroup === 'frame'?['fa-circle-notch','Avatar Frame Rewards','Exclusive avatar frames']:['fa-user-circle','Avatar Rewards','Exclusive profile avatars'];
html += `<div class="reward-group-title"><i class="fas ${groupMeta[0]}"></i> ${groupMeta[1]} <span>${groupMeta[2]}</span></div>`;
}
}
if(canReuseCards && previousStates.get(rewardId)=== nextState)return;
const trophy = typeof TROPHY_DATA !== 'undefined' ? TROPHY_DATA[reward.req]:null;
const state =(window.userTrophies && window.userTrophies[reward.req])? window.userTrophies[reward.req]:{unlocked:false,progress:0};
const isUnlocked = reward.seasonal?window.PSNAvatarFrames.unlocked(reward.frameId):reward.kind === 'theme' ? isRgbThemeUnlocked():state.unlocked;
const lockClass = isUnlocked ? '':'locked';
const animClass = 'no-anim';
const rewardKind = reward.kind || 'avatar';
const isBannerReward = rewardKind === 'banner';
const isThemeReward = rewardKind === 'theme';
const isCustomAvatarReward=rewardKind==='custom_avatar';
const isFrameReward=rewardKind==='frame';
const progressPct = trophy ? Math.min((state.progress / trophy.max)* 100,100):0;
const trophyColor = trophy ?(TROPHY_COLORS[trophy.type]|| '#fff'):'#fff';
const navToTrophyScript = `event.stopPropagation(); playUiClick(); window.openPsnTrophyEvidence('${reward.req}', 3000);`;
const reqText = reward.seasonal?`<span class="reward-status-link" style="color:${isUnlocked?'#4caf50':'var(--text-muted)'}"><i class="fas fa-${isUnlocked?'unlock':'calendar-alt'}"></i> ${window.PSNAvatarFrames.seasonalLabel(reward.frameId)}</span>`:isUnlocked
? `<span class="reward-status-link" style="cursor: pointer; color: #4caf50; font-weight: bold; transition: 0.2s; display: flex; align-items: center; justify-content: center; gap: 4px;" onmouseenter="if(typeof playUiHover === 'function') playUiHover(); this.style.textShadow='0 0 8px #4caf50';" onmouseleave="this.style.textShadow='none';" onclick="${navToTrophyScript}"><i class="fas fa-unlock"></i> <span style="text-decoration: underline;">Unlocked</span></span>`
:`<span class="reward-status-link" style="cursor: pointer; color: var(--ps-blue); font-weight: bold; transition: 0.2s; display: flex; align-items: center; justify-content: center; gap: 4px; width: 100%; overflow: hidden;" onmouseenter="if(typeof playUiHover === 'function') playUiHover(); this.style.textShadow='0 0 8px var(--ps-blue)';" onmouseleave="this.style.textShadow='none';" onclick="${navToTrophyScript}" title="Requires: ${trophy ? trophy.title:'Unknown Trophy'}"><i class="fas fa-lock" style="color: #888; flex-shrink: 0;"></i><span style="flex-shrink: 0;">Requires:</span><span style="text-decoration: underline; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; display: inline-block; max-width: 100%;">${trophy ? trophy.title:'Unknown Trophy'}</span></span>`;
const progressBarHtml =(!isUnlocked && trophy)? `
				<div class="trophy-progress-bar" style="margin-bottom: 8px; width: 100%; max-width: 120px; margin-left: auto; margin-right: auto; height: 4px; background: rgba(255,255,255,0.1); border-radius: 2px; overflow: hidden;">
					<div class="trophy-progress-fill" style="width: ${progressPct}%; height: 100%; background: ${trophyColor}; border-radius: 2px; opacity: 0.8; transition: width 0.5s;"></div>
				</div>
			`:'';
const previewHtml = isThemeReward
? `<div class="reward-theme-preview" aria-hidden="true"><div class="reward-theme-preview-panel"><i class="fas fa-palette"></i></div></div>`
:isBannerReward
? `<div class="reward-banner-preview profile-card-style-preview style-${reward.styleId}">${getProfileCardStylePreviewMarkup(reward.styleId)}<i class="preview-fake-bars" aria-hidden="true"></i></div>`
 :isFrameReward
? window.PSNAvatarFrames.previewMarkup(reward.frameId)
 :isCustomAvatarReward
? `<div class="reward-custom-avatar-preview reward-avatar" aria-hidden="true"><i class="fas fa-user-circle"></i><span><i class="fas fa-cloud-upload-alt"></i></span></div>`
:`<img src="${reward.img}" class="reward-avatar">`;
const typePill = '';
let btnHtml = '';
if(isUnlocked){
btnHtml = isThemeReward
? `<button class="btn-mini reward-apply-btn" style="margin-top: 10px; width: 100%;" data-reward-apply-state="idle" aria-pressed="false" aria-busy="false" data-reward-apply-kind="theme" data-reward-apply-value="${reward.themeColor}" onclick="applyRewardSystemTheme(this, '${reward.themeColor}', event)"><i class="fas fa-check"></i> Apply Theme</button>`
:isBannerReward
? `<button class="btn-mini reward-apply-btn" style="margin-top: 10px; width: 100%;" data-reward-apply-state="idle" aria-pressed="false" aria-busy="false" data-reward-apply-kind="banner" data-reward-apply-value="${reward.styleId}" onclick="applyRewardProfileBanner(this, '${reward.styleId}', event)"><i class="fas fa-check"></i> Apply Banner</button>`
 :isFrameReward
? `<button class="btn-mini reward-apply-btn" style="margin-top: 10px; width: 100%;" data-reward-apply-state="idle" aria-pressed="false" aria-busy="false" data-reward-apply-kind="frame" data-reward-apply-value="${reward.frameId}" onclick="applyRewardAvatarFrame(this, '${reward.frameId}', event)"><i class="fas fa-check"></i> Apply Frame</button>`
:isCustomAvatarReward
? `<button class="btn-mini reward-apply-btn" style="margin-top: 10px; width: 100%;" onclick="event.stopPropagation(); openAvatarModal(); startCustomAvatarUpload();"><i class="fas fa-cloud-upload-alt"></i> Upload Avatar</button>`
:`<button class="btn-mini reward-apply-btn" style="margin-top: 10px; width: 100%;" data-reward-apply-state="idle" aria-pressed="false" aria-busy="false" data-reward-apply-kind="avatar" data-reward-apply-value="${reward.img}" onclick="applyRewardAvatar(this, '${reward.img}', event)"><i class="fas fa-check"></i> Apply</button>`;
}else{
btnHtml = `<button class="btn-mini btn-pkg reward-locked-btn" style="margin-top: 10px; width: 100%; opacity: 0.5; cursor: not-allowed;" onclick="event.stopPropagation(); if(typeof playUiError === 'function') playUiError();"><span class="reward-locked-content"><i class="fas fa-lock" aria-hidden="true"></i><span class="reward-locked-label">LOCKED</span></span></button>`;
}
html += `
				<div id="reward-card-${reward.id}" class="reward-card ${isThemeReward ? 'reward-card-theme':isBannerReward ? 'reward-card-banner':'reward-card-avatar'} ${lockClass} ${animClass}" style="--tile-idx: ${index % 50}; cursor: pointer;" onmouseenter="if(typeof playUiHover === 'function') playUiHover()" onclick="if(typeof playUiClick === 'function') playUiClick()">
					${previewHtml}
					${typePill}
					<div class="reward-title" style="white-space: nowrap; overflow: hidden; text-overflow: ellipsis; display: block;" title="${reward.title}">${reward.title}</div>
					<div class="reward-req" style="width: 100%; min-width: 0;">
						${progressBarHtml}
						${reqText}
					</div>
					${btnHtml}
				</div>
			`;
});
if(canReuseCards){
if(html){
const template = document.createElement('template');
template.innerHTML = html;
const changedCards = Array.from(template.content.children);
const existingById = new Map();
for(const card of previousCards)existingById.set(card.id,card);
for(const nextCard of changedCards){
const prior = existingById.get(nextCard.id);
if(!prior)continue;
const focused = prior.contains(document.activeElement)? document.activeElement:null;
const focusClass = focused && focused.closest('.reward-status-link')? '.reward-status-link':'.reward-apply-btn, .reward-locked-btn';
// Preserve the decoded artwork and its animation when only reward progress changes.
const oldFrame=prior.querySelector('.psn-frame-reward-preview');
const nextFrame=nextCard.querySelector('.psn-frame-reward-preview');
if(oldFrame&&nextFrame)nextFrame.replaceWith(oldFrame);
prior.replaceWith(nextCard);
if(focused){
const target = nextCard.querySelector(focusClass);
if(target && typeof target.focus === 'function')target.focus({preventScroll:true});
}
}
}
}else grid.innerHTML = html;
grid.__psnRewardCardStates = nextStates;
grid.__psnRewardDefinitionSignature = definitionSignature;
grid.dataset.rendered = '1';
window.syncPsnRewardApplyButtons();
syncRewardBannerRuntime(document.getElementById('view-rewards'));
if(options.replayEntry === true || !canReuseCards && !previousCards.length)replayRewardsEntryAnimation();
};
window.applyRewardAvatar = function(button,avatarUrl,event){
psnApplyReward(button,'avatar',avatarUrl,event,()=>{
if(typeof updateMyAvatar !== 'function')return false;
updateMyAvatar(avatarUrl);
if(psnRewardCurrentValue('avatar') === avatarUrl && typeof playUiSuccess === 'function')playUiSuccess();
return psnRewardCurrentValue('avatar') === avatarUrl;
});
};
window.applyRewardProfileBanner = function(button,styleId,event){
psnApplyReward(button,'banner',styleId,event,()=>{
if(typeof setProfileCardStyle !== 'function')return false;
setProfileCardStyle(styleId);
return psnRewardCurrentValue('banner') === styleId;
});
};
window.applyRewardAvatarFrame = function(button,id,event){
psnApplyReward(button,'frame',id,event,()=>window.PSNAvatarFrames.save(id));
};
window.applyRewardSystemTheme = function(button,color,event){
psnApplyReward(button,'theme',color,event,()=>window.commitRewardSystemTheme(color));
};
