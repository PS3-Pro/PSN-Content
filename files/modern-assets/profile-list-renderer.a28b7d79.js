window.__psnRenderFetchedListImpl = function(targetUser,listType,rawData){
const body = document.getElementById('list-modal-body');
const modal = document.getElementById('modal-sys-list');
const generation = modal?.dataset.profileListGeneration;
const isCurrent = ()=>!!modal&&modal.style.display!=='none'&&modal.dataset.profileListGeneration===generation&&modal.dataset.profileTarget===String(targetUser)&&modal.dataset.profileListType===String(listType);
const titleEl = document.getElementById('list-modal-title');
const myName = localStorage.getItem('psn_username')|| "Guest";
const isMe =(targetUser === myName);
const profileListRenderTokenState =(typeof window.getProfileListRenderToken === 'function')
? window.getProfileListRenderToken(targetUser,listType,rawData)
:{token:'',reliable:false};
const profileListMetadataRevision = Number(window.__contentMetadataOverridesRevision || 0);
const profileListRenderSignatureBase = profileListRenderTokenState.reliable
? profileListRenderTokenState.token
:((typeof window.getProfileSyncComparableSignature === 'function')? window.getProfileSyncComparableSignature(rawData ||[]):JSON.stringify(rawData ||[]));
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
if(isLiveProfileListRefresh && lastProfileListRender.signature === profileListRenderSignature)return;
window.__lastProfileListRender ={targetUser,listType,rawData,signature:profileListRenderSignature};
const listMeta = window.getPlayerListMeta(listType);
if(!window.pendingProfileListScroll && !isLiveProfileListRefresh){
body.scrollTop = 0;
}
const isTrophyView =(listType === 'trophies');
let dataArray =[];
if(isTrophyView){
const allTrophies = rawData ||{};
Object.keys(allTrophies).forEach(id =>{
if(allTrophies[id].unlocked || isMe){
const baseData =(typeof TROPHY_DATA !== 'undefined' && TROPHY_DATA[id])? TROPHY_DATA[id]:{};
dataArray.push({...baseData,...allTrophies[id],id:id});
}
});
const weight ={platinum:1,gold:2,silver:3,bronze:4};
dataArray.sort((a,b)=> weight[a.type]- weight[b.type]);
}else{
dataArray = Array.isArray(rawData)? rawData:[];
if(listType === 'downloads')dataArray = window.getPreparedProfileDownloadsForRender(targetUser,dataArray,isMe);
}
let titleCountPill = titleEl ? titleEl.querySelector('.profile-list-modal-count'):null;
if(!isLiveProfileListRefresh || !titleCountPill){
titleEl.innerHTML = window.getPlayerListTitleHtml(targetUser,listMeta,dataArray.length);
titleCountPill = titleEl.querySelector('.profile-list-modal-count');
}
if(titleCountPill && typeof window.setLiveCountText === 'function'){
window.setLiveCountText(titleCountPill,`${dataArray.length} ${dataArray.length === 1 ? 'item':'items'}`,dataArray.length,`profile-list:${targetUser}:${listType}`);
}
const sharedGrouping =(!isMe && !isTrophyView && typeof window.decorateRemoteProfileListWithSharedGroups === 'function')
? window.decorateRemoteProfileListWithSharedGroups(targetUser,listType,dataArray)
:null;
const profileCommonLibraryOwnKeys =(!isMe && listType === 'library' && sharedGrouping && sharedGrouping.sharedCount > 0 && typeof window.getProfileListOwnComparableKeySet === 'function')
? window.getProfileListOwnComparableKeySet('library')
:null;
if(profileCommonLibraryOwnKeys && profileCommonLibraryOwnKeys.size && typeof window.refreshViewerPlayTogetherTitles === 'function')window.refreshViewerPlayTogetherTitles(false);
const renderItems = sharedGrouping && Array.isArray(sharedGrouping.items)? sharedGrouping.items:dataArray;
const profileListBaseKeyCounts = new Map();
const profileListBaseKeys = renderItems.map((item,index)=>{
let key;
if(item && item.__profileListGroupDivider === true)key = `group:${item.tone || 'other'}`;
else if(isTrophyView)key = `trophy:${String(item && item.id || index)}`;
else key =(typeof window.getCachedComparableProfileListItemKey === 'function' ? window.getCachedComparableProfileListItemKey(item,listType):'')|| `row:${index}`;
profileListBaseKeyCounts.set(key,(profileListBaseKeyCounts.get(key)|| 0)+ 1);
return key;
});
const getProfileListDomKey = index =>{
const baseKey = profileListBaseKeys[index]|| `row:${index}`;
return(profileListBaseKeyCounts.get(baseKey)|| 0)> 1 ? `${baseKey}#${index}`:baseKey;
};
if(dataArray.length === 0){
if(window.__profileListRowHtmlCaches instanceof Map)window.__profileListRowHtmlCaches.delete(`${targetUser}|${listType}`);
const emptyHtml = `<div style="text-align:center; padding: 40px; color: var(--text-muted); font-size: 13px;">No items in this ${listMeta.title.toLowerCase()} yet.</div>`;
if(isLiveProfileListRefresh){
window.animateProfileListLiveUpdate(body,()=> window.swapProfileListLoaderToContent(body,emptyHtml,targetUser,listType));
}else window.swapProfileListLoaderToContent(body,emptyHtml,targetUser,listType);
return;
}
const activeView = getCurrentPsnViewElement()?.id || 'view-explore';
let bgView = activeView.replace('view-','');
if(bgView === 'chat'){
bgView = document.getElementById('subview-play-together')?.style.display === 'flex'
? 'playTogether'
:(document.getElementById('subview-activity')?.style.display === 'flex'
? 'activity'
:(document.getElementById('subview-friends')?.style.display === 'flex'
? 'friends'
:(document.getElementById('subview-messages')?.style.display === 'flex' ? 'messages':'chat')));
}else if(bgView === 'library'){
if(document.getElementById('subview-monitor')?.style.display === 'block'){
bgView = 'library_monitor';
}else if(document.getElementById('subview-files')?.style.display === 'block'){
bgView = 'library_files';
}else if(document.getElementById('subview-favs')?.style.display === 'block' || document.getElementById('subview-favs')?.style.display === 'flex'){
bgView = 'library_favs';
}else{
bgView = 'library_games';
}
}else if(bgView === 'online'){
const isRevived = document.getElementById('subview-online-revived')?.style.display === 'block';
bgView = isRevived ? 'online_revived':'online_featured';
}
const pModal = document.getElementById('modal-sys-profile');
const returnToOnline =(pModal && pModal.dataset.returnToOnline === "true")? "true":"false";
const profileListRowCacheOwner = `${targetUser}|${listType}`;
const profileListRowCache = window.getProfileListRowHtmlCache(profileListRowCacheOwner);
if(profileListRowCache.size){
const currentProfileListRowKeys = new Set();
for(let i = 0;i < renderItems.length;i++)currentProfileListRowKeys.add(getProfileListDomKey(i));
for(const cachedKey of Array.from(profileListRowCache.keys())){
if(!currentProfileListRowKeys.has(cachedKey))profileListRowCache.delete(cachedKey);
}
}
const profileListRowContextToken =[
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
const profileTrophyColors ={bronze:'#cd7f32',silver:'#c0c0c0',gold:'#ffcc00',platinum:'#00f0ff'};
const profileTrophyRgbColors ={bronze:'205, 127, 50',silver:'192, 192, 192',gold:'255, 204, 0',platinum:'0, 240, 255'};
const buildProfileListItemsHtml = function(items,startIndex = 0){
let html = '';
let profileCoverLookup;
items.forEach((item,itemIndex)=>{
const profileListIndex = startIndex + itemIndex;
const profileListDomKey = window.escapePlayerListText(getProfileListDomKey(profileListIndex));
const profileListQuickFingerprint = window.getProfileListItemQuickFingerprint(item,listType);
const profileListDomSignature = window.getProfileListDomSignature(item,profileListQuickFingerprint);
let profileListStableSignature = profileListDomSignature;
if(listType === 'downloads' && item && typeof item === 'object' && !Array.isArray(item)&& item.__profileListGroupDivider !== true){
profileListStableSignature = window.getProfileListDownloadStableSignature(item);
}
if(item && item.__profileListGroupDivider === true){
const dividerHtml = typeof window.getProfileListGroupDividerHtml === 'function' ? window.getProfileListGroupDividerHtml(item):'';
html += dividerHtml.replace('<div ',`<div data-profile-list-key="${profileListDomKey}" data-profile-list-signature="${profileListDomSignature}" `);
return;
}
const cachedProfileListRow = profileListRowCache.get(profileListDomKey);
if(cachedProfileListRow
&& cachedProfileListRow.signature === profileListDomSignature
&& cachedProfileListRow.stableSignature === profileListStableSignature
&& cachedProfileListRow.context === profileListRowContextToken){
html += cachedProfileListRow.html;
return;
}
const profileListRowHtmlStart = html.length;
if(isTrophyView){
const color = profileTrophyColors[item.type]|| '#fff';
const cardRgb = profileTrophyRgbColors[item.type]|| '255, 255, 255';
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
}else{
if(profileCoverLookup === undefined)profileCoverLookup = createDownloadCoverLookupContext(items);
if(['downloads','wishlist','library','favs','favorites'].includes(listType)&& typeof window.sanitizeDownloadCoverRecord === 'function')item = window.sanitizeDownloadCoverRecord(item,listType,false,profileCoverLookup);
const realId = item.titleId || item.id;
const itemTypeCategory =(typeof window.getProfileListItemCategory === 'function')? window.getProfileListItemCategory(item,listType):(item.category || 'games');
const rawItemName = item.cleanName || item.name || item.title || "Unknown Game";
const itemName = realId && typeof window.getEffectiveContentTitle === 'function'
?(window.getEffectiveContentTitle({...item,id:realId,titleId:realId},itemTypeCategory,rawItemName)|| rawItemName)
:rawItemName;
const itemPathUpper = String(item.path || '').toUpperCase();
const profileUsesBingCover =['downloads','wishlist','library','favs','favorites'].includes(listType);
const itemCoverData =(typeof window.getDownloadCoverData === 'function')? window.getDownloadCoverData(item,itemTypeCategory,listType,profileCoverLookup):{id:realId,titleId:realId,contentId:item.contentId,cleanName:itemName,cTag:item.cTag || item.console || 'ps3',category:itemTypeCategory};
let itemFinalCategory = itemCoverData.category || itemTypeCategory;
if(typeof window.isWebmanBackedProfileList === 'function' && window.isWebmanBackedProfileList(listType)&& typeof window.isLibraryBlockedContentCategory === 'function' && window.isLibraryBlockedContentCategory(itemFinalCategory))itemFinalCategory = itemTypeCategory || 'games';
const itemCoverId = realId || itemCoverData.titleId || itemCoverData.id || '';
const rawItemConsoleTag = itemCoverData.cTag || item.cTag || item.console ||(itemPathUpper.includes('/PS2ISO/')? 'ps2':(itemPathUpper.includes('/PSXISO/')? 'psx':(itemPathUpper.includes('/PSPISO/')? 'psp':'ps3')));
const itemConsoleTag =(typeof window.getSafeConsoleTagForItem === 'function')
? window.getSafeConsoleTagForItem(Object.assign({},item,itemCoverData,{category:itemFinalCategory,cTag:rawItemConsoleTag,console:rawItemConsoleTag}),itemFinalCategory)
:rawItemConsoleTag;
const itemCover =(typeof window.getProfileListSafeCover === 'function')
? window.getProfileListSafeCover({item,listType,itemCoverData,itemFinalCategory,itemCoverId,isMe})
:(profileUsesBingCover ?((typeof getItemCover === 'function' && itemCoverId && isNaN(itemCoverId))? getItemCover(itemCoverData,itemFinalCategory):(item.cover || FALLBACK_IMG)):((typeof getOptimizedCover === 'function' && itemCoverId && isNaN(itemCoverId))? getOptimizedCover(itemCoverId):FALLBACK_IMG));
const profileCoverKey =(['library','favs','favorites'].includes(listType)&& typeof window.getLibraryCardCoverKey === 'function')
? window.getLibraryCardCoverKey(Object.assign({},item,{titleId:itemCoverId,id:itemCoverId,cTag:itemConsoleTag}),{id:itemCoverId})
:((typeof window.getStoreCardCoverKey === 'function' && itemCoverId && isNaN(itemCoverId))? window.getStoreCardCoverKey(itemFinalCategory,itemCoverId,itemCoverData.contentId || item.contentId || ''):'');
const resolvedItemCover =(profileCoverKey && typeof window.getCachedCardCoverSrc === 'function'
? window.getCachedCardCoverSrc(profileCoverKey,itemFinalCategory,itemCover)
:'')|| itemCover;
const itemGithubCover =(typeof window.getGithubItemCover === 'function' && itemCoverId && isNaN(itemCoverId))? window.getGithubItemCover(itemCoverData,itemFinalCategory):FALLBACK_IMG;
const itemCoverName = window.escapePlayerListText(itemName || itemCoverData.cleanName || '');
const itemCoverConsole = window.escapePlayerListText(itemConsoleTag);
const itemCoverCategoryRaw = String(itemFinalCategory || itemTypeCategory || 'games');
const itemCoverCategory = itemCoverCategoryRaw.replace(/"/g,'&quot;');
const itemNoBingCover =(itemCoverCategoryRaw === 'avatars' || itemCoverCategoryRaw === 'themes')? 'true':'false';
const isSearchable = itemCoverId && isNaN(itemCoverId)&& itemCoverId.length >= 5;
let existsInStore = false;
let matchedStoreCategory = '';
let matchedStoreItem = null;
let searchId = itemCoverId ? itemCoverId.toUpperCase():"";
const normalizeProfileStoreName = typeof window.normalizePsnStoreLookupName === 'function'
? window.normalizePsnStoreLookupName
:value => String(value || '').trim().toLowerCase().replace(/[^a-z0-9]/g,'');
let storeAvailabilityKnown = true;
if(listType === 'downloads' || listType === 'wishlist'){
matchedStoreCategory = itemFinalCategory || itemTypeCategory || item.category || 'games';
if(typeof window.findSavedStoreItemExact === 'function'){
const exactStoreResult = window.findSavedStoreItemExact(Object.assign({},item,{id:realId || item.id || '',titleId:realId || item.titleId || ''}),matchedStoreCategory);
storeAvailabilityKnown = exactStoreResult.ready === true;
if(exactStoreResult.match){
existsInStore = true;
matchedStoreItem = exactStoreResult.match.item || null;
matchedStoreCategory = exactStoreResult.match.category || matchedStoreCategory;
}
}else{
storeAvailabilityKnown = false;
}
}
else if(window.psnStoreCache){
const isWebmanList =(typeof window.isWebmanBackedProfileList === 'function')? window.isWebmanBackedProfileList(listType):(listType === 'library');
const hasProfileExactLookup = isWebmanList && typeof window.findPsnStoreExactMatchInCategory === 'function';
const searchTitle = !hasProfileExactLookup || !isSearchable ? normalizeProfileStoreName(itemName):'';
const canSearchProfileItemByName = !!(searchTitle && searchTitle.length > 2);
if(isSearchable || canSearchProfileItemByName){
const searchableStoreCategories =(isWebmanList && typeof window.getLibraryStoreCategoryPriority === 'function')
? window.getLibraryStoreCategoryPriority()
:Object.keys(window.psnStoreCache);
const searchContentId = String(itemCoverData.contentId || item.contentId || item.contentID || '').trim().toUpperCase();
let profileStoreNameKeys;
const profileExactId = hasProfileExactLookup && searchId ? searchId.trim():'';
const profileExactIds = profileExactId ?[profileExactId]:[];
const profileExactContents = hasProfileExactLookup && searchContentId ?[searchContentId]:[];
for(let cat of searchableStoreCategories){
if(isWebmanList && typeof window.isLibraryBlockedContentCategory === 'function' && window.isLibraryBlockedContentCategory(cat))continue;
if(!Array.isArray(window.psnStoreCache[cat]))continue;
let foundStoreItem = null;
if(hasProfileExactLookup){
foundStoreItem = window.findPsnStoreExactMatchInCategory(cat,profileExactIds,profileExactContents,true);
if(!foundStoreItem && !searchId && !searchContentId && canSearchProfileItemByName && typeof window.findPsnStoreExactNameMatchInCategory === 'function'){
if(!profileStoreNameKeys)profileStoreNameKeys = window.getPsnStoreExactNameKeys([itemName]);
foundStoreItem = window.findPsnStoreExactNameMatchInCategory(cat,profileStoreNameKeys,true);
}
}else{
foundStoreItem = window.psnStoreCache[cat].find(g =>{
if(searchContentId && String(g.contentId || g.contentID || '').trim().toUpperCase()=== searchContentId)return true;
if(searchId &&(
String(g.id || '').trim().toUpperCase()=== searchId ||
String(g.titleId || '').trim().toUpperCase()=== searchId ||
String(g.titleID || '').trim().toUpperCase()=== searchId ||
String(g.titleid || '').trim().toUpperCase()=== searchId
))return true;
if(searchTitle.length > 3 && g.cleanName){
const gName = g.cleanName.toLowerCase().replace(/[^a-z0-9]/g,'');
if(gName.length > 3 &&(gName === searchTitle || searchTitle.includes(gName)))return true;
}
return false;
});
}
if(foundStoreItem){
existsInStore = true;
matchedStoreItem = foundStoreItem;
matchedStoreCategory =(isWebmanList && typeof window.resolveLibraryStoreMatchCategory === 'function')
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
(matchedStoreItem &&(matchedStoreItem.id || matchedStoreItem.titleId || matchedStoreItem.titleID || matchedStoreItem.titleid))|| ''
).trim();
const effectiveSearchId = String(itemCoverId || matchedStoreId || '').trim();
const itemSearchContentId = String(
(matchedStoreItem &&(matchedStoreItem.contentId || matchedStoreItem.contentID))|| itemCoverData.contentId || item.contentId || ''
).replace(/'/g,"\'");
const canOpenProfileStoreSearch = !!(effectiveSearchId && isNaN(effectiveSearchId)&& effectiveSearchId.length >= 5);
const profileWebmanMissingId =(typeof window.isWebmanBackedProfileList === 'function' ? window.isWebmanBackedProfileList(listType):listType === 'library')&& !isSearchable && storeAvailabilityKnown && !existsInStore;
const profileStoreUnavailable = !!(storeAvailabilityKnown && !existsInStore &&(isSearchable || profileWebmanMissingId));
if(existsInStore && canOpenProfileStoreSearch){
clickAction = `onclick="playUiClick(); searchGameFromProfileList('${effectiveSearchId}', '${targetUser}', '${listType}', '${bgView}', '${returnToOnline}', '${itemSearchCategory}', '${itemSearchContentId}')"`;
searchTagHtml = `<div class="profile-list-search-status">SEARCH</div>`;
}else if(profileStoreUnavailable){
searchTagHtml = searchId
? `<div class="profile-list-search-status profile-list-search-status--missing"><span class="profile-list-search-id">${searchId}</span><span class="profile-list-search-sep"> - </span><span class="profile-list-search-missing">NOT FOUND</span></div>`
:`<div class="profile-list-search-status profile-list-search-status--missing"><span class="profile-list-search-missing">NOT FOUND</span></div>`;
cursorStyle = 'style="cursor: default;"';
}
const profileDownloadCount = listType === 'downloads' ? getDownloadHistoryItemCount(item):1;
let dateDisp;
if(listType === 'library'){
const lastPlayed = window.formatPsnLocalEventDate(item.lastPlayedAt,item.lastPlayed || '');
dateDisp = lastPlayed ? `Last played: <span style="color:#fff;">${lastPlayed}</span>`:'Last played: Unknown';
}else if(listType === 'downloads'){
const dateText = window.getPsnDownloadDisplayDate(item);
dateDisp = `<i class="far fa-clock"></i>${profileDownloadCount > 1 ? `Last download: ${dateText}`:dateText}`;
}else{
dateDisp = `<i class="far fa-clock"></i> ${window.formatPsnLocalEventDate(item.addedAt,item.date || 'Recently')}`;
}
const profileRemoteStatusHtml = listType === 'downloads' && item.sentToPs3 === true
? `<span class="dl-download-count dl-remote-status" title="Sent to PS3™" aria-label="Sent to PS3™"><i class="fas fa-paper-plane"></i><span>PS3</span></span>`
:'';
const profileDownloadCountLabel = listType === 'downloads' && profileDownloadCount > 1 ? profileDownloadCount.toLocaleString('en-US'):'';
const profileDownloadCountHtml = listType === 'downloads' && profileDownloadCount > 1
? `<span class="dl-download-count" title="Downloaded ${profileDownloadCountLabel} times"><i class="fas fa-download"></i><span>${profileDownloadCountLabel}</span></span>`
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
if(body && typeof window.cleanupProfileListBatchPaging === 'function')window.cleanupProfileListBatchPaging(body);
const shouldBatchProfileList = dataArray.length > 120;
const profileListBatchSize = 60;
const savedProfileListScroll = window.pendingProfileListScroll != null ? Math.max(0,Number(window.pendingProfileListScroll)|| 0):null;
const existingRenderedCount = isLiveProfileListRefresh && body
? body.querySelectorAll(':scope > [data-profile-list-key]').length
:0;
let renderedProfileListCount = shouldBatchProfileList
? Math.min(renderItems.length,Math.max(profileListBatchSize,existingRenderedCount))
:renderItems.length;
let html = buildProfileListItemsHtml(renderItems.slice(0,renderedProfileListCount),0);
const finalizeProfileListContent = function(){
if(profileCommonLibraryOwnKeys && typeof window.syncProfileCommonPlayTogetherButtons === 'function')window.syncProfileCommonPlayTogetherButtons(body);
let profileListBatchSentinel = null;
const appendNextProfileListBatch = function(){
if(!shouldBatchProfileList || renderedProfileListCount >= renderItems.length)return false;
const nextCount = Math.min(renderItems.length,renderedProfileListCount + profileListBatchSize);
const nextHtml = buildProfileListItemsHtml(renderItems.slice(renderedProfileListCount,nextCount),renderedProfileListCount);
const batchTemplate = document.createElement('template');
batchTemplate.innerHTML = nextHtml;
if(profileCommonLibraryOwnKeys && typeof window.syncProfileCommonPlayTogetherButtons === 'function')window.syncProfileCommonPlayTogetherButtons(batchTemplate.content);
const activeSentinel = profileListBatchSentinel && profileListBatchSentinel.isConnected ? profileListBatchSentinel:null;
if(activeSentinel)activeSentinel.parentNode.insertBefore(batchTemplate.content,activeSentinel);
else body.appendChild(batchTemplate.content);
renderedProfileListCount = nextCount;
return renderedProfileListCount < renderItems.length;
};
if(shouldBatchProfileList){
const ensureScrollTargetRendered = function(targetScroll){
const neededHeight = Math.max(0,Number(targetScroll)|| 0)+ body.clientHeight + 160;
while(renderedProfileListCount < renderItems.length && body.scrollHeight < neededHeight){
appendNextProfileListBatch();
}
};
if(savedProfileListScroll != null)ensureScrollTargetRendered(savedProfileListScroll);
const preloadDistance = Math.max(700,Math.round((body.clientHeight || 0)* 1.5));
const finishProfileListPaging = function(){
if(body.__profileListBatchObserver){
try{body.__profileListBatchObserver.disconnect();}catch(err){}
body.__profileListBatchObserver = null;
}
if(body.__profileListBatchScrollHandler){
try{body.removeEventListener('scroll',body.__profileListBatchScrollHandler);}catch(err){}
body.__profileListBatchScrollHandler = null;
}
if(profileListBatchSentinel && profileListBatchSentinel.isConnected)profileListBatchSentinel.remove();
body.__profileListBatchSentinel = null;
body.__profileListBatchKick = null;
};
profileListBatchSentinel = document.createElement('div');
profileListBatchSentinel.className = 'profile-list-batch-sentinel';
profileListBatchSentinel.setAttribute('aria-hidden','true');
profileListBatchSentinel.style.cssText = 'height:1px;width:100%;pointer-events:none;opacity:0;flex:0 0 1px;';
body.appendChild(profileListBatchSentinel);
body.__profileListBatchSentinel = profileListBatchSentinel;
const runProfileListBatchCheck = function(){
if(!isCurrent()||body.__profileListBatchSentinel!==profileListBatchSentinel)return;
body.__profileListBatchFrame = 0;
if(!body.isConnected || !profileListBatchSentinel || !profileListBatchSentinel.isConnected || renderedProfileListCount >= renderItems.length){
finishProfileListPaging();
return;
}
const bodyRect = body.getBoundingClientRect();
const sentinelRect = profileListBatchSentinel.getBoundingClientRect();
const nearViewport = sentinelRect.top <= bodyRect.bottom + preloadDistance && sentinelRect.bottom >= bodyRect.top - preloadDistance;
if(!nearViewport)return;
const hasMore = appendNextProfileListBatch();
if(!hasMore){
finishProfileListPaging();
return;
}
body.__profileListBatchFrame = requestAnimationFrame(runProfileListBatchCheck);
};
const kickProfileListBatchPaging = function(){
if(!isCurrent()||body.__profileListBatchSentinel!==profileListBatchSentinel||body.__profileListBatchFrame)return;
body.__profileListBatchFrame = requestAnimationFrame(runProfileListBatchCheck);
};
body.__profileListBatchKick = kickProfileListBatchPaging;
if(typeof IntersectionObserver === 'function'){
const observer = new IntersectionObserver(entries =>{
if(entries.some(entry => entry.isIntersecting))kickProfileListBatchPaging();
},{root:body,rootMargin:`${preloadDistance}px 0px ${preloadDistance}px 0px`,threshold:0});
body.__profileListBatchObserver = observer;
observer.observe(profileListBatchSentinel);
}else{
const handleProfileListBatchScroll = function(){kickProfileListBatchPaging();};
body.__profileListBatchScrollHandler = handleProfileListBatchScroll;
body.addEventListener('scroll',handleProfileListBatchScroll,{passive:true});
}
requestAnimationFrame(kickProfileListBatchPaging);
}
if(window.pendingProfileListScroll != null){
const savedScroll = window.pendingProfileListScroll;
window.pendingProfileListScroll = null;
const previousBehavior = body.style.scrollBehavior;
body.style.scrollBehavior = 'auto';
body.scrollTop = savedScroll || 0;
requestAnimationFrame(()=>{
body.scrollTop = savedScroll || 0;
body.style.scrollBehavior = previousBehavior || 'smooth';
});
}
};
if(isLiveProfileListRefresh && typeof window.reconcileProfileListHtml === 'function'){
const reconciled = window.animateProfileListLiveUpdate(body,()=>{
if(!window.reconcileProfileListHtml(body,html,{targetUser,listType}))return false;
finalizeProfileListContent();
return true;
});
if(reconciled)return;
}
window.swapProfileListLoaderToContent(body,html,targetUser,listType,finalizeProfileListContent);
};
