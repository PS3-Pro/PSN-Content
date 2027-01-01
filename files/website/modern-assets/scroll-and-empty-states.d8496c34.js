
(function(){
let psnPageEmptyFrame = 0;
function getPsnLayoutViewportTop(element,offsets,scrolls){
let top = 0;
let node = element;
while(node && node.nodeType === 1){
let metrics=offsets.get(node);
if(!metrics){metrics={top:Number(node.offsetTop||0),parent:node.offsetParent};offsets.set(node,metrics);}
top += metrics.top;
node = metrics.parent;
}
let ancestor = element ? element.parentElement:null;
while(ancestor && ancestor !== document.body && ancestor !== document.documentElement){
let scroll=scrolls.get(ancestor);
if(scroll===undefined){scroll=Number(ancestor.scrollTop||0);scrolls.set(ancestor,scroll);}
top -= scroll;
ancestor = ancestor.parentElement;
}
return top - Number(window.scrollY || window.pageYOffset || 0);
}
function getPsnPageEmptyBottomBreathing(state,scope,stateStyle,paddingCache){
let breathing = Math.max(0,parseFloat(stateStyle.marginBottom)|| 0);
let ancestor = state.parentElement;
const scrollArea = state.closest?.('#scroll-area')|| null;
const stopAt = scrollArea || scope;
while(ancestor){
let padding=paddingCache.get(ancestor);
if(padding===undefined){padding=Math.max(0,parseFloat(getComputedStyle(ancestor).paddingBottom)||0);paddingCache.set(ancestor,padding);}
breathing += padding;
if(ancestor === stopAt)break;
ancestor = ancestor.parentElement;
}
return breathing;
}
const psnPageEmptyStateRegistry = new Set(document.querySelectorAll('.psn-page-empty-state'));
const psnPageEmptyHostRegistry = new Set(document.querySelectorAll('.psn-page-empty-host'));
function getPsnPageEmptyStateViewScope(state,activeView){
if(window.psnHasHiddenLayoutAncestor(state))return false;
const view = state.closest?.('.view-section');
if(view){
const display = view.style.display;
if(display==='none' ||(!display && view!==activeView))return false;
}
const subview = state.closest?.('[id^="subview-"]');
if(subview && subview.style.display === 'none')return false;
return view||subview||state.parentElement||state;
}
function refreshPsnPageEmptyStates(){
psnPageEmptyFrame = 0;
if(document.hidden || window.psnEntryVisualBusy()|| !document.body?.classList.contains('psn-home-interactive'))return;
const started=performance.now();
const activeView=typeof getCurrentPsnViewElement==='function'?getCurrentPsnViewElement():null;
const desiredHosts = new Set();
const heightChanges =[];
const viewportHeight = window.innerHeight;
const paddingCache=new WeakMap();
const offsetCache=new WeakMap(),scrollCache=new WeakMap();
for(const state of psnPageEmptyStateRegistry){
if(!state.isConnected){psnPageEmptyStateRegistry.delete(state);continue;}
const scope=getPsnPageEmptyStateViewScope(state,activeView);
if(!scope)continue;
const style = getComputedStyle(state);
if(style.display === 'none' || style.visibility === 'hidden')continue;
const rect = state.getBoundingClientRect();
if(!rect.width || rect.top >= viewportHeight || rect.bottom <= 0)continue;
const parent = state.parentElement;
const bottomBreathing = getPsnPageEmptyBottomBreathing(state,scope,style,paddingCache);
const layoutTop = getPsnLayoutViewportTop(state,offsetCache,scrollCache);
const available = Math.max(220,Math.floor(viewportHeight - layoutTop - bottomBreathing));
const nextValue = available + 'px';
if(state.style.getPropertyValue('--psn-page-empty-height')!== nextValue){
heightChanges.push([state,nextValue]);
}
if(parent)desiredHosts.add(parent);
}
for(const[state,nextValue]of heightChanges)state.style.setProperty('--psn-page-empty-height',nextValue);
desiredHosts.forEach(host => psnPageEmptyHostRegistry.add(host));
for(const host of psnPageEmptyHostRegistry){
if(!host.isConnected){psnPageEmptyHostRegistry.delete(host);continue;}
const shouldHave = desiredHosts.has(host);
if(host.classList.contains('psn-page-empty-host')!== shouldHave)host.classList.toggle('psn-page-empty-host',shouldHave);
if(!shouldHave && !host.classList.contains('psn-page-empty-host'))psnPageEmptyHostRegistry.delete(host);
}
const name='Page empty states: '+(activeView?.id||'none')+' ('+desiredHosts.size+' visible)';
window.psnTraceEntryBootWork?.(name,started,performance.now());
window.psnReportSlowLayoutTask(name,started);
}
// A list can be populated inside a frame callback. Batch its first fit
// at the end of the DOM update, before the browser paints the 220px fallback.
let emptyFitPending=false;
function requestEmptyFit(){
if(emptyFitPending)return;
emptyFitPending=true;
queueMicrotask(()=>{
emptyFitPending=false;
if(psnPageEmptyFrame)cancelAnimationFrame(psnPageEmptyFrame);
refreshPsnPageEmptyStates();
});
}
window.refreshPsnPageEmptyStates = function(){
if(emptyFitPending)return;
if(document.hidden || psnPageEmptyFrame || window.psnEntryVisualBusy()|| !document.body?.classList.contains('psn-home-interactive'))return;
psnPageEmptyFrame = requestAnimationFrame(refreshPsnPageEmptyStates);
};
window.addEventListener('psn-main-interactivity-change',window.refreshPsnPageEmptyStates);
window.addEventListener('psn-entry-visual-settled',window.refreshPsnPageEmptyStates);
window.registerPsnResizeFrameTask(window.refreshPsnPageEmptyStates,'Page empty states');
window.addEventListener('orientationchange',window.refreshPsnPageEmptyStates,{passive:true});
document.addEventListener('DOMContentLoaded',window.refreshPsnPageEmptyStates,{once:true});
if(typeof MutationObserver === 'function'){
const dynamicEmptyStates = new WeakSet();
const emptyStateVisualSnapshot = new WeakMap();
const dynamicHostObservers = new Map();
const getEmptyStateVisualSignature = state => `${String(state?.style?.display || '')}|${String(state?.className || '')}|${state?.hidden ? '1':'0'}`;
const emptyStateStyleObserver = new MutationObserver(mutations =>{
let needsRefresh = false;
let lastState = null;
for(const mutation of mutations){
const state = mutation.target;
if(state === lastState)continue;
lastState = state;
const nextSignature = getEmptyStateVisualSignature(state);
if(emptyStateVisualSnapshot.get(state)=== nextSignature)continue;
emptyStateVisualSnapshot.set(state,nextSignature);
if(!state.hidden&&state.style.display!=='none')requestEmptyFit();
else needsRefresh = true;
}
if(needsRefresh)window.refreshPsnPageEmptyStates();
});
function disconnectDynamicHostObserver(host){
const observer = dynamicHostObservers.get(host);
if(!observer)return;
try{observer.disconnect();}catch(e){}
dynamicHostObservers.delete(host);
}
function ensureDynamicHostObserver(host){
if(!host || document.hidden || dynamicHostObservers.has(host))return;
const observer = new MutationObserver(()=>{
let hasDynamicEmpty = false;
for(const state of psnPageEmptyStateRegistry){
if(!state.isConnected){
psnPageEmptyStateRegistry.delete(state);
continue;
}
if(dynamicEmptyStates.has(state)&& state.parentElement === host){
hasDynamicEmpty = true;
break;
}
}
if(!hasDynamicEmpty){
if(psnPageEmptyHostRegistry.delete(host))host.classList.remove('psn-page-empty-host');
disconnectDynamicHostObserver(host);
syncEmptyStateObserverActivity();
}
window.refreshPsnPageEmptyStates();
});
observer.observe(host,{childList:true});
dynamicHostObservers.set(host,observer);
}
const observeEmptyState =(state,dynamic = false)=>{
if(!state || state.nodeType !== 1 || !state.classList?.contains('psn-page-empty-state'))return false;
psnPageEmptyStateRegistry.add(state);
if(dynamic)dynamicEmptyStates.add(state);
emptyStateVisualSnapshot.set(state,getEmptyStateVisualSignature(state));
if(!document.hidden){
try{emptyStateStyleObserver.observe(state,{attributes:true,attributeFilter:['style','class','hidden']});}catch(e){}
if(dynamic)ensureDynamicHostObserver(state.parentElement);
}
return true;
};
const registerEmptyStatesIn =(root,dynamic = true)=>{
if(!root)return false;
let found = false;
if(root.nodeType === 1 && root.classList?.contains('psn-page-empty-state')){
found = observeEmptyState(root,dynamic)|| found;
}
if(root.nodeType !== 1 || root.firstElementChild){
root.querySelectorAll?.('.psn-page-empty-state').forEach(state =>{
found = observeEmptyState(state,dynamic)|| found;
});
}
return found;
};
window.registerPsnPageEmptyStates = function(root){
const found = registerEmptyStatesIn(root,true);
if(found)requestEmptyFit();
return found;
};
psnPageEmptyStateRegistry.forEach(state => observeEmptyState(state,false));
function syncEmptyStateObserverActivity(){
try{emptyStateStyleObserver.disconnect();}catch(e){}
dynamicHostObservers.forEach(observer =>{try{observer.disconnect();}catch(e){}});
dynamicHostObservers.clear();
if(document.hidden)return;
document.querySelectorAll('.psn-page-empty-state').forEach(state =>{
if(psnPageEmptyStateRegistry.has(state))return;
psnPageEmptyStateRegistry.add(state);
});
for(const state of psnPageEmptyStateRegistry){
if(!state?.isConnected){
psnPageEmptyStateRegistry.delete(state);
continue;
}
emptyStateVisualSnapshot.set(state,getEmptyStateVisualSignature(state));
try{emptyStateStyleObserver.observe(state,{attributes:true,attributeFilter:['style','class','hidden']});}catch(e){}
if(dynamicEmptyStates.has(state))ensureDynamicHostObserver(state.parentElement);
}
}
document.addEventListener('visibilitychange',()=>{
syncEmptyStateObserverActivity();
syncEmptyStateFrameVisibility();
},{passive:true});
}else document.addEventListener('visibilitychange',syncEmptyStateFrameVisibility,{passive:true});
function syncEmptyStateFrameVisibility(){
if(document.hidden){
if(psnPageEmptyFrame)cancelAnimationFrame(psnPageEmptyFrame);
psnPageEmptyFrame = 0;
}else window.refreshPsnPageEmptyStates();
}
})();
(function initPsnScrollEdgePolish(){
const edgeSelector =[
'.main-content',
'.sidebar',
'.psn-scroll-content-pane',
'.sys-modal-body',
'#list-modal-body',
'#metadata-suggestion-modal .sys-modal-body',
'#online-users-list-container',
'#chat-messages',
'#direct-message-list',
'#direct-conversations-list',
'#direct-new-message-list',
'.direct-gif-grid',
'.psn-social-modal-body .psn-social-comments-list',
'.psn-social-reactors-list',
'.game-trophy-list',
'.modal-summary:not(.modal-summary-reserve)',
'#mention-suggestions',
'.seen-by-people-list',
'#emoji-content-area',
'#gif-results-grid',
'.chat-search-popover',
'#view-downloads .downloads-list',
'#fm-online-container .file-browser-items',
'.fm-context-menu',
'.psn-site-select-options',
'.admin-content-report-list',
'.admin-content-block-list',
'#admin-report-center',
'#admin-online-list',
'#admin-moderation-log',
'#admin-recent-activity',
'#admin-server-log',
'.admin-country-grid',
'.admin-metadata-list',
'.admin-metadata-suggestion-list',
'.admin-metadata-suggestion-value',
'.admin-list',
'.admin-session-inspector-list',
'.admin-color-picker-body',
'.admin-broadcast-popover.mention-picker',
'.admin-mention-results',
'.admin-gif-grid',
'.admin-preview-bubble',
'.console-plugin-list',
'.artemis-cheats-list',
'.country-picker-options',
'.license-pack-catalog-list',
'.profile-card-style-scroll',
'.avatar-picker-scroll',
'.ps3-pad-controller-info-card',
'.ps3-pad-keyboard-settings-grid',
'.ps3-console-popover-list',
'#direct-group-list',
'#direct-mention-suggestions',
'#avatar-selection-grid',
'#editor-emoji-panel'
].join(',');
const horizontalSelector =[
'.letter-filter',
'.horizontal-scroll',
'.screenshot-gallery',
'#modal-screenshots',
'.metadata-screenshot-preview',
'.admin-metadata-suggestion-screenshot-strip',
'#view-browse .browse-toolbar > .toolbar-group:nth-of-type(2)',
'#view-franchises .browse-toolbar > .toolbar-group:nth-of-type(2)',
'.rawg-alt2-tagline',
'.admin-maintenance-days',
'.direct-format-toolbar',
'.direct-media-preview'
].join(',');
const allEdgeSelector = edgeSelector + ',' + horizontalSelector;
const edgeBound = new WeakSet();
const edgeDirections = new WeakMap();
const pendingEdges = new Set(),activeEdgeReads=new Set();
window.psnHorizontalEdgeReadPending=el=>pendingEdges.has(el)&&edgeDirections.get(el)?.horizontal===true;
const deferredEdges = new Set();
const restoreNativePending = new Set();
let restoreNativeTimer = 0;
function clearRestoreNativeEdges(){
clearTimeout(restoreNativeTimer);restoreNativeTimer=0;
restoreNativePending.clear();
}
const nativeHorizontalPending = new Map();
const nativeHorizontalFallback = new WeakSet();
function cancelNativeHorizontal(el){
const timer=nativeHorizontalPending.get(el);
if(timer===undefined)return false;
clearTimeout(timer);nativeHorizontalPending.delete(el);return true;
}
window.psnHorizontalEdgeNativePending = el => nativeHorizontalPending.has(el);
const edgeLastScrollAt = new WeakMap();
const edgesNeedingMeasure = new WeakSet();
const edgeSizes = new WeakMap();
const edgeScrollSnapshots = new WeakMap();
const appliedEdgeFlags = new WeakMap();
function edgeSizeExpired(el,sizes){
if(sizes.at < lastEdgeViewportResizeAt)return true;
return performance.now()-sizes.at>1500&&
!(el.classList.contains('horizontal-scroll')&&window.psnVisualScrollBusy?.()===true);
}
window.getPsnCachedHorizontalScrollMax = el =>{
const sizes = edgeSizes.get(el);
if(!sizes || sizes.exactMaxX===false || !edgeDirections.get(el)?.horizontal)return null;
if(nativeHorizontalPending.has(el)&&sizes.at>=lastEdgeViewportResizeAt)return sizes.maxX;
if(edgesNeedingMeasure.has(el)||edgeSizeExpired(el,sizes))return null;
return sizes.maxX;
};
window.psnCanDeferHorizontalScrollEvent=event=>{
const el=event?.target;
if(!event?.isTrusted || !el?.classList?.contains('horizontal-scroll') ||
el.id==='recently-visited-grid' ||
window.psnVisualScrollBusy?.()!==true || window.psnHasHorizontalScrollEventPosition?.(event) ||
nativeHorizontalPending.has(el) || restoreNativePending.has(el) ||
!appliedEdgeFlags.has(el) || !edgeDirections.get(el)?.horizontal)return false;
// The Explore target listener reads native x for user intent, pins and
// return completion. On other (passive/programmatic) motion it only
// queues the virtual range, so edges and arrows can join its frame.
if(el.__exploreVirtualData&&(el.__exploreVirtualData.pinnedRange||
el.__exploreVirtualResetJob||Date.now()<=Number(el.__exploreUserIntentUntil||0)))return false;
const sizes=edgeSizes.get(el);
return !!sizes && !sizes.hasY && sizes.maxX>4 && !edgesNeedingMeasure.has(el) && !edgeSizeExpired(el,sizes);
};
window.getPsnCachedHorizontalScrollPosition = el =>{
const sizes=edgeSizes.get(el),snapshot=edgeScrollSnapshots.get(el);
if(!sizes || sizes.maxX<=2 || !snapshot || !snapshot.exactX || edgesNeedingMeasure.has(el)|| edgeSizeExpired(el,sizes))return null;
return snapshot.left;
};
const edgeFlagClasses =['psn-scroll-edge-polish','psn-scroll-edge-top','psn-scroll-edge-bottom','psn-scroll-edge-left','psn-scroll-edge-right','psn-scroll-fade-y','psn-scroll-fade-x','psn-scroll-framed'];
let pendingEdgeFrame = 0,pendingMainEdgeFrame = 0;
const observedEdges = new Set();
const layoutBoundarySelector = '[data-psn-scroll-layout-boundary]';
const observedLayoutBoundaries = new Set();
let pageFadeTop = null;
let pageFadeBottom = null;
let pageFadeLeft = NaN,pageFadeWidth = NaN,pageFadeY = NaN,pageFadeEnd = NaN;
let staticPageFadeGeometry = null;
let staticPageFadeView = null;
let mainChromeGeneration=0,mainChromeNeedsFresh=false;
let recentEntrySettledAt = -Infinity,recentEntryNativeUsed = false;
let recentEntryNative = null;
function cancelRecentEntryNative(el){
if(!recentEntryNative ||(el && recentEntryNative.el !== el))return false;
clearTimeout(recentEntryNative.timer);
recentEntryNative = null;
return true;
}
window.addEventListener('psn-entry-visual-start',()=>{
cancelRecentEntryNative();
recentEntrySettledAt = -Infinity;
recentEntryNativeUsed = false;
});
window.addEventListener('psn-entry-visual-settled',()=>{
recentEntrySettledAt = performance.now();
});
function requestRecentEntryNative(el,full){
if(el.id !== 'recently-visited-grid')return false;
if(recentEntryNative?.el === el)return true;
const now = performance.now();
if(!full || !resizeObserver || recentEntryNativeUsed ||
now - recentEntrySettledAt > 4000 || window.psnEntryVisualBusy()||
window.psnVisualScrollBusy?.()=== true ||
now -(edgeLastScrollAt.get(el)?? -Infinity)< 300 ||
isEdgeLayoutHidden(el)|| window.psnIsFarCarouselRow(el)||
observedLayoutBoundaries.has(el))return false;
recentEntryNativeUsed = true;
recentEntryNative ={el,timer:0};
try{
resizeObserver.unobserve(el);
resizeObserver.observe(el);
recentEntryNative.timer = setTimeout(()=>{
if(cancelRecentEntryNative(el)&& edgeBound.has(el)&& el.isConnected)
scheduleEdge(el);
},350);
return true;
}catch(e){
cancelRecentEntryNative(el);
return false;
}
}
function requestHorizontalNative(el,full){
if(nativeHorizontalPending.has(el))return true;
if(!resizeObserver||!el.classList.contains('horizontal-scroll')||!edgeDirections.get(el)?.horizontal||
observedLayoutBoundaries.has(el)||window.psnEntryVisualBusy()||isEdgeLayoutHidden(el)||window.psnIsFarCarouselRow(el))return false;
const sizes=edgeSizes.get(el);
if(!full&&sizes&&!edgeSizeExpired(el,sizes))return false;
if(nativeHorizontalFallback.delete(el))return false;
try{
resizeObserver.unobserve(el);
resizeObserver.observe(el);
nativeHorizontalPending.set(el,setTimeout(()=>{
if(!cancelNativeHorizontal(el)||!el.isConnected||!edgeBound.has(el)||document.hidden)return;
nativeHorizontalFallback.add(el);
scheduleEdge(el);
window.scheduleCarouselArrowSync?.(el,true);
},350));
return true;
}catch(e){cancelNativeHorizontal(el);return false;}
}
// ResizeObserver provides the content box. Only audited fixed strips and
// Store groups have known horizontal padding and no vertical scrollbar.
// Fractional boxes may snap differently at different layout origins: never
// infer an exact clientWidth for them.
const psnPaddedStoreEdgeMedia=window.matchMedia('(min-width: 560px) and (max-width: 980px) and (pointer: coarse)');
function psnAuditedStoreToolbarGroup(el){
const bar=el.parentElement;
return el.tagName==='DIV'&&el.classList.contains('toolbar-group')&&!el.classList.contains('horizontal-scroll')&&
bar?.classList.contains('psn-catalog-toolbar')&&bar.children[1]===el&&!bar.id&&
['view-browse','view-franchises'].includes(bar.parentElement?.id)&&hasPsnAuditedEntrySurfaceBox(bar);
}
// These two wrapping groups have overflow:visible outside the coarse tablet
// breakpoint. They have no horizontal scroll box, even if a child protrudes.
// Do not read layout merely to paint a mask for unreachable overflow.
function psnNonScrollingStoreToolbar(el,directions){
if(psnPaddedStoreEdgeMedia.matches||!directions?.horizontal||directions.vertical||!psnAuditedStoreToolbarGroup(el))return false;
const style=el.style;
return !style.overflow&&!style.overflowX&&!style.overflowY&&!style.display&&!style.contentVisibility&&!style.writingMode&&!el.hidden;
}
function psnEmptyStoreToolbarGeometry(){
return {hasY:false,hasX:false,maxY:0,maxX:0,exactMaxX:false,at:performance.now()};
}
// A pointer-mode change can swap wrapping and scroll-box layout even with
// the same viewport dimensions. Invalidate both groups without geometry.
psnPaddedStoreEdgeMedia.addEventListener('change',()=>{
for(const el of document.querySelectorAll('#view-browse .psn-catalog-toolbar > .toolbar-group:nth-of-type(2),#view-franchises .psn-catalog-toolbar > .toolbar-group:nth-of-type(2)')){
if(!edgeBound.has(el))continue;
edgeSizes.delete(el);edgeScrollSnapshots.delete(el);
scheduleEdge(el);
}
});
function psnNativeEdgePaddingBoxWidth(el,rect){
if(!Number.isFinite(rect.width)||rect.width<1||!el.isConnected)return null;
const style=el.style;
if(style.padding||style.paddingLeft||style.paddingRight||style.paddingInline||style.paddingInlineStart||style.paddingInlineEnd||
style.writingMode||style.contentVisibility)return null;
if(el.classList.contains('letter-filter')&&rect.x===0&&hasPsnAuditedEntrySurfaceBox(el))return rect.width;
if(psnAuditedStoreToolbarGroup(el)){
const padding=psnPaddedStoreEdgeMedia.matches?2:0;
if(rect.x===padding)return rect.width+padding*2;
}
return null;
}
// For a purely horizontal surface, a fractional padding box guarantees
// that its integer client width is at least floor(boxWidth). If even that
// conservative lower bound cannot yield more than 2px of overflow, none
// of the edge flags or position snapshots needs an exact maximum. The
// public exact-max cache remains unavailable until a real measurement.
function psnNativeHorizontalEdgeGeometry(el,boxWidth,allowNoOverflow){
if(boxWidth!==null&&Number.isInteger(boxWidth)){
return {width:boxWidth,maxX:Math.max(0,el.scrollWidth-boxWidth),exactMaxX:true};
}
if(boxWidth!==null&&allowNoOverflow){
const scrollWidth=el.scrollWidth;
const minWidth=Math.floor(boxWidth);
if(scrollWidth-minWidth<=2)return {width:minWidth,maxX:0,exactMaxX:false};
const width=el.clientWidth;
return {width,maxX:Math.max(0,scrollWidth-width),exactMaxX:true};
}
const width=el.clientWidth;
return {width,maxX:width?Math.max(0,el.scrollWidth-width):0,exactMaxX:true};
}
const resizeObserver = typeof ResizeObserver === 'function'
? new ResizeObserver(entries =>{
const resizedAncestors = new Set();
const ancestorEdges = new Set(), refreshedEdges = new Set();
const refreshAfterReads = new Set(), arrowRows = new Set(), revivedWidths = new Map();
for(const entry of entries){
const target=entry.target;
if(observedLayoutBoundaries.has(target)&&target.isConnected)
refreshEdgeAncestors(target.parentElement,resizedAncestors,el=>ancestorEdges.add(el));
}
for(const entry of entries){
const el=entry.target;
const restoring=restoreNativePending.delete(el);
const horizontalNative=cancelNativeHorizontal(el);
nativeHorizontalFallback.delete(el);
if(!edgeBound.has(el)||!el.isConnected)continue;
const directions=edgeDirections.get(el);
const revivedRange=!!el.__revivedVirtualData;
if(restoring && !directions?.main &&(!entry.contentRect.width || !entry.contentRect.height)){
edgeSizes.delete(el);edgeScrollSnapshots.delete(el);
if(revivedRange)revivedWidths.set(el,null);
edgesNeedingMeasure.add(el);continue;
}
if(!directions?.main&&(isEdgeLayoutHidden(el)||window.psnIsFarCarouselRow(el))){
cancelRecentEntryNative(el);
edgeSizes.delete(el);edgeScrollSnapshots.delete(el);edgesNeedingMeasure.add(el);
if(revivedRange)revivedWidths.set(el,null);
continue;
}
if(directions?.main || window.psnEntryVisualBusy()|| !edgeSessionAllowed(el)||
!entry.contentRect.width || !entry.contentRect.height){
cancelRecentEntryNative(el);
if(horizontalNative)nativeHorizontalFallback.add(el);
if(revivedRange)revivedWidths.set(el,null);
refreshAfterReads.add(el);
continue;
}
if(!revivedRange&&psnNonScrollingStoreToolbar(el,directions)){
edgeSizes.set(el,psnEmptyStoreToolbarGeometry());
edgesNeedingMeasure.delete(el);
edgeScrollSnapshots.delete(el);
refreshedEdges.add(el);
continue;
}
const recentNative = recentEntryNative?.el === el;
const nativeStarted = recentNative ? performance.now():0;
// The delivered content box proves a non-zero client size on the unused
// axis (client size includes padding). Keep the exact native measurement on
// every active axis and on sub-pixel content boxes that may round to zero.
const nativeBox= directions?.horizontal || entry.contentRect.width<1 ?
psnNativeEdgePaddingBoxWidth(el,entry.contentRect):null;
const nativeHorizontal=directions?.horizontal&&nativeBox!==null?
psnNativeHorizontalEdgeGeometry(el,nativeBox,!directions.vertical&&!revivedRange):null;
const width=nativeHorizontal?nativeHorizontal.width:(directions?.horizontal||entry.contentRect.width<1?el.clientWidth:1);
const height=directions?.vertical || entry.contentRect.height<1 ? el.clientHeight:1;
if(!width||!height){
if(revivedRange)revivedWidths.set(el,null);
cancelRecentEntryNative(el);if(horizontalNative)nativeHorizontalFallback.add(el);refreshAfterReads.add(el);continue;
}
if(revivedRange)revivedWidths.set(el,width);
const maxY=directions?.vertical?Math.max(0,el.scrollHeight-height):0;
const maxX=directions?.horizontal?(nativeHorizontal?.maxX??Math.max(0,el.scrollWidth-width)):0;
edgeSizes.set(el,{hasY:maxY>4,hasX:maxX>4,maxY,maxX,exactMaxX:nativeHorizontal?.exactMaxX!==false,at:performance.now(),
framed:(maxY>4||maxX>4)&&!directions?.main&&psnScrollOwnsFrame(el)});
edgesNeedingMeasure.delete(el);
edgeScrollSnapshots.set(el,{top:maxY>4?el.scrollTop:0,left:maxX>2?el.scrollLeft:0,exactX:maxX>2});
if(recentNative){
cancelRecentEntryNative(el);
window.psnReportSlowLayoutTask('Edge native: recently-visited-grid',nativeStarted);
}
refreshedEdges.add(el);
if(directions?.horizontal && el.classList.contains('horizontal-scroll'))arrowRows.add(el);
}
for(const [el,width] of revivedWidths)window.psnRevivedObserveRangeWidth?.(el,width);
// A boundary and its scroll ancestor can be delivered in the same batch.
// The ancestor's fresh native geometry already covers the boundary change;
// only enqueue a full refresh for ancestors not measured successfully here.
for(const el of ancestorEdges)if(!refreshedEdges.has(el))refreshAfterReads.add(el);
for(const el of refreshAfterReads)scheduleEdge(el);
for(const el of refreshedEdges)scheduleEdge(el,false);
for(const el of arrowRows)window.scheduleCarouselArrowSync?.(el);
})
:null;
let lastExactPageRect=null;
let lastEdgeViewportResizeAt = -Infinity;
const edgeViewportKey =()=> `${window.innerWidth}|${window.innerHeight}|${window.devicePixelRatio || 1}`;
let lastEdgeViewport = edgeViewportKey();
window.addEventListener('resize',()=>{
const next = edgeViewportKey();
if(next === lastEdgeViewport)return;
lastEdgeViewport = next;
lastEdgeViewportResizeAt = performance.now();
},{passive:true});
function measurePageFade(main,showTop,frame=null){
if(!document.body || !document.body.classList.contains('psn-home-interactive'))return null;
let rect=frame?.mainSnapshot?.rect;
if(rect&&lastExactPageRect&&Math.abs(rect.top-lastExactPageRect.top)<2&&
Math.abs(rect.left-lastExactPageRect.left)<2&&Math.abs(rect.height-lastExactPageRect.height)<2&&
Math.abs(rect.width-lastExactPageRect.width)<20)rect=lastExactPageRect;
if(!rect)rect=lastExactPageRect=frame?frame.rect(main):main.getBoundingClientRect();
let fadeTop = rect.top;
if(showTop){
const sticky = typeof window.getPsnScrolledBrowseToolbars === 'function' ? window.getPsnScrolledBrowseToolbars(main):main.querySelectorAll('.browse-toolbar.scrolled');
for(const toolbar of sticky){
const stickyRect = frame?.mainSnapshot ? frame.stickySnapshot(toolbar):frame?frame.rect(toolbar):toolbar.getBoundingClientRect();
if(stickyRect?.height && stickyRect.top <= rect.top + 5 && stickyRect.bottom > fadeTop && stickyRect.bottom < rect.bottom)fadeTop = stickyRect.bottom;
}
}
return{left:rect.left,width:rect.width,top:fadeTop,bottom:rect.bottom,height:rect.height};
}
function updatePageFade(main,showTop,showBottom,measured){
if(!document.body || !document.body.classList.contains('psn-home-interactive'))return;
if(!pageFadeTop){
pageFadeTop = document.createElement('div');
pageFadeBottom = document.createElement('div');
pageFadeTop.className = 'psn-page-scroll-fade psn-page-scroll-fade-top';
pageFadeBottom.className = 'psn-page-scroll-fade psn-page-scroll-fade-bottom';
pageFadeTop.setAttribute('aria-hidden','true');
pageFadeBottom.setAttribute('aria-hidden','true');
document.body.append(pageFadeTop,pageFadeBottom);
}
const g = measured === undefined ? measurePageFade(main,showTop):measured;
if(!g)return;
const roundedLeft = Math.round(g.left),roundedWidth = Math.round(g.width);
const roundedTop = Math.round(g.top),roundedBottom = Math.round(g.bottom);
if(pageFadeLeft !== roundedLeft || pageFadeWidth !== roundedWidth || pageFadeY !== roundedTop || pageFadeEnd !== roundedBottom){
pageFadeLeft = roundedLeft;pageFadeWidth = roundedWidth;
pageFadeY = roundedTop;pageFadeEnd = roundedBottom;
const left = g.left + 'px';
const width = g.width + 'px';
pageFadeTop.style.left = pageFadeBottom.style.left = left;
pageFadeTop.style.width = pageFadeBottom.style.width = width;
pageFadeTop.style.top = g.top + 'px';
pageFadeBottom.style.top = Math.max(g.top,g.bottom - 22)+ 'px';
}
const topVisible = showTop && g.top + 22 < g.bottom;
const bottomVisible = showBottom && g.height > 40;
if(pageFadeTop.classList.contains('is-visible')!== topVisible)pageFadeTop.classList.toggle('is-visible',topVisible);
if(pageFadeBottom.classList.contains('is-visible')!== bottomVisible)pageFadeBottom.classList.toggle('is-visible',bottomVisible);
}
// The two overlay fades are shared across all pages. Discard their outgoing
// positions, including a measured-but-not-yet-committed scroll batch.
window.resetPsnMainScrollChrome = function(){
mainChromeGeneration++;
mainChromeNeedsFresh=true;
staticPageFadeGeometry=null;staticPageFadeView=null;lastExactPageRect=null;
pageFadeLeft=pageFadeWidth=pageFadeY=pageFadeEnd=NaN;
pageFadeTop?.classList.remove('is-visible');
pageFadeBottom?.classList.remove('is-visible');
window.psnInvalidateMainScrollGeometry?.();
const main=document.getElementById('scroll-area');
if(!main)return;
if(pendingMainEdgeFrame){window.psnCancelScrollFrame(pendingMainEdgeFrame);pendingMainEdgeFrame=0;}
edgeSizes.delete(main);edgeScrollSnapshots.delete(main);appliedEdgeFlags.delete(main);
edgesNeedingMeasure.add(main);
main.classList.add('psn-scroll-chrome-resetting');
main.classList.remove('psn-scroll-edge-top','psn-scroll-edge-bottom','psn-scroll-edge-left','psn-scroll-edge-right');
};
window.refreshPsnMainScrollFade = function(full=true){
staticPageFadeGeometry = null;
staticPageFadeView = null;
const main = document.getElementById('scroll-area');
// A paint-only toolbar change still needs the fade position, but
// must not mark the overflow size dirty. Existing dirtiness is retained.
if(main && edgeBound.has(main))scheduleEdge(main,full);
else{
pageFadeTop?.classList.remove('is-visible');
pageFadeBottom?.classList.remove('is-visible');
}
};
window.addEventListener('psn-main-snapshot-settle',()=>window.refreshPsnMainScrollFade?.());
function isEdgeLayoutHidden(el){
const popup = el.closest('#chat-search-dropdown');
if((popup && popup.style.display !== 'flex')|| window.psnHasHiddenLayoutAncestor(el))return true;
if(resizeObserver && el.classList.contains('sys-modal-body')){
const modal = el.closest('.sys-modal-overlay');
if(modal && !modal.style.display && !modal.classList.contains('show')&&
!modal.classList.contains('closing')&& !modal.classList.contains('is-visible')&&
modal.getAttribute('aria-hidden')!== 'false')return true;
}
return false;
}
// Alpha masks must never erase a scroller's own visual surface. Read only
// during the existing full geometry pass, not on native scroll events.
function psnScrollOwnsFrame(el){
if(el.classList.contains('psn-scroll-frame'))return true;
const style=getComputedStyle(el);
const background=style.backgroundColor;
// The edge polish itself adds two inset shadows. They are not an
// intrinsic surface and must not turn an unframed content pane into
// a framed one after its first ResizeObserver delivery.
const shadow=style.boxShadow;
const ownEdgeShadow=el.classList.contains('psn-scroll-edge-polish')&&
/^rgba?\(0,\s*0,\s*0(?:,\s*[\d.]+)?\) 0px 12px 12px -14px inset, rgba?\(0,\s*0,\s*0(?:,\s*[\d.]+)?\) 0px -12px 12px -14px inset$/.test(shadow);
return style.backgroundImage!=='none' ||
(background!=='transparent' && !/^rgba\([^)]*,\s*0(?:\.0+)?\s*\)$/.test(background)) ||
(shadow!=='none'&&!ownEdgeShadow) ||
(style.backdropFilter && style.backdropFilter!=='none') ||
[style.borderTopWidth,style.borderRightWidth,style.borderBottomWidth,style.borderLeftWidth].some(width=>parseFloat(width)>0) ||
(style.outlineStyle!=='none' && parseFloat(style.outlineWidth)>0);
}
function measureEdge(el,full,frame = null){
if(!el || !el.isConnected)return null;
if(isEdgeLayoutHidden(el)|| window.psnIsFarCarouselRow(el)){
edgeSizes.delete(el);
edgeScrollSnapshots.delete(el);
return null;
}
const directions = edgeDirections.get(el);
const mainEdge=directions?directions.main:el.classList.contains('main-content');
// One exact destination measurement; old native snapshots and sticky bounds
// may still exist if the navigation reused the same scroll element.
if(mainEdge&&mainChromeNeedsFresh){frame=null;full=true;}
let sizes = edgeSizes.get(el);
const now = performance.now();
const refreshSizes = !(directions?.main&&frame?.mainSnapshot&&sizes)&&(full || !sizes || edgeSizeExpired(el,sizes));
if(refreshSizes){
if(psnNonScrollingStoreToolbar(el,directions)&&!el.__revivedVirtualData){
sizes=psnEmptyStoreToolbarGeometry();
}else{
const vertical = directions ? directions.vertical:el.matches(edgeSelector);
const horizontal = directions ? directions.horizontal:el.matches(horizontalSelector);
const width = window.psnScrollFrameValue(frame,el,'clientWidth');
const height = window.psnScrollFrameValue(frame,el,'clientHeight');
const visible = width > 0 && height > 0;
const maxY = vertical && visible ? Math.max(0,window.psnScrollFrameValue(frame,el,'scrollHeight')- height):0;
const maxX = horizontal && visible ? Math.max(0,window.psnScrollFrameValue(frame,el,'scrollWidth')- width):0;
sizes ={hasY:maxY > 4,hasX:maxX > 4,maxY,maxX,at:now,framed:(maxY>4||maxX>4)&&!directions?.main&&psnScrollOwnsFrame(el)};
}
edgeSizes.set(el,sizes);
}
const snapshot = edgeScrollSnapshots.get(el);
edgeScrollSnapshots.delete(el);
const seedX=!!(frame&&snapshot?.exactX&&!refreshSizes&&directions?.horizontal&&sizes.maxX>2);
if(seedX)frame.seed(el,'scrollLeft',snapshot.left);
// seed() never replaces an exact live value read earlier by the virtual
// range. Consume the shared value too, so arrows and fades agree.
const state ={...sizes,scrollTop:sizes.hasY ?(!refreshSizes && snapshot ? snapshot.top:window.psnScrollFrameValue(frame,el,'scrollTop')):0,scrollLeft:sizes.hasX ?(seedX?window.psnScrollFrameValue(frame,el,'scrollLeft'):(!refreshSizes && snapshot ? snapshot.left:window.psnScrollFrameValue(frame,el,'scrollLeft'))):0,refreshSizes};
if(mainEdge){
state.mainChromeGeneration=mainChromeGeneration;
state.mainChromeView=typeof getCurrentPsnViewElement==='function'?getCurrentPsnViewElement():null;
const top = state.hasY && state.scrollTop > 3;
const bottom = state.hasY && state.scrollTop < state.maxY - 3;
const fadeVisible =(top || bottom)&& !document.documentElement.classList.contains('psn-navigation-scroll-chrome-hidden');
const activeView = typeof getCurrentPsnViewElement === 'function' ? getCurrentPsnViewElement():null;
const staticGeometry = !!activeView && typeof window.psnMainViewHasStickyScrollToolbar === 'function' && !window.psnMainViewHasStickyScrollToolbar();
if(!fadeVisible || !staticGeometry || refreshSizes || staticPageFadeView !== activeView)staticPageFadeGeometry = null;
staticPageFadeView = activeView;
if(fadeVisible){
if(staticGeometry){
state.pageFade = staticPageFadeGeometry ??(staticPageFadeGeometry = measurePageFade(el,false,frame));
}else state.pageFade = measurePageFade(el,top,frame);
}else state.pageFade = null;
}
return state;
}
function applyEdgeState(el,state){
if(!el.isConnected)return;
const{hasY,hasX,scrollTop,scrollLeft,maxY,maxX}= state;
const directions = edgeDirections.get(el);
const isChatSuggestions = directions ? directions.chatSuggestions:el.matches('#mention-suggestions, #direct-mention-suggestions');
const isMain = directions ? directions.main:el.classList.contains('main-content');
if(isMain){
if(document.documentElement.classList.contains('psn-navigation-scroll-chrome-hidden'))return;
if(state.mainChromeGeneration!==mainChromeGeneration||
state.mainChromeView!==(typeof getCurrentPsnViewElement==='function'?getCurrentPsnViewElement():null)){
scheduleEdge(el,true);return;
}
mainChromeNeedsFresh=false;
}
const top = hasY && scrollTop > 3;
const bottom = hasY && scrollTop < maxY - 3;
const flags =(hasY && !isChatSuggestions ? 1:0)|(top ? 2:0)|(bottom ? 4:0)|(hasX && scrollLeft > 3 ? 8:0)|(hasX && scrollLeft < maxX - 3 ? 16:0)|(hasY && !isChatSuggestions && !isMain && !el.classList.contains('sidebar')? 32:0)|(hasX ? 64:0)|(state.framed ? 128:0);
if(state.refreshSizes || appliedEdgeFlags.get(el)!== flags){
appliedEdgeFlags.set(el,flags);
for(let i = 0;i < edgeFlagClasses.length;i++){
const className = edgeFlagClasses[i];
const enabled = !!(flags &(1 << i));
if(el.classList.contains(className)!== enabled)el.classList.toggle(className,enabled);
}
}
if(isMain){
// Release the reset only after fresh edge classes have been committed.
el.classList.remove('psn-scroll-chrome-resetting');
if(state.pageFade)updatePageFade(el,top,bottom,state.pageFade);
else{
if(pageFadeTop?.classList.contains('is-visible'))pageFadeTop.classList.remove('is-visible');
if(pageFadeBottom?.classList.contains('is-visible'))pageFadeBottom.classList.remove('is-visible');
}
}
}
function shouldDeferBackgroundEdge(el,full,now){
return full&&edgeSizes.has(el)&&window.psnVisualScrollBusy?.()===true&&
now-(edgeLastScrollAt.get(el)??-Infinity)>300;
}
function resumeDeferredEdges(){
if(document.hidden){deferredEdges.clear();return;}
for(const el of deferredEdges)if(el.isConnected)pendingEdges.add(el);
deferredEdges.clear();
if(pendingEdges.size&&!pendingEdgeFrame)pendingEdgeFrame=window.psnQueueScrollFrame('edges',flushScheduledEdges);
}
window.addEventListener('psn-visual-scroll-end',resumeDeferredEdges);
function flushScheduledEdges(frame){
pendingEdgeFrame = 0;
if(document.hidden){pendingEdges.clear();activeEdgeReads.clear();return;}
const measurements =[];
const start = performance.now();
let processed = 0;
while(pendingEdges.size){
const active=activeEdgeReads.values().next().value;
const el=active||pendingEdges.values().next().value;
activeEdgeReads.delete(el);
if(!pendingEdges.delete(el))continue;
if(!el.isConnected || !edgeSessionAllowed(el)|| restoreNativePending.has(el))continue;
const full = edgesNeedingMeasure.has(el);
if(shouldDeferBackgroundEdge(el,full,performance.now())){
deferredEdges.add(el);
if(++processed>=12||performance.now()-start>=6)break;
continue;
}
if(requestRecentEntryNative(el,full)|| requestHorizontalNative(el,full)){
if(++processed >= 12 || performance.now()-start >= 6)break;
continue;
}
edgesNeedingMeasure.delete(el);
const rowStarted = performance.now();
const state = measureEdge(el,full,frame);
if(performance.now()-rowStarted>=50)window.psnReportSlowLayoutTask('Edge '+(full?'full':'cached')+': '+(el.id || String(el.className).split(' ').slice(0,2).join('.')),rowStarted);
if(state)measurements.push([el,state]);
if(++processed >= 12 || performance.now()- start >= 6)break;
}
if(pendingEdges.size)pendingEdgeFrame = window.psnQueueScrollFrame('edges',flushScheduledEdges);
return()=>{
for(const[el,state]of measurements)applyEdgeState(el,state);
};
}
function edgeSessionAllowed(el){
if(document.body?.classList.contains('psn-home-interactive'))return true;
if(window.psnHasHiddenLayoutAncestor(el))return false;
if(el.closest('.sys-modal-overlay.show, .modal-overlay.show, .sys-modal-overlay[style*="display: flex"]:not([aria-hidden="true"]), .modal-overlay[style*="display: flex"]:not([aria-hidden="true"])'))return true;
const maintenance = el.closest('#admin-maintenance-overlay');
if(maintenance)return(maintenance.classList.contains('show')|| maintenance.classList.contains('closing'))&&
!window.psnHasHiddenLayoutAncestor(el);
return !!el.closest('#ps5-boot-container.boot-intro-finished .ps5-overlay-screen.is-visible');
}
function scheduleEdge(el,full = true){
if(!el || document.hidden || !edgeSessionAllowed(el))return;
if(isEdgeLayoutHidden(el)|| window.psnIsFarCarouselRow(el)){
edgeSizes.delete(el);
edgeScrollSnapshots.delete(el);
return;
}
if(full)edgesNeedingMeasure.add(el);
if(restoreNativePending.has(el)||nativeHorizontalPending.has(el))return;
if(edgeDirections.get(el)?.main){
if(!pendingMainEdgeFrame)pendingMainEdgeFrame=window.psnQueueScrollFrame('main-edge',frame=>{
pendingMainEdgeFrame=0;
if(document.hidden||!edgeBound.has(el)||!el.isConnected)return;
// The navigation exit hides both the main edge shadow and page fades.
// Keep the dirty flag until finishPsnNavigationScrollChrome queues the
// visible destination's refresh; no invisible geometry is necessary.
if(document.documentElement.classList.contains('psn-navigation-scroll-chrome-hidden'))return;
const needsFull=edgesNeedingMeasure.has(el);
edgesNeedingMeasure.delete(el);
const state=measureEdge(el,needsFull,frame);
if(frame?.mainSnapshot&&needsFull)edgesNeedingMeasure.add(el);
return state?()=>applyEdgeState(el,state):undefined;
},true);
return;
}
if(deferredEdges.has(el)){
if(full&&shouldDeferBackgroundEdge(el,true,performance.now()))return;
deferredEdges.delete(el);
}
if(pendingEdges.has(el))return;
pendingEdges.add(el);
if(!pendingEdgeFrame)pendingEdgeFrame = window.psnQueueScrollFrame('edges',flushScheduledEdges);
}
window.psnRefreshScrollerEdges = el =>{if(edgeBound.has(el))scheduleEdge(el);};
// Vertical scrollbar-color is inherited and can trigger native work when
// changed inside scroll delivery. Keep its visual write after the shared
// geometry reads; horizontal motion classes still protect animations now.
const pendingScrollbarActivity=new Map();
let pendingScrollbarActivityFrame=0;
function applyScrollbarActivity(el,enabled){
if(!edgeBound.has(el)||!el.isConnected||el.classList.contains('psn-is-scrolling')===enabled)return;
const started=PSN_PERF_DIAGNOSTICS?performance.now():0;
el.classList.toggle('psn-is-scrolling',enabled);
if(PSN_PERF_DIAGNOSTICS)window.psnReportSlowLayoutTask('Scrollbar activity '+(enabled?'start: ':'settle: ')+(el.id||'nested'),started);
}
function flushScrollbarActivity(){
pendingScrollbarActivityFrame=0;
const changes=[...pendingScrollbarActivity];
pendingScrollbarActivity.clear();
return()=>{for(const [el,enabled] of changes)applyScrollbarActivity(el,enabled);};
}
function queueScrollbarActivity(el,enabled){
if(document.hidden){applyScrollbarActivity(el,enabled);return;}
pendingScrollbarActivity.set(el,enabled);
if(!pendingScrollbarActivityFrame)pendingScrollbarActivityFrame=window.psnQueueScrollFrame('scrollbar-activity',flushScrollbarActivity);
}
function cancelScrollbarActivity(el){
pendingScrollbarActivity.delete(el);
if(!pendingScrollbarActivity.size&&pendingScrollbarActivityFrame){
window.psnCancelScrollFrame(pendingScrollbarActivityFrame);
pendingScrollbarActivityFrame=0;
}
}
function markScrolling(el){
if(!el || !el.isConnected)return;
el.__psnLastScrollActivityAt = performance.now();
if(el.__psnScrollActivityTimer)return;
// Every horizontal-scroll row hides its native scrollbar. Its motion
// class still pauses descendant animations; the activity timer remains
// the source of truth for carousel virtualization. Do not invalidate the
// unrelated scrollbar-color/thumbnail selectors on those rows.
const horizontal=el.classList.contains('horizontal-scroll');
if(horizontal){
if(!el.classList.contains('psn-carousel-in-motion')){
const started=PSN_PERF_DIAGNOSTICS?performance.now():0;
el.classList.add('psn-carousel-in-motion');
if(PSN_PERF_DIAGNOSTICS)window.psnReportSlowLayoutTask('Scrollbar activity start: '+(el.id||'nested'),started);
}
}else queueScrollbarActivity(el,true);
const settle =()=>{
if(!el.isConnected){
el.__psnScrollActivityTimer = 0;
return;
}
const remaining = 220 -(performance.now()- el.__psnLastScrollActivityAt);
if(remaining > 0){
el.__psnScrollActivityTimer = setTimeout(settle,remaining);
return;
}
el.__psnScrollActivityTimer = 0;
if(horizontal){
const started=PSN_PERF_DIAGNOSTICS?performance.now():0;
el.classList.remove('psn-carousel-in-motion');
if(PSN_PERF_DIAGNOSTICS)window.psnReportSlowLayoutTask('Scrollbar activity settle: '+(el.id||'nested'),started);
}else queueScrollbarActivity(el,false);
if(el.classList.contains('horizontal-scroll')){
settlePsnCarouselPaintRow(el);
const size=edgeSizes.get(el);if(size&&performance.now()-size.at>1500)scheduleEdge(el);
if(!('onscrollend' in el))window.scheduleCarouselArrowSync?.(el);
}
};
el.__psnScrollActivityTimer = setTimeout(settle,220);
}
function scheduleStableScrollEdge(el,event){
if(pendingEdges.has(el)){
if(event?.isTrusted)activeEdgeReads.add(el);
edgeScrollSnapshots.delete(el);
return;
}
const sizes = edgeSizes.get(el);
if(!sizes || !appliedEdgeFlags.has(el)|| edgesNeedingMeasure.has(el)|| edgeSizeExpired(el,sizes)){
scheduleEdge(el,false);
return;
}
// Stable native vertical scroll events consume one shared read per frame,
 // rather than forcing style/layout from every event. Give this real
 // scrolling target priority over passive refreshes.
const directions=edgeDirections.get(el);
if(event?.isTrusted&&directions?.vertical&&!directions.horizontal&&!directions.main&&sizes.hasY){
scheduleEdge(el,false);
if(pendingEdges.has(el))activeEdgeReads.add(el);
return;
}
// Stable horizontal movement is read once in the shared RAF instead of
// flushing layout in the native scroll event. Respect active Explore pins.
if(window.psnCanDeferHorizontalScrollEvent(event)){
scheduleEdge(el,false);
if(pendingEdges.has(el))activeEdgeReads.add(el);
if(PSN_PERF_DIAGNOSTICS)window.psnRecordCarouselScrollCoalesced?.('edge-frame-position',el.id);
return;
}
// If the arrow read is already queued and nobody sampled this native
// event, let both consumers read the same live geometry in that frame.
// When an event was already sampled, reuse it instead as before.
if(event?.isTrusted && el.classList.contains('horizontal-scroll') &&
window.psnCarouselArrowReadPending?.(el) && !window.psnHasHorizontalScrollEventPosition?.(event)){
scheduleEdge(el,false);
if(PSN_PERF_DIAGNOSTICS)window.psnRecordCarouselScrollCoalesced?.('edge-joins-arrow',el.id);
return;
}
const scrollTop = sizes.hasY ? el.scrollTop:0;
const scrollLeft = sizes.hasX ? (event?window.psnHorizontalScrollEventLeft(event):el.scrollLeft):0;
const next =(sizes.hasY && scrollTop > 3 ? 2:0)
|(sizes.hasY && scrollTop < sizes.maxY - 3 ? 4:0)
|(sizes.hasX && scrollLeft > 3 ? 8:0)
|(sizes.hasX && scrollLeft < sizes.maxX - 3 ? 16:0);
if((appliedEdgeFlags.get(el)& 30)=== next)return;
edgeScrollSnapshots.set(el,{top:scrollTop,left:scrollLeft,exactX:sizes.hasX});
scheduleEdge(el,false);
}
document.addEventListener('scroll',event =>{
const el = event.target;
// The staged initial scan can still be pending when the user first scrolls.
if(!edgeBound.has(el)){
if(el?.nodeType!==1||!el.matches(edgeSelector)||el.matches(horizontalSelector)||!edgeSessionAllowed(el))return;
// Discover only this actual scroll target; never force a document scan.
bindEdge(el,true);
}
if(!edgeBound.has(el)||!edgeSessionAllowed(el))return;
edgeLastScrollAt.set(el,performance.now());
restoreNativePending.delete(el);
if(cancelRecentEntryNative(el))scheduleEdge(el);
edgeScrollSnapshots.delete(el);
const directions = edgeDirections.get(el);
// A pending main-edge job will sample the newest geometry; a scroll-only
// event doesn't invalidate sizes, so repeating its eligibility checks is redundant.
if(directions?.main){if(!pendingMainEdgeFrame)scheduleEdge(el,false);}
else scheduleStableScrollEdge(el,event);
if(directions &&(!directions.horizontal || el.classList.contains('horizontal-scroll')))markScrolling(el);
},{passive:true,capture:true});
const transientEdgeSelector = '.psn-sort-flip-layer,[data-psn-transient-visual="1"],.psn-accent-reveal-text';
function isTransientEdgeRoot(node){
return node?.nodeType === 1 && node.matches(transientEdgeSelector);
}
function bindEdge(el,discoveryOnly = false){
if(!el || el.closest(transientEdgeSelector))return;
if(edgeBound.has(el)){
if(!discoveryOnly)scheduleEdge(el);
return;
}
const horizontal = el.matches(horizontalSelector);
if(!horizontal)el.classList.add('psn-scrollbar-polished');
edgeBound.add(el);
edgeDirections.set(el,{
vertical:el.matches(edgeSelector),
horizontal,
main:el.classList.contains('main-content'),
chatSuggestions:el.matches('#mention-suggestions, #direct-mention-suggestions')
});
observedEdges.add(el);
if(!el.hasAttribute('data-psn-edge-tracked'))el.setAttribute('data-psn-edge-tracked','');
if(resizeObserver && !document.hidden && edgeSessionAllowed(el)){
resizeObserver.observe(el);
if(!edgeDirections.get(el)?.main)return;
}
scheduleEdge(el);
}
function releaseEdge(el){
if(!edgeBound.has(el))return;
cancelRecentEntryNative(el);
cancelNativeHorizontal(el);nativeHorizontalFallback.delete(el);
edgeBound.delete(el);
edgeDirections.delete(el);
edgesNeedingMeasure.delete(el);
edgeSizes.delete(el);
edgeScrollSnapshots.delete(el);
appliedEdgeFlags.delete(el);
observedEdges.delete(el);
pendingEdges.delete(el);
activeEdgeReads.delete(el);
deferredEdges.delete(el);
restoreNativePending.delete(el);
edgeLastScrollAt.delete(el);
if(el.__psnScrollActivityTimer){
clearTimeout(el.__psnScrollActivityTimer);
el.__psnScrollActivityTimer = 0;
}
cancelScrollbarActivity(el);
el.classList.remove('psn-is-scrolling','psn-carousel-in-motion','psn-scroll-framed');
if(!observedLayoutBoundaries.has(el)){
el.removeAttribute('data-psn-edge-tracked');
resizeObserver?.unobserve(el);
}
}
function observeLayoutBoundary(el){
if(!resizeObserver||observedLayoutBoundaries.has(el))return;
observedLayoutBoundaries.add(el);
if(!el.hasAttribute('data-psn-edge-tracked'))el.setAttribute('data-psn-edge-tracked','');
if(!document.hidden && edgeSessionAllowed(el)){
try{resizeObserver.observe(el,{box:'border-box'});}
catch(e){resizeObserver.observe(el);}
}
}
function releaseLayoutBoundary(el){
observedLayoutBoundaries.delete(el);
if(!edgeBound.has(el)){
el.removeAttribute('data-psn-edge-tracked');
resizeObserver?.unobserve(el);
}
}
const edgeDiscoverySelector=allEdgeSelector+','+layoutBoundarySelector;
function scanEdgeCandidate(el,discoveryOnly = false){
if(el.matches(allEdgeSelector))bindEdge(el,discoveryOnly);
if(el.matches(layoutBoundarySelector)&&!el.closest(transientEdgeSelector))observeLayoutBoundary(el);
}
function scan(root){
const scope = root && root.querySelectorAll ? root:document;
if(scope.nodeType === 1 &&(!scope.isConnected || scope.closest(transientEdgeSelector)))return;
const discoveryOnly = scope === document.documentElement;
if(scope.matches && scope.matches(edgeDiscoverySelector))scanEdgeCandidate(scope,discoveryOnly);
if(scope.nodeType !== 1 || scope.firstElementChild)scope.querySelectorAll(edgeDiscoverySelector).forEach(el=>scanEdgeCandidate(el,discoveryOnly));
}
// Registration is cheap while Home is inactive; the interactivity event
// still owns geometry/observer activation. The first native scroll can
// color the main scrollbar without waiting for the batched discovery.
const initialMainScrollArea=document.getElementById('scroll-area');
if(initialMainScrollArea)bindEdge(initialMainScrollArea,true);
let initialEdgeScanDone = false;
const scanInitialEdges =()=>{
if(initialEdgeScanDone)return;
initialEdgeScanDone = true;
const activeView = typeof getCurrentPsnViewElement === 'function' ? getCurrentPsnViewElement():null;
const primary =[],secondary =[];
for(const el of document.querySelectorAll(edgeDiscoverySelector)){
(el.id === 'scroll-area' || activeView?.contains(el)|| !el.closest('.view-section')? primary:secondary).push(el);
}
const nodes = primary.concat(secondary);
let cursor = 0;
function bindInitialEdgeBatch(){
const started = performance.now();
let count = 0;
while(cursor < nodes.length){
const el = nodes[cursor++];
if(el.isConnected)scanEdgeCandidate(el);
if(++count >= 16 || performance.now()-started >= 5)break;
}
if(cursor < nodes.length)runWhenBootVisualSettled(bindInitialEdgeBatch,32);
}
bindInitialEdgeBatch();
};
if(typeof window.runPsnAfterHomeInteractive === 'function'){
window.runPsnAfterHomeInteractive(scanInitialEdges,{beforeReveal:true});
}else if(document.body?.classList.contains('psn-home-interactive'))scanInitialEdges();
window.registerPsnResizeFrameTask(()=>{
pageFadeLeft = pageFadeWidth = pageFadeY = pageFadeEnd = NaN;
staticPageFadeGeometry = null;
staticPageFadeView = null;
if(document.hidden)return;
for(const el of observedEdges){
if(!el.isConnected){releaseEdge(el);continue;}
if(window.psnHasHiddenLayoutAncestor(el)|| window.psnIsFarCarouselRow(el)){
edgeSizes.delete(el);
edgeScrollSnapshots.delete(el);
continue;
}
const sizes=edgeSizes.get(el);
if(edgeDirections.get(el)?.main || !sizes || sizes.at < lastEdgeViewportResizeAt || edgesNeedingMeasure.has(el))scheduleEdge(el);
else scheduleEdge(el,false);
}
},'Scroll edges');
window.addEventListener('psn-main-interactivity-change',()=>{
if(document.hidden)return;
for(const el of observedEdges){
if(!el.isConnected)continue;
if(edgeSessionAllowed(el)){
resizeObserver?.observe(el);
scheduleEdge(el);
}else resizeObserver?.unobserve(el);
}
for(const el of observedLayoutBoundaries){
if(!el.isConnected)continue;
if(!edgeSessionAllowed(el)){resizeObserver?.unobserve(el);continue;}
try{resizeObserver?.observe(el,{box:'border-box'});}
catch(e){resizeObserver?.observe(el);}
}
});
document.addEventListener('focusin',event =>{
if(initialEdgeScanDone || document.hidden || !event.target?.closest)return;
const scope = event.target.closest('.ps5-overlay-screen.is-visible, .sys-modal-overlay.show, .modal-overlay.show');
if(scope)scan(scope);
});
const pendingRoots = new Set();
let pendingEdgeRemoval = false;
const pendingDetachedEdges=new Set();
let removedSubtreeProbes=0;
let pendingScanFrame = 0;
function isCoveredByQueuedAncestor(node,roots){
for(let ancestor = node.parentNode;ancestor;ancestor = ancestor.parentNode){
if(roots.has(ancestor))return true;
}
return false;
}
function flushEdgeChanges(){
pendingScanFrame = 0;
if(pendingEdgeRemoval){
pendingEdgeRemoval = false;
for(const el of observedEdges){
if(!el.isConnected)releaseEdge(el);
}
for(const el of observedLayoutBoundaries)if(!el.isConnected)releaseLayoutBoundary(el);
}else for(const el of pendingDetachedEdges)if(!el.isConnected){
releaseEdge(el);
if(observedLayoutBoundaries.has(el))releaseLayoutBoundary(el);
}
pendingDetachedEdges.clear();
const processed =[];
const start = performance.now();
let scanned = 0;
for(const root of pendingRoots){
processed.push(root);
if(root.isConnected && !isCoveredByQueuedAncestor(root,pendingRoots)){
scan(root);
scanned++;
}
if(scanned >= 12 || performance.now()- start >= 6)break;
}
for(const root of processed)pendingRoots.delete(root);
if(pendingRoots.size)pendingScanFrame = requestAnimationFrame(flushEdgeChanges);
}
function queueEdgeChange(root,removed = false){
if(!root ||(root.nodeType !== 1 && root.nodeType !== 11))return;
if(root.nodeType === 1 && window.psnIsAccentRevealWrapper?.(root))return;
if(removed){
if(root.isConnected || pendingEdgeRemoval || (!observedEdges.size&&!observedLayoutBoundaries.size))return;
if(isTransientEdgeRoot(root))return;
if(root.nodeType === 1 && !root.firstElementChild && !edgeBound.has(root)&&!observedLayoutBoundaries.has(root))return;
// Most removed cards contain no scroll surface. Probe only the detached
// subtree, using the registration marker (not its possibly changed classes).
// Keep one full sweep for large batches where a document-wide pass is cheaper.
if(++removedSubtreeProbes>24)pendingEdgeRemoval=true;
else{
if(edgeBound.has(root)||observedLayoutBoundaries.has(root))pendingDetachedEdges.add(root);
if(root.nodeType!==1||root.firstElementChild)root.querySelectorAll('[data-psn-edge-tracked]').forEach(el=>pendingDetachedEdges.add(el));
if(!pendingDetachedEdges.size)return;
}
}else{
if(!root.isConnected || pendingRoots.has(root))return;
if(isTransientEdgeRoot(root))return;
if(root.nodeType === 1 && !root.firstElementChild && !root.matches(edgeDiscoverySelector))return;
if(isCoveredByQueuedAncestor(root,pendingRoots))return;
pendingRoots.add(root);
}
if(!pendingScanFrame)pendingScanFrame = requestAnimationFrame(flushEdgeChanges);
}
// Child-list mutations within an inactive, inline-hidden subview cannot
// change the parent view's scroll extent. Still invalidate/discover its own
// nested scrollers; do not suppress ResizeObserver visibility transitions.
const psnHiddenSubviewOwners=new Map([
['subview-monitor','view-library'],['subview-games','view-library'],
['subview-files','view-library'],['subview-favs','view-library'],
['subview-online-featured','view-online'],['subview-online-revived','view-online'],
['subview-chat','view-chat'],['subview-messages','view-chat'],
['subview-friends','view-chat'],['subview-activity','view-chat'],['subview-play-together','view-chat']
]);
const psnSubviewDisplayOverrides=new Map([
['subview-friends','friends-mobile-scroll'],['subview-activity','activity-mobile-scroll'],
['subview-play-together','play-together-mobile-scroll']
]);
function isPsnHiddenSubviewBoundary(el){
const owner=psnHiddenSubviewOwners.get(el.id),parent=el.parentElement;
if(!owner||parent?.id!==owner||!parent.classList.contains('view-section')||parent.parentElement?.id!=='scroll-area')return false;
// Mobile social rules can override inline display:none with !important.
const override=psnSubviewDisplayOverrides.get(el.id);
return !override||!parent.classList.contains(override);
}
function refreshEdgeAncestors(node,seen,refresh=scheduleEdge,fromMutation=false){
let current = node && node.nodeType === 1 ? node:node?.parentElement;
while(current && current !== document.documentElement){
if(seen.has(current))break;
seen.add(current);
if(edgeBound.has(current)){
refresh(current);
}
if(current.style?.display==='none'){
if(current.classList?.contains('view-section')&&current.parentElement?.id==='scroll-area')break;
if(fromMutation&&isPsnHiddenSubviewBoundary(current))break;
}
if(observedLayoutBoundaries.has(current)){
break;
}
// Card-local childList changes still discover and refresh nested edges.
// The already observed active grid supplies any actual size change; a
// direct grid childList mutation does not enter this branch.
if(fromMutation&&current.classList?.contains('game-card')&&window.psnDeferMainGridCardBounds?.(current))break;
current = current.parentElement;
}
}
function handleScrollEdgeMutations(records){
if(!initialEdgeScanDone)return;
removedSubtreeProbes=0;
const refreshedAncestors = new Set();
const checkedTargets = new Map();
const previewSurfaces = new Map();
for(const record of records){
const target = record.target;
const added=record.addedNodes,removed=record.removedNodes;
const changeCount=added.length+removed.length;
// Counters and labels often replace text nodes. They still invalidate
// scroll extents but never need element discovery or preview selectors.
const onlyText=changeCount>0&&changeCount<=2&&added.length<=1&&removed.length<=1&&
 (!added.length||added[0].nodeType===3)&&(!removed.length||removed[0].nodeType===3);
let hoverVisualOnly = false;
if(!onlyText&&changeCount > 0 && changeCount <= 4){
let previewSurface=previewSurfaces.get(target);
if(previewSurface===undefined){
previewSurface=target.nodeType === 1 && target.matches('.game-img-container, #game-modal .modal-cover-wrapper, [data-psn-gameplay-parking]');
previewSurfaces.set(target,previewSurface);
}
hoverVisualOnly = true;
for(const nodes of[added,removed]){
for(const node of nodes){
if(node.nodeType === 1 &&(node.matches('[data-psn-transient-visual="1"], [data-psn-gameplay-parking]')||
(previewSurface && node.matches('video.psn-gameplay-preview-video, .psn-gameplay-preview-progress'))))continue;
hoverVisualOnly = false;
break;
}
if(!hoverVisualOnly)break;
}
}
if(hoverVisualOnly || window.psnIsMarqueeVisualMutation?.(record))continue;
let skip = checkedTargets.get(target);
if(skip === undefined){
skip = target.nodeType === 1 && !!target.closest(transientEdgeSelector);
checkedTargets.set(target,skip);
if(!skip&&target.isConnected)refreshEdgeAncestors(target,refreshedAncestors,scheduleEdge,true);
}
if(skip||onlyText)continue;
let grouped=false;
if(added.length>=12&&target.nodeType===1&&target.isConnected){
 const children=target.childElementCount;
 const threshold=Math.max(12,Math.ceil(children/2));
 if(threshold<=added.length){
  let count=0;
  for(const node of added){
   if(node.nodeType!==1||node.parentElement!==target||isTransientEdgeRoot(node))continue;
   if(++count>=threshold){queueEdgeChange(target);grouped=true;break;}
  }
 }
}
for(const node of added){
if(node.nodeType !== 1 && node.nodeType !== 11)continue;
if(!grouped || node.parentElement !== target)queueEdgeChange(node);
}
// Once a sweep is queued it covers the remaining removals in this batch.
if(!pendingEdgeRemoval)for(const node of removed){
 if(node.nodeType===1||node.nodeType===11)queueEdgeChange(node,true);
 if(pendingEdgeRemoval)break;
}
}
}
const rootObserver = new MutationObserver(handleScrollEdgeMutations);
const observeRootWhenVisible =()=>{
rootObserver.disconnect();
if(!document.hidden && document.documentElement){
rootObserver.observe(document.documentElement,{childList:true,subtree:true});
}
};
observeRootWhenVisible();
document.addEventListener('visibilitychange',()=>{
observeRootWhenVisible();
if(document.hidden){
if(pendingScrollbarActivityFrame)window.psnCancelScrollFrame(pendingScrollbarActivityFrame);
flushScrollbarActivity()();
cancelRecentEntryNative();
for(const el of nativeHorizontalPending.keys())cancelNativeHorizontal(el);
clearRestoreNativeEdges();
resizeObserver?.disconnect();
for(const el of observedEdges)if(el.__revivedVirtualData)window.psnRevivedObserveRangeWidth?.(el,null);
if(pendingScanFrame)cancelAnimationFrame(pendingScanFrame);
if(pendingEdgeFrame)window.psnCancelScrollFrame(pendingEdgeFrame);
if(pendingMainEdgeFrame)window.psnCancelScrollFrame(pendingMainEdgeFrame);
pendingScanFrame = pendingEdgeFrame = pendingMainEdgeFrame = 0;
pendingRoots.clear();
pendingEdges.clear();
activeEdgeReads.clear();
deferredEdges.clear();
pendingEdgeRemoval = false;
pendingDetachedEdges.clear();
return;
}
if(initialEdgeScanDone){
pendingEdgeRemoval = true;
queueEdgeChange(document.documentElement);
}
for(const el of observedEdges){
if(!el.isConnected || !edgeSessionAllowed(el))continue;
if(resizeObserver && !edgeDirections.get(el)?.main){
edgeSizes.delete(el);
edgeScrollSnapshots.delete(el);
edgesNeedingMeasure.add(el);
if(!isEdgeLayoutHidden(el)&& !window.psnIsFarCarouselRow(el)){
restoreNativePending.add(el);
pendingEdges.delete(el);
activeEdgeReads.delete(el);
deferredEdges.delete(el);
}
resizeObserver.observe(el);
}else{
resizeObserver?.observe(el);
scheduleEdge(el);
}
}
if(restoreNativePending.size){
clearTimeout(restoreNativeTimer);
restoreNativeTimer=setTimeout(()=>{
restoreNativeTimer=0;
const pending=Array.from(restoreNativePending);
restoreNativePending.clear();
if(!document.hidden)for(const el of pending)if(el.isConnected && edgeBound.has(el))scheduleEdge(el);
},450);
}
for(const el of observedLayoutBoundaries){
if(!el.isConnected){releaseLayoutBoundary(el);continue;}
if(!edgeSessionAllowed(el))continue;
try{resizeObserver?.observe(el,{box:'border-box'});}
catch(e){resizeObserver?.observe(el);}
}
},{passive:true});
})();
(function initPsnUiPolish(){
let tooltip = null;
let tooltipTarget = null;
let tooltipTimer = 0;
let tooltipPositionFrame = 0;
let tooltipPreparing = false;
function ensureTooltip(target){
// Modal dialogs are in the browser top layer, above every body z-index.
const host=target.closest('dialog[open]')||document.body;
if(!tooltip){
tooltip = document.createElement('div');
tooltip.className = 'psn-tooltip-bubble';
tooltip.setAttribute('role','tooltip');
tooltip.setAttribute('aria-hidden','true');
}
if(tooltip.parentNode!==host)host.appendChild(tooltip);
return tooltip;
}
function getTooltipText(target){
return String(
target?.getAttribute?.('title')||
target?.dataset?.psnTooltipTitle ||
''
).trim();
}
function storeAndSuppressNativeTitle(target,text){
if(!target || !text)return;
if(!target.dataset.psnTooltipTitle)target.dataset.psnTooltipTitle = text;
if(target.hasAttribute('title'))target.removeAttribute('title');
}
function restoreNativeTitle(target){
if(!target)return;
const saved = String(target.dataset.psnTooltipTitle || '').trim();
if(saved && !target.hasAttribute('title'))target.setAttribute('title',saved);
delete target.dataset.psnTooltipTitle;
}
function positionTooltip(target){
if(!target?.isConnected){
if(target && target === tooltipTarget)hideTooltip(target,true);
return;
}
const bubble = tooltip;
if(!bubble?.isConnected ||(!tooltipPreparing && !bubble.classList.contains('show')))return;
const rect = target.getBoundingClientRect();
const tip = bubble.getBoundingClientRect();
let left = rect.left +(rect.width - tip.width)/ 2;
left = Math.max(8,Math.min(left,window.innerWidth - tip.width - 8));
let top = rect.top - tip.height - 8;
if(top < 8)top = Math.min(window.innerHeight - tip.height - 8,rect.bottom + 8);
const leftStyle = `${Math.round(left)}px`,topStyle = `${Math.round(top)}px`;
if(bubble.style.left !== leftStyle)bubble.style.left = leftStyle;
if(bubble.style.top !== topStyle)bubble.style.top = topStyle;
}
function scheduleTooltipPosition(){
if(tooltipPositionFrame)return;
const measure =()=>{
tooltipPositionFrame = 0;
if(!tooltipTarget)return;
positionTooltip(tooltipTarget);
if(tooltipPreparing && tooltip?.isConnected){
tooltipPreparing = false;
tooltip.style.visibility = '';
tooltip.classList.add('show');
tooltip.setAttribute('aria-hidden','false');
}
};
if(tooltipPreparing){
tooltipPositionFrame = requestAnimationFrame(()=>{
tooltipPositionFrame = requestAnimationFrame(measure);
});
}else tooltipPositionFrame = requestAnimationFrame(measure);
}
function showTooltip(target,immediate = false){
const text = getTooltipText(target);
if(!text)return;
clearTimeout(tooltipTimer);
if(tooltipTarget && tooltipTarget !== target){
if(tooltipPreparing)hideTooltip(tooltipTarget,true);
else restoreNativeTitle(tooltipTarget);
}
tooltipTarget = target;
window.addEventListener('scroll',hideTooltipOnScroll,{passive:true,capture:true});
storeAndSuppressNativeTitle(target,text);
const reveal =()=>{
tooltipTimer = 0;
if(tooltipTarget !== target)return;
if(!target.isConnected){hideTooltip(target,true);return;}
const bubble = ensureTooltip(target);
if(tooltipPositionFrame)cancelAnimationFrame(tooltipPositionFrame);
tooltipPositionFrame = 0;
tooltipPreparing = true;
bubble.style.visibility = 'hidden';
bubble.classList.remove('show');
bubble.textContent = text;
scheduleTooltipPosition();
};
tooltipTimer = setTimeout(reveal,immediate ? 0:230);
}
function hideTooltipOnScroll(){
hideTooltip(null,true);
}
function hideTooltip(target = null,restore = true){
if(!tooltipTarget && !tooltipTimer)return;
if(target && tooltipTarget && target !== tooltipTarget)return;
window.removeEventListener('scroll',hideTooltipOnScroll,true);
clearTimeout(tooltipTimer);
tooltipTimer = 0;
if(tooltipPositionFrame)cancelAnimationFrame(tooltipPositionFrame);
tooltipPositionFrame = 0;
tooltipPreparing = false;
const previous = tooltipTarget;
tooltipTarget = null;
if(tooltip){
tooltip.style.visibility = '';
tooltip.classList.remove('show');
tooltip.setAttribute('aria-hidden','true');
}
if(restore && previous)restoreNativeTitle(previous);
}
document.addEventListener('pointerover',event =>{
if(event.pointerType === 'touch')return;
const target = event.target?.closest?.('[title]');
if(!target)return;
if(event.relatedTarget && target.contains(event.relatedTarget))return;
showTooltip(target,false);
},{passive:true});
document.addEventListener('pointerout',event =>{
const target = tooltipTarget;
if(!target)return;
if(event.relatedTarget && target.contains(event.relatedTarget))return;
if(target.matches(':focus-visible'))return;
hideTooltip(target,true);
},{passive:true});
document.addEventListener('focusin',event =>{
const target = event.target?.closest?.('[title],[data-psn-tooltip-title]');
if(target)showTooltip(target,true);
});
document.addEventListener('focusout',event =>{
const target = tooltipTarget;
if(!target)return;
if(target.matches(':hover')&& window.matchMedia?.('(hover:hover) and (pointer:fine)')?.matches)return;
hideTooltip(target,true);
});
window.addEventListener('resize',()=>{
if(!tooltipTarget || !tooltip?.classList.contains('show'))return;
scheduleTooltipPosition();
},{passive:true});
document.addEventListener('close',event=>{
if(tooltipTarget && event.target?.contains?.(tooltipTarget))hideTooltip(null,true);
},true);
document.addEventListener('click',()=> hideTooltip(null,true),{capture:true,passive:true});
const actionSelector =[
'.btn-mini-round',
'.btn-mini',
'.ps5-pill-btn',
'.admin-action-btn',
'.console-sensitive-toggle',
'.collection-surprise-btn',
'.notification-dismiss-all-btn'
].join(',');
const actionTapAnimations = new WeakMap();
document.addEventListener('click',event =>{
const action = event.target?.closest?.(actionSelector);
if(!action || action.disabled || action.getAttribute('aria-disabled')=== 'true')return;
const icon = action.querySelector('i');
if(!icon || window.matchMedia?.('(prefers-reduced-motion: reduce)').matches)return;
if(typeof icon.animate !== 'function'){
icon.classList.remove('psn-action-icon-tap');
requestAnimationFrame(()=> icon.classList.add('psn-action-icon-tap'));
setTimeout(()=> icon.classList.remove('psn-action-icon-tap'),220);
return;
}
actionTapAnimations.get(icon)?.cancel();
icon.style.transformOrigin = 'center';
const animation = icon.animate([
{transform:'scale(1) rotate(0deg)',offset:0},
{transform:'scale(.76) rotate(-5deg)',offset:.38},
{transform:'scale(1.10) rotate(2deg)',offset:.72},
{transform:'scale(1) rotate(0deg)',offset:1}
],{duration:180,easing:'cubic-bezier(.2,.8,.2,1)'});
actionTapAnimations.set(icon,animation);
},{passive:true});
const softRefreshSelector =[
'.social-list',
'.profile-list-modal-scroll',
'.admin-metadata-list'
].join(',');
const ownGridMotionSelector = '#database-grid,#wishlist-grid,#ps3-local-grid,#ps3-favs-grid,#friends-list-grid,#trophy-grid-container,#psn-franchise-grid,#social-play-together-list,#friend-activity-list,#notification-center-list';
const softRefreshSignatures = new WeakMap();
const softRefreshKeyNodes = new WeakMap();
const softRefreshAnimations = new WeakMap();
function getSoftRefreshSignature(container){
const parts =[String(container.childElementCount)];
for(const child of container.children){
let keyed = softRefreshKeyNodes.get(child);
if(!keyed ||(keyed !== child && !child.contains(keyed))){
keyed = child.matches?.('[data-content-id],[data-copy-title-id],[data-download-key],[data-game-title]')
? child
:child.querySelector?.('[data-content-id],[data-copy-title-id],[data-download-key],[data-game-title]');
if(keyed)softRefreshKeyNodes.set(child,keyed);
}
parts.push(
keyed?.dataset?.contentId ||
keyed?.dataset?.copyTitleId ||
keyed?.dataset?.downloadKey ||
keyed?.dataset?.gameTitle ||
child.id ||
String(child.textContent || '').trim().replace(/\s+/g,' ').slice(0,96)
);
}
return parts.join('\u001f');
}
function rememberSoftRefreshTargets(scope = document){
scope.querySelectorAll(softRefreshSelector).forEach(container =>{
if((container.matches(ownGridMotionSelector)|| container.querySelector(ownGridMotionSelector))|| !container.children.length)return;
softRefreshSignatures.set(container,getSoftRefreshSignature(container));
});
}
function refreshTargetsIn(scope,visited,reducedMotion){
scope.querySelectorAll(softRefreshSelector).forEach(container =>{
if((container.matches(ownGridMotionSelector)|| container.querySelector(ownGridMotionSelector))|| visited.has(container))return;
visited.add(container);
if(!container.children.length || container.offsetParent === null)return;
const nextSignature = getSoftRefreshSignature(container);
const previousSignature = softRefreshSignatures.get(container);
softRefreshSignatures.set(container,nextSignature);
if(previousSignature === undefined || previousSignature === nextSignature)return;
if(reducedMotion)return;
if(typeof container.animate !== 'function'){
container.classList.remove('psn-soft-content-refresh');
requestAnimationFrame(()=> container.classList.add('psn-soft-content-refresh'));
setTimeout(()=> container.classList.remove('psn-soft-content-refresh'),220);
return;
}
softRefreshAnimations.get(container)?.cancel();
const animation = container.animate([{opacity:.76},{opacity:1}],{duration:180,easing:'ease-out'});
softRefreshAnimations.set(container,animation);
});
}
const pendingSoftRefreshOrigins = new Set();
let softRefreshFrame = 0;
function scheduleSoftRefresh(origin){
pendingSoftRefreshOrigins.add(origin);
if(softRefreshFrame)return;
softRefreshFrame = requestAnimationFrame(()=>{
softRefreshFrame = 0;
const scopes = new Set();
for(const control of pendingSoftRefreshOrigins){
if(!control.isConnected)continue;
scopes.add(control.closest('.view-section,[id^="subview-"],.sys-modal-body')|| document);
}
pendingSoftRefreshOrigins.clear();
if(!scopes.size)return;
const visited = new Set();
const reducedMotion = window.matchMedia?.('(prefers-reduced-motion: reduce)').matches;
if(scopes.has(document))refreshTargetsIn(document,visited,reducedMotion);
else for(const scope of scopes)refreshTargetsIn(scope,visited,reducedMotion);
});
}
requestAnimationFrame(()=> rememberSoftRefreshTargets(document));
document.addEventListener('change',event =>{
const control = event.target;
if(!control?.matches?.('select,input[type="checkbox"],input[type="radio"]'))return;
if(!control.closest('.browse-toolbar,.filter-checkboxes,.profile-list-toolbar,.admin-metadata-toolbar'))return;
scheduleSoftRefresh(control);
});
document.addEventListener('click',event =>{
const control = event.target?.closest?.('.letter-btn,[id$="-sort-btn"]');
if(!control)return;
scheduleSoftRefresh(control);
},{passive:true});
})();
