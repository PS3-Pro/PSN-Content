
(function(){
'use strict';
const emojis =['👍','❤️','😂','😮','😢','🔥'];
function socialReactionToneAttr(reaction){return emojis.includes(reaction)?` data-psn-reaction="${esc(reaction)}"`:'';}
function setSocialReactionTone(element,reaction){
if(!element)return;
if(emojis.includes(reaction))element.setAttribute('data-psn-reaction',reaction);
else element.removeAttribute('data-psn-reaction');
}
const state ={posts:[],before:null,filter:'all',loaded:false,loading:false,stale:false,inflightMode:null,inflightOwner:null,activeRequest:0,
owner:'',counts:null,countRefreshTimer:0,countRefreshSerial:0,countRefreshFlight:null,countRefreshQueued:false,openComments:new Set(),comments:new Map(),pendingImages:[],pendingPlaying:null,uploading:false,
socket:null,refreshTimer:0,requestSerial:0,infiniteObserver:null,scrollFallback:null,editId:null,
modalPostId:null,modalOpener:null,modalRequest:0,replyThreads:new Map(),pendingReactions:new Set(),postRefreshTimers:new Map(),postRefreshInFlight:new Map(),postRefreshDirty:new Set(),removingPosts:new Map(),removingComments:new Map(),focusReportedCommentId:null};
const SOCIAL_FILTER_CACHE_MS=60000;
const socialFilterCache=new Map();
let socialFeedFetchedAt=0;
let socialFriendsKeyCache=null;
function socialFriendsCacheKey(){
const list=window.friendsList;
if(!Array.isArray(list)){socialFriendsKeyCache=null;return '';}
const prior=socialFriendsKeyCache;
if(prior&&prior.raw.length===list.length){
let i=0;
for(;i<list.length;i++)if(!(i in list)||(list[i]?.name||list[i]||'')!==prior.raw[i])break;
if(i===list.length)return prior.key;
}
const raw=new Array(list.length);
let cacheable=true;
const names=list.map((friend,i)=>{
const value=friend?.name||friend||'';
raw[i]=value;
if(typeof value!=='string')cacheable=false;
return String(value).trim().toLowerCase();
});
for(let i=0;cacheable&&i<raw.length;i++)if(!(i in raw))cacheable=false;
const key=names.sort().join('\u001f');
socialFriendsKeyCache=cacheable?{raw,key}:null;
return key;
}
function saveSocialFilterSnapshot(fresh=false){
if(!state.loaded)return;
const previous=socialFilterCache.get(state.filter);
socialFilterCache.set(state.filter,{
posts:state.posts.slice(),before:state.before,
at:fresh?Date.now():(socialFeedFetchedAt||previous?.at||0),
friendsKey:state.filter==='friends'?(fresh?socialFriendsCacheKey():(previous?.friendsKey??socialFriendsCacheKey())):'',
dirty:!fresh&&(state.stale||!!previous?.dirty)
});
}
function invalidateSocialFilterSnapshots(kind='',postId='',author=''){
for(const[filter,snapshot]of socialFilterCache){
if(kind==='delete'&&postId)snapshot.posts=snapshot.posts.filter(post=>post.id!==postId);
if(kind==='post'&&author){
if(filter==='mine'&&author!==identity())continue;
if(filter==='friends'&&!socialIsFriend(author))continue;
}
if(kind==='post'||kind==='delete'||kind==='pin'||!postId||snapshot.posts.some(post=>post.id===postId))snapshot.dirty=true;
}
}
const unseen={socket:null,owner:'',serial:0,seen:'0',newest:'0',postEpoch:0,active:false,ready:false,marking:false,markSeq:0,markTimer:0,retryTimer:0,readTimer:0,readSocketId:null,readPostEpoch:0,readRetryTimer:0,readRetries:0};
function socialSessionReady(){
const socket=typeof socketChat==='undefined'?null:socketChat;
const name=identity();
return !!(name&&socket?.connected&&socket.__psnGlobalAuthenticatedName===name);
}
const newer=(a,b)=>{try{return BigInt(s(a||'0'))>BigInt(s(b||'0'));}catch(e){return false;}};
let socialUnseenDots=[];
function paintUnseen(){
const hidden=visible()||!unseen.active||!unseen.ready||unseen.owner!==identity()||!socialSessionReady();
if(socialUnseenDots.length!==3||socialUnseenDots.some(dot=>!dot.isConnected))socialUnseenDots=Array.from(document.querySelectorAll('.psn-social-unseen-dot'));
for(const dot of socialUnseenDots)if(dot.hidden!==hidden)dot.hidden=hidden;
}
// Sidebar total of Feed posts. Arrives with the unseen state, then is kept live
// by the post/delete broadcasts.
const sidebarTotal={value:null,key:'',serial:0,timer:0};
function setSidebarPostTotal(value){
if(value!==null&&!(Number.isInteger(value)&&value>=0))return;
sidebarTotal.value=window.psnSocialPostTotal=value;
window.setSidebarCountPill?.('social',value);
}
function refreshSidebarPostTotal(attempt=0){
if(!socialSessionReady())return;
const socket=socketChat,owner=identity(),key=`${owner}|${socket.id}`;
if(!attempt&&sidebarTotal.key===key)return;
sidebarTotal.key=key;
const serial=++sidebarTotal.serial;
clearTimeout(sidebarTotal.timer);
emitAcknowledged(socket,'social_feed_counts',{},9000).then(res=>{
if(serial!==sidebarTotal.serial||socket!==socketChat||identity()!==owner)return;
if(res.success&&res.counts)setSidebarPostTotal(res.counts.all);
else if(attempt<2)sidebarTotal.timer=setTimeout(()=>refreshSidebarPostTotal(attempt+1),[3000,10000][attempt]);
else sidebarTotal.key='';
});
}
function resetSidebarPostTotal(){
sidebarTotal.serial++;sidebarTotal.key='';clearTimeout(sidebarTotal.timer);
setSidebarPostTotal(null);
}
let socialVisit=null,viewBatchTimer=0;
const viewedIds=new Set(),pendingViews=new Set();
function pendingKey(){return 'psn_social_pending_views:'+encodeURIComponent(unseen.owner);}
function persistPendingViews(){
if(!unseen.owner)return;
try{
if(pendingViews.size)localStorage.setItem(pendingKey(),JSON.stringify([...pendingViews]));
else localStorage.removeItem(pendingKey());
}catch{}
}
function restorePendingViews(){
viewedIds.clear();pendingViews.clear();
if(!unseen.owner)return;
try{
const saved=JSON.parse(localStorage.getItem(pendingKey())||'[]');
if(Array.isArray(saved))for(const key of saved)if(idOf(key))pendingViews.add(String(key));
}catch{}
}
function applyReadState(res,epoch){
const last=s(res.lastSeen||'0');
if(newer(last,unseen.seen))unseen.seen=last;
for(const key of viewedIds)if(!newer(key,unseen.seen))viewedIds.delete(key);
for(const key of res.viewedIds||[])if(newer(key,unseen.seen))viewedIds.add(String(key));
if(epoch===unseen.postEpoch)unseen.newest=s(res.newest||'0');
unseen.active=newer(unseen.newest,unseen.seen)&&!viewedIds.has(unseen.newest);
paintUnseen();
}
function onOtherSocialRead(res){
if(!res?.success||res.owner!==identity()||res.owner!==unseen.owner)return;
applyReadState(res,unseen.postEpoch);
if(visible())syncVisitBadges();
}
function queueView(key){
pendingViews.add(key);
if(!viewBatchTimer)viewBatchTimer=setTimeout(flushViews,180);
}
function flushViews(){
clearTimeout(viewBatchTimer);viewBatchTimer=0;
if(!pendingViews.size)return;
persistPendingViews();
const socket=unseen.socket,owner=identity();
if(unseen.marking||!unseen.ready||owner!==unseen.owner||!socket?.connected||!socialSessionReady())return;
const ids=[...pendingViews].slice(0,64),epoch=unseen.postEpoch,seq=++unseen.markSeq;
unseen.marking=true;
const complete=res=>{
if(seq!==unseen.markSeq||owner!==unseen.owner||socket!==unseen.socket)return;
unseen.markSeq++;unseen.marking=false;
clearTimeout(unseen.markTimer);clearTimeout(unseen.retryTimer);
if(res?.success){
for(const id of ids)pendingViews.delete(id);
persistPendingViews();
applyReadState(res,epoch);
if(epoch!==unseen.postEpoch)refreshUnseen();
if(pendingViews.size)flushViews();
}else if(socket.connected)unseen.retryTimer=setTimeout(flushViews,5000);
};
unseen.markTimer=setTimeout(()=>complete(null),10000);
try{socket.emit('social_unseen_mark',{ids},complete);}catch{complete(null);}
}
window.addEventListener('pagehide',flushViews);
document.addEventListener('visibilitychange',()=>{
if(document.hidden){freshObserver?.disconnect();freshObserver=null;flushViews();return;}
if(visible()&&socialVisit)watchFreshPosts(feed()?.children||[]);
});
function postIsNew(post){
return !!socialVisit&&post.author!==socialVisit.owner&&newer(post.id,unseen.seen)&&!viewedIds.has(String(post.id))&&!pendingViews.has(String(post.id));
}
function socialPostLabels(post){
const fresh=postIsNew(post);
if(!fresh&&!post.pinnedAt)return '';
return `<span class="psn-post-labels">${fresh?'<span class="psn-social-new-badge"><i class="fas fa-star" aria-hidden="true"></i> UNREAD</span>':''}${post.pinnedAt?'<span class="psn-social-pinned-label"><i class="fas fa-thumbtack" aria-hidden="true"></i> Pinned post</span>':''}</span>`;
}
let freshObserver=null;
const freshShown=new Set(),freshTimers=new Map();
function clearFreshPost(card){
clearTimeout(freshTimers.get(card));
freshTimers.delete(card);
card.classList.remove('psn-post-fresh');
card.querySelector('.psn-fresh-sweep')?.remove();
}
function resetFreshPosts(){
freshObserver?.disconnect();freshObserver=null;
for(const card of freshTimers.keys())clearFreshPost(card);
freshShown.clear();
}
function watchFreshPosts(rows){
if(!socialVisit||document.hidden||typeof IntersectionObserver!=='function')return;
for(const card of rows){
const id=card.dataset.socialPost;
if(!id||freshShown.has(id)||!card.querySelector('.psn-social-new-badge'))continue;
freshObserver??=new IntersectionObserver((entries,observer)=>{
if(observer!==freshObserver||!visible()||document.hidden||socialVisit?.owner!==identity())return;
for(const entry of entries){
const row=entry.target,key=row.dataset.socialPost;
if(!entry.isIntersecting||!row.isConnected||entry.intersectionRect.height<=0||entry.intersectionRect.width<=0)continue;
observer.unobserve(row);
if(freshShown.has(key)||!row.querySelector('.psn-social-new-badge'))continue;
freshShown.add(key);
queueView(key);
freshTimers.set(row,setTimeout(()=>{
clearFreshPost(row);
const badge=row.querySelector('.psn-social-new-badge');
if(!badge)return;
const remove=()=>{const labels=badge.parentElement;badge.remove();if(labels&&!labels.childElementCount)labels.remove();};
if(socialEntryMotion.matches||!badge.animate)remove();
else badge.animate([{opacity:1},{opacity:0}],{duration:220,fill:'forwards'}).finished.then(remove,remove);
},4600));
if(row.classList.contains('is-new'))continue;
row.classList.add('psn-post-fresh');
if(!socialEntryMotion.matches)row.insertAdjacentHTML('beforeend','<span aria-hidden="true" class="psn-fresh-sweep"></span>');
}
},{threshold:[0,.001]});
freshObserver.observe(card);
}
}
function syncVisitBadges(){
const list=feed();if(!list)return;
const posts=new Map(state.posts.map(post=>[idOf(post.id),post]));
for(const card of list.children){
const post=posts.get(card.dataset.socialPost);if(!post||freshTimers.has(card))continue;
const bar=card.querySelector('.psn-social-actionbar');if(!bar)continue;
const old=bar.querySelector('.psn-post-labels');
if(!!old?.querySelector('.psn-social-new-badge')===postIsNew(post))continue;
old?.remove();
bar.insertAdjacentHTML('beforeend',socialPostLabels(post));
}
watchFreshPosts(list.children);
}
function resetUnseen(owner='',detach=false){
persistPendingViews();
clearTimeout(viewBatchTimer);viewBatchTimer=0;
if(owner!==unseen.owner){resetFreshPosts();socialVisit=null;}
unseen.serial++;unseen.markSeq++;unseen.marking=false;
clearTimeout(unseen.markTimer);unseen.markTimer=0;
clearTimeout(unseen.retryTimer);unseen.retryTimer=0;
clearTimeout(unseen.readTimer);unseen.readTimer=0;
clearTimeout(unseen.readRetryTimer);unseen.readRetryTimer=0;unseen.readRetries=0;
unseen.owner=owner;unseen.ready=false;unseen.active=false;unseen.seen='0';unseen.newest='0';unseen.postEpoch=0;
restorePendingViews();
if(detach&&unseen.socket){
unseen.socket.off('auth_success',onGlobalSocialAuthenticated);
unseen.socket.off('social_feed_changed',onUnseenPost);unseen.socket.off('social_posts_seen',onOtherSocialRead);
unseen.socket=null;
}
paintUnseen();
}
function refreshUnseen(){
const socket=typeof socketChat==='undefined'?null:socketChat;
if(!socialSessionReady()||unseen.socket!==socket)return;
const owner=identity();
if(unseen.owner!==owner)resetUnseen(owner);
if(unseen.readTimer&&unseen.readSocketId===socket.id&&unseen.readPostEpoch===unseen.postEpoch)return;
clearTimeout(unseen.readTimer);unseen.readTimer=0;
clearTimeout(unseen.readRetryTimer);unseen.readRetryTimer=0;
const serial=++unseen.serial,postEpoch=unseen.postEpoch,socketId=socket.id;
unseen.readSocketId=socketId;unseen.readPostEpoch=postEpoch;
let settled=false;
const complete=res=>{
if(settled||serial!==unseen.serial||unseen.socket!==socket||unseen.owner!==owner||identity()!==owner||socket.id!==socketId||!socialSessionReady())return;
settled=true;
clearTimeout(unseen.readTimer);unseen.readTimer=0;
if(!res?.success){
if(socialSessionReady()&&res?.retryable!==false&&unseen.readRetries<3){
const hint=Math.max(0,Math.min(15000,Number(res?.retryAfterMs)||0));
const delay=Math.max([1000,2500,5000][unseen.readRetries++],hint+(hint?250:0))+Math.floor(Math.random()*250);
unseen.readRetryTimer=setTimeout(()=>{unseen.readRetryTimer=0;if(socialSessionReady()&&unseen.socket===socket&&socket.id===socketId&&identity()===owner)refreshUnseen();},delay);
}
return;
}
unseen.readRetries=0;
unseen.ready=true;
// A server without the total still gets the separate count request.
if(!Number.isInteger(res.total))refreshSidebarPostTotal();
else if(postEpoch===unseen.postEpoch||sidebarTotal.value===null)setSidebarPostTotal(res.total);
applyReadState(res,postEpoch);
if(visible()){
socialVisit={owner};
syncVisitBadges();
}
if(pendingViews.size)flushViews();
};
unseen.readTimer=setTimeout(()=>complete(null),25000);
try{socket.emit('social_unseen_get',{},complete);}catch(err){complete(null);}
}
function attachUnseen(){
const socket=typeof socketChat==='undefined'?null:socketChat;
if(!socket)return false;
if(unseen.socket!==socket){
resetUnseen('',true);
unseen.socket=socket;socket.on('auth_success',onGlobalSocialAuthenticated);socket.on('social_feed_changed',onUnseenPost);socket.on('social_posts_seen',onOtherSocialRead);
}
if(socialSessionReady()&&unseen.owner!==identity())refreshUnseen();
return true;
}
window.psnSocialOnAuthenticatedSession=function(){
attachUnseen();
if(socialSessionReady()&&unseen.owner===identity()&&!unseen.ready&&!unseen.readTimer&&!unseen.readRetryTimer)refreshUnseen();
observeSocket();
};
function onGlobalSocialAuthenticated(data){
if(!data?.name)return;
setTimeout(()=>{
if(!socialSessionReady()||data.name!==identity())return;
if(visible()&&state.owner!==identity()){window.psnSocialOpen();return;}
unseen.readRetries=0;
refreshUnseen();
if(!visible())return;
observeSocket();
if(state.modalPostId&&state.openComments.has(state.modalPostId)){
socialCommentsRecoveryCount=0;
scheduleOpenSocialCommentsRefresh(state.modalPostId);
}
if(socialPendingOpenPost){const pending=socialPendingOpenPost;socialPendingOpenPost=null;window.psnSocialOpenPost(pending.id,pending.commentId,pending.commentIds);return;}
if(!state.loaded||state.stale||Date.now()-socialFeedFetchedAt>SOCIAL_FILTER_CACHE_MS)loadFeed(false,state.loaded,state.loaded);
},0);
}
function onUnseenPost(data){
if(!socialSessionReady()||unseen.socket!==socketChat||unseen.owner!==identity())return;
if(data?.kind==='post'||data?.kind==='delete'){
unseen.postEpoch++;
if(sidebarTotal.value!==null)setSidebarPostTotal(Math.max(0,sidebarTotal.value+(data.kind==='post'?1:-1)));
}
if(data?.kind==='delete'){
if(data.id&&s(data.id)===unseen.newest)refreshUnseen();
return;
}
if(data?.kind!=='post'||!data.id||data.author===identity())return;
if(newer(data.id,unseen.newest))unseen.newest=s(data.id);
if(!unseen.ready)return;
if(newer(data.id,unseen.seen)){unseen.active=true;paintUnseen();}
}
window.psnSocialOnLeft=function(){
flushViews();
resetFreshPosts();
socialVisit=null;socialDestinationSerial++;socialEntryReady?.(false);
pauseSocialLinkPreviews();stopSocialInfiniteFeed();
if(state.refreshTimer||state.countRefreshTimer||state.countRefreshFlight||state.postRefreshTimers.size||state.postRefreshInFlight.size)state.stale=true;
clearTimeout(state.refreshTimer);state.refreshTimer=0;
clearTimeout(state.countRefreshTimer);state.countRefreshTimer=0;
for(const timer of state.postRefreshTimers.values())clearTimeout(timer);
state.postRefreshTimers.clear();
paintUnseen();
};
window.psnSocialOnEntered=function(){
resetFreshPosts();
socialVisit=unseen.ready&&unseen.owner===identity()?{owner:unseen.owner}:null;
syncVisitBadges();
paintUnseen();
if(socialSessionReady()){
attachUnseen();
if(unseen.owner!==identity()||(!unseen.ready&&!unseen.readTimer&&!unseen.readRetryTimer)){unseen.readRetries=0;refreshUnseen();}
}
};
const view =()=> document.getElementById('view-social');
const feed =()=> document.getElementById('psn-social-feed');
// The feed cursor is authoritative when a cached count still includes removed posts.
const scrollCounts={feed:true};
window.psnSocialScrollCounts=()=>{
const rendered=state.posts.length;
const count=state.counts?.[state.filter]??(state.filter==='all'?sidebarTotal.value:null);
scrollCounts.rendered=rendered;
scrollCounts.total=state.before?Math.max(rendered,Number(count)||0):rendered;
scrollCounts.filter=state.filter;
return scrollCounts;
};
const identity =()=> String(localStorage.getItem('psn_username')|| '').trim();
const visible =()=>{const el=view();return !!el &&(el.style.display==='block' || el.style.display==='flex');};
const s = v => String(v == null ? '':v);
const esc = v => s(v).replace(/[&<>"']/g,psnEscapeHtmlEntity);
const idOf = v => /^\d{1,18}$/.test(s(v))? s(v):'';
const SOCIAL_RICH_PREFIX='[PSN_SOCIAL_RICH_V1]';
const socialFormatCommands=new Set(['bold','italic','underline','strikeThrough','insertUnorderedList','insertOrderedList']);
const socialAllowedTags=new Set(['B','STRONG','I','EM','U','S','STRIKE','DEL','UL','OL','LI','BR']);
function socialSafeHtml(raw){
const source=s(raw);
if(!source.startsWith(SOCIAL_RICH_PREFIX))return esc(source).replace(/\n/g,'<br>');
const template=document.createElement('template');template.innerHTML=source.slice(SOCIAL_RICH_PREFIX.length);
function clean(node){
if(node.nodeType===Node.TEXT_NODE)return esc(node.nodeValue);
if(node.nodeType!==Node.ELEMENT_NODE)return '';
if(['SCRIPT','STYLE','IFRAME','OBJECT','SVG','MATH','TEMPLATE'].includes(node.tagName))return '';
const inner=Array.from(node.childNodes).map(clean).join('');
if(!socialAllowedTags.has(node.tagName))return inner;
const tag=node.tagName.toLowerCase();
return tag==='br'?'<br>':`<${tag}>${inner}</${tag}>`;
}
return Array.from(template.content.childNodes).map(clean).join('');
}
function socialPlainText(raw){
const source=s(raw);
if(!source.startsWith(SOCIAL_RICH_PREFIX))return source;
const span=document.createElement('div');span.innerHTML=socialSafeHtml(source);
return(span.textContent||'').trim();
}
const socialPreviewResults=new Map();
const socialPreviewPending=new Map();
const socialPreviewConsumers=new Map();
const socialPreviewSkipped=Symbol('social-preview-detached');
let socialPreviewQueue=[],socialPreviewQueueHead=0;
let socialPreviewRequests=0;
let socialPreviewObserver=null,socialCommentPreviewObserver=null;
const socialPreviewViewportPending=new Map();
const socialPreviewObserverCounts=new Map();
function socialTrimUrlCandidate(raw){
let candidate=raw.replace(/[.,!?;:]+$/g,'');
if(!candidate.endsWith(')')&&!candidate.endsWith(']'))return candidate;
for(const[open,close]of[['(',')'],['[',']']]){
if(!candidate.endsWith(close))continue;
let excess=0;
for(const char of candidate){if(char===close)excess++;else if(char===open)excess--;}
let end=candidate.length;
while(excess>0&&candidate[end-1]===close){end--;excess--;}
if(end!==candidate.length)candidate=candidate.slice(0,end);
}
return candidate;
}
function socialValidateUrlCandidate(candidate){
try{const parsed=new URL(candidate);return /^(https?:)$/.test(parsed.protocol)&&candidate.length<=2048?parsed.href:'';}catch(e){return '';}
}
function socialFirstUrl(raw,sharedOnly=false){
const source=socialPlainText(raw);
if(!/https?:\/\//i.test(source))return '';
let first='';
for(const match of source.matchAll(/https?:\/\/[^\s<>"']+/ig)){
const url=socialValidateUrlCandidate(socialTrimUrlCandidate(match[0]));
if(!url)continue;
if(!first)first=url;
if(socialShareInfo(url))return url;
}
return sharedOnly?'':first;
}
function socialPostLinkId(url){
try{
const target=new URL(url);
return target.origin===location.origin&&target.pathname===location.pathname&&/^#social-post-(\d{1,18})$/.test(target.hash)?target.hash.slice(13):'';
}catch(err){return '';}
}
function socialYoutubeId(rawUrl){
try{
const parsed=new URL(rawUrl);
if(parsed.protocol!=='https:'&&parsed.protocol!=='http:')return '';
const hostname=parsed.hostname.toLowerCase();
const isShort=hostname==='youtu.be'||hostname==='www.youtu.be';
const isYoutube=['youtube.com','www.youtube.com','m.youtube.com','music.youtube.com','youtube-nocookie.com','www.youtube-nocookie.com'].includes(hostname);
if(!isShort&&!isYoutube)return '';
const segments=parsed.pathname.split('/').filter(Boolean);
let id='';
if(isShort)id=segments[0]||'';
else if(segments[0]==='watch')id=parsed.searchParams.get('v')||'';
else if(['shorts','embed','live','v'].includes(segments[0]))id=segments[1]||'';
return /^[A-Za-z0-9_-]{11}$/.test(id)?id:'';
}catch(e){return '';}
}
function socialYoutubePreview(url,id){
return `<div class="psn-social-preview-host" data-social-preview-url="${esc(url)}" data-social-preview-type="youtube"><button type="button" class="yt-video-card psn-social-youtube-card" data-social-youtube-id="${esc(id)}" aria-label="Watch YouTube video" title="Watch Video"><img class="yt-thumb" src="https://img.youtube.com/vi/${esc(id)}/mqdefault.jpg" alt="" loading="lazy" decoding="async"><span class="yt-play-overlay" aria-hidden="true"><i class="fas fa-play"></i></span><span class="yt-card-info"><span>Watch Video</span><i class="fab fa-youtube"></i></span></button></div>`;
}
const socialTranslationStates=new Map();
const socialTranslationCache=new Map();
function socialTranslationTarget(){
return typeof getChatTranslateTargetLang==='function'?getChatTranslateTargetLang():'pt';
}
function socialManualTranslateEnabled(){
const enabled=typeof window.isInterfaceAutoTranslateEnabled==='function'&&window.isInterfaceAutoTranslateEnabled();
const language=typeof window.getInterfaceTranslationTargetLang==='function'?window.getInterfaceTranslationTargetLang():'en';
return !(enabled&&language!=='en');
}
function socialTranslationKey(kind,id){return kind+':'+id;}
function socialTranslationState(kind,id,source){
const key=socialTranslationKey(kind,id);
const language=socialTranslationTarget();
let entry=socialTranslationStates.get(key);
if(!entry||entry.source!==source||entry.language!==language){
entry={source,language,active:false,html:'',loading:false,serial:0};
socialTranslationStates.set(key,entry);
if(socialTranslationStates.size>250){
for(const oldKey of socialTranslationStates.keys()){
if(oldKey!==key){socialTranslationStates.delete(oldKey);break;}
}
}
}
return entry;
}
function socialTranslationContent(kind,id,source){
const entry=socialTranslationState(kind,id,source);
return socialManualTranslateEnabled()&&entry.active&&entry.html?entry.html:socialLinkedHtml(source);
}
function socialTranslationButton(kind,id,source){
if(!socialPlainText(source).trim())return '';
const entry=socialTranslationState(kind,id,source);
const translated=socialManualTranslateEnabled()&&entry.active&&!!entry.html;
return `<button type="button" class="psn-social-translate-btn${kind==='post'?' psn-social-post-translate':''}${translated?' is-translated':''}" data-social-action="translate" data-social-kind="${kind}" data-id="${id}" data-no-translate="true" translate="no" aria-pressed="${translated}" aria-label="${translated?'Show original':'Translate'}" title="${translated?'Show original':'Translate'}"><i class="fas fa-language" aria-hidden="true"></i><span>${translated?'Show original':'Translate'}</span></button>`;
}
function socialTranslationReference(kind,id){
const source=kind==='post'?state.posts.find(post=>String(post.id)===id):socialFindComment(state.modalPostId,id);
const container=kind==='post'?feed()?.querySelector(`[data-social-post="${id}"]`):document.getElementById('psn-social-comments-modal')?.querySelector(`[data-social-comment="${id}"]`);
const content=container?.querySelector(kind==='post'?'.psn-social-body':'.psn-social-comment-text');
const button=container?.querySelector(`.psn-social-translate-btn[data-social-kind="${kind}"][data-id="${id}"]`);
return{source,content,button};
}
function socialPaintTranslation(kind,id,entry){
const{source,content,button}=socialTranslationReference(kind,id);
if(!source||!content||!button||String(source.text)!==entry.source)return;
const active=socialManualTranslateEnabled()&&entry.active&&!!entry.html;
content.innerHTML=active?entry.html:socialLinkedHtml(entry.source);
if(active&&entry.source.includes('http'))socialSyncSharedLinkLabels(content);
button.classList.toggle('is-translated',active);
button.classList.toggle('is-loading',entry.loading);
button.disabled=entry.loading;
const label=entry.loading?'Translating…':active?'Show original':'Translate';
const text=button.querySelector('span');if(text)text.textContent=label;
button.setAttribute('aria-label',label);button.setAttribute('aria-pressed',String(active));button.title=label;
const icon=button.querySelector('i');if(icon)icon.className=entry.loading?'fas fa-sync-alt':'fas fa-language';
}
async function toggleSocialTranslation(button){
if(!socialManualTranslateEnabled())return;
const kind=button.dataset.socialKind;
const id=idOf(button.dataset.id);
if(!id||(kind!=='post'&&kind!=='comment'))return;
const ref=socialTranslationReference(kind,id);
const source=s(ref.source?.text);
if(!source.trim()||!ref.content)return;
const entry=socialTranslationState(kind,id,source);
if(entry.loading)return;
if(entry.active){entry.active=false;socialPaintTranslation(kind,id,entry);return;}
if(entry.html){entry.active=true;socialPaintTranslation(kind,id,entry);return;}
const cacheKey=entry.language+'\u0000'+source;
const existing=socialTranslationCache.get(cacheKey);
if(existing){entry.html=existing;entry.active=true;socialPaintTranslation(kind,id,entry);return;}
if(typeof translateChatHtmlPreservingFormatting!=='function'){notify('Translator unavailable.',true);return;}
entry.loading=true;const serial=++entry.serial;
socialPaintTranslation(kind,id,entry);
const originalHtml=socialLinkedHtml(source);
try{
const result=await translateChatHtmlPreservingFormatting(ref.content,entry.language,{originalHtml});
if(entry.serial!==serial||socialTranslationStates.get(socialTranslationKey(kind,id))!==entry)return;
const detected=String(result?.detected||'auto').toLowerCase().split('-')[0];
if(detected===entry.language){entry.active=false;entry.html='';}
else{
entry.html=result.html;
entry.active=true;
socialTranslationCache.set(cacheKey,entry.html);
if(socialTranslationCache.size>120)socialTranslationCache.delete(socialTranslationCache.keys().next().value);
}
}catch(err){
if(entry.serial===serial){
const current=socialTranslationReference(kind,id);
if(current.button?.isConnected){
const status=typeof notify==='function'?notify:null;
if(status)status('Could not translate this text.',true);
}
}
}finally{
if(entry.serial===serial){entry.loading=false;socialPaintTranslation(kind,id,entry);}
}
}
function socialRestoreTranslationsOnAutoEnable(){
if(socialManualTranslateEnabled())return;
for(const[key,entry]of socialTranslationStates){
if(!entry.active&&!entry.loading)continue;
entry.serial++;entry.active=false;entry.loading=false;
const split=key.indexOf(':');if(split<0)continue;
socialPaintTranslation(key.slice(0,split),key.slice(split+1),entry);
}
}
function socialLinkedHtml(raw){
const source=s(raw);
if(!source.startsWith(SOCIAL_RICH_PREFIX)&&!/[<>&"'\r\0\u00a0]/.test(source)&&!/https?:\/\//i.test(source))return source.replace(/\n/g,'<br>');
const template=document.createElement('template');template.innerHTML=socialSafeHtml(source);
const walker=document.createTreeWalker(template.content,NodeFilter.SHOW_TEXT);
const nodes=[];while(walker.nextNode())nodes.push(walker.currentNode);
for(const node of nodes){
const value=node.textContent;const matcher=/https?:\/\/[^\s<>"']+/ig;
let match,last=0,fragment=null;
while((match=matcher.exec(value))){
const candidate=match[0];
const rawUrl=socialTrimUrlCandidate(candidate);
const trimmed=socialValidateUrlCandidate(rawUrl);
if(!trimmed)continue;
if(!fragment)fragment=document.createDocumentFragment();
const suffix=candidate.slice(rawUrl.length);
fragment.appendChild(document.createTextNode(value.slice(last,match.index)));
const anchor=document.createElement('a');anchor.href=trimmed;
anchor.className='psn-social-text-link';anchor.rel='noopener noreferrer nofollow';anchor.target='_blank';anchor.textContent=rawUrl;
const share=socialShareInfo(trimmed);
if(share){
anchor.classList.add('psn-social-internal-share-link');
anchor.dataset.socialSharedUrl=trimmed;
anchor.setAttribute('href','#');
anchor.setAttribute('data-no-translate','true');
anchor.setAttribute('translate','no');
anchor.removeAttribute('target');
anchor.removeAttribute('rel');
socialApplySharedLinkLabel(anchor,socialKnownSharedDescriptor(share));
}
fragment.appendChild(anchor);
if(suffix)fragment.appendChild(document.createTextNode(suffix));
last=match.index+candidate.length;
}
if(fragment){fragment.appendChild(document.createTextNode(value.slice(last)));node.replaceWith(fragment);}
}
return template.innerHTML;
}
function socialShareInfo(url){
const token=window.getPsnInternalShareKeyFromUrl?.(url)||'';
if(!token)return null;
const collection=window.getPsnCollectionShareFromUrl?.(url);
const hint=collection?{name:collection.name||getPsnSharedCollectionKindLabel(collection),category:collection.category||'games',collection}:window.getPsnContentShareDescriptorHintFromUrl?.(url);
return{token,hint,collection};
}
function socialKnownSharedDescriptor(share){
const cached=socialPreviewResults.get('share:'+share.token);
return cached?.value&&Date.now()-cached.at<10*60*1000?cached.value:share.hint;
}
function socialApplySharedLinkLabel(anchor,descriptor){
const name=typeof getChatInternalShareLabel==='function'?getChatInternalShareLabel(descriptor):s(descriptor?.name).trim();
anchor.textContent=name||'Shared Content';
if(descriptor?.category&&typeof getChatInternalShareCategoryColor==='function')
anchor.style.setProperty('--chat-share-color',getChatInternalShareCategoryColor(descriptor.category));
}
function socialSyncSharedLinkLabels(content,share,descriptor){
if(!content)return;
content.querySelectorAll('a.psn-social-internal-share-link[data-social-shared-url]').forEach(anchor=>{
const current=socialShareInfo(anchor.dataset.socialSharedUrl);
if(current&&(!share||current.token===share.token))
socialApplySharedLinkLabel(anchor,descriptor||socialKnownSharedDescriptor(current));
});
}
function socialPreviewCard(url,info){
const isShare=info?.kind==='shared',isPost=info?.kind==='post';
const title=s(info?.title||(isShare?'Shared PlayStation content':isPost?'Community publication':'Website link')).slice(0,170);
const desc=s(info?.description||(isShare?'Open Shared Content in PSN-Content.':'')).slice(0,220);
const site=s(info?.site||(isShare?'Shared Content':isPost?'PSN-Content':'External link')).slice(0,90);
const art=safeImage(info?.image);
const icon=isShare?'fab fa-playstation':isPost?'far fa-comments':'fas fa-link';
const linkAttr=isShare?'data-social-shared-url':isPost?'data-social-post-url':'';
return `<a href="${esc(url)}" class="psn-social-preview-card" target="_blank" rel="noopener noreferrer nofollow"${linkAttr?` ${linkAttr}="${esc(url)}"`:''}>
      <span class="psn-social-preview-art"><i class="${icon}" aria-hidden="true"></i>${art?`<img src="${esc(art)}" alt="" loading="lazy" decoding="async" onerror="this.remove()">`:''}</span>
      <span class="psn-social-preview-data"><span class="psn-social-preview-eyebrow">${esc(site)}</span><span class="psn-social-preview-title">${esc(title)}</span>${desc?`<span class="psn-social-preview-description">${esc(desc)}</span>`:''}</span>
    </a>`;
}
function socialPreviewSkeleton(){
return '<div class="psn-social-preview-card psn-social-preview-skeleton" aria-hidden="true"><span class="psn-social-preview-art"></span><span class="psn-social-preview-data"><span class="psn-social-skeleton-bar"></span><span class="psn-social-skeleton-bar"></span><span class="psn-social-skeleton-bar"></span></span></div>';
}
function socialSharedCover(descriptor){
if(!descriptor||(!descriptor.titleId&&!descriptor.contentId))return '';
if(typeof window.psnGetSharedContentCover==='function')return window.psnGetSharedContentCover(descriptor);
try{return typeof getItemCover==='function'?getItemCover({id:descriptor.titleId,titleId:descriptor.titleId,contentId:descriptor.contentId,region:descriptor.region},descriptor.category)||'':'';}catch(e){return '';}
}
function socialPreviewMarkup(raw,sharedOnly=false){
const url=socialFirstUrl(raw,sharedOnly);if(!url)return '';
const share=socialShareInfo(url),postId=socialPostLinkId(url);
const ytId=socialYoutubeId(url);
if(ytId)return socialYoutubePreview(url,ytId);
if(share){
const hint=socialKnownSharedDescriptor(share);
const cover=socialSharedCover(hint);
return `<div class="psn-social-preview-host" data-social-preview-url="${esc(url)}" data-social-preview-type="shared">${socialPreviewCard(url,{kind:'shared',title:hint?.name||'',description:share.collection?getPsnSharedCollectionKindLabel(share.collection):hint?.titleId||hint?.contentId||'',site:getPsnSharedCollectionHeading(share.collection)+' · '+s(hint?.category||'PSN-Content').replace(/_/g,' '),image:cover})}</div>`;
}
if(postId)return `<div class="psn-social-preview-host" data-social-preview-url="${esc(url)}" data-social-preview-type="post">${socialPreviewCard(url,{kind:'post',title:'View community publication',site:'PSN-Content · Social'})}</div>`;
const cached=socialPreviewResults.get('web:'+url);
const ready=cached&&Date.now()-cached.at<(cached.value?10*60*1000:60*1000);
return `<div class="psn-social-preview-host" data-social-preview-url="${esc(url)}" data-social-preview-type="external"${ready?' data-social-preview-wired="1"':''}>${ready?socialExternalPreviewCard(url,cached.value):socialPreviewSkeleton()}</div>`;
}
function socialPreviewMemo(key,value){
socialPreviewResults.delete(key);
socialPreviewResults.set(key,{value,at:Date.now()});
while(socialPreviewResults.size>110)socialPreviewResults.delete(socialPreviewResults.keys().next().value);
}
function pumpSocialPreviewQueue(){
while(socialPreviewRequests<2&&socialPreviewQueueHead<socialPreviewQueue.length){
const next=socialPreviewQueue[socialPreviewQueueHead];
socialPreviewQueue[socialPreviewQueueHead++]=null;
if(socialPreviewQueueHead===socialPreviewQueue.length){
socialPreviewQueue=[];socialPreviewQueueHead=0;
}else if(socialPreviewQueueHead>=64&&socialPreviewQueueHead*2>=socialPreviewQueue.length){
socialPreviewQueue=socialPreviewQueue.slice(socialPreviewQueueHead);socialPreviewQueueHead=0;
}
socialPreviewRequests++;
Promise.resolve().then(next.task).then(next.resolve,()=>next.resolve(null)).finally(()=>{socialPreviewRequests--;pumpSocialPreviewQueue();});
}
}
function socialPreviewEnqueue(task){
return new Promise(resolve=>{
socialPreviewQueue.push({task,resolve});
pumpSocialPreviewQueue();
});
}
function socialPreviewHasConsumer(consumers,accept){
if(document.hidden||!visible())return false;
for(const host of consumers){
if(host?.isConnected&&!host.closest('#psn-social-comments-modal[hidden]')&&accept(host))return true;
}
return false;
}
async function socialPreviewMetadata(url,host){
const key='web:'+url;
const cached=socialPreviewResults.get(key);
if(cached&&Date.now()-cached.at<(cached.value?10*60*1000:60*1000))return cached.value;
const existing=socialPreviewPending.get(key);
if(existing){
socialPreviewConsumers.get(key)?.add(host);
return existing;
}
const consumers=new Set([host]);
socialPreviewConsumers.set(key,consumers);
const pending=socialPreviewEnqueue(async()=>{
if(!socialPreviewHasConsumer(consumers,node=>node.dataset.socialPreviewUrl===url))return socialPreviewSkipped;
try{
const hostname=new URL(url).hostname.toLowerCase().replace(/^\[|\]$/g,'');
if(hostname==='localhost'||hostname.endsWith('.local')||hostname.endsWith('.internal')||/^127\./.test(hostname)||/^10\./.test(hostname)||/^192\.168\./.test(hostname)||/^172\.(1[6-9]|2\d|3[01])\./.test(hostname)||/^169\.254\./.test(hostname)||hostname==='::1'||hostname==='0.0.0.0')return null;
}catch(e){return null;}
if(typeof loadSharedLinkPreview==='function'&&typeof chatLinkPreviewCache!=='undefined'){
const result=await loadSharedLinkPreview(url,chatLinkPreviewCache);
return result&&!result.__previewFailedAt?result:null;
}
const controller=new AbortController();const timer=setTimeout(()=>controller.abort(),7000);
try{
const response=await fetch('https://api.microlink.io/?url='+encodeURIComponent(url),{signal:controller.signal});
if(!response.ok)return null;
const result=await response.json();
return result?.status==='success'&&result.data?result.data:null;
}catch(err){return null;}finally{clearTimeout(timer);}
}).then(value=>{if(value!==socialPreviewSkipped)socialPreviewMemo(key,value);return value;}).finally(()=>{
socialPreviewPending.delete(key);
socialPreviewConsumers.delete(key);
});
socialPreviewPending.set(key,pending);return pending;
}
async function socialPreviewSharedDescriptor(share,host){
const key='share:'+share.token;
const cached=socialPreviewResults.get(key);
if(cached&&Date.now()-cached.at<10*60*1000)return cached.value;
if(socialPreviewPending.has(key)){
socialPreviewConsumers.get(key)?.add(host);
return socialPreviewPending.get(key);
}
if(!socialSessionReady())return null;
const consumers=new Set([host]);
socialPreviewConsumers.set(key,consumers);
const pending=socialPreviewEnqueue(async()=>{
if(!socialPreviewHasConsumer(consumers,node=>socialShareInfo(node.dataset.socialPreviewUrl)?.token===share.token))return socialPreviewSkipped;
if(!socialSessionReady())return null;
if(window.isProfileLoaded===true&&typeof window.psnResolveSharedContentDescriptor==='function')
return window.psnResolveSharedContentDescriptor(share.token);
const result=await emitAcknowledged(typeof socketChat==='undefined'?null:socketChat,'resolve_content_share',{token:share.token},6500);
return result?.success?result.descriptor:null;
}).then(value=>{if(value&&value!==socialPreviewSkipped)socialPreviewMemo(key,value);return value;}).finally(()=>{
socialPreviewPending.delete(key);
socialPreviewConsumers.delete(key);
});
socialPreviewPending.set(key,pending);return pending;
}
async function hydrateSocialPreview(host){
if(!host?.isConnected)return;
const url=host.dataset.socialPreviewUrl;
const type=host.dataset.socialPreviewType;
if(!url||type==='post'||type==='youtube')return;
if(type==='shared'){
const share=socialShareInfo(url);if(!share)return;
const descriptor=share.collection?share.hint:share.hint?.name&&(share.hint.titleId||share.hint.contentId)?share.hint:await socialPreviewSharedDescriptor(share,host);
if(!host.isConnected||host.dataset.socialPreviewUrl!==url||!descriptor)return;
if(descriptor===socialPreviewSkipped){
delete host.dataset.socialPreviewWired;
if(visible()&&!document.hidden)hydrateSocialLinkPreviews(host);
return;
}
const category=s(descriptor.category||share.hint?.category||'').replace(/_/g,' ');
const image=socialSharedCover(descriptor);
host.innerHTML=socialPreviewCard(url,{kind:'shared',title:descriptor.name||share.hint?.name,description:share.collection?getPsnSharedCollectionKindLabel(share.collection):descriptor.titleId||descriptor.contentId||'Open this content in PSN-Content',site:getPsnSharedCollectionHeading(share.collection)+' · '+category,image});
const content=host.parentElement?.querySelector(':scope > .psn-social-body, :scope > .psn-social-comment-text');
socialSyncSharedLinkLabels(content,share,descriptor);
void window.psnMountSharedPreviewArtwork?.(host.querySelector('.psn-social-preview-art'),descriptor,share.collection);
return;
}
const metadata=await socialPreviewMetadata(url,host);
if(!host.isConnected||host.dataset.socialPreviewUrl!==url)return;
if(metadata===socialPreviewSkipped){
delete host.dataset.socialPreviewWired;
if(visible()&&!document.hidden)hydrateSocialLinkPreviews(host);
return;
}
host.innerHTML=socialExternalPreviewCard(url,metadata);
}
function socialExternalPreviewCard(url,metadata){
const hostname=(()=>{try{return new URL(url).hostname.replace(/^www\./,'');}catch(e){return 'External link';}})();
return socialPreviewCard(url,{kind:'external',site:hostname,title:metadata?.title||hostname,description:metadata?.description||'',image:metadata?.image?.url});
}
function disconnectIdleSocialPreviewObserver(observer){
if(!observer||socialPreviewObserverCounts.has(observer))return;
observer.disconnect();
if(socialPreviewObserver===observer)socialPreviewObserver=null;
if(socialCommentPreviewObserver===observer)socialCommentPreviewObserver=null;
}
function releaseSocialPreviewHost(host,rearm=false){
const observer=socialPreviewViewportPending.get(host);
if(!observer)return;
socialPreviewViewportPending.delete(host);
observer.unobserve(host);
const remaining=(socialPreviewObserverCounts.get(observer)||1)-1;
if(remaining>0)socialPreviewObserverCounts.set(observer,remaining);
else socialPreviewObserverCounts.delete(observer);
if(rearm)delete host.dataset.socialPreviewWired;
disconnectIdleSocialPreviewObserver(observer);
}
function releaseSocialLinkPreviews(scope,rearm=false){
if(!scope||!socialPreviewViewportPending.size)return;
if(scope.matches?.('.psn-social-preview-host'))releaseSocialPreviewHost(scope,rearm);
else scope.querySelectorAll?.('.psn-social-preview-host[data-social-preview-wired]').forEach(host=>releaseSocialPreviewHost(host,rearm));
}
function pauseSocialLinkPreviews(feedOnly=false){
if(feedOnly){
const observer=socialPreviewObserver;
if(!observer)return;
for(const[host,owner]of socialPreviewViewportPending){if(owner===observer){socialPreviewViewportPending.delete(host);delete host.dataset.socialPreviewWired;}}
socialPreviewObserverCounts.delete(observer);disconnectIdleSocialPreviewObserver(observer);
return;
}
if(!socialPreviewObserver&&!socialCommentPreviewObserver&&!socialPreviewViewportPending.size)return;
socialPreviewObserver?.disconnect();socialPreviewObserver=null;
socialCommentPreviewObserver?.disconnect();socialCommentPreviewObserver=null;
for(const host of socialPreviewViewportPending.keys())delete host.dataset.socialPreviewWired;
socialPreviewViewportPending.clear();socialPreviewObserverCounts.clear();
}
function hydrateSocialLinkPreviews(scope){
const root=scope||feed();if(!root||document.hidden||!visible())return;
const hosts=[];
if(root.matches?.('.psn-social-preview-host:not([data-social-preview-wired])'))hosts.push(root);
root.querySelectorAll?.('.psn-social-preview-host:not([data-social-preview-wired])').forEach(host=>hosts.push(host));
if(!hosts.length)return;
const comments=root.closest?.('#psn-social-comments-modal');
if(comments?.hidden)return;
if(!(comments?socialCommentPreviewObserver:socialPreviewObserver)&&typeof IntersectionObserver==='function'){
const observer=new IntersectionObserver(entries=>{
if((comments?socialCommentPreviewObserver:socialPreviewObserver)!==observer)return;
if(document.hidden||!visible()){pauseSocialLinkPreviews();return;}
for(const entry of entries){
const host=entry.target;
if(!socialPreviewViewportPending.has(host))continue;
if(!host.isConnected){releaseSocialPreviewHost(host);continue;}
if(!entry.isIntersecting)continue;
releaseSocialPreviewHost(host);
hydrateSocialPreview(host);
}
},{root:comments?null:document.getElementById('scroll-area'),rootMargin:'350px 0px',threshold:0});
if(comments)socialCommentPreviewObserver=observer;else socialPreviewObserver=observer;
}
const observer=comments?socialCommentPreviewObserver:socialPreviewObserver;
for(const host of hosts){
if(host.dataset.socialPreviewWired||host.closest('[data-psn-social-delete-pending]'))continue;
host.dataset.socialPreviewWired='1';
const type=host.dataset.socialPreviewType;
if(type==='post'||type==='youtube')continue;
if(observer){
socialPreviewViewportPending.set(host,observer);
socialPreviewObserverCounts.set(observer,(socialPreviewObserverCounts.get(observer)||0)+1);
observer.observe(host);
}else hydrateSocialPreview(host);
}
disconnectIdleSocialPreviewObserver(observer);
}
document.addEventListener('visibilitychange',()=>{
if(document.hidden)pauseSocialLinkPreviews();
else if(visible()){hydrateSocialLinkPreviews(feed());const comments=document.getElementById('psn-social-comments-modal');if(comments&&!comments.hidden)hydrateSocialLinkPreviews(comments);}
});
function socialEditorFor(button){
return button.closest('.psn-social-edit-panel')?.querySelector('.psn-social-rich-editor')||document.getElementById('psn-social-new-text');
}
let socialSavedSelection=null;
let socialEmojiEditor=null;
let socialEditGifUrls=[];
function saveSocialSelection(editor){
const selection=window.getSelection?.();if(!editor||!selection?.rangeCount)return;
const range=selection.getRangeAt(0);
if(editor.contains(range.commonAncestorContainer))socialSavedSelection={editor,range:range.cloneRange()};
}
function restoreSocialSelection(editor){
editor.focus({preventScroll:true});
const selection=window.getSelection?.();if(!selection)return;
let range=socialSavedSelection?.editor===editor?socialSavedSelection.range:null;
if(!range||!editor.contains(range.commonAncestorContainer)){
range=document.createRange();range.selectNodeContents(editor);range.collapse(false);
}
try{selection.removeAllRanges();selection.addRange(range);}catch(err){}
}
function socialFormatEditor(button){
const editor=socialEditorFor(button),command=button.dataset.socialFormat;
if(!editor||!socialFormatCommands.has(command))return;
restoreSocialSelection(editor);
try{document.execCommand(command,false,null);}catch(err){}
saveSocialSelection(editor);
editor.dispatchEvent(new Event('input',{bubbles:true}));
}
function socialEditorText(editor){
if(!editor)return '';
const content=typeof serializeChatInputForMessage==='function'?serializeChatInputForMessage(editor.innerHTML):editor.innerHTML;
const html=socialSafeHtml(SOCIAL_RICH_PREFIX+content);
const text=socialPlainText(SOCIAL_RICH_PREFIX+html);
return text?SOCIAL_RICH_PREFIX+html:'';
}
function socialFormatToolbar(){
return `<div class="psn-social-format-toolbar chat-toolbar" aria-label="Post formatting">
      <button type="button" class="tool-btn" data-social-format="bold" title="Bold (Ctrl+B)" aria-label="Bold"><i class="fas fa-bold"></i></button>
      <button type="button" class="tool-btn" data-social-format="italic" title="Italic (Ctrl+I)" aria-label="Italic"><i class="fas fa-italic"></i></button>
      <button type="button" class="tool-btn" data-social-format="underline" title="Underline (Ctrl+U)" aria-label="Underline"><i class="fas fa-underline"></i></button>
      <button type="button" class="tool-btn" data-social-format="strikeThrough" title="Strikethrough" aria-label="Strikethrough"><i class="fas fa-strikethrough"></i></button>
      <span class="chat-toolbar-divider" aria-hidden="true"></span>
      <button type="button" class="tool-btn" data-social-format="insertUnorderedList" title="Bullet list" aria-label="Bullet list"><i class="fas fa-list-ul"></i></button>
      <button type="button" class="tool-btn" data-social-format="insertOrderedList" title="Numbered list" aria-label="Numbered list"><i class="fas fa-list-ol"></i></button>
      <span class="chat-toolbar-divider" aria-hidden="true"></span>
      <button type="button" class="tool-btn" data-social-emoji title="Emoji" aria-label="Choose emoji"><i class="far fa-smile"></i></button>
      <button type="button" class="tool-btn" data-social-gif title="Search GIFs" aria-label="Search GIFs"><span style="font-weight:900;font-size:10px">GIF</span></button>
    </div>`;
}
window.psnSocialInsertEmoji=function(emoji){
const editor=socialEmojiEditor||document.getElementById('psn-social-new-text');
if(!editor||!editor.isConnected)return;
restoreSocialSelection(editor);
if(!document.execCommand('insertText',false,s(emoji))){
const selection=window.getSelection();if(selection?.rangeCount){
const range=selection.getRangeAt(0);range.deleteContents();
const text=document.createTextNode(s(emoji));range.insertNode(text);range.setStartAfter(text);range.collapse(true);
selection.removeAllRanges();selection.addRange(range);
}
}
saveSocialSelection(editor);
editor.dispatchEvent(new Event('input',{bubbles:true}));
if(typeof playUiInput==='function')playUiInput();
};
const safeImage = v =>{try{if(!s(v).trim())return '';const u=new URL(s(v),location.href);return u.protocol==='https:' ? u.href:'';}catch(e){return '';}};
function socialAvatar(name,url,comment=false,me=identity(),fresh=false,context=null){
const user=s(name);
const previous=context?.avatarMarkup?.get(user);
if(previous&&previous.url===url&&previous.fresh===fresh&&previous.comment===comment)return previous.html;
const escapedUser=esc(user);
const own=user===me;
const list=window.__currentOnlineUserByName instanceof Map ? window.__currentOnlineUserByName:null;
let entry=own?null:list?.get(user);
if(!own&&!entry&&(!list||window.__chatOnlineListReceived!==true)&&Array.isArray(window.currentOnlineList)){
 const people=window.currentOnlineList;
 if(context&&people.length>=32){
  if(!context.firstOnline){
   const first=context.firstOnline=new Map();
   for(const person of people)if(person&&!first.has(person.name))first.set(person.name,person);
  }
  entry=context.firstOnline.get(user);
 }else entry=people.find(person=>person?.name===user);
}
const online=own ? !!(typeof socketChat!=='undefined'&&socketChat?.connected):!!entry?.online;
const resolved=typeof getResolvedUserAvatar==='function'?getResolvedUserAvatar(user,url,{preferredAvatarIsFresh:fresh&&!own}):url;
const avatar=esc(safeImage(resolved)||'https://raw.githubusercontent.com/PS3-Pro/PSN-Content/master/resources/interface/modern/images/avatars/default.png');
const ps3=own?window.myCurrentPS3Status:entry?.ps3Status;
const ring=online?(ps3?.status==='playing'?(own?'var(--ps-blue)':'#FF1493'):(ps3?.status==='idle'?'#ffa500':'#4caf50')):'rgba(255,255,255,.2)';
const html=`<span class="psn-social-avatar-wrap"><img class="psn-social-avatar chat-avatar-status" style="border-color:${ring}" data-presence-border="${ring}" data-user="${escapedUser}"${window.PSNAvatarFrames.attribute(user,context)} loading="lazy" decoding="async" alt="${escapedUser} avatar" src="${avatar}" onerror="this.onerror=null;this.src='https://raw.githubusercontent.com/PS3-Pro/PSN-Content/master/resources/interface/modern/images/avatars/default.png';"><span class="psn-avatar-presence-dot${online?' online':''}" data-user="${escapedUser}" aria-hidden="true"></span></span>`;
if(context?.avatarMarkup)context.avatarMarkup.set(user,{url,fresh,comment,html});
return html;
}
const timeLabel = date =>{const age=Date.now()-Date.parse(s(date));if(!Number.isFinite(age)||age<0)return 'Just now';if(age<60000)return 'Just now';if(age<3600000)return Math.floor(age/60000)+' min ago';if(age<86400000)return Math.floor(age/3600000)+' hr ago';return formatPsnShortDate(new Date(date),true,true);};
// Relative times are painted once per render, so keep them ticking afterwards.
const timeMarkup = date => `<span data-social-time="${esc(date)}">${esc(timeLabel(date))}</span>`;
const refreshSocialTimes =()=>{if(document.hidden)return;for(const el of document.querySelectorAll('[data-social-time]')){const next=timeLabel(el.dataset.socialTime);if(el.textContent!==next)el.textContent=next;}};
setInterval(refreshSocialTimes,15000);
document.addEventListener('visibilitychange',refreshSocialTimes);
let socialStatusHideTimer=0;
let socialStatusClearTimer=0;
function notify(message,failed){
const el=document.getElementById('psn-social-status');if(!el)return;
clearTimeout(socialStatusHideTimer);
clearTimeout(socialStatusClearTimer);
socialStatusHideTimer=0;
socialStatusClearTimer=0;
if(!message||!visible()){
el.classList.remove('is-visible');
if(!message&&el.textContent){
socialStatusClearTimer=setTimeout(()=>{if(!el.classList.contains('is-visible'))el.textContent='';socialStatusClearTimer=0;},220);
}else el.textContent='';
return;
}
el.textContent=message;
el.style.color=failed?'#ff9999':'';
el.classList.add('is-visible');
if(message==='Publishing…'||message==='Uploading photos…')return;
socialStatusHideTimer=setTimeout(()=>notify(''),failed?6500:3200);
}
window.psnSocialDismissStatus=()=>notify('');
function emitAcknowledged(socket,event,data,timeoutMs){
return new Promise(resolve=>{
if(!socket||!socket.connected)return resolve({success:false,code:'session_pending'});
let settled=false;
const finish=result=>{
if(settled)return;
settled=true;
clearTimeout(timer);
socket.off('disconnect',disconnected);
resolve(result||{success:false,message:'Empty response from server.'});
};
const disconnected=()=>finish({success:false,code:'session_pending'});
const timer=setTimeout(()=>finish({success:false,code:'timeout',message:'No confirmation from the server. Check your connection before trying again.'}),timeoutMs);
socket.on('disconnect',disconnected);
try{socket.emit(event,data,result=>finish(result));}
catch(err){finish({success:false,message:'Could not send request to the server.'});}
});
}
function call(event,data){
const socket=typeof socketChat==='undefined'?null:socketChat;
if(!socialSessionReady())return Promise.resolve({success:false,code:'session_pending'});
const readTimeout = event==='social_comments_list'||event==='social_comment_replies_list' ? 48000:(event==='social_feed_list' ? 18000:22000);
return emitAcknowledged(socket,event,data,readTimeout);
}
function observeSocket(){
if(typeof socketChat==='undefined'||!socketChat||!socketChat.connected)return;
if(state.socket===socketChat)return;
if(state.socket){state.socket.off('social_feed_changed',onChanged);state.socket.off('social_follow_changed',syncPostFollow);state.socket.off('disconnect',onDisconnect);}
state.socket=socketChat;
socketChat.on('disconnect',onDisconnect);
socketChat.on('social_feed_changed',onChanged);
socketChat.on('social_follow_changed',syncPostFollow);
}
function onDisconnect(){state.stale=true;invalidateSocialFilterSnapshots();socialReactorsPages.clear();socialReactorCacheGeneration++;}
const socialPendingDeletes=new Map();
function socialDeleteKey(kind,id){return kind+':'+id;}
function socialPendingDeleteAttr(kind,id){
const pending=socialPendingDeletes.get(socialDeleteKey(kind,id));
return pending?.actor===identity()?' data-psn-social-delete-pending inert':'';
}
function socialDeleteRow(kind,id,postId){
if(kind==='post')return feed()?.querySelector(`[data-social-post="${id}"]`);
if(state.modalPostId!==postId)return null;
return document.getElementById('psn-social-comments-modal')?.querySelector(`[data-social-thread-id="${id}"]`);
}
function createSocialRemovalAnimation(element){
const reduced=window.matchMedia?.('(prefers-reduced-motion: reduce)').matches;
if(reduced||typeof element.animate!=='function'||element.hasAttribute('data-psn-social-delete-pending'))return null;
const size=element.getBoundingClientRect();
if(!size.height)return null;
const style=getComputedStyle(element);
const px=name=>Math.max(0,parseFloat(style[name])||0)+'px';
return element.animate([
{height:size.height+'px',marginTop:px('marginTop'),marginBottom:px('marginBottom'),opacity:1,transform:'translateY(0) scale(1)',overflow:'hidden'},
{height:'0px',marginTop:'0px',marginBottom:'0px',paddingTop:'0px',paddingBottom:'0px',borderWidth:'0px',opacity:0,transform:'translateY(-8px) scale(.985)',overflow:'hidden'}
],{duration:290,easing:'cubic-bezier(.4,0,.2,1)',fill:'forwards'});
}
function animateSocialRemoval(element){
if(!element||!element.isConnected)return Promise.resolve();
if(element.__psnSocialRemoval)return element.__psnSocialRemoval;
element.classList.add('is-removing');
const animation=createSocialRemovalAnimation(element);
if(!animation){element.remove();return Promise.resolve();}
element.__psnSocialRemoval=animation.finished.catch(()=>{}).then(()=>{element.remove();animation.cancel();});
return element.__psnSocialRemoval;
}
function stageSocialDelete(pending){
const{kind,id,postId,key}=pending;
socialPendingDeletes.set(key,pending);
if(kind==='post'&&state.modalPostId===id)closeCommentModal();
if(socialReactors.kind===kind&&socialReactors.id===id)closeSocialReactors();
const row=socialDeleteRow(kind,id,postId);
if(row){
pending.row=row;
if(kind==='post'){finishSocialEntry(row);releaseSocialLinkPreviews(row);}
else releaseSocialLinkPreviews(row,true);
row.inert=true;
row.classList.add('is-removing');
const animation=createSocialRemovalAnimation(row);
pending.animation=animation;
const hide=()=>{
if(socialPendingDeletes.get(key)!==pending)return;
if(row.isConnected)row.setAttribute('data-psn-social-delete-pending','');
animation?.cancel();
pending.animation=null;
};
if(animation)animation.finished.then(hide,()=>{});else hide();
}
return pending;
}
function clearSocialDelete(pending,restore=false){
if(socialPendingDeletes.get(pending.key)!==pending)return;
socialPendingDeletes.delete(pending.key);
pending.animation?.cancel();pending.animation=null;
const sameActor=pending.actor===identity();
const current=sameActor?socialDeleteRow(pending.kind,pending.id,pending.postId):null;
for(const row of new Set([pending.row,current])){
if(!row)continue;
if(restore||row!==current){row.removeAttribute('data-psn-social-delete-pending');row.inert=false;row.classList.remove('is-removing');}
}
if(restore&&current?.isConnected){
hydrateSocialLinkPreviews(current);
if(visible()&&(pending.kind==='post'||!document.getElementById('psn-social-comments-modal')?.hidden))window.animatePsnUndoRestore?.(current,pending.kind==='post'?'card':'row');
}
pending.row=null;
}
async function commitSocialDelete(pending){
if(socialPendingDeletes.get(pending.key)!==pending)return;
if(pending.actor!==identity()){clearSocialDelete(pending,true);return;}
const{kind,id,postId}=pending;
const res=await call(kind==='post'?'social_post_delete':'social_comment_delete',{id});
if(pending.actor!==identity()){clearSocialDelete(pending,true);return;}
if(res.success){
if(kind==='post'){
await removeSocialPost(id);
scheduleSocialCountRefresh();
}else await removeSocialComment(id,postId);
clearSocialDelete(pending);
}else{
clearSocialDelete(pending,true);
window.showToastNotification?.('Delete failed',res.message||'Could not delete. Please try again.');
if(res.code==='timeout'||res.code==='session_pending'){
state.stale=true;invalidateSocialFilterSnapshots();
if(visible()&&socialSessionReady())kind==='post'?loadFeed(false,true):scheduleOpenSocialCommentsRefresh(postId);
}
}
}
function scheduleSocialDelete(kind,id,postId,actor){
if(!actor||actor!==identity()||!socialSessionReady())return false;
const key=socialDeleteKey(kind,id);
if(socialPendingDeletes.has(key))return false;
if(kind==='post'?!state.posts.some(post=>post.id===id):!socialFindComment(postId,id))return false;
const pending={kind,id,postId,actor,key,row:null,animation:null};
return !!window.schedulePsnUndoAction?.({
title:kind==='post'?'Post deleted':'Comment deleted',
description:kind==='post'?'Publication and its comments removed.':'Comment removed.',
duration:5200,
stage:()=>stageSocialDelete(pending),
undo:()=>clearSocialDelete(pending,true),
commit:()=>commitSocialDelete(pending)
});
}
function removeSocialPost(id){
if(state.removingPosts.has(id))return state.removingPosts.get(id);
const staged=socialPendingDeletes.get(socialDeleteKey('post',id));
if(staged?.animation){staged.animation.cancel();staged.animation=null;}
invalidateSocialFilterSnapshots('delete',id);
state.posts=state.posts.filter(post=>post.id!==id);
state.comments.delete(id);state.openComments.delete(id);
if(state.modalPostId===id)closeCommentModal();
if(socialReactors.kind==='post'&&socialReactors.id===id)closeSocialReactors();
const element=feed()?.querySelector(`[data-social-post="${id}"]`);
if(element){finishSocialEntry(element);releaseSocialLinkPreviews(element);}
const pending=animateSocialRemoval(element).then(()=>{
if(state.loaded&&!state.posts.length&&!feed()?.querySelector('[data-social-post]'))renderFeed();
}).finally(()=>state.removingPosts.delete(id));
state.removingPosts.set(id,pending);
return pending;
}
function removeSocialComment(id,postId){
if(state.removingComments.has(id))return state.removingComments.get(id);
if(socialReactors.kind==='comment'&&socialReactors.id===id)closeSocialReactors();
const removed=socialFindComment(postId,id);
const parent=removed?.parentId?socialFindComment(postId,removed.parentId):null;
if(parent)parent.replyCount=Math.max(0,(Number(parent.replyCount)||0)-1);
state.replyThreads.delete(id);
const existing=state.comments.get(postId);
if(Array.isArray(existing))state.comments.set(postId,existing.filter(item=>item.id!==id));
for(const thread of state.replyThreads.values())if(thread.postId===postId){
thread.items=thread.items.filter(item=>item.id!==id);
}
const element=document.getElementById('psn-social-comments-modal')?.querySelector(`[data-social-comment="${id}"]`);
const threadNode=element?.closest('[data-social-thread-id]');
releaseSocialLinkPreviews(element);
const staged=socialPendingDeletes.get(socialDeleteKey('comment',id));
if(staged?.animation){staged.animation.cancel();staged.animation=null;}
const pending=animateSocialRemoval(element).then(async()=>{
if(threadNode){threadNode.removeAttribute('data-psn-social-delete-pending');threadNode.inert=false;threadNode.classList.remove('is-removing');}
if(state.modalPostId===postId)await loadComments(postId);
schedulePostRefresh(postId);
}).finally(()=>state.removingComments.delete(id));
state.removingComments.set(id,pending);
return pending;
}
let socialCommentsRefreshTimer=0;
function scheduleOpenSocialCommentsRefresh(postId){
if(state.modalPostId!==postId)return;
clearTimeout(socialCommentsRefreshTimer);
socialCommentsRefreshTimer=setTimeout(()=>{
socialCommentsRefreshTimer=0;
if(state.modalPostId===postId)loadComments(postId);
},110);
}
let socialPinRefreshPending=false;
function queueSocialPinRefresh(){
state.stale=true;
if(!visible())return;
if(state.loading){socialPinRefreshPending=true;return;}
socialPinRefreshPending=false;
loadFeed(false,true,true);
}
function onChanged(data){
const commentOnly=data?.kind==='comment-edit'||(data?.kind==='react'&&!!idOf(data.commentId));
if(!commentOnly)invalidateSocialFilterSnapshots(data?.kind,idOf(data?.id),s(data?.author));
if(data?.kind==='react')invalidateSocialReactorPages(data.commentId?'comment':'post',idOf(data.commentId||data.id));
else if(data?.kind==='delete'){socialReactorsPages.clear();socialReactorCacheGeneration++;}
else if(data?.kind==='comment-delete')invalidateSocialReactorPages('comment',idOf(data.commentId));
const id=idOf(data&&data.id);
if(!visible()){
if(state.loaded&&(!commentOnly||state.modalPostId===id)&&(!id||!['react','comment','edit','comment-edit','comment-delete'].includes(data?.kind)||state.posts.some(post=>post.id===id)))state.stale=true;
return;
}
if(data?.kind==='pin'){queueSocialPinRefresh();return;}
if(data&&data.kind==='delete'&&id){
removeSocialPost(id);
scheduleSocialCountRefresh();
return;
}
if(data&&data.kind==='post'&&id&&data.author&&(
state.filter==='mine'&&data.author!==identity()||
state.filter==='friends'&&!socialIsFriend(data.author)))return;
if(data&&data.kind==='comment-edit'&&id){
if(data.originSocketId&&data.originSocketId===state.socket?.id)return;
if(state.modalPostId===id){
const commentId=idOf(data.commentId),item=socialFindComment(id,commentId);
if(item&&typeof data.text==='string'){
socialUpdateCachedComment(id,commentId,data.text,data.editedAt||new Date().toISOString());
renderSocialCommentThreads(id);
}else scheduleOpenSocialCommentsRefresh(id);
}
return;
}
if(data&&data.kind==='comment-delete'&&id){
const commentId=idOf(data.commentId);
if(commentId)removeSocialComment(commentId,id);
else if(state.modalPostId===id)scheduleOpenSocialCommentsRefresh(id);
if(state.posts.some(post=>post.id===id))schedulePostRefresh(id);
return;
}
if(data&&data.kind==='react'&&id){
const commentId=idOf(data.commentId);
refreshOpenSocialReactors(commentId?'comment':'post',commentId||id);
const after=typeof data.emoji==='string'?data.emoji:null;
const before=typeof data.oldEmoji==='string'?data.oldEmoji:null;
if(typeof data.actor==='string'&&data.actor&&(before===''||emojis.includes(before))&&(after===''||emojis.includes(after))){
if(data.originSocketId&&data.originSocketId===state.socket?.id)return;
const target=commentId||id;
const pendingKey=(commentId?'comment:':'post:')+target;
if(state.pendingReactions.has(pendingKey))return;
const item=commentId?socialFindComment(id,commentId):state.posts.find(row=>row.id===id);
if(item){
socialApplyReactionDelta(item,before,after,data.actor===identity());
if(item.author===identity())window.checkChatPopularTrophyFromMessage?.(item);
socialPaintReaction(id,commentId||'');
return;
}
}
}
if(data&&['react','comment','edit'].includes(data.kind)&&id){
if((data.kind==='react'||data.kind==='comment')&&data.originSocketId&&data.originSocketId===state.socket?.id)return;
if(data.kind==='react'&&commentOnly){
if(state.modalPostId===id)scheduleOpenSocialCommentsRefresh(id);
return;
}
if(data.kind==='comment'&&state.modalPostId===id){
scheduleOpenSocialCommentsRefresh(id);
const thread=state.replyThreads.get(idOf(data.parentId));
if(thread?.postId===id&&thread.expanded&&thread.loaded&&!thread.loading&&!thread.after)
loadSocialCommentReplies(id,String(data.parentId),false,true);
}
if(state.posts.some(post=>post.id===id))schedulePostRefresh(id);
return;
}
clearTimeout(state.refreshTimer);
state.refreshTimer=setTimeout(()=>{
state.refreshTimer=0;
if(data&&data.kind==='post'&&id&&state.posts.some(post=>post.id===id))return;
loadFeed(false,true);
},480);
}
function schedulePostRefresh(id){
if(!visible()){if(state.posts.some(post=>post.id===id))state.stale=true;return;}
if(state.postRefreshTimers.has(id))clearTimeout(state.postRefreshTimers.get(id));
state.postRefreshTimers.set(id,setTimeout(()=>{state.postRefreshTimers.delete(id);if(visible())refreshPost(id);else state.stale=true;},220));
}
function socialPostReactionSignature(post){
const counts=(Array.isArray(post?.reactions)?post.reactions:[])
.map(row=>[s(row?.emoji),Math.max(0,Number(row?.count)||0)])
.sort((left,right)=>left[0]<right[0]?-1:left[0]>right[0]?1:0);
return JSON.stringify([s(post?.myReaction),counts]);
}
async function refreshPost(id){
const target=idOf(id);
if(!target||!state.posts.some(post=>post.id===target))return;
if(!visible()){state.stale=true;return;}
const owner=identity(),socket=state.socket,socketId=socket?.id;
const existing=state.postRefreshInFlight.get(target);
if(existing&&existing.owner===owner&&existing.socket===socket&&existing.socketId===socketId){
state.postRefreshDirty.add(target);
return;
}
const flight={owner,socket,socketId};
state.postRefreshInFlight.set(target,flight);
let res,current=false;
try{res=await call('social_feed_list',{focusId:target,filter:'all'});}
finally{
if(state.postRefreshInFlight.get(target)===flight){
state.postRefreshInFlight.delete(target);
current=owner===identity()&&socket===state.socket&&socket?.id===socketId;
if(state.postRefreshDirty.delete(target)&&current)schedulePostRefresh(target);
}
}
if(!current)return;
if(!visible()){state.stale=true;return;}
if(!res.success||!Array.isArray(res.posts)||!res.posts[0])return;
const post=res.posts[0];
if(post.id!==target)return;
const index=state.posts.findIndex(item=>item.id===target);
if(index<0)return;
const previous=state.posts[index];
if((previous.pinnedAt||null)!==(post.pinnedAt||null)){queueSocialPinRefresh();return;}
const oldReactions=previous.reactions,newReactions=post.reactions;
const reactionsChanged=previous.myReaction!==post.myReaction||
(!socialWireEqual(oldReactions,newReactions)&&socialPostReactionSignature(previous)!==socialPostReactionSignature(post));
const commentsChanged=Number(previous?.comments||0)!==Number(post.comments||0);
const textChanged=s(previous?.text)!==s(post.text);
const playingChanged=!socialWireEqual(previous?.playing||null,post.playing||null);
state.posts[index]=post;
if(previous.following!==post.following)syncPostFollow(post);
const card=feed()?.querySelector(`[data-social-post="${target}"]`);
if(!card)return;
const authorLine=card.querySelector('.psn-social-author-line');
if(authorLine){
const badge=authorLine.querySelector(':scope > .user-role-pill');
const nextBadge=window.buildPsnRoleBadge(post.author,post,'social');
if((badge?.outerHTML||'')!==nextBadge){badge?.remove();if(nextBadge)authorLine.insertAdjacentHTML('beforeend',nextBadge);}
}
setSocialReactionTone(card,post.myReaction);
if(playingChanged){
const playingNode=card.querySelector(':scope > .psn-social-playing-post');
const newNode=document.createElement('div');newNode.className='psn-social-playing-post';newNode.innerHTML=socialPlayingMarkup(post.playing);
if(playingNode){if(post.playing)playingNode.replaceWith(newNode);else playingNode.remove();}
else if(post.playing)card.querySelector(':scope > .psn-social-head')?.after(newNode);
}
if(state.modalPostId===target)setSocialReactionTone(document.querySelector('#psn-social-comments-modal:not([hidden]) .psn-social-comments-dialog'),post.myReaction);
const bar=card.querySelector(':scope > .psn-social-actionbar');
if(bar&&reactionsChanged&&!socialUpdateReactionGroup(bar,post)){
const wrapper=document.createElement('div');wrapper.innerHTML=postActionbar(post);
bar.replaceWith(wrapper.firstElementChild);
}else if(bar&&commentsChanged){
const counter=bar.querySelector('[data-social-action="comments"] .psn-social-action-count');
if(counter)socialUpdateAnimatedCount(counter,Math.max(0,Number(post.comments)||0));
else{const wrapper=document.createElement('div');wrapper.innerHTML=postActionbar(post);bar.replaceWith(wrapper.firstElementChild);}
}
const count=document.getElementById('psn-social-modal-count');
if(count&&state.modalPostId===target){
const nextCount=String(post.comments||0);
if(count.textContent!==nextCount)count.textContent=nextCount;
}
const age=card.querySelector('.psn-social-age[data-social-post-age]');
if(age){
const nextAge=timeMarkup(post.createdAt)+' · Public'+(post.editedAt?'<span class="psn-social-edited" title="Edited after publishing">Edited</span>':'');
if(age.innerHTML!==nextAge)age.innerHTML=nextAge;
}
if(textChanged&&state.editId!==target){
const body=card.querySelector('.psn-social-body');
if(body){
if(post.text){body.innerHTML=socialTranslationContent('post',target,s(post.text));body.classList.toggle('is-rich',s(post.text).startsWith(SOCIAL_RICH_PREFIX));}
else body.remove();
}else if(post.text){
const element=document.createElement('div');element.className='psn-social-body'+(s(post.text).startsWith(SOCIAL_RICH_PREFIX)?' is-rich':'');
element.innerHTML=socialTranslationContent('post',target,s(post.text));card.querySelector('.psn-social-head')?.after(element);
}
const oldPreview=card.querySelector(':scope > .psn-social-preview-host');
const holder=document.createElement('div');holder.innerHTML=socialPreviewMarkup(post.text);
const newPreview=holder.firstElementChild;
if(oldPreview){releaseSocialLinkPreviews(oldPreview);if(newPreview)oldPreview.replaceWith(newPreview);else oldPreview.remove();}
else if(newPreview)(card.querySelector(':scope > .psn-social-body')||card.querySelector(':scope > .psn-social-head'))?.after(newPreview);
if(newPreview)hydrateSocialLinkPreviews(newPreview);
const existingTranslate=card.querySelector(':scope > .psn-social-post-translate');
const nextTranslate=post.text?socialTranslationButton('post',target,s(post.text)):'';
if(existingTranslate){if(nextTranslate)existingTranslate.outerHTML=nextTranslate;else existingTranslate.remove();}
else if(nextTranslate)card.querySelector(':scope > .psn-social-body')?.insertAdjacentHTML('afterend',nextTranslate);
}
}
function socialReactionPopoverMarkup(reactions,myReaction){
const counts=(Array.isArray(reactions)?reactions:[]).map(row=>[row.emoji,Number(row.count)||0]);
return `<div class="psn-social-reaction-popover" data-reaction-counts="${esc(JSON.stringify(counts))}" data-my-reaction="${esc(myReaction||'')}" hidden></div>`;
}
function cardReactions(counts,myReaction,postId,commentId){
return `<div class="psn-social-reaction-row">${emojis.map(emoji=>{
const selected=myReaction===emoji;
return `<button type="button" class="psn-social-emoji reaction-option${selected?' selected is-selected':''}" data-social-action="${commentId?'comment-react':'react'}" data-id="${esc(commentId||postId)}" data-post="${esc(postId)}" data-emoji="${emoji}" aria-label="React ${emoji}" aria-pressed="${selected}"><span>${emoji}</span>${counts.get(emoji)?`<span class="psn-social-emoji-count">${counts.get(emoji)}</span>`:''}</button>`;
}).join('')}</div>`;
}
function socialLikeIcon(reaction){
return reaction&&reaction!=='❤️'?`<span class="psn-social-action-emoji" aria-hidden="true">${esc(reaction)}</span>`:`<i class="${reaction==='❤️'?'fas':'far'} fa-heart" aria-hidden="true"></i>`;
}
function socialReactionTotal(entry){
if(entry.reactions?.length && entry.author===identity())window.checkChatPopularTrophyFromMessage?.(entry);
return (Array.isArray(entry.reactions)?entry.reactions:[]).reduce((n,row)=>n+Math.max(0,Number(row.count)||0),0);
}
function socialReactionCounterMarkup(total,id,postId=''){
return `<button type="button" class="psn-social-reactors-count" data-social-action="reactors" data-id="${id}"${postId?` data-kind="comment" data-post="${postId}"`:''} data-count="${total}" style="--psn-count-digits:${total?String(total).length:0}"${total?'':' disabled tabindex="-1" aria-hidden="true"'} aria-label="View ${total}${postId?' comment':''} reactions" title="View who reacted"><span class="psn-social-count-clip" aria-hidden="true"><span class="psn-social-count-value">${total||''}</span></span></button>`;
}
function socialReactionGroup(entry,id,postId=''){
const reaction=emojis.includes(entry.myReaction)?entry.myReaction:'';
const total=socialReactionTotal(entry);
return `<div class="psn-social-reaction-host"><div class="psn-social-like-group${reaction?' is-reacted':''}"><button type="button" class="psn-social-action${reaction?' is-reacted':''}" data-social-action="${postId?'comment-react':'like'}" data-social-reaction-trigger data-id="${id}"${postId?` data-post="${postId}" data-emoji="❤️"`:''} data-selected-reaction="${esc(reaction)}" title="${reaction==='❤️'?'Remove like':(postId?'Like comment':'Like')} · Hold for reactions" aria-label="${postId?'Like comment; hold for reactions':'Like this post; hold for reactions'}" aria-pressed="${!!reaction}" aria-haspopup="true" aria-expanded="false">${socialLikeIcon(reaction)}</button>${socialReactionCounterMarkup(total,id,postId)}</div>${socialReactionPopoverMarkup(entry.reactions,entry.myReaction)}</div>`;
}
function postActionbar(post){
const id=idOf(post.id);
return `<div class="psn-social-actionbar">
      ${socialReactionGroup(post,id)}
      <button type="button" class="psn-social-action psn-social-comment-trigger" data-social-action="comments" data-id="${id}" aria-label="Open comments" title="Comments"><i class="far fa-comment" aria-hidden="true"></i>${socialCommentCounterMarkup(Math.max(0,Number(post.comments)||0))}</button>
      <button type="button" class="psn-social-action" data-social-action="share" data-id="${id}" title="Copy post link" aria-label="Copy post link"><i class="fas fa-retweet" aria-hidden="true"></i></button>
      ${socialPostLabels(post)}
    </div>`;
}
function commentActionbar(comment,postId){
const id=idOf(comment.id);
return `<div class="psn-social-comment-actions">
      ${socialReactionGroup(comment,id,postId)}
      <button type="button" class="psn-social-comment-reply-btn" data-social-action="comment-reply" data-id="${id}" data-post="${postId}" aria-label="Reply to ${esc(comment.author)}">Reply</button>${comment.author===identity()?`<button type="button" class="psn-social-comment-reply-btn" data-social-action="comment-edit" data-id="${id}" data-post="${postId}" aria-label="Edit your comment">Edit</button>`:''}${comment.text?socialTranslationButton('comment',id,s(comment.text)):''}
    </div>`;
}
function socialCommentCounterMarkup(total){
return `<span class="psn-social-action-count psn-social-comments-count" data-count="${total}" style="--psn-count-digits:${total?String(total).length:0}"><span class="psn-social-count-clip"><span class="psn-social-count-value">${total||''}</span></span></span>`;
}
function socialUpdateAnimatedCount(counter,total){
const before=Number(counter.dataset.count)||0;
if(before===total)return false;
const clip=counter.querySelector('.psn-social-count-clip');
if(!clip)return false;
const reduced=window.matchMedia?.('(prefers-reduced-motion: reduce)').matches;
const direction=total>before?'up':'down';
const current=document.createElement('span');
current.className='psn-social-count-value';
current.textContent=total?String(total):'';
if(total&&!reduced)current.classList.add('psn-social-count-in-'+direction);
clip.replaceChildren(current);
if(before&&!reduced){
const previous=document.createElement('span');
previous.className='psn-social-count-old psn-social-count-out-'+direction;
previous.textContent=String(before);
previous.setAttribute('aria-hidden','true');
previous.addEventListener('animationend',()=>previous.remove(),{once:true});
clip.appendChild(previous);
}
counter.style.setProperty('--psn-count-digits',String(total?String(total).length:0));
counter.dataset.count=String(total);
return true;
}
function socialUpdateReactionCounter(counter,total,trigger){
if(!socialUpdateAnimatedCount(counter,total))return;
counter.setAttribute('aria-label',`View ${total}${counter.dataset.kind==='comment'?' comment':''} reactions`);
if(!total&&document.activeElement===counter)trigger.focus({preventScroll:true});
counter.disabled=!total;
if(total){counter.removeAttribute('aria-hidden');counter.removeAttribute('tabindex');}
else{counter.setAttribute('aria-hidden','true');counter.tabIndex=-1;}
}
function socialUpdateReactionGroup(actions,entry){
const host=actions?.querySelector('.psn-social-reaction-host');
const group=host?.querySelector('.psn-social-like-group');
const trigger=group?.querySelector('[data-social-reaction-trigger]');
const counter=group?.querySelector('.psn-social-reactors-count');
if(!trigger||!counter)return false;
const reaction=emojis.includes(entry.myReaction)?entry.myReaction:'';
if(trigger.dataset.selectedReaction!==reaction){
trigger.dataset.selectedReaction=reaction;
trigger.classList.toggle('is-reacted',!!reaction);
group.classList.toggle('is-reacted',!!reaction);
trigger.setAttribute('aria-pressed',String(!!reaction));
trigger.title=(reaction==='❤️'?'Remove like':trigger.dataset.socialAction==='comment-react'?'Like comment':'Like')+' · Hold for reactions';
trigger.innerHTML=socialLikeIcon(reaction);
trigger.firstElementChild?.classList.add(reaction?'psn-social-reaction-pop':'psn-social-reaction-release');
}
socialUpdateReactionCounter(counter,socialReactionTotal(entry),trigger);
const popover=host.querySelector('.psn-social-reaction-popover');
if(popover){
const counts=(Array.isArray(entry.reactions)?entry.reactions:[]).map(row=>[row.emoji,Number(row.count)||0]);
const serialized=JSON.stringify(counts);
if(popover.dataset.myReaction!==reaction||popover.dataset.reactionCounts!==serialized){
popover.dataset.myReaction=reaction;popover.dataset.reactionCounts=serialized;
if(popover.hidden){if(popover.firstElementChild)popover.replaceChildren();}
else{
const data=new Map(counts);
for(const button of popover.querySelectorAll('[data-emoji]')){
const selected=button.dataset.emoji===reaction;
button.classList.toggle('selected',selected);button.classList.toggle('is-selected',selected);
button.setAttribute('aria-pressed',String(selected));
const count=data.get(button.dataset.emoji)||0;
let label=button.querySelector('.psn-social-emoji-count');
if(count){if(!label){label=document.createElement('span');label.className='psn-social-emoji-count';button.appendChild(label);}label.textContent=String(count);}
else label?.remove();
}
}
}
}
return true;
}
window.psnIsPlayingShareAvailable=function(){
const ps3=window.myCurrentPS3Status;
return(typeof _lastConnectionState==='undefined'||_lastConnectionState===true)&&!!ps3&&ps3.status==='playing'&&!!s(ps3.title).trim();
};
let snapshotCache=null,snapshotKey='',snapshotAt=0;
function socialNowPlayingSnapshot(){
if(!window.psnIsPlayingShareAvailable())return null;
const ps3=window.myCurrentPS3Status;
const title=s(ps3.title).trim().slice(0,180);
const titleId=s(ps3.titleId).trim().toUpperCase().slice(0,32);
const key=titleId+'\u001f'+title,now=Date.now();
if(key===snapshotKey&&snapshotCache&&now-snapshotAt<(snapshotCache.cover?15000:3000))return{...snapshotCache};
let cover='';
try{
const item={id:titleId,titleId,title:title,name:title,cTag:'ps3'};
const key=typeof window.getStoreCardCoverKey==='function'?window.getStoreCardCoverKey('games',titleId,''):'';
cover=(key&&typeof window.getCachedCardCoverSrc==='function'?window.getCachedCardCoverSrc(key,'games',''):'')||(typeof getItemCover==='function'?getItemCover(item,'games'):'');
cover=safeImage(cover);
if(cover&&!/^https:\/\//i.test(cover))cover='';
}catch(err){cover='';}
snapshotCache={title,titleId,cover};snapshotKey=key;snapshotAt=now;
return{...snapshotCache};
}
function socialPlayingMarkup(playing,editable=false){
if(!playing||!s(playing.title).trim())return '';
const title=s(playing.title).slice(0,180),titleId=s(playing.titleId).slice(0,32);
const cover=safeImage(playing.cover);
const art=cover?`<img class="psn-social-playing-cover" src="${esc(cover)}" alt="${esc(title)} cover" loading="lazy" decoding="async" onerror="this.replaceWith(Object.assign(document.createElement('span'),{className:'psn-social-playing-cover psn-social-playing-cover-placeholder',textContent:'🎮'}))">`:'<span class="psn-social-playing-cover psn-social-playing-cover-placeholder" aria-hidden="true">🎮</span>';
return `${art}<span class="psn-social-playing-info"><span class="psn-social-playing-caption"><i class="fas fa-gamepad" aria-hidden="true"></i> Playing on PS3</span>${editable?`<span class="psn-social-playing-title">${esc(title)}</span>`:`<button type="button" class="psn-social-playing-title" data-social-playing-title="${esc(title)}" data-social-playing-id="${esc(titleId)}" title="View game details">${esc(title)}</button>`}${titleId?`<span class="psn-social-playing-id">${esc(titleId)}</span>`:''}</span>`;
}
window.psnGetPlayingShareSnapshot=socialNowPlayingSnapshot;
window.psnChatPlayingMarkup=function(playing,preview=false){
if(!playing||!String(playing.title||'').trim())return '';
const title=String(playing.title).slice(0,180),titleId=String(playing.titleId||'').slice(0,32);
const cover=safeImage(playing.cover);
const art=cover&&/^https:\/\//i.test(cover)?`<img class="psn-social-playing-cover" src="${esc(cover)}" alt="${esc(title)} cover" loading="lazy" decoding="async" onerror="this.replaceWith(Object.assign(document.createElement('span'),{className:'psn-social-playing-cover psn-social-playing-cover-placeholder',textContent:'🎮'}))">`:'<span class="psn-social-playing-cover psn-social-playing-cover-placeholder" aria-hidden="true">🎮</span>';
const gameTitle=preview?`<span class="psn-social-playing-title">${esc(title)}</span>`:`<button class="psn-social-playing-title" type="button" data-psn-playing-id="${esc(titleId)}" data-psn-playing-title="${esc(title)}" onclick="event.stopPropagation(); window.openProfilePlayingGame(this.dataset.psnPlayingId,this.dataset.psnPlayingTitle)" title="View game in database">${esc(title)}</button>`;
return `<div class="psn-chat-playing-card" data-no-translate="true" translate="no">${art}<span class="psn-social-playing-info"><span class="psn-social-playing-caption"><i class="fas fa-gamepad" aria-hidden="true"></i> Playing on PS3</span>${gameTitle}${titleId?`<span class="psn-social-playing-id">${esc(titleId)}</span>`:''}</span></div>`;
};
let commentShareAvailable;
function updateCommentPlayingButton(form,available=window.psnIsPlayingShareAvailable()){
const button=form?.querySelector('[data-social-comment-playing]');
if(!button)return;
const attachment=form.__socialCommentAttachment,selected=!!attachment?.playing;
const hint=selected?'Remove game':attachment?'Remove the photo or GIF to share a game':available?"Share the game you're playing":'Connect your PS3 and start a game to share';
button.disabled=!selected&&(!available||!!attachment);
button.setAttribute('aria-pressed',String(selected));
button.setAttribute('aria-label',hint);
if(button.hasAttribute('data-psn-tooltip-title'))button.dataset.psnTooltipTitle=hint;
else button.title=hint;
for(const media of form.querySelectorAll('[data-social-comment-photo],[data-social-comment-gif]'))media.disabled=selected;
}
function renderSocialPlayingDraft(){
const available=window.psnIsPlayingShareAvailable();
if(state.modalPostId){
if(available!==commentShareAvailable){
commentShareAvailable=available;
document.getElementById('psn-social-modal-body')?.querySelectorAll('.psn-social-comment-form').forEach(form=>updateCommentPlayingButton(form,available));
}
}
const host=document.getElementById('psn-social-playing-preview');
const shortcut=document.getElementById('psn-social-playing-shortcut');
const button=document.getElementById('psn-social-attach-playing');
const enabled=available||!!state.pendingPlaying;
const hint=state.pendingPlaying?'Remove game from post':(enabled?"Share the game you're playing":'Connect your PS3 and start a game to share');
if(shortcut){if(shortcut.disabled===enabled)shortcut.disabled=!enabled;if(shortcut.title!==hint)shortcut.title=hint;if(shortcut.getAttribute('aria-label')!==hint)shortcut.setAttribute('aria-label',hint);}
if(button){if(button.disabled===enabled)button.disabled=!enabled;if(button.title!==hint)button.title=hint;}
if(shortcut)shortcut.classList.toggle('psn-social-playing-selected',!!state.pendingPlaying);
if(button)button.classList.toggle('psn-social-playing-selected',!!state.pendingPlaying);
if(!host)return;
host.hidden=!state.pendingPlaying;
const signature=JSON.stringify(state.pendingPlaying||null);
if(host.dataset.playingSignature!==signature){
host.dataset.playingSignature=signature;
host.innerHTML=state.pendingPlaying?socialPlayingMarkup(state.pendingPlaying,true)+'<button type="button" class="psn-social-playing-remove" data-social-remove-playing title="Remove game" aria-label="Remove game"><i class="fas fa-times"></i></button>':'';
}
}
window.psnRefreshSocialPlayingDraft=renderSocialPlayingDraft;
function toggleSocialPlayingDraft(){
if(state.pendingPlaying)state.pendingPlaying=null;
else{
const playing=socialNowPlayingSnapshot();
if(!playing){notify('Connect your PS3 and start a game to share it.',true);renderSocialPlayingDraft();return;}
state.pendingPlaying=playing;
setSocialComposerExpanded(true,false);
}
renderSocialPlayingDraft();
}
const socialMediaAmbientCache=new Map();
const SOCIAL_MEDIA_AMBIENT_LIMIT=64;
window.addEventListener('psn-lab-change',e=>{
 if(!e.detail.changed.includes('socialGlow')||window.psnLabOff('socialGlow'))return;
 document.querySelectorAll('.psn-social-media > button > img').forEach(img=>{
  if(img.complete&&img.naturalWidth)window.psnSocialMediaLoaded(img);
 });
});
window.psnSocialMediaLoaded=function(image){
if(window.isAttachmentMemoryPlaceholder?.(image))return;
const button=image.parentElement;
if(!button?.matches('.psn-social-media > button, .psn-social-comment-media > button'))return;
const source=image.currentSrc||image.src;
if(!image.naturalWidth||!source){button.dataset.socialMediaState='failed';return;}
button.dataset.socialMediaState='loaded';
if(button.matches('.psn-social-comment-media > button'))return;
if(window.psnLabOff('socialGlow')||button.__socialAmbientSource===source)return;
try{
let snapshot=socialMediaAmbientCache.get(source);
if(snapshot){
socialMediaAmbientCache.delete(source);
socialMediaAmbientCache.set(source,snapshot);
}else{
snapshot=document.createElement('canvas');
snapshot.width=48;snapshot.height=32;
const ctx=snapshot.getContext('2d');if(!ctx)return;
ctx.filter='blur(3px)';
ctx.drawImage(image,-10,-10,68,52);
socialMediaAmbientCache.set(source,snapshot);
if(socialMediaAmbientCache.size>SOCIAL_MEDIA_AMBIENT_LIMIT)
socialMediaAmbientCache.delete(socialMediaAmbientCache.keys().next().value);
}
const canvas=document.createElement('canvas');
canvas.width=48;canvas.height=32;
const ctx=canvas.getContext('2d');if(!ctx)return;
ctx.drawImage(snapshot,0,0);
canvas.className='psn-social-media-ambient';
canvas.setAttribute('aria-hidden','true');
button.querySelector('.psn-social-media-ambient')?.remove();
button.insertBefore(canvas,image);
button.__socialAmbientSource=source;
}catch(_){}
};
window.psnSocialMediaFailed=function(image){
if(window.isAttachmentMemoryPlaceholder?.(image))return;
const button=image.parentElement;
if(!button?.matches('.psn-social-media > button, .psn-social-comment-media > button'))return;
button.dataset.socialMediaState='failed';
button.querySelector('.psn-social-media-ambient')?.remove();
delete button.__socialAmbientSource;
};
function mediaMarkup(images){
const media=(Array.isArray(images)?images:[]).map(safeImage).filter(Boolean);
if(!media.length)return '';
return `<div class="psn-social-media${media.length===1?' one':''}">${media.map((src,i)=>`<button type="button" data-social-action="image" data-index="${i}" title="View image"><img loading="lazy" decoding="async" onload="window.psnSocialMediaLoaded(this)" onerror="window.psnSocialMediaFailed(this)" src="${esc(src)}" alt="Photo ${i+1}"></button>`).join('')}</div>`;
}
function socialPostRenderContext(){
return{me:identity(),avatarMarkup:new Map(),staff:typeof window.canModerateSession==='function'&&window.canModerateSession()};
}
let socialOpenPostMenu=null;
function socialPinButtonMarkup(id,pinned){
const label=pinned?'Unpin post':'Pin post';
return `<button type="button" class="psn-social-btn psn-social-pin-btn${pinned?' active':''}" data-social-action="pin" data-id="${id}" aria-pressed="${pinned}"><i class="fas fa-thumbtack" aria-hidden="true"></i><span>${label}</span></button>`;
}
const pendingFollows=new Set();
window.psnSetPostFollowing=async function(id,following,fromNotice=false){
id=idOf(id);
const actor=identity(),key=actor+':'+id;
if(!actor||!id||typeof following!=='boolean'||pendingFollows.has(key))return;
const show=(message,error=false)=>fromNotice?window.showToastNotification?.('Social',message):notify(message,error);
pendingFollows.add(key);
try{
const res=await call('social_post_follow',{id,following});
if(actor!==identity())return;
if(!res?.success)return show(res?.message||'Could not update this post.',true);
syncPostFollow(res);
show(res.following?'Following this post.':'Post unfollowed.');
}catch(err){if(actor===identity())show('Could not update this post.',true);}
finally{pendingFollows.delete(key);}
};
function socialFollowButton(id,following){
if(typeof following!=='boolean')return '';
return `<button type="button" class="psn-social-btn" data-social-action="follow" data-id="${id}" aria-pressed="${following}"><i class="far fa-${following?'bell-slash':'bell'}" aria-hidden="true"></i><span>${following?'Unfollow post':'Follow post'}</span></button>`;
}
function syncPostFollow({id,following}={}){
id=idOf(id);
if(!id||typeof following!=='boolean')return;
window.syncPsnNotificationFollow?.(id,following);
const update=posts=>{const post=posts.find(p=>idOf(p.id)===id);if(post)post.following=following;};
update(state.posts);
for(const cached of socialFilterCache.values())update(cached.posts);
const button=feed()?.querySelector(`[data-social-action="follow"][data-id="${id}"]`);
if(button&&button.getAttribute('aria-pressed')!==String(following))button.outerHTML=socialFollowButton(id,following);
}
function socialPostControlsMarkup(post,me,staff){
const id=idOf(post.id),pinned=!!post.pinnedAt,own=post.author===me;
const actions=`${socialFollowButton(id,post.following)}${staff?socialPinButtonMarkup(id,pinned):''}${own?`<button type="button" class="psn-social-btn" data-social-action="edit" data-id="${id}"><i class="fas fa-pen" aria-hidden="true"></i><span>Edit post</span></button>`:''}${own||staff?`<button type="button" class="psn-social-btn danger" data-social-action="delete" data-id="${id}"><i class="fas fa-trash-alt" aria-hidden="true"></i><span>Delete post</span></button>`:''}${!own?`<button type="button" class="psn-social-btn" data-social-action="report" data-id="${id}"><i class="far fa-flag" aria-hidden="true"></i><span>Report post</span></button>`:''}`;
return `<div class="psn-social-post-controls">${actions?`<div class="psn-social-post-menu"><button type="button" class="psn-social-btn psn-social-post-menu-toggle" data-social-action="post-options" data-id="${id}" aria-label="Post options" title="Post options" aria-expanded="false" aria-controls="psn-social-post-options-${id}"><i class="fas fa-chevron-down" aria-hidden="true"></i></button><div class="psn-social-post-options" id="psn-social-post-options-${id}" role="group" aria-label="Post options" inert>${actions}</div></div>`:''}</div>`;
}
function closeSocialPostMenu(restoreFocus=false){
const menu=socialOpenPostMenu;
socialOpenPostMenu=null;
if(!menu)return;
clearTimeout(menu.__psnPostMenuCloseTimer);
menu.classList.remove('is-open');
if(menu.isConnected&&!socialEntryMotion.matches){
menu.classList.add('is-closing');
menu.__psnPostMenuCloseTimer=setTimeout(()=>{menu.classList.remove('is-closing');delete menu.__psnPostMenuCloseTimer;},260);
}else menu.classList.remove('is-closing');
const toggle=menu.querySelector('.psn-social-post-menu-toggle');
toggle?.setAttribute('aria-expanded','false');
const options=menu.querySelector('.psn-social-post-options');if(options)options.inert=true;
if(restoreFocus&&toggle?.isConnected)toggle.focus({preventScroll:true});
}
function toggleSocialPostMenu(button){
const menu=button.closest('.psn-social-post-menu');
if(!menu)return;
const wasOpen=menu===socialOpenPostMenu;
closeSocialPostMenu();
if(wasOpen)return;
clearTimeout(menu.__psnPostMenuCloseTimer);delete menu.__psnPostMenuCloseTimer;
menu.classList.remove('is-closing');
const options=menu.querySelector('.psn-social-post-options');
if(options){
const r=menu.getBoundingClientRect(),viewport=socialPinViewport(),height=options.offsetHeight+6;
menu.classList.toggle('opens-up',!!viewport&&r.bottom+height>viewport.bottom&&r.top-height>=viewport.top);
options.inert=false;
}
socialOpenPostMenu=menu;menu.classList.add('is-open');
button.setAttribute('aria-expanded','true');
}
function syncSocialPinPermissions(){
const list=feed();if(!list)return;
closeSocialPostMenu();
const staff=!!window.canModerateSession?.(),me=identity();
const posts=indexSocialPostsById(state.posts);
for(const card of list.children){
const post=posts.get(idOf(card.dataset.socialPost));
const controls=card.querySelector('.psn-social-post-controls');
if(post&&controls)controls.outerHTML=socialPostControlsMarkup(post,me,staff);
}
}
function postMarkup(post,renderContext=null){
const id=idOf(post.id);if(!id)return '';
const me=renderContext?.me??identity();
const escapedAuthor=esc(post.author);
const staff=renderContext?renderContext.staff:typeof window.canModerateSession==='function'&&window.canModerateSession();
const pinned=!!post.pinnedAt;
const editing=state.editId===id;
const profile=`<button type="button" class="psn-social-profile" data-social-action="profile" data-user="${escapedAuthor}" aria-label="View ${escapedAuthor} profile" onmouseenter="if(typeof playUiHover==='function')playUiHover()">${socialAvatar(post.author,post.avatar,false,me,false,renderContext)}<span><span class="psn-social-author-line"><span class="psn-social-author">${escapedAuthor}</span>${window.buildPsnRoleBadge(post.author,post,'social')}</span><span class="psn-social-age" data-social-post-age>${timeMarkup(post.createdAt)} · Public${post.editedAt?'<span class="psn-social-edited" title="Edited after publishing">Edited</span>':''}</span></span></button>`;
return `<article class="psn-social-card" data-social-post="${id}"${pinned?' data-social-pinned="true"':''}${socialPendingDeleteAttr('post',id)}${socialReactionToneAttr(post.myReaction)}>
      <div class="psn-social-head"><div class="psn-social-identity">${profile}</div>${socialPostControlsMarkup(post,me,staff)}</div>
      ${post.playing?`<div class="psn-social-playing-post">${socialPlayingMarkup(post.playing)}</div>`:''}
      ${editing?`<div class="psn-social-edit-panel"><div class="psn-social-textarea psn-social-rich-editor" contenteditable="true" role="textbox" aria-multiline="true" data-social-edit-input="${id}" aria-label="Edit publication">${socialSafeHtml(post.text)}</div>${socialFormatToolbar()}<div class="psn-social-attach-list" data-social-edit-attachments="${id}"></div><div class="psn-social-edit-actions"><button type="button" class="psn-social-btn" data-social-action="edit-cancel" data-id="${id}">Cancel</button><button type="button" class="psn-social-btn primary" data-social-action="edit-save" data-id="${id}"><i class="fas fa-check"></i> Save</button></div></div>`:(post.text?`<div class="psn-social-body${s(post.text).startsWith(SOCIAL_RICH_PREFIX)?' is-rich':''}">${socialTranslationContent('post',id,s(post.text))}</div>${socialTranslationButton('post',id,s(post.text))}`:'')}${socialPreviewMarkup(post.text)}${mediaMarkup(post.images)}
      ${postActionbar(post)}
    </article>`;
}
function socialFindComment(postId,id){
const key=String(id);
const base=state.comments.get(postId)?.find(comment=>String(comment.id)===key);
if(base)return base;
for(const thread of state.replyThreads.values()){
if(thread.postId!==postId)continue;
const item=thread.items.find(comment=>String(comment.id)===key);
if(item)return item;
}
return null;
}
function socialUpdateCachedComment(postId,id,text,editedAt){
const key=String(id);
const apply=comment=>{
if(String(comment.id)!==key)return;
comment.text=text;comment.editedAt=editedAt;
};
state.comments.get(postId)?.forEach(apply);
for(const thread of state.replyThreads.values())if(thread.postId===postId)thread.items.forEach(apply);
}
function socialThreadState(postId,parentId){
const key=String(parentId);
let thread=state.replyThreads.get(key);
if(!thread||thread.postId!==postId){
thread={postId,expanded:false,loaded:false,loading:false,items:[],after:null,error:'',serial:0};
state.replyThreads.set(key,thread);
}
return thread;
}
let socialInlineReplyId='';
let socialCommentEditing=null;
function socialCommentListMarkup(postId){
const base=state.comments.get(postId);
if(!Array.isArray(base))return '<p class="psn-social-muted">Loading comments…</p>';
const all=new Map();
for(const comment of base)all.set(String(comment.id),comment);
for(const thread of state.replyThreads.values())if(thread.postId===postId){
for(const comment of thread.items)if(!all.has(String(comment.id)))all.set(String(comment.id),comment);
}
const children=new Map();
for(const comment of all.values()){
const parentId=comment.parentId?String(comment.parentId):'';
const parent=parentId&&all.has(parentId)?parentId:'';
let siblings=children.get(parent);
if(!siblings)children.set(parent,siblings=[]);
siblings.push(comment);
}
const byCommentId=(a,b)=>Number(a.id)-Number(b.id);
const roots=children.get('')||[];
roots.sort(byCommentId);
const visited=new Set();
const renderContext=socialPostRenderContext();
const renderNode=(comment,depth=0)=>{
const cid=String(comment.id);
if(visited.has(cid)||depth>25)return '';
visited.add(cid);
const thread=state.replyThreads.get(cid);
const direct=children.get(cid)||[];
const count=Math.max(Number(comment.replyCount)||0,direct.length);
const expanded=!!thread?.expanded;
if(expanded&&direct.length>1)direct.sort(byCommentId);
const toggle=count?`<button type="button" class="psn-social-thread-toggle" data-social-thread-toggle="${cid}" data-post="${postId}" aria-controls="psn-social-thread-children-${cid}" aria-expanded="${expanded}"><i class="fas fa-chevron-down" aria-hidden="true"></i>${expanded?'Hide replies':`View ${count} ${count===1?'reply':'replies'}`}</button>`:'';
const childMarkup=expanded?`<div class="psn-social-thread-children" id="psn-social-thread-children-${cid}">${direct.map(child=>renderNode(child,depth+1)).join('')}${thread?.error?`<p class="psn-social-thread-message" role="status">${esc(thread.error)}</p>`:''}${thread?.loading?'<p class="psn-social-thread-message">Loading replies…</p>':!thread?.loaded||thread?.after?`<button type="button" class="psn-social-thread-more" data-social-thread-more="${cid}" data-post="${postId}"><i class="fas fa-chevron-down" aria-hidden="true"></i>${thread?.loaded?'Load more replies':'Load replies'}</button>`:''}</div>`:count?`<div class="psn-social-thread-children" id="psn-social-thread-children-${cid}" hidden></div>`:'';
return `<div class="psn-social-thread-node" data-social-thread-id="${cid}"${socialPendingDeleteAttr('comment',cid)}>${socialCommentMarkup(comment,postId,depth,renderContext)}${toggle}${childMarkup}</div>`;
};
const markup=roots.map(comment=>renderNode(comment)).join('');
return markup||'<p class="psn-social-muted">No comments yet. Start the conversation!</p>';
}
// Keep the editor and its controls together in the nearest Social scrollport.
let releaseSocialFit=null;
function socialFitDelta(top,bottom,start,end,fieldTop,fieldBottom){
 if(end<=start||bottom<=top)return 0;
 if(bottom-top>end-start){
  top=fieldTop;bottom=fieldBottom;
  if(bottom-top>end-start)return top>start||bottom<end?top-start:0;
 }
 return top<start?top-start:Math.max(0,bottom-end);
}
function fitSocialEditor(field,focus=true){
 if(!field?.isConnected)return;
 const panel=field.closest('.psn-social-comment-edit-panel,.is-inline-reply,.psn-social-edit-panel,.psn-social-compose-inner');
 const list=field.closest('.psn-social-comments-list');
 const root=list||field.closest('#scroll-area');
 releaseSocialFit?.();
 if(focus)field.focus({preventScroll:true});
 if(!panel||!root)return;
 const vv=window.visualViewport;
 const events=new AbortController();
 const options={signal:events.signal,passive:true};
 let frame=0,lastGoal=null;
 const composer=panel.closest('#psn-social-compose-fields');
 const observer=typeof ResizeObserver==='function'?new ResizeObserver(queue):null;
 function stop(){
  events.abort();observer?.disconnect();cancelAnimationFrame(frame);
  if(releaseSocialFit===stop)releaseSocialFit=null;
 }
 function queue(){
  if(!frame&&!events.signal.aborted)frame=requestAnimationFrame(fit);
 }
 function fit(){
  frame=0;
  if(!field.isConnected||field.closest('[hidden],[inert]'))return stop();
  const bounds=root.getBoundingClientRect(),box=panel.getBoundingClientRect();
  if(!bounds.height)return stop();
  if(composer?.getAnimations?.().some(a=>a.transitionProperty==='grid-template-rows'&&a.playState==='running'))return;
  if(!box.height)return;
  const y=vv?.offsetTop||0;
  let start=Math.max(bounds.top,y),end=Math.min(bounds.bottom,y+(vv?.height||innerHeight));
  if(!list){
   const header=document.querySelector('.global-main-header')?.getBoundingClientRect();
   const nav=document.querySelector('.nps-liquid-switcher')?.getBoundingClientRect();
   if(header?.height&&header.bottom<end)start=Math.max(start,header.bottom);
   if(nav?.height&&nav.top>start)end=Math.min(end,nav.top);
  }
  const pad=Math.min(12,Math.max(0,(end-start-box.height)/2));
  const input=box.height>end-start?field.getBoundingClientRect():box;
  const dy=socialFitDelta(box.top,box.bottom,start+pad,end-pad,input.top,input.bottom);
  if(Math.abs(dy)<1){lastGoal=null;return;}
  const goal=Math.max(0,Math.min(root.scrollHeight-root.clientHeight,root.scrollTop+dy));
  if(Math.abs(goal-root.scrollTop)<1||goal===lastGoal)return;
  lastGoal=goal;
  root.scrollTo({top:goal,behavior:matchMedia('(prefers-reduced-motion: reduce)').matches?'instant':'smooth'});
 }
 releaseSocialFit=stop;
 observer?.observe(panel);
 observer?.observe(root);
 vv?.addEventListener('resize',queue,options);
 window.addEventListener('resize',queue,options);
 root.addEventListener('wheel',stop,options);
 root.addEventListener('touchmove',stop,options);
 document.addEventListener('pointerdown',e=>{if(!panel.contains(e.target))stop();},{...options,capture:true});
 document.addEventListener('focusin',e=>{if(!panel.contains(e.target))stop();},options);
 composer?.addEventListener('transitionend',queue,options);
 panel.addEventListener('animationend',queue,options);
 queue();
}

function renderSocialCommentThreads(postId){
const list=document.querySelector('#psn-social-modal-body .psn-social-comments-list');
if(!list||state.modalPostId!==postId)return;
const previousScroll=list.scrollTop;
const active=document.activeElement;
const activeThread=active?.dataset?.socialThreadToggle||active?.dataset?.socialThreadMore;
const activeMode=active?.dataset?.socialThreadToggle?'toggle':'more';
const editingInput=active?.matches?.('.psn-social-comment-edit-input')?active:null;
const editingId=editingInput?.dataset.socialCommentEditInput;
const editingCursor=editingInput?[editingInput.selectionStart,editingInput.selectionEnd]:null;
if(socialCommentEditing&&socialCommentEditing.postId===postId){
const draft=list.querySelector(`[data-social-comment-edit-input="${socialCommentEditing.id}"]`);
if(draft)socialCommentEditing.value=draft.value;
}
const replyForm=list.querySelector('.psn-social-comment-form.is-inline-reply');
const focusedReply=replyForm?.contains(active)?active:null;
if(replyForm)replyForm.remove();
releaseSocialLinkPreviews(list);
list.innerHTML=socialCommentListMarkup(postId);
hydrateSocialLinkPreviews(list);
if(replyForm&&socialInlineReplyId){
const node=list.querySelector(`[data-social-thread-id="${socialInlineReplyId}"]`);
if(node)node.appendChild(replyForm);
else{clearSocialCommentAttachment(replyForm);if(socialGifCommentForm===replyForm)closeSocialGifPicker();socialInlineReplyId='';}
}
list.scrollTop=previousScroll;
if(focusedReply?.isConnected){if(releaseSocialFit)fitSocialEditor(focusedReply);else focusedReply.focus({preventScroll:true});}
if(editingId){
const next=list.querySelector(`[data-social-comment-edit-input="${editingId}"]`);
if(next){if(releaseSocialFit)fitSocialEditor(next);else next.focus({preventScroll:true});if(editingCursor)next.setSelectionRange(...editingCursor);}
}
if(activeThread){
const focus=list.querySelector(`[data-social-thread-${activeMode}="${activeThread}"]`)||list.querySelector(`[data-social-thread-toggle="${activeThread}"]`);
focus?.focus({preventScroll:true});
}
}
async function loadSocialCommentReplies(postId,parentId,reset=false,newOnly=false){
const thread=socialThreadState(postId,parentId);
if(thread.loading||state.modalPostId!==postId)return;
thread.loading=true;thread.error='';thread.serial++;
const serial=thread.serial;
const after=reset?'':newOnly?String(thread.items.reduce((max,item)=>Math.max(max,Number(item.id)||0),0)):thread.after||'';
renderSocialCommentThreads(postId);
let res=await call('social_comment_replies_list',{postId,parentId,after});
if(thread.serial!==serial||state.modalPostId!==postId)return;
if(!res.success&&(res.code==='timeout'||res.code==='session_pending'||res.message==='Could not load replies.')&&socialSessionReady()){
await new Promise(resolve=>setTimeout(resolve,1500));
if(thread.serial!==serial||state.modalPostId!==postId)return;
res=await call('social_comment_replies_list',{postId,parentId,after});
if(thread.serial!==serial||state.modalPostId!==postId)return;
}
thread.loading=false;
const previousHeight=document.getElementById('psn-social-thread-children-'+parentId)?.getBoundingClientRect().height||0;
if(!res.success){thread.error=res.message||'Could not load replies.';renderSocialCommentThreads(postId);if(thread.expanded)animateSocialThreadContent(postId,parentId,previousHeight);return;}
const next=Array.isArray(res.comments)?res.comments:[];
const map=new Map((reset?[]:thread.items).map(comment=>[String(comment.id),comment]));
for(const comment of next)map.set(String(comment.id),comment);
thread.items=Array.from(map.values());thread.loaded=true;thread.after=res.after||null;
renderSocialCommentThreads(postId);
if(thread.expanded)animateSocialThreadContent(postId,parentId,previousHeight);
}
const socialThreadMotionMs=260;
const socialThreadMotionEase='cubic-bezier(.22,.8,.24,1)';
function animateSocialThreadContent(postId,parentId,fromHeight){
if(window.matchMedia('(prefers-reduced-motion: reduce)').matches)return;
const section=document.getElementById('psn-social-thread-children-'+parentId);
if(!section||section.hidden||state.modalPostId!==postId||typeof section.animate!=='function')return;
const height=section.getBoundingClientRect().height;
if(Math.abs(height-fromHeight)<2)return;
section.style.overflow='hidden';
const animation=section.animate([{height:Math.max(0,fromHeight)+'px',opacity:fromHeight===0?0:1},{height:height+'px',opacity:1}],
{duration:socialThreadMotionMs,easing:socialThreadMotionEase});
animation.finished.catch(()=>{}).then(()=>{if(section.isConnected)section.style.removeProperty('overflow');});
}
async function toggleSocialCommentThread(postId,parentId){
const thread=socialThreadState(postId,parentId);
if(thread.animating)return;
if(thread.expanded){
const node=document.querySelector(`#psn-social-comments-modal [data-social-thread-id="${parentId}"]`);
const current=node?.querySelector('.psn-social-comment-form.is-inline-reply');
if(current&&socialInlineReplyId!==String(parentId))setSocialCommentReply(null);
const section=document.getElementById('psn-social-thread-children-'+parentId);
if(section&&!section.hidden&&typeof section.animate==='function'&&!window.matchMedia('(prefers-reduced-motion: reduce)').matches){
thread.animating=true;
section.style.overflow='hidden';
const from=section.getBoundingClientRect().height;
const animation=section.animate([{height:from+'px',opacity:1},{height:'0px',opacity:0}],
{duration:socialThreadMotionMs,easing:socialThreadMotionEase,fill:'forwards'});
try{await animation.finished;}catch(e){}
thread.animating=false;
animation.cancel();
if(state.modalPostId!==postId)return;
}
thread.expanded=false;
renderSocialCommentThreads(postId);
return;
}
thread.expanded=true;
renderSocialCommentThreads(postId);
animateSocialThreadContent(postId,parentId,0);
if(!thread.loaded&&!thread.loading)await loadSocialCommentReplies(postId,parentId);
}
function socialCommentMarkup(c,postId,depth=0,renderContext=null){
const cid=idOf(c.id);if(!cid)return '';
const me=renderContext?.me??identity();
const escapedAuthor=esc(c.author);
const canDelete=c.author===me||(renderContext?renderContext.staff:(typeof window.canModerateSession==='function'&&window.canModerateSession()));
const editing=socialCommentEditing&&socialCommentEditing.id===cid&&socialCommentEditing.postId===postId&&c.author===me;
const reply=c.parentId&&idOf(c.parentId);
const media=(Array.isArray(c.images)?c.images:[]).map(safeImage).filter(Boolean).slice(0,1);
const mediaHtml=media.length?`<div class="psn-social-comment-media">${media.map((url,index)=>`<button type="button" data-social-action="comment-image" data-id="${cid}" data-post="${postId}" data-index="${index}" aria-label="View attached image"><img loading="lazy" decoding="async" onload="window.psnSocialMediaLoaded(this)" onerror="window.psnSocialMediaFailed(this)" src="${esc(url)}" alt="Comment attachment"></button>`).join('')}</div>`:'';
return `<div class="psn-social-comment${reply?' is-reply':''}" data-social-comment="${cid}"${socialReactionToneAttr(c.myReaction)}><button type="button" class="psn-social-profile avatar-link" data-social-action="profile" data-user="${escapedAuthor}" aria-label="View ${escapedAuthor} profile" title="${escapedAuthor}">${socialAvatar(c.author,c.avatar,true,me,false,renderContext)}</button><div class="psn-social-comment-content"><div class="psn-social-comment-bubble">${depth>1&&reply&&c.parentAuthor?`<div class="psn-social-comment-reply-target">Replying to <strong>${esc(c.parentAuthor)}</strong></div>`:''}<div class="psn-social-head"><div class="psn-social-comment-byline"><button type="button" class="psn-social-profile" data-social-action="profile" data-user="${escapedAuthor}"><span class="psn-social-author-line"><span class="psn-social-author">${escapedAuthor}</span>${window.buildPsnRoleBadge(c.author,c,'social')}</span></button><span class="psn-social-comment-separator" aria-hidden="true">·</span><span class="psn-social-age">${timeMarkup(c.createdAt)}${c.editedAt?'<span class="psn-social-edited" title="Edited comment">Edited</span>':''}</span></div><div class="psn-social-actions">${canDelete?`<button type="button" class="psn-social-btn danger" data-social-action="comment-delete" data-id="${cid}" data-post="${postId}" aria-label="Delete comment" title="Delete comment"><i class="fas fa-trash-alt"></i></button>`:''}${c.author!==me?`<button type="button" class="psn-social-btn" data-social-action="comment-report" data-id="${cid}" aria-label="Report comment" title="Report comment"><i class="far fa-flag"></i></button>`:''}</div></div>${editing?`<div class="psn-social-comment-edit-panel"><textarea class="psn-social-comment-edit-input" data-social-comment-edit-input="${cid}" maxlength="1200" rows="2" aria-label="Edit comment">${esc(socialCommentEditing.value)}</textarea><div class="psn-social-comment-edit-actions"><button type="button" class="psn-social-btn" data-social-action="comment-edit-cancel" data-id="${cid}" data-post="${postId}" ${socialCommentEditing.saving?'disabled':''}>Cancel</button><button type="button" class="psn-social-btn primary" data-social-action="comment-edit-save" data-id="${cid}" data-post="${postId}" ${socialCommentEditing.saving?'disabled':''}><i class="fas fa-check"></i> Save</button></div></div>`:(c.text?`<p class="psn-social-comment-text">${socialTranslationContent('comment',cid,s(c.text))}</p>`:'')}${!editing&&c.text?socialPreviewMarkup(c.text):''}${c.playing?window.psnChatPlayingMarkup(c.playing):''}${mediaHtml}</div>${commentActionbar(c,postId)}</div></div>`;
}
function commentAreaMarkup(postId){
const comments=socialCommentListMarkup(postId);
const me=identity();
const avatar=typeof getResolvedUserAvatar==='function'?getResolvedUserAvatar(me):'';
const options=['😀','😄','😂','🥰','😍','😘','😎','🤔','😢','😮','❤️','👍','🔥','🎮','🎉','👏','🙏','💙','💚','🤩','🙌','💯','😅','🥳'];
return `<div class="psn-social-comments-list">${comments||'<p class="psn-social-muted">No comments yet. Start the conversation!</p>'}</div><form class="psn-social-comment-form" data-post="${postId}"><div class="psn-social-comment-compose-row"><span class="psn-social-comment-compose-avatar">${socialAvatar(me,avatar,true,me)}</span><div class="psn-social-comment-compose-panel"><div class="psn-social-comment-reply-context" hidden><span data-social-reply-label></span><button type="button" class="psn-social-comment-reply-cancel" data-social-reply-cancel title="Cancel reply" aria-label="Cancel reply"><i class="fas fa-times"></i></button></div><div class="psn-social-comment-compose-inputline"><textarea rows="1" maxlength="1200" required class="psn-social-comment-input" aria-label="Write a comment" placeholder="Write a comment…"></textarea><div class="psn-social-comment-compose-tools"><button type="button" data-social-comment-emoji title="Emoji" aria-label="Choose emoji"><i class="far fa-smile"></i></button><button type="button" data-social-comment-photo title="Photo" aria-label="Attach photo"><i class="far fa-images"></i></button><button type="button" data-social-comment-playing disabled aria-pressed="false" aria-label="Share the game you're playing"><i class="fas fa-gamepad" aria-hidden="true"></i></button><button type="button" data-social-comment-gif title="GIF" aria-label="Search GIFs"><span style="font-weight:800;font-size:10px">GIF</span></button><button type="submit" title="Send" aria-label="Send comment"><i class="fas fa-paper-plane"></i></button></div></div><div class="psn-social-comment-attachment" hidden></div><div class="psn-social-comment-emoji-picker" hidden>${options.map(item=>`<button type="button" data-social-comment-insert-emoji="${esc(item)}" aria-label="Insert ${esc(item)}">${esc(item)}</button>`).join('')}</div></div></div><input type="file" accept="image/png,image/jpeg,image/webp,image/gif" data-social-comment-file hidden></form>`;
}
function reconcileSocialCommentRows(list,postId,signature){
if(list.__psnSocialCommentsSignature===signature&&list.__psnSocialCommentsPostId===postId)return;
const firstRemote=!list.__psnSocialCommentsSignature&&!list.querySelector('[data-social-comment]');
renderSocialCommentThreads(postId);
if(firstRemote&&list.querySelector('[data-social-comment]')&&!window.matchMedia?.('(prefers-reduced-motion: reduce)').matches){
 list.animate?.([{opacity:0,transform:'translateY(6px)'},{opacity:1,transform:'translateY(0)'}],{duration:260,easing:'cubic-bezier(.22,1,.36,1)'});
}
list.__psnSocialCommentsPostId=postId;
list.__psnSocialCommentsSignature=signature;
}
function handleSocialInternalLink(event){
const youtube=event.target.closest('[data-social-youtube-id]');
if(youtube){
const videoId=youtube.dataset.socialYoutubeId||'';
if(/^[A-Za-z0-9_-]{11}$/.test(videoId)&&typeof window.playTrailerDirect==='function'){
event.preventDefault();if(typeof playUiClick==='function')playUiClick();window.playTrailerDirect(videoId);
}
return true;
}
const anchor=event.target.closest('[data-social-shared-url],[data-social-post-url],.psn-social-body a.psn-social-text-link,.psn-social-comment-text a.psn-social-text-link');
if(!anchor)return false;
const href=anchor.dataset.socialSharedUrl||anchor.dataset.socialPostUrl||anchor.href;
if(socialShareInfo(href)&&typeof window.openPsnContentSharedLinkInApp==='function'){
window.openPsnContentSharedLinkInApp(event,href);return true;
}
const postId=socialPostLinkId(href);
if(postId){event.preventDefault();if(anchor.closest('#psn-social-comments-modal'))closeCommentModal();window.psnSocialOpenPost(postId);return true;}
return false;
}
function ensureCommentModal(){
let overlay=document.getElementById('psn-social-comments-modal');if(overlay)return overlay;
overlay=document.createElement('div');
overlay.id='psn-social-comments-modal';overlay.className='sys-modal-overlay';overlay.hidden=true;
overlay.innerHTML=`<section class="sys-modal-content psn-social-comments-dialog" role="dialog" aria-modal="true" aria-labelledby="psn-social-comments-title">
      <div class="sys-modal-header"><h2 id="psn-social-comments-title"><i class="far fa-comment" aria-hidden="true"></i><span>Comments</span><span class="psn-social-action-count" id="psn-social-modal-count"></span></h2><button type="button" class="sys-modal-close" onmouseenter="if(typeof playUiHover==='function')playUiHover()" data-social-close-comments aria-label="Close comments"><i class="fas fa-times"></i></button></div>
      <div class="psn-social-modal-content"><div class="psn-social-modal-post" id="psn-social-modal-post"></div><div class="psn-social-modal-body" id="psn-social-modal-body"></div><div class="psn-social-modal-status" id="psn-social-modal-status" role="status" aria-live="polite"></div></div>
    </section>`;
document.body.appendChild(overlay);
overlay.addEventListener('click',event=>{
if(!state.modalPostId)return;
if(event.target===overlay||event.target.closest('[data-social-close-comments]')){closeCommentModal();return;}
if(handleSocialInternalLink(event))return;
const form=event.target.closest('.psn-social-comment-form')||overlay.querySelector('#psn-social-modal-body > .psn-social-comment-form');
const threadToggle=event.target.closest('[data-social-thread-toggle]');
if(threadToggle){toggleSocialCommentThread(state.modalPostId,threadToggle.dataset.socialThreadToggle);return;}
const threadMore=event.target.closest('[data-social-thread-more]');
if(threadMore){loadSocialCommentReplies(state.modalPostId,threadMore.dataset.socialThreadMore);return;}
const replyCancel=event.target.closest('[data-social-reply-cancel]');
if(replyCancel){setSocialCommentReply(null);return;}
const emojiButton=event.target.closest('[data-social-comment-emoji]');
if(emojiButton){const picker=form?.querySelector('.psn-social-comment-emoji-picker');if(picker)picker.hidden=!picker.hidden;return;}
const chosen=event.target.closest('[data-social-comment-insert-emoji]');
if(chosen){const input=form?.querySelector('textarea');if(input){const start=input.selectionStart,end=input.selectionEnd;input.setRangeText(chosen.dataset.socialCommentInsertEmoji,start,end,'end');playUiInput();input.dispatchEvent(new Event('input',{bubbles:true}));input.focus({preventScroll:true});}form.querySelector('.psn-social-comment-emoji-picker').hidden=true;return;}
if(event.target.closest('[data-social-comment-playing]')){
if(!form||form.dataset.sending==='1')return;
if(form.__socialCommentAttachment?.playing)clearSocialCommentAttachment(form);
else{
if(form.__socialCommentAttachment)return;
const playing=socialNowPlayingSnapshot();
if(!playing){updateCommentPlayingButton(form);return;}
setSocialCommentAttachment(form,{playing});
}
if(typeof playUiClick==='function')playUiClick();
return;
}
if(event.target.closest('[data-social-comment-photo]')){form?.querySelector('[data-social-comment-file]')?.click();return;}
if(event.target.closest('[data-social-comment-gif]')){const button=event.target.closest('[data-social-comment-gif]');socialGifCommentForm=form;toggleSocialGifPicker(button);return;}
if(event.target.closest('[data-social-comment-attachment-remove]')){clearSocialCommentAttachment(form);return;}
if(!event.target.closest('.psn-social-comment-emoji-picker')){const picker=form?.querySelector('.psn-social-comment-emoji-picker');if(picker)picker.hidden=true;}
const button=event.target.closest('[data-social-action]');if(button){if(typeof playUiClick==='function')playUiClick();performAction(button.dataset.socialAction,button);}
});
overlay.addEventListener('submit',submitComment);
overlay.addEventListener('keydown',event=>{
if(!event.target.matches('.psn-social-comment-input')||event.key!=='Enter'||event.shiftKey||event.isComposing)return;
event.preventDefault();
event.target.closest('form')?.requestSubmit();
});
// Native sizing keeps typing and wrapping in the same layout pass.
if(!window.CSS?.supports?.('field-sizing','content')){
const pendingSizes=new Set();
let resizeFrame=0;
overlay.addEventListener('input',event=>{
const input=event.target;
if(!input.matches('.psn-social-comment-input'))return;
pendingSizes.add(input);
if(resizeFrame)return;
resizeFrame=requestAnimationFrame(()=>{
resizeFrame=0;
const fields=Array.from(pendingSizes).filter(el=>el.isConnected&&!overlay.hidden);
pendingSizes.clear();
for(const el of fields)if(el.style.height!=='25px')el.style.height='25px';
const sizes=fields.map(el=>Math.min(110,Math.max(25,el.scrollHeight)));
fields.forEach((el,i)=>{if(sizes[i]>25)el.style.height=sizes[i]+'px';});
});
});
}
overlay.addEventListener('change',event=>{
if(!event.target.matches('[data-social-comment-file]'))return;
const form=event.target.closest('form'),file=event.target.files?.[0];event.target.value='';
if(!file)return;
if(!['image/png','image/jpeg','image/webp','image/gif'].includes(file.type)||file.size>8*1024*1024){const status=document.getElementById('psn-social-modal-status');if(status)status.textContent='Choose a PNG, JPEG, WEBP or GIF up to 8 MB.';return;}
setSocialCommentAttachment(form,{file,url:URL.createObjectURL(file)});
});
document.addEventListener('keydown',event=>{
if(event.key!=='Escape'&&event.key!=='Tab')return;
if(overlay.hidden||!state.modalPostId||document.querySelector('.psn-social-action-overlay')||socialReactors.overlay?.hidden===false)return;
const trailer=document.getElementById('trailer-modal');
if(trailer&&(trailer.style.display==='flex'||trailer.classList.contains('show'))){
if(event.key==='Escape'&&trailer.classList.contains('show')){event.preventDefault();event.stopImmediatePropagation();window.closeTrailer?.();}
return;
}
const sharedModal=document.getElementById('modal-shared-content-link');
if(sharedModal){
if(event.key==='Escape'&&sharedModal.classList.contains('show')){event.stopImmediatePropagation();window.declineSharedContentDeepLink?.(event);}
else if(event.key==='Tab'&&sharedModal.classList.contains('show')){
const buttons=[...sharedModal.querySelectorAll('button:not(:disabled)')];
const first=buttons[0],last=buttons[buttons.length-1];
if(first&&(!sharedModal.contains(document.activeElement)||(event.shiftKey?document.activeElement===first:document.activeElement===last))){event.preventDefault();(event.shiftKey?last:first).focus();}
}
return;
}
if(document.getElementById('modal-sys-list')?.classList.contains('show')||document.getElementById('modal-sys-profile')?.classList.contains('show')||document.getElementById('psn-image-modal')?.getClientRects().length)return;
if(event.key==='Escape'){
const gif=document.getElementById('psn-social-gif-picker');
if(gif&&!gif.hidden){event.preventDefault();event.stopImmediatePropagation();closeSocialGifPicker();return;}
const emoji=overlay.querySelector('.psn-social-comment-emoji-picker:not([hidden])');
if(emoji){event.preventDefault();event.stopImmediatePropagation();emoji.hidden=true;return;}
}
if(event.key==='Escape'&&socialCommentEditing&&event.target.closest('.psn-social-comment-edit-panel')&&!socialCommentEditing.saving){
event.preventDefault();event.stopImmediatePropagation();socialCommentEditing=null;renderSocialCommentThreads(state.modalPostId);return;
}
if(event.key==='Escape'&&socialInlineReplyId&&event.target.closest('.psn-social-comment-form.is-inline-reply')){
event.preventDefault();event.stopImmediatePropagation();setSocialCommentReply(null);return;
}
if(event.key==='Escape'){event.preventDefault();event.stopImmediatePropagation();closeCommentModal();return;}
if(event.key==='Tab'){
const items=[...overlay.querySelectorAll('button:not(:disabled),input:not(:disabled),textarea:not(:disabled),a[href]')].filter(el=>el.getClientRects().length);
if(!items.length)return;
const first=items[0],last=items[items.length-1];
if(event.shiftKey&&document.activeElement===first){event.preventDefault();last.focus();}
else if(!event.shiftKey&&document.activeElement===last){event.preventDefault();first.focus();}
}
},true);
return overlay;
}
const socialReactors ={overlay:null,kind:'post',id:'',postId:'',emoji:'',after:null,busy:false,serial:0,opener:null,count:0,refreshTimer:0};
const socialReactorsPages=new Map();
let socialReactorCacheGeneration=0;
const socialReactorPageKey=(kind,id,emoji,after)=>`${kind}:${id}:${emoji}:${after}`;
function invalidateSocialReactorPages(kind,id){
if(!id)return;
socialReactorCacheGeneration++;
const prefix=`${kind}:${id}:`;
for(const key of socialReactorsPages.keys())if(key.startsWith(prefix))socialReactorsPages.delete(key);
}
function cacheSocialReactorPage(key,result){
if(!result?.success)return;
socialReactorsPages.delete(key);
socialReactorsPages.set(key,{result,expires:Date.now()+8000});
while(socialReactorsPages.size>50)socialReactorsPages.delete(socialReactorsPages.keys().next().value);
}
function socialIsFriend(name){
const target=s(name).trim().toLowerCase();
return Array.isArray(window.friendsList)&&window.friendsList.some(friend=>s(friend?.name||friend).trim().toLowerCase()===target);
}
function ensureSocialReactorsModal(){
if(socialReactors.overlay)return socialReactors.overlay;
const overlay=document.createElement('div');overlay.id='psn-social-reactors-modal';overlay.hidden=true;
overlay.innerHTML=`<section class="psn-social-comments-dialog psn-social-reactors-dialog" role="dialog" aria-modal="true" aria-labelledby="psn-social-reactors-title">
      <div class="psn-social-modal-head"><div class="psn-social-modal-heading" id="psn-social-reactors-title"><span class="psn-social-modal-heading-icon"><i class="far fa-heart" aria-hidden="true"></i></span><span class="psn-social-modal-heading-label">Reactions</span><span class="psn-social-action-count" id="psn-social-reactors-total"></span></div><button type="button" class="sys-modal-close" onmouseenter="if(typeof playUiHover==='function')playUiHover()" data-reactors-close aria-label="Close reactions"><i class="fas fa-times"></i></button></div>
      <div class="psn-social-reactors-filters" id="psn-social-reactors-filters" role="group" aria-label="Filter reactions"></div>
      <div class="psn-social-reactors-list" id="psn-social-reactors-list">
        <div class="psn-social-reactors-rows" id="psn-social-reactors-rows" aria-live="polite"></div>
        <button type="button" class="psn-social-btn psn-social-reactors-more" data-reactors-more hidden><i class="fas fa-chevron-down" aria-hidden="true"></i><span>Load more</span></button>
      </div>
    </section>`;
overlay.addEventListener('click',event=>{
if(event.target===overlay||event.target.closest('[data-reactors-close]')){closeSocialReactors();return;}
const filter=event.target.closest('[data-reactors-emoji]');
if(filter){if(filter.dataset.reactorsEmoji!==socialReactors.emoji){socialReactors.emoji=filter.dataset.reactorsEmoji;renderSocialReactorsFilters();loadSocialReactors(false,true);}return;}
const more=event.target.closest('[data-reactors-more]');
if(more){loadSocialReactors(more.dataset.reactorsRetry!=='first');return;}
const friend=event.target.closest('[data-reactors-friend]');
if(friend){
const name=friend.dataset.reactorsFriend;
if(!name||typeof window.toggleFriend!=='function'||socialIsFriend(name))return;
friend.disabled=true;
friend.innerHTML='<i class="fas fa-spinner fa-spin" aria-hidden="true"></i>';
if(typeof playUiClick==='function')playUiClick();
Promise.resolve(window.toggleFriend(name,friend.dataset.avatar,friend,{desiredFriendState:true}))
.catch(()=>false)
.finally(()=>{
if(!friend.isConnected)return;
if(socialIsFriend(name)){
overlay.querySelectorAll('[data-reactors-friend]').forEach(button=>{if(button.dataset.reactorsFriend.toLowerCase()===name.toLowerCase())button.remove();});
}else{
friend.disabled=false;
friend.innerHTML='<i class="fas fa-user-plus" aria-hidden="true"></i>';
}
});
return;
}
const chat=event.target.closest('[data-reactors-chat]');
if(chat){const name=chat.dataset.reactorsChat;if(name&&typeof window.openDirectMessage==='function'){if(typeof playUiClick==='function')playUiClick();closeSocialReactors();window.openDirectMessage(name,{silent:true});}return;}
const person=event.target.closest('[data-reactors-user]');
if(person){
 const name=person.dataset.reactorsUser;
 if(name&&typeof openProfileModal==='function'){
  if(typeof playUiClick==='function')playUiClick();
  window.psnOpenProfileWithAvatarPress(person,()=>{
   if(overlay.hidden||overlay.inert)return;
   socialReactors.profileOpener=person;
   overlay.inert=true;
   overlay.querySelector('[role="dialog"]')?.setAttribute('aria-modal','false');
   document.body.classList.add('psn-social-reactors-stacked');
   try{openProfileModal(encodeURIComponent(name));}
   catch(error){window.psnSocialRestoreReactorsAfterProfile();throw error;}
  });
 }
 return;
}
});
overlay.addEventListener('keydown',event=>{
if(event.key!=='Tab')return;
const items=[...overlay.querySelectorAll('button:not([disabled]):not([hidden])')].filter(el=>el.getClientRects().length);
if(!items.length)return;
const first=items[0],last=items[items.length-1];
if(event.shiftKey&&document.activeElement===first){event.preventDefault();last.focus();}
else if(!event.shiftKey&&document.activeElement===last){event.preventDefault();first.focus();}
});
document.body.appendChild(overlay);socialReactors.overlay=overlay;
document.addEventListener('keydown',event=>{if(event.key==='Escape'&&overlay.hidden===false&&!overlay.inert){event.preventDefault();event.stopImmediatePropagation();closeSocialReactors();}},true);
return overlay;
}
function renderSocialReactorsFilters(){
const target=socialReactors.kind==='comment'
?socialFindComment(socialReactors.postId,socialReactors.id)
:state.posts.find(post=>post.id===socialReactors.id);
const counts=(Array.isArray(target?.reactions)?target.reactions:[]).filter(r=>Number(r.count)>0);
const host=socialReactors.overlay?.querySelector('#psn-social-reactors-filters');if(!host)return;
const total=counts.reduce((n,r)=>n+(Number(r.count)||0),0);
socialReactors.count=total;
const label=socialReactors.overlay.querySelector('#psn-social-reactors-total');
if(label&&label.textContent!==String(total))label.textContent=String(total);
const items=[{emoji:'',text:'All',count:total},...counts.map(row=>({emoji:row.emoji,text:'',count:Number(row.count)}))];
const signature=JSON.stringify(items);
if(host.__psnSocialReactorFiltersSignature!==signature){
const active=host.contains(document.activeElement)?document.activeElement.dataset.reactorsEmoji:null;
host.innerHTML=items.map(item=>`<button type="button" class="psn-social-reactors-filter${socialReactors.emoji===item.emoji?' is-selected':''}" data-reactors-emoji="${esc(item.emoji)}" aria-pressed="${socialReactors.emoji===item.emoji}">${item.emoji?`<span class="psn-social-reactors-filter-emoji" aria-hidden="true">${esc(item.emoji)}</span>`:`<span class="psn-social-reactors-filter-text">${esc(item.text||'All')}</span>`}<span class="psn-social-reactors-filter-count">${Number(item.count)||0}</span></button>`).join('');
host.__psnSocialReactorFiltersSignature=signature;
if(active!=null)Array.from(host.children).find(button=>button.dataset.reactorsEmoji===active)?.focus({preventScroll:true});
}else for(const button of host.children){
const selected=button.dataset.reactorsEmoji===socialReactors.emoji;
button.classList.toggle('is-selected',selected);
if(button.getAttribute('aria-pressed')!==String(selected))button.setAttribute('aria-pressed',String(selected));
}
}
window.psnSocialRestoreReactorsAfterProfile=function(){
 const overlay=socialReactors.overlay;
 if(!overlay||!overlay.inert)return false;
 overlay.inert=false;
 overlay.querySelector('[role="dialog"]')?.setAttribute('aria-modal','true');
 document.body.classList.remove('psn-social-reactors-stacked');
 const opener=socialReactors.profileOpener;
 socialReactors.profileOpener=null;
 if(socialReactors.refreshAfterProfile){socialReactors.refreshAfterProfile=false;refreshOpenSocialReactors(socialReactors.kind,socialReactors.id);}
 if(!overlay.hidden)(opener?.isConnected?opener:overlay.querySelector('[data-reactors-close]'))?.focus({preventScroll:true});
 return true;
};
function closeSocialReactors(){
const overlay=socialReactors.overlay;if(!overlay||overlay.hidden)return;
const wasStacked=overlay.inert;
if(wasStacked){overlay.inert=false;overlay.querySelector('[role="dialog"]')?.setAttribute('aria-modal','true');document.body.classList.remove('psn-social-reactors-stacked');socialReactors.profileOpener=null;}
overlay.hidden=true;socialReactors.serial++;socialReactors.busy=false;socialReactors.listAnimation?.cancel();socialReactors.listAnimation=null;clearTimeout(socialReactors.refreshTimer);
overlay.querySelector('#psn-social-reactors-list')?.removeAttribute('aria-busy');
const opener=socialReactors.opener;
socialReactors.id='';socialReactors.opener=null;socialReactors.after=null;socialReactors.refreshAfterProfile=false;
if(!wasStacked&&opener?.isConnected)opener.focus({preventScroll:true});
}
function openSocialReactors(btn){
const id=idOf(btn.dataset.id);if(!id)return;
notify('');
const kind=btn.dataset.kind==='comment'?'comment':'post';
const postId=idOf(btn.dataset.post||id);
const overlay=ensureSocialReactorsModal();
socialReactors.kind=kind;socialReactors.id=id;socialReactors.postId=postId;
socialReactors.emoji='';socialReactors.after=null;socialReactors.opener=btn;
socialReactors.serial++;socialReactors.busy=false;
overlay.inert=false;overlay.hidden=false;renderSocialReactorsFilters();
overlay.querySelector('[data-reactors-close]')?.focus({preventScroll:true});
loadSocialReactors(false);
}
function socialReactorSkeleton(count=4){
return '<div class="psn-social-reactors-placeholder" aria-hidden="true"><span class="psn-social-reactors-placeholder-avatar"></span><span class="psn-social-reactors-placeholder-text"><span class="psn-social-reactors-placeholder-line"></span><span class="psn-social-reactors-placeholder-line short"></span></span></div>'.repeat(count);
}
async function loadSocialReactors(more=false,animateFilter=false){
const overlay=socialReactors.overlay;if(!overlay||overlay.hidden)return;
if(more&&(socialReactors.busy||!socialReactors.after))return;
const id=socialReactors.id,kind=socialReactors.kind,emoji=socialReactors.emoji;
const serial=++socialReactors.serial;socialReactors.busy=true;
const after=more?socialReactors.after:'';
const cacheKey=socialReactorPageKey(kind,id,emoji,after);
const cacheGeneration=socialReactorCacheGeneration;
const cached=socialReactorsPages.get(cacheKey);
const cacheHit=cached&&cached.expires>Date.now();
const list=overlay.querySelector('#psn-social-reactors-list');
const rows=overlay.querySelector('#psn-social-reactors-rows');
if(!more){socialReactors.listAnimation?.cancel();socialReactors.listAnimation=null;}
const revealRows=()=>{
 if(!animateFilter||window.matchMedia?.('(prefers-reduced-motion: reduce)').matches||!rows.animate)return;
 socialReactors.listAnimation?.cancel();
 socialReactors.listAnimation=rows.animate([{opacity:.18,transform:'translateY(7px)'},{opacity:1,transform:'translateY(0)'}],{duration:240,easing:'cubic-bezier(.2,.75,.25,1)'});
};
const moreButton=overlay.querySelector('[data-reactors-more]');
if(!more){
socialReactors.after=null;moreButton.hidden=true;moreButton.disabled=false;
moreButton.classList.remove('is-loading');
list.scrollTop=0;
if(!cacheHit){rows.innerHTML=socialReactorSkeleton();list.setAttribute('aria-busy','true');revealRows();}
}else if(!cacheHit){moreButton.disabled=true;moreButton.classList.add('is-loading');moreButton.innerHTML='<i class="fas fa-spinner" aria-hidden="true"></i><span>Loading...</span>';}
const result=cacheHit?cached.result:await call('social_reactors_list',{kind,id,emoji,after});
if(!cacheHit&&cacheGeneration===socialReactorCacheGeneration)cacheSocialReactorPage(cacheKey,result);
if(serial!==socialReactors.serial||overlay.hidden)return;
socialReactors.busy=false;
list.removeAttribute('aria-busy');
moreButton.disabled=false;moreButton.classList.remove('is-loading');
if(!result.success){
if(!more){rows.innerHTML=`<div class="psn-social-reactors-empty">${esc(result.message||'Could not load reactions.')}</div>`;revealRows();}
else notify(result.message||'Could not load reactions.',true);
moreButton.hidden=false;moreButton.innerHTML='<i class="fas fa-redo-alt" aria-hidden="true"></i><span>Try again</span>';moreButton.dataset.reactorsRetry=more?'more':'first';
return;
}
moreButton.dataset.reactorsRetry='more';moreButton.innerHTML='<i class="fas fa-chevron-down" aria-hidden="true"></i><span>Load more</span>';
const users=Array.isArray(result.users)?result.users:[];
const currentUser=identity(),currentName=currentUser.toLowerCase(),avatarBatch={};
const friendNames=new Set();
if(users.length&&Array.isArray(window.friendsList)){
for(const friend of window.friendsList)friendNames.add(s(friend?.name||friend).trim().toLowerCase());
}
const markup=users.map(user=>{
const name=s(user.name);
window.PSNAvatarFrames.ingest(name,user.settingsData,avatarBatch);
const escapedName=esc(name),escapedEmoji=esc(user.emoji);
const me=name.toLowerCase()===currentName;
const actions=me?'':`<span class="psn-social-reactors-actions">${friendNames.has(name.trim().toLowerCase())?'':`<button type="button" class="btn-mini-round btn-friend-add psn-social-reactors-quick-action" data-reactors-friend="${escapedName}" data-avatar="${esc(safeImage(user.avatar))}" title="Add ${escapedName} as friend" aria-label="Add ${escapedName} as friend"><i class="fas fa-user-plus" aria-hidden="true"></i></button>`}<button type="button" class="btn-mini-round psn-social-reactors-quick-action psn-social-reactors-chat-action" data-reactors-chat="${escapedName}" title="Chat with ${escapedName}" aria-label="Chat with ${escapedName}"><i class="fas fa-comment-dots" aria-hidden="true"></i></button></span>`;
return `<div class="psn-social-reactors-person"><button type="button" class="psn-social-reactors-user" data-reactors-user="${escapedName}" aria-label="View ${escapedName} profile">${socialAvatar(name,user.avatar,false,currentUser,true,avatarBatch)}<span class="psn-social-reactors-name">${escapedName}</span></button>${actions}<span class="psn-social-reactors-emoji" aria-label="${escapedEmoji}">${escapedEmoji}</span></div>`;
}).join('');
if(!more){rows.innerHTML=markup||'<div class="psn-social-reactors-empty">No reactions yet.</div>';revealRows();}
else rows.insertAdjacentHTML('beforeend',markup);
socialReactors.after=result.nextAfter||null;
moreButton.hidden=!socialReactors.after;
if(users.length)window.queuePsnUserMetaRefresh?.(users.map(user=>user.name),{maxAge:15000,authoritative:true});
}
function refreshOpenSocialReactors(kind,id){
if(socialReactors.overlay?.hidden!==false||socialReactors.kind!==kind||socialReactors.id!==id)return;
clearTimeout(socialReactors.refreshTimer);
if(socialReactors.overlay.inert){socialReactors.refreshAfterProfile=true;return;}
socialReactors.refreshTimer=setTimeout(()=>{
if(socialReactors.overlay?.inert){socialReactors.refreshAfterProfile=true;return;}
if(socialReactors.overlay?.hidden===false){renderSocialReactorsFilters();loadSocialReactors(false);}
},400);
}
function askSocialAction({title,message,report=false,confirmLabel='Confirm',opener=null}){
return new Promise(resolve=>{
const overlay=document.createElement('div');
overlay.className='sys-modal-overlay psn-social-action-overlay';
overlay.style.display='flex';
overlay.innerHTML=`<section class="sys-modal-content psn-social-action-dialog" role="dialog" aria-modal="true" aria-labelledby="psn-social-action-title">
        <div class="sys-modal-header"><h2><i class="fas fa-${report?'flag':'trash-alt'}" aria-hidden="true"></i><span id="psn-social-action-title"></span></h2><button type="button" class="sys-modal-close" onmouseenter="if(typeof playUiHover==='function')playUiHover()" data-social-action-cancel aria-label="Close"><i class="fas fa-times"></i></button></div>
        <div class="sys-modal-body psn-social-action-dialog-body"><p></p>
          ${report?'<textarea maxlength="500" rows="4" placeholder="Describe the issue…" aria-label="Reason for report" required></textarea><div class="psn-social-action-dialog-error" role="alert"></div>':''}
          <div class="psn-social-action-dialog-footer"><button type="button" class="site-disclaimer-btn" onmouseenter="if(typeof playUiHover==='function')playUiHover()" data-social-action-cancel><i class="fas fa-times" aria-hidden="true"></i> Cancel</button><button type="button" class="site-disclaimer-btn primary" onmouseenter="if(typeof playUiHover==='function')playUiHover()" data-social-action-submit><i class="fas fa-${report?'flag':'check'}" aria-hidden="true"></i><span></span></button></div>
        </div>
      </section>`;
overlay.querySelector('#psn-social-action-title').textContent=title;
overlay.querySelector('p').textContent=message;
overlay.querySelector('[data-social-action-submit] span').textContent=confirmLabel;
let closed=false;
const focusBefore=opener?.isConnected?opener:document.activeElement;
const finish=value=>{
if(closed)return;
closed=true;
if(value===null){if(typeof playUiBack==='function')playUiBack();}
else if(typeof playUiClick==='function')playUiClick();
overlay.classList.remove('show');
const cleanup=()=>{
document.removeEventListener('keydown',keys,true);overlay.remove();
if(focusBefore?.isConnected)focusBefore.focus({preventScroll:true});
resolve(value);
};
if(window.matchMedia?.('(prefers-reduced-motion: reduce)').matches)cleanup();
else setTimeout(cleanup,300);
};
const keys=event=>{
if(event.key==='Escape'){event.preventDefault();event.stopImmediatePropagation();finish(null);return;}
if(event.key==='Tab'){
if(closed){event.preventDefault();return;}
const items=[...overlay.querySelectorAll('button,textarea')].filter(node=>node.getClientRects().length);
if(!items.length)return;
if(event.shiftKey&&document.activeElement===items[0]){event.preventDefault();items.at(-1).focus();}
else if(!event.shiftKey&&document.activeElement===items.at(-1)){event.preventDefault();items[0].focus();}
}
};
overlay.addEventListener('click',event=>{
if(closed)return;
if(event.target===overlay||event.target.closest('[data-social-action-cancel]'))return finish(null);
if(event.target.closest('[data-social-action-submit]')){
if(!report)return finish(true);
const reason=overlay.querySelector('textarea').value.trim();
if(!reason){overlay.querySelector('.psn-social-action-dialog-error').textContent='Please enter a reason.';overlay.querySelector('textarea').focus();return;}
finish(reason);
}
});
document.body.appendChild(overlay);
document.addEventListener('keydown',keys,true);
requestAnimationFrame(()=>requestAnimationFrame(()=>{
if(closed)return;
overlay.classList.add('show');
(overlay.querySelector('textarea')||overlay.querySelector('.psn-social-action-dialog-footer [data-social-action-cancel]')).focus({preventScroll:true});
}));
});
}
function openCommentModal(postId,opener){
const post=state.posts.find(x=>x.id===postId);
if(!post||socialPendingDeleteAttr('post',postId))return;
clearTimeout(socialCommentsRecoveryTimer);socialCommentsRecoveryTimer=0;
clearTimeout(socialCommentsBusyTimer);socialCommentsBusyTimer=0;
socialCommentsRecoveryCount=0;
notify('');
const overlay=ensureCommentModal();
clearTimeout(overlay.__psnCloseTimer);overlay.__psnCloseTimer=0;overlay.__psnMotionSerial=(overlay.__psnMotionSerial||0)+1;
if(socialInlineReplyId)setSocialCommentReply(null);
socialInlineReplyId='';socialCommentEditing=null;
state.modalPostId=postId;state.modalOpener=opener||null;state.replyThreads.clear();state.openComments.clear();state.openComments.add(postId);
const name=document.getElementById('psn-social-modal-post');
if(name){name.textContent='';const strong=document.createElement('strong');strong.textContent=post.author;const separator=document.createElement('span');separator.className='psn-social-modal-post-separator';separator.textContent='·';separator.setAttribute('aria-hidden','true');const preview=document.createElement('span');preview.className='psn-social-modal-post-preview';preview.textContent=(socialPlainText(post.text)||(post.playing?.title?`Playing ${post.playing.title}`:'Photo publication')).slice(0,170);name.append(strong,separator,preview);}
setSocialReactionTone(overlay.querySelector('.psn-social-comments-dialog'),post.myReaction);
const count=document.getElementById('psn-social-modal-count');if(count)count.textContent=String(post.comments||0);
const body=document.getElementById('psn-social-modal-body');if(body){releaseSocialLinkPreviews(body);clearSocialCommentAttachment(body.querySelector('.psn-social-comment-form'));body.innerHTML=commentAreaMarkup(postId);commentShareAvailable=window.psnIsPlayingShareAvailable();updateCommentPlayingButton(body.querySelector(':scope > .psn-social-comment-form'),commentShareAvailable);}
const status=document.getElementById('psn-social-modal-status');if(status)status.textContent='';
delete overlay.dataset.psnNavSuspended;delete overlay.__psnNavCommentScroll;
const alreadyOpen=!overlay.hidden&&overlay.classList.contains('show');
overlay.hidden=false;overlay.inert=false;
document.body.classList.add('psn-social-comments-stacked');
hydrateSocialLinkPreviews(overlay);
const serial=overlay.__psnMotionSerial;
const reveal=()=>{if(overlay.__psnMotionSerial!==serial||state.modalPostId!==postId||overlay.hidden)return;overlay.classList.add('show');overlay.querySelector('[data-social-close-comments]')?.focus({preventScroll:true});};
if(alreadyOpen)reveal();else requestAnimationFrame(()=>requestAnimationFrame(reveal));
loadComments(postId);
}
window.psnSocialSuspendCommentModalForNavigation=function(){
const overlay=document.getElementById('psn-social-comments-modal');
if(!overlay||overlay.hidden||!state.modalPostId)return false;
overlay.__psnMotionSerial=(overlay.__psnMotionSerial||0)+1;
overlay.__psnNavCommentScroll=overlay.querySelector('.psn-social-comments-list')?.scrollTop||0;
overlay.dataset.psnNavSuspended='1';
releaseSocialLinkPreviews(overlay,true);
overlay.classList.remove('show');overlay.hidden=true;
document.body.classList.remove('psn-social-comments-stacked');
return true;
};
window.psnSocialRestoreCommentModalFromNavigation=function(){
const overlay=document.getElementById('psn-social-comments-modal');
if(!overlay||overlay.dataset.psnNavSuspended!=='1'||!state.modalPostId)return false;
delete overlay.dataset.psnNavSuspended;
overlay.hidden=false;overlay.inert=false;overlay.classList.add('show');
document.body.classList.add('psn-social-comments-stacked');
hydrateSocialLinkPreviews(overlay);
const list=overlay.querySelector('.psn-social-comments-list');
if(list){
const scroll=overlay.__psnNavCommentScroll||0;
list.scrollTop=scroll;
requestAnimationFrame(()=>{if(!overlay.hidden&&overlay.querySelector('.psn-social-comments-list')===list)list.scrollTop=scroll;});
}
return true;
};
function closeCommentModal(){
state.focusCommentIds=[];state.focusReportedCommentId=null;
const overlay=document.getElementById('psn-social-comments-modal');
if(!overlay||!state.modalPostId||(overlay.hidden&&overlay.dataset.psnNavSuspended!=='1'))return;
releaseSocialFit?.();
clearTimeout(socialCommentsRefreshTimer);socialCommentsRefreshTimer=0;
clearTimeout(socialCommentsRecoveryTimer);socialCommentsRecoveryTimer=0;
clearTimeout(socialCommentsBusyTimer);socialCommentsBusyTimer=0;
socialCommentsRecoveryCount=0;
closeSocialGifPicker();socialGifCommentForm=null;
const opener=state.modalOpener;
const serial=overlay.__psnMotionSerial=(overlay.__psnMotionSerial||0)+1;
const animate=!overlay.hidden&&overlay.classList.contains('show')&&!window.matchMedia?.('(prefers-reduced-motion: reduce)').matches;
overlay.classList.remove('show');
overlay.inert=true;
delete overlay.dataset.psnNavSuspended;delete overlay.__psnNavCommentScroll;
socialCommentEditing=null;state.modalRequest++;state.modalPostId=null;state.replyThreads.clear();state.openComments.clear();state.modalOpener=null;
const finish=()=>{
if(overlay.__psnMotionSerial!==serial||state.modalPostId)return;
overlay.__psnCloseTimer=0;overlay.hidden=true;
setSocialCommentReply(null);
clearSocialCommentAttachment(overlay.querySelector('#psn-social-modal-body > .psn-social-comment-form'));
releaseSocialLinkPreviews(overlay,true);
document.body.classList.remove('psn-social-comments-stacked');
if(opener?.isConnected&&(!document.activeElement||document.activeElement===document.body||overlay.contains(document.activeElement)))opener.focus({preventScroll:true});
};
if(typeof playUiBack==='function')playUiBack();
if(animate)overlay.__psnCloseTimer=setTimeout(finish,300);else finish();
}
window.psnSocialCloseCommentsForSharedContent=function(){
const overlay=document.getElementById('psn-social-comments-modal');
if(overlay&&!overlay.hidden)closeCommentModal();
};
function setSocialCommentReply(comment){
const overlay=document.getElementById('psn-social-comments-modal');
const list=overlay?.querySelector('.psn-social-comments-list');
if(!list)return;
let form=list.querySelector('.psn-social-comment-form.is-inline-reply');
const id=comment?idOf(comment.id):'';
if(!id){
if(form){if(socialGifCommentForm===form)closeSocialGifPicker();clearSocialCommentAttachment(form);form.remove();}
socialInlineReplyId='';
return;
}
const node=list.querySelector(`[data-social-thread-id="${id}"]`);
if(!node)return;
if(form&&socialInlineReplyId===id){fitSocialEditor(form.querySelector('textarea'));return;}
if(form){if(socialGifCommentForm===form)closeSocialGifPicker();clearSocialCommentAttachment(form);form.remove();}
const main=overlay.querySelector('#psn-social-modal-body > .psn-social-comment-form');
if(!main)return;
form=main.cloneNode(true);
form.classList.add('is-inline-reply');
form.dataset.parentId=id;
delete form.dataset.sending;
form.querySelector('button[type="submit"]').disabled=false;
clearSocialCommentAttachment(form);
const emojiPicker=form.querySelector('.psn-social-comment-emoji-picker');
if(emojiPicker)emojiPicker.hidden=true;
const context=form.querySelector('.psn-social-comment-reply-context');
if(context){context.hidden=false;context.querySelector('[data-social-reply-label]').textContent='Replying to '+comment.author;}
const input=form.querySelector('textarea');
if(input){input.value='';input.placeholder='Write a public reply…';input.setAttribute('aria-label','Reply to '+comment.author);}
socialInlineReplyId=id;
const thread=socialThreadState(state.modalPostId,id);
if(Number(comment.replyCount)>0&&!thread.expanded){thread.expanded=true;renderSocialCommentThreads(state.modalPostId);if(!thread.loaded&&!thread.loading)loadSocialCommentReplies(state.modalPostId,id);}
(list.querySelector(`[data-social-thread-id="${id}"]`)||node).appendChild(form);
fitSocialEditor(input);
}
function clearSocialCommentAttachment(form,refreshControls=true){
if(!form)return;
if(form.__socialCommentAttachment?.file)URL.revokeObjectURL(form.__socialCommentAttachment.url);
form.__socialCommentAttachment=null;
const preview=form.querySelector('.psn-social-comment-attachment');
if(preview){preview.replaceChildren();preview.hidden=true;}
const input=form.querySelector('textarea');if(input)input.required=true;
if(refreshControls)updateCommentPlayingButton(form);
}
function setSocialCommentAttachment(form,attachment){
if(!form)return;
clearSocialCommentAttachment(form,false);
form.__socialCommentAttachment=attachment;
const preview=form.querySelector('.psn-social-comment-attachment');
if(!preview)return;
if(attachment.playing)preview.innerHTML=window.psnChatPlayingMarkup(attachment.playing,true);
else{
const img=document.createElement('img');img.src=attachment.url;img.alt='Comment attachment';preview.append(img);
}
const remove=document.createElement('button');remove.type='button';remove.className='psn-social-comment-attachment-remove';remove.dataset.socialCommentAttachmentRemove='';remove.title='Remove attachment';remove.setAttribute('aria-label','Remove attachment');remove.innerHTML='<i class="fas fa-times"></i>';
preview.append(remove);preview.hidden=false;
updateCommentPlayingButton(form);
const input=form.querySelector('textarea');if(input)input.required=false;
}
async function submitComment(event){
const form=event.target.closest('.psn-social-comment-form');if(!form)return;
event.preventDefault();
const postId=idOf(form.dataset.post),input=form.querySelector('textarea');
const text=input?.value.trim(),attachment=form.__socialCommentAttachment;
const parentId=form.classList.contains('is-inline-reply')?form.dataset.parentId||null:null;
if(!postId||(!text&&!attachment)||postId!==state.modalPostId||form.dataset.sending==='1')return;
form.dataset.sending='1';
const submit=form.querySelector('button[type="submit"]');if(submit)submit.disabled=true;
const status=document.getElementById('psn-social-modal-status');
try{
const playing=attachment?.playing;
const shareSession=playing?capturePsnAccountSession():null;
if(playing){
const current=window.myCurrentPS3Status;
if(!window.psnIsPlayingShareAvailable() || playing.title!==s(current.title).trim().slice(0,180) || playing.titleId!==s(current.titleId).trim().toUpperCase().slice(0,32))
throw Error('Your playing status changed. Remove the game and attach it again.');
}
let images=[];
if(attachment&&!playing){
if(attachment.file){if(typeof uploadToCloudinary!=='function')throw Error('Photo upload is unavailable.');
if(status)status.textContent='Uploading attachment…';
const url=await uploadToCloudinary(attachment.file);if(!url)throw Error('Could not upload attachment.');images=[url];
}else images=[attachment.url];
}
if(postId!==state.modalPostId||!form.isConnected)return;
const res=await call('social_comment_create',{postId,text,parentId,images,autoFollow:document.getElementById('auto-follow-posts-toggle')?.checked,...(playing?{playing}:{})});
if(shareSession&&!isPsnAccountSessionCurrent(shareSession))return;
if(!res.success)throw Error(res.message||'Could not comment.');
syncPostFollow({id:postId,following:res.following});
if(playing&&res.id&&res.playing?.title)window.checkTrophyProgress?.('share_playing',1);
if(postId!==state.modalPostId||!form.isConnected)return;
if(input){input.value='';input.style.removeProperty('height');}
clearSocialCommentAttachment(form);
if(parentId)setSocialCommentReply(null);
if(status)status.textContent='';
if(parentId&&state.modalPostId===postId){
const parent=socialFindComment(postId,parentId);
if(parent)parent.replyCount=(Number(parent.replyCount)||0)+1;
const thread=socialThreadState(postId,parentId);
thread.expanded=true;
const author=identity();
const avatar=typeof getResolvedUserAvatar==='function'?getResolvedUserAvatar(author):'';
thread.items.push({id:String(res.id),postId,author,avatar,text,images,parentId,...(res.playing?{playing:res.playing}:{}),
parentAuthor:parent?.author||'',createdAt:new Date().toISOString(),replyCount:0,reactions:[],myReaction:''});
renderSocialCommentThreads(postId);
}
await loadComments(postId);
schedulePostRefresh(postId);
}catch(err){if(status)status.textContent=err.message||'Could not comment.';}
finally{delete form.dataset.sending;if(submit&&submit.isConnected)submit.disabled=false;}
}
function skeletonMarkup(count=3){
const single='<div class="psn-social-card psn-social-skeleton" aria-hidden="true"><div class="psn-social-skeleton-head"><span class="psn-social-skeleton-avatar"></span><span class="psn-social-skeleton-lines"><span class="psn-social-skeleton-bar name"></span><span class="psn-social-skeleton-bar date"></span></span></div><div class="psn-social-skeleton-body"><span class="psn-social-skeleton-bar long"></span><span class="psn-social-skeleton-bar medium"></span><span class="psn-social-skeleton-bar short"></span></div><div class="psn-social-skeleton-actions"><span class="psn-social-skeleton-bar"></span><span class="psn-social-skeleton-bar"></span><span class="psn-social-skeleton-bar"></span></div></div>';
return single.repeat(count);
}
function showSocialSkeletonRows(host,count=3){
if(!host)return;
let reusable=host.children.length===count;
if(reusable)for(const row of host.children){if(!row.classList.contains('psn-social-skeleton')){reusable=false;break;}}
if(!reusable)host.innerHTML=skeletonMarkup(count);
window.setupSkeletonAnimations?.(host,{selector:'.psn-social-skeleton'});
}
function showSocialFeedLoading(el,entry=false){
if(!el)return;
if(!entry&&el.getAttribute('aria-busy')==='true'&&el.firstElementChild?.classList.contains('psn-social-skeleton'))return;
clearSocialEntryReveals();
pauseSocialLinkPreviews(true);
showSocialSkeletonRows(el);
el.setAttribute('aria-busy','true');
}
let socialEntryObserver=null;
const socialEntryPending=new Set(),socialEntryRunning=new Map();
const socialEntryMotion=window.matchMedia('(prefers-reduced-motion: reduce)');
function finishSocialEntry(row){
if(socialOpenPostMenu&&row?.contains(socialOpenPostMenu))closeSocialPostMenu();
const wasPending=socialEntryPending.delete(row),cleanup=socialEntryRunning.get(row);
if(!wasPending&&!cleanup)return;
if(wasPending)socialEntryObserver?.unobserve(row);
if(cleanup){row.removeEventListener('animationend',cleanup);row.removeEventListener('animationcancel',cleanup);socialEntryRunning.delete(row);}
row.classList.remove('psn-social-entry-pending','psn-social-entry-rise');
row.removeAttribute('data-psn-skeleton-handoff');
row.style.removeProperty('--psn-social-entry-delay');
if(!socialEntryPending.size){socialEntryObserver?.disconnect();socialEntryObserver=null;}
}
function clearSocialEntryReveals(){
closeSocialPostMenu();clearSocialPinMotion();
socialEntryObserver?.disconnect();socialEntryObserver=null;
for(const row of socialEntryPending)finishSocialEntry(row);
for(const row of socialEntryRunning.keys())finishSocialEntry(row);
}
window.psnSocialClearEntryReveals=clearSocialEntryReveals;
window.psnSocialPrepareEntry=()=>{

const list=feed();if(!list)return;
const sameOwner=state.owner===identity();
if(sameOwner&&state.posts.length){
// Replay the original post reveal on each entry without rebuilding the feed.
// The single IntersectionObserver animates only posts entering the viewport;
// link-preview hydration and refresh still wait until the panel has entered.
clearSocialEntryReveals();
revealSocialRows(list.children);
return;
}
if(sameOwner&&state.loaded){
if(state.loading||(!state.stale&&Date.now()-socialFeedFetchedAt<=SOCIAL_FILTER_CACHE_MS)){
window.refreshPsnPageEmptyStates?.();return;
}
state.loaded=false;
}
showSocialFeedLoading(list,true);
};
socialEntryMotion.addEventListener?.('change',()=>{if(socialEntryMotion.matches)clearSocialEntryReveals();});
document.addEventListener('visibilitychange',()=>{if(document.hidden)clearSocialEntryReveals();});
function revealSocialRows(rows,skeletonHandoff=false){
watchFreshPosts(rows);
if(!visible()||window.isRestoringHistory||socialEntryMotion.matches||document.hidden||typeof IntersectionObserver!=='function')return;
const list=feed();if(!list)return;
const eligible=Array.from(rows).filter(row=>row?.matches('[data-social-post]')&&row.parentElement===list&&!row.inert&&!socialEntryPending.has(row)&&!socialEntryRunning.has(row));
if(!eligible.length)return;
if(!socialEntryObserver){
const observer=new IntersectionObserver(entries=>{
if(socialEntryObserver!==observer)return;
if(!visible()||document.hidden){clearSocialEntryReveals();return;}
const batch=[];
for(const entry of entries){
const row=entry.target;
if(!socialEntryPending.has(row))continue;
if(!row.isConnected||row.parentElement!==list){finishSocialEntry(row);continue;}
if(entry.isIntersecting)batch.push(row);
}
batch.sort((a,b)=>a===b?0:(a.compareDocumentPosition(b)&Node.DOCUMENT_POSITION_FOLLOWING?-1:1));
batch.forEach((row,index)=>{
socialEntryPending.delete(row);socialEntryObserver?.unobserve(row);
row.style.setProperty('--psn-social-entry-delay',Math.min(index*65,260)+'ms');
row.classList.remove('psn-social-entry-pending');
row.classList.add('psn-social-entry-rise');
const cleanup=event=>{if(event.target===row&&(event.animationName==='psnFeaturedServerRise'||event.animationName==='psnSkeletonHandoff'))finishSocialEntry(row);};
socialEntryRunning.set(row,cleanup);
row.addEventListener('animationend',cleanup);row.addEventListener('animationcancel',cleanup);
});
if(!socialEntryPending.size){socialEntryObserver?.disconnect();socialEntryObserver=null;}
},{root:document.getElementById('scroll-area'),rootMargin:'40px 0px',threshold:0});
socialEntryObserver=observer;
}
for(const row of eligible){
row.toggleAttribute('data-psn-skeleton-handoff',skeletonHandoff);
row.classList.add('psn-social-entry-pending');
socialEntryPending.add(row);socialEntryObserver.observe(row);
}
if(!socialEntryPending.size){socialEntryObserver?.disconnect();socialEntryObserver=null;}
}
function renderFeed(reveal=true){
freshObserver?.disconnect();freshObserver=null;
const el=feed();if(!el)return;
const skeletonHandoff=consumePsnSkeletonHandoff(el);
clearSocialEntryReveals();
const empty=state.filter==='mine'
?['No posts from you yet.','Your public posts will appear here.']
:state.filter==='friends'
?['No friends have posted yet.','Switch to All to see the community.']
:['No publications here yet.','Be the first to share something!'];
pauseSocialLinkPreviews(true);
const socialPostRenderContextCached=state.posts.length?socialPostRenderContext():null;
el.innerHTML=state.posts.length?state.posts.map(post=>postMarkup(post,socialPostRenderContextCached)).join(''):
`<div class="psn-page-empty-state psn-social-empty" role="status"><i class="far fa-comments" aria-hidden="true"></i><strong>${empty[0]}</strong><p>${empty[1]}</p></div>`;
if(state.posts.length)hydrateSocialLinkPreviews(el);
if(reveal&&state.posts.length)revealSocialRows(el.children,skeletonHandoff);
else watchFreshPosts(el.children);
if(!state.posts.length&&typeof window.registerPsnPageEmptyStates==='function')window.registerPsnPageEmptyStates(el.firstElementChild);
const more=document.getElementById('psn-social-more');if(more)more.hidden=!state.before;
if(typeof window.updateScrollButtonsVisibility==='function')window.updateScrollButtonsVisibility(false);
}
function socialWireEqual(a,b){
if(a===b)return true;
if(a==null||b==null||typeof a!==typeof b||typeof a!=='object')return false;
const array=Array.isArray(a);
if(array!==Array.isArray(b))return false;
if(array){
if(a.length!==b.length)return false;
for(let i=0;i<a.length;i++)if(!socialWireEqual(a[i],b[i]))return false;
return true;
}
if(Object.getPrototypeOf(a)!==Object.prototype||Object.getPrototypeOf(b)!==Object.prototype)
return JSON.stringify(a)===JSON.stringify(b);
const aKeys=Object.keys(a),bKeys=Object.keys(b);
if(aKeys.length!==bKeys.length)return false;
for(let i=0;i<aKeys.length;i++){
const key=aKeys[i];
if(key!==bKeys[i]||!socialWireEqual(a[key],b[key]))return false;
}
return true;
}
function indexSocialPostsById(posts){
const map=new Map();
posts.forEach(post=>map.set(String(post.id),post));
return map;
}
function compareSocialCachedPosts(oldPosts,updated){
let sameOrder=oldPosts.length===updated.length,oldById=null,changedPosts=null;
for(let i=0;i<updated.length;i++){
const post=updated[i];
let previous=oldPosts[i];
if(!previous||String(previous.id)!==String(post.id)){
sameOrder=false;
if(!oldById)oldById=indexSocialPostsById(oldPosts);
previous=oldById.get(String(post.id));
}
if(!previous||!socialWireEqual(previous,post)){
if(!changedPosts)changedPosts=new Set();
changedPosts.add(post);
}
}
if(sameOrder&&!changedPosts)return null;
return{sameOrder,oldById,changedPosts};
}
const socialPinAnimations=new Map();
let socialPinExitLayer=null;
function clearSocialPinExitLayer(){
const active=socialPinExitLayer;if(!active)return;
socialPinExitLayer=null;active.layer.remove();
if(active.positionChanged)active.parent.style.position=active.previousPosition;
}
function clearSocialPinMotion(){
for(const [element,animation] of socialPinAnimations){animation.cancel();element.classList.remove('psn-social-pin-moving');}
socialPinAnimations.clear();clearSocialPinExitLayer();
}
function animateSocialPinElement(element,frames,duration=360,onFinish=null){
if(!element?.isConnected||typeof element.animate!=='function'){onFinish?.();return;}
socialPinAnimations.get(element)?.cancel();
let animation;
try{animation=element.animate(frames,{duration,easing:'cubic-bezier(.22,1,.36,1)',fill:'none'});}
catch(_){onFinish?.();return;}
socialPinAnimations.set(element,animation);
const settle=()=>{
if(socialPinAnimations.get(element)!==animation)return;
socialPinAnimations.delete(element);onFinish?.();
};
animation.finished.then(settle,settle);
}
function socialPinChangedIds(oldPosts,updated){
const oldPins=new Map(),nextPins=new Map(),ids=new Set();
for(const post of oldPosts)if(post.pinnedAt)oldPins.set(String(post.id),post.pinnedAt);
for(const post of updated)if(post.pinnedAt)nextPins.set(String(post.id),post.pinnedAt);
for(const [id,date] of nextPins)if(oldPins.get(id)!==date)ids.add(id);
for(const id of oldPins.keys())if(!nextPins.has(id))ids.add(id);
return ids;
}
function socialPinViewport(){
const area=document.getElementById('scroll-area');
if(!area)return null;
const r=area.getBoundingClientRect(),top=Math.max(0,r.top),bottom=Math.min(window.innerHeight,r.bottom);
return bottom>top?{top,bottom}:null;
}
function socialVisiblePinRows(el,viewport){
// The feed may contain hundreds of previously loaded cards. Binary-search
// its vertical order, then only measure the viewport plus its nearest rows.
const rows=Array.from(el.children).filter(row=>row.dataset.socialPost&&!row.inert&&!row.hasAttribute('data-psn-social-delete-pending'));
const cache=new Map(),rectAt=i=>{
if(!cache.has(i))cache.set(i,rows[i].getBoundingClientRect());
return cache.get(i);
};
let lo=0,hi=rows.length;
while(lo<hi){const mid=(lo+hi)>>1;if(rectAt(mid).bottom<=viewport.top)lo=mid+1;else hi=mid;}
const result=new Map();
for(let i=lo;i<rows.length&&result.size<32;i++){
const rect=rectAt(i);if(rect.top>=viewport.bottom)break;
if(rect.width&&rect.height&&rect.bottom>viewport.top)result.set(rows[i].dataset.socialPost,{row:rows[i],rect});
}
return result;
}
function beginSocialPinMotion(el,oldPosts,updated){
const ids=socialPinChangedIds(oldPosts,updated);
if(!ids.size)return null;
clearSocialPinMotion();
if(!visible()||document.hidden||socialEntryMotion.matches||window.isRestoringHistory||typeof Element.prototype.animate!=='function')return null;
const viewport=socialPinViewport();if(!viewport)return null;
if(socialOpenPostMenu&&ids.has(socialOpenPostMenu.closest('[data-social-post]')?.dataset.socialPost))closeSocialPostMenu();
const before=socialVisiblePinRows(el,viewport);
const focusedId=document.activeElement?.closest?.('.psn-social-post-menu-toggle')?.dataset.id||null;
return{ids,before,focusedId};
}
function socialPinExitGhost(el,record){
const row=record.row;
if(row.isConnected||!el.parentElement)return;
if(!socialPinExitLayer){
const parent=el.parentElement,previousPosition=parent.style.position,positionChanged=getComputedStyle(parent).position==='static';
if(positionChanged)parent.style.position='relative';
const layer=document.createElement('div');layer.className='psn-social-pin-exit-layer';layer.inert=true;layer.setAttribute('aria-hidden','true');
el.after(layer);socialPinExitLayer={layer,parent,previousPosition,positionChanged};
}
const active=socialPinExitLayer,origin=active.layer.getBoundingClientRect(),r=record.rect;
// Reuse the detached rendered card instead of cloning/loading its media.
// No interactive or duplicate DOM IDs remain in the temporary overlay.
// The live hover overlay is shared across views. Its observer runs only
// after this synchronous cleanup, so release it before stripping IDs.
window.psnClearEnhancedHoverWithin?.(row);
const sharedHover=row.querySelector('#psn-hover-light-fx');
if(sharedHover)document.body.append(sharedHover);
row.removeAttribute('data-social-post');row.removeAttribute('id');row.querySelectorAll('[id]').forEach(node=>node.removeAttribute('id'));
row.inert=true;row.classList.add('psn-social-pin-exiting');
Object.assign(row.style,{position:'absolute',left:(r.left-origin.left)+'px',top:(r.top-origin.top)+'px',width:r.width+'px',height:r.height+'px',margin:'0',boxSizing:'border-box',transform:'none',transition:'none'});
active.layer.append(row);
animateSocialPinElement(row,[{translate:'0 0',opacity:1,scale:1},{translate:'0 -20px',opacity:0,scale:.98}],260,()=>{
row.remove();if(socialPinExitLayer===active&&!active.layer.childElementCount)clearSocialPinExitLayer();
});
}
function finishSocialPinMotion(el,snapshot){
if(!snapshot||!visible()||document.hidden||socialEntryMotion.matches)return;
const viewport=socialPinViewport();if(!viewport)return;
const after=socialVisiblePinRows(el,viewport);
if(snapshot.focusedId&&snapshot.ids.has(snapshot.focusedId))after.get(snapshot.focusedId)?.row.querySelector('.psn-social-post-menu-toggle')?.focus({preventScroll:true});
for(const [id,entry] of after){
const previous=snapshot.before.get(id),pinChanged=snapshot.ids.has(id),row=entry.row;
if(!previous&&!pinChanged)continue;
const dy=previous?previous.rect.top-entry.rect.top:16;
if(Math.abs(dy)>1||pinChanged){
// Avoid competing entry reveals on the same visible card. Independent
// translate/scale properties coexist with the site's hover transform.
finishSocialEntry(row);
const frames=pinChanged&&!previous?[{translate:'0 18px',opacity:0,scale:.985},{translate:'0 0',opacity:1,scale:1}]:
pinChanged?[{translate:`0 ${dy}px`,scale:.99},{translate:'0 0',scale:1}]:[{translate:`0 ${dy}px`},{translate:'0 0'}];
if(pinChanged)row.classList.add('psn-social-pin-moving');
animateSocialPinElement(row,frames,pinChanged?420:360,()=>row.classList.remove('psn-social-pin-moving'));
const label=pinChanged&&row.querySelector('.psn-social-pinned-label');
if(label)animateSocialPinElement(label,[{opacity:0,translate:'0 -5px'},{opacity:1,translate:'0 0'}],330);
}
}
for(const id of snapshot.ids){
const previous=snapshot.before.get(id);
if(previous&&!after.has(id))socialPinExitGhost(el,previous);
}
}
function reconcileSocialCachedFeed(el,oldPosts,updated,comparison){
const pinMotion=beginSocialPinMotion(el,oldPosts,updated);
try{
const{sameOrder,changedPosts}=comparison;
// A refresh with the same ordered IDs needs only the edited cards.
// Validate the live children first. Partial lists still take the full path.
if(sameOrder&&el.children.length===updated.length){
const edits=[];
let aligned=true;
for(let i=0;i<updated.length;i++){
const post=updated[i],row=el.children[i];
if(row.dataset.socialPost!==String(post.id)){aligned=false;break;}
if(changedPosts.has(post))edits.push({post,row});
}
if(aligned){
const context=socialPostRenderContext();
const holder=document.createElement('div');
for(const {post,row} of edits){
holder.innerHTML=postMarkup(post,context);
const replacement=holder.firstElementChild;
if(!replacement)continue;
finishSocialEntry(row);releaseSocialLinkPreviews(row);
row.replaceWith(replacement);
hydrateSocialLinkPreviews(replacement);
}
return;
}
}
const oldById=comparison.oldById||indexSocialPostsById(oldPosts);
const rows=Array.from(el.children);
if(!updated.length||!oldPosts.length||rows.some(row=>!row.hasAttribute('data-social-post'))){
renderFeed(false);
revealSocialRows(Array.from(el.children).filter(row=>row.dataset.socialPost&&!oldById.has(row.dataset.socialPost)));
return;
}
const byId=new Map();
for(const row of rows)byId.set(row.dataset.socialPost,row);
const nextIds=new Set();
updated.forEach(post=>nextIds.add(String(post.id)));
for(const row of rows){
if(!nextIds.has(row.dataset.socialPost)){
finishSocialEntry(row);releaseSocialLinkPreviews(row);row.remove();
}
}
let context=null;
const newRows=[];
let cursor=el.firstElementChild;
for(const post of updated){
const id=String(post.id),previous=oldById.get(id);
let row=byId.get(id);
const changed=!previous||changedPosts?.has(post);
if(!row||changed){
const holder=document.createElement('div');holder.innerHTML=postMarkup(post,context??=socialPostRenderContext());
const replacement=holder.firstElementChild;
if(!replacement)continue;
if(row){
finishSocialEntry(row);releaseSocialLinkPreviews(row);
if(cursor===row)cursor=replacement;
row.replaceWith(replacement);
}
row=replacement;
if(row!==cursor)el.insertBefore(row,cursor);
hydrateSocialLinkPreviews(row);
if(!previous)newRows.push(row);
}else if(row!==cursor)el.insertBefore(row,cursor);
cursor=row.nextElementSibling;
}
revealSocialRows(newRows);
}finally{finishSocialPinMotion(el,pinMotion);}
}
let socialFeedFlight=null;
function loadFeed(...args){
const flight=loadSocialFeedPage(...args);
if(state.loading&&(!socialFeedFlight||socialFeedFlight.request!==state.activeRequest))socialFeedFlight={request:state.activeRequest,flight};
return flight;
}
async function loadSocialFeedPage(more=false,silent=false,replaceCached=false){
if(!visible()){if(!more)state.stale=true;return;}
if(!socialSessionReady()){
state.stale=true;
const list=feed();
if(list&&!state.loaded&&!state.posts.length)showSocialFeedLoading(list);
return;
}
if(state.loading){
if(more||state.inflightMode===state.filter&&state.inflightOwner===identity())return;
state.activeRequest++;
state.loading=false;
}
observeSocket();
const el=feed();if(!el)return;
if(!silent)notify('');
if(!more)state.requestSerial++;
const serial=state.requestSerial;
const mode=state.filter;
const requestId=++state.activeRequest;
if(!more&&(!silent||(!state.loaded&&!state.posts.length)))showSocialFeedLoading(el);
const moreLoading=document.getElementById('psn-social-loading-more');
if(more&&moreLoading){moreLoading.hidden=false;showSocialSkeletonRows(moreLoading,1);}
state.loading=true;
state.inflightMode=mode;
state.inflightOwner=identity();
const res=await call('social_feed_list',{filter:mode,friendsOnly:mode==='friends',before:more?state.before:null});
if(requestId!==state.activeRequest||mode!==state.filter||serial!==state.requestSerial||state.inflightOwner!==identity())return;
state.loading=false;
if(socialPinRefreshPending){
socialPinRefreshPending=false;
const owner=identity();
queueMicrotask(()=>{if(owner===identity()&&mode===state.filter)queueSocialPinRefresh();});
}
el.removeAttribute('aria-busy');
const moreSkeletonHandoff=consumePsnSkeletonHandoff(moreLoading);
if(moreLoading){moreLoading.hidden=true;moreLoading.innerHTML='';}
state.inflightMode=null;
state.inflightOwner=null;
if(!visible()){state.stale=true;return;}
if(!res.success||!Array.isArray(res.posts)){
if(res.code==='session_pending'||!socialSessionReady()){
state.stale=true;
if(!state.loaded&&!state.posts.length)showSocialFeedLoading(el);
return;
}
notify(res.message||'Could not load feed.',true);
if(!more&&!state.posts.length){
state.loaded=false;
consumePsnSkeletonHandoff(el);
el.innerHTML='<div class="psn-page-empty-state psn-social-empty" role="status"><i class="fas fa-exclamation-circle" aria-hidden="true"></i><strong>Could not load community posts.</strong><p>Check your connection and try again.</p><button type="button" class="psn-social-btn psn-social-retry" data-social-action="retry">Try again</button></div>';
if(typeof window.registerPsnPageEmptyStates==='function')window.registerPsnPageEmptyStates(el.firstElementChild);
}
return;
}
if(res.counts)saveSocialPostCounts(res.counts);
else if(!more)scheduleSocialCountRefresh();
const pins=!more&&Array.isArray(res.pins)?res.pins:null;
const pinnedIds=pins?new Set(pins.map(post=>post.id)):null;
const incoming=pins?[...pins,...res.posts.filter(post=>!pinnedIds.has(post.id))]:res.posts;
const hadPosts=state.posts.length>0;
if(more){
const ids=new Set();
state.posts.forEach(post=>ids.add(post.id));
const appended=incoming.filter(post=>!ids.has(post.id));
state.posts.push(...appended);
state.before=res.nextBefore||null;
if(hadPosts&&appended.length){
const previousTail=el.lastElementChild;
const context=socialPostRenderContext();
el.insertAdjacentHTML('beforeend',appended.map(post=>postMarkup(post,context)).join(''));
const appendedRows=[];
for(let row=previousTail?previousTail.nextElementSibling:el.firstElementChild;row;row=row.nextElementSibling){hydrateSocialLinkPreviews(row);appendedRows.push(row);}
revealSocialRows(appendedRows,moreSkeletonHandoff);
}else if(!hadPosts)renderFeed();
}else if(pins&&state.loaded&&silent&&(replaceCached||pins.length||state.posts.some(post=>post.pinnedAt))){
const oldPosts=state.posts,oldBefore=state.before;
const firstPageLast=res.posts[res.posts.length-1]?.id;
const incomingIds=new Set(incoming.map(post=>post.id));
// Retain only actually loaded chronological pages; old pins outside that
// range are not ordinary cached pages. The first page is authoritative for pins.
const older=res.nextBefore&&firstPageLast?oldPosts.filter(post=>
!incomingIds.has(post.id)&&newer(firstPageLast,post.id)&&
(!oldBefore||!newer(oldBefore,post.id))
).map(post=>post.pinnedAt?{...post,pinnedAt:null}:post):[];
older.sort((a,b)=>newer(a.id,b.id)?-1:newer(b.id,a.id)?1:0);
const updated=[...incoming,...older];
const comparison=compareSocialCachedPosts(oldPosts,updated);
state.posts=updated;
state.before=older.length?oldBefore:(res.nextBefore||null);
if(comparison)reconcileSocialCachedFeed(el,oldPosts,updated,comparison);
}else if(replaceCached&&state.loaded){
const oldPosts=state.posts;
const oldBefore=state.before;
const oldHadMorePages=oldPosts.length>incoming.length;
const firstPageLast=incoming[incoming.length-1]?.id;
const incomingIds=new Set();
incoming.forEach(post=>incomingIds.add(post.id));
const older=res.nextBefore&&firstPageLast?oldPosts.filter(post=>!incomingIds.has(post.id)&&newer(firstPageLast,post.id)):[];
const updated=[...incoming,...older];
const comparison=compareSocialCachedPosts(oldPosts,updated);
state.posts=updated;
state.before=older.length&&oldHadMorePages?oldBefore:(res.nextBefore||null);
if(comparison)reconcileSocialCachedFeed(el,oldPosts,updated,comparison);
}else if(silent&&state.loaded&&hadPosts&&incoming.length===0&&!res.nextBefore){
state.posts=[];
state.before=null;
renderFeed();
}else if(silent&&state.loaded&&hadPosts){
const known=new Set();
state.posts.forEach(post=>known.add(post.id));
const added=incoming.filter(post=>!known.has(post.id));
if(added.length){
state.posts.unshift(...added);
const context=socialPostRenderContext();
el.insertAdjacentHTML('afterbegin',added.map(post=>postMarkup(post,context)).join(''));
let row=el.firstElementChild;
const addedRows=[];
for(const post of added){
if(!row)break;
addedRows.push(row);
hydrateSocialLinkPreviews(row);
row=row.nextElementSibling;
}
revealSocialRows(addedRows);
}
if(!state.before)state.before=res.nextBefore||null;
}else{
state.posts=incoming;
state.before=res.nextBefore||null;
renderFeed();
}
state.loaded=true;
if(!more){state.stale=false;socialFeedFetchedAt=Date.now();}
saveSocialFilterSnapshot(!more);
updateInfiniteFeed();
if(typeof window.updateScrollButtonsVisibility==='function')window.updateScrollButtonsVisibility(false);
if(state.modalPostId&&state.openComments.has(state.modalPostId))loadComments(state.modalPostId);
}
function stopSocialInfiniteFeed(){
if(state.infiniteObserver){state.infiniteObserver.disconnect();state.infiniteObserver=null;}
if(state.scrollFallback){
state.scrollFallback.root?.removeEventListener('scroll',state.scrollFallback.handler);
if(state.scrollFallback.frame)cancelAnimationFrame(state.scrollFallback.frame);
state.scrollFallback=null;
}
}
function updateInfiniteFeed(){
const sentinel=document.getElementById('psn-social-sentinel');
const more=document.getElementById('psn-social-more');
if(!sentinel)return;
if(more){
const hidden=!state.before,label=state.loading?'Loading…':'Load More';
if(more.hidden!==hidden)more.hidden=hidden;
if(more.disabled!==state.loading)more.disabled=state.loading;
if(more.textContent!==label)more.textContent=label;
}
if(!state.before||!visible()){stopSocialInfiniteFeed();return;}
if(typeof IntersectionObserver==='function'){
if(!state.infiniteObserver){
const observer=new IntersectionObserver(entries=>{
if(state.infiniteObserver===observer&&entries.some(entry=>entry.isIntersecting)&&visible()&&state.before&&!state.loading)loadFeed(true,true);
},{root:document.getElementById('scroll-area'),rootMargin:'650px 0px',threshold:0});
state.infiniteObserver=observer;
observer.observe(sentinel);
}
}else if(!state.scrollFallback){
const scrollArea=document.getElementById('scroll-area');
if(!scrollArea)return;
const fallback={root:scrollArea,frame:0,handler:null};
fallback.handler=()=>{
if(fallback.frame)return;
fallback.frame=requestAnimationFrame(()=>{
fallback.frame=0;
if(state.scrollFallback!==fallback||!visible()||!state.before||state.loading)return;
if(scrollArea.scrollTop+scrollArea.clientHeight>=scrollArea.scrollHeight-650)loadFeed(true,true);
});
};
state.scrollFallback=fallback;
scrollArea.addEventListener('scroll',fallback.handler,{passive:true});
}
}
function replacePostCard(postId){
const post=state.posts.find(p=>p.id===postId);
const card=document.querySelector(`[data-social-post="${postId}"]`);
if(!card||!post)return;
const wrap=document.createElement('div');wrap.innerHTML=postMarkup(post);
finishSocialEntry(card);
releaseSocialLinkPreviews(card);
const replacement=wrap.firstElementChild;
freshObserver?.unobserve(card);
card.replaceWith(replacement);
watchFreshPosts([replacement]);
hydrateSocialLinkPreviews(replacement);
}
async function insertPublishedPost(postId){
const id=idOf(postId);
const result=await call('social_feed_list',{focusId:id,filter:'all'});
const post=result.success&&Array.isArray(result.posts)?result.posts[0]:null;
if(!post||post.id!==id)return loadFeed(false,true);
invalidateSocialFilterSnapshots('post',id,identity());
const remaining=state.posts.filter(item=>item.id!==id);
const pinned=remaining.filter(item=>item.pinnedAt);
state.posts=[...pinned,post,...remaining.filter(item=>!item.pinnedAt)];
const el=feed();if(!el)return;
if(!el.querySelector('[data-social-post]'))el.innerHTML='';
const previousRow=el.querySelector(`[data-social-post="${id}"]`);
if(previousRow){finishSocialEntry(previousRow);releaseSocialLinkPreviews(previousRow);previousRow.remove();}
const lastPin=pinned.length?el.querySelector(`[data-social-post="${pinned[pinned.length-1].id}"]`):null;
if(lastPin)lastPin.insertAdjacentHTML('afterend',postMarkup(post));
else el.insertAdjacentHTML('afterbegin',postMarkup(post));
const newRow=el.querySelector(`[data-social-post="${id}"]`);
if(newRow){hydrateSocialLinkPreviews(newRow);revealSocialRows([newRow]);}
state.loaded=true;
saveSocialFilterSnapshot();
updateInfiniteFeed();
}
let socialCommentsInFlight=null;
let socialCommentsRecoveryTimer=0;
let socialCommentsRecoveryCount=0;
let socialCommentsBusyTimer=0;
async function loadComments(postId){
if(state.modalPostId!==postId)return;
const current=socialCommentsInFlight;
if(current&&current.postId===postId&&current.request===state.modalRequest){
current.dirty=true;
if(socialCommentsRefreshTimer){clearTimeout(socialCommentsRefreshTimer);socialCommentsRefreshTimer=0;}
return current.promise;
}
if(socialCommentsRefreshTimer){clearTimeout(socialCommentsRefreshTimer);socialCommentsRefreshTimer=0;}
if(socialCommentsRecoveryTimer){clearTimeout(socialCommentsRecoveryTimer);socialCommentsRecoveryTimer=0;}
const request=++state.modalRequest;
clearTimeout(socialCommentsBusyTimer);
socialCommentsBusyTimer=setTimeout(()=>{
if(state.modalPostId!==postId||state.modalRequest!==request)return;
const status=document.getElementById('psn-social-modal-status');
if(status&&!status.textContent){status.style.color='var(--text-muted)';status.textContent='Server busy. Still loading comments…';}
},7000);
const operation=(async()=>{
const focusCommentId=idOf(state.focusReportedCommentId);
const focusIds=focusCommentId?[...new Set([focusCommentId,...(state.focusCommentIds||[])])]:[];
const res=await call('social_comments_list',{postId,...(focusCommentId?{focusCommentId,focusIds}:{})});
if(state.modalPostId!==postId||request!==state.modalRequest)return;
clearTimeout(socialCommentsBusyTimer);socialCommentsBusyTimer=0;
const status=document.getElementById('psn-social-modal-status');
const recoverable=res.code==='timeout'||res.code==='session_pending'||res.message==='Could not load comments.';
if(!res.success){
if(status){status.style.removeProperty('color');status.textContent=res.message||'Could not load comments.';}
if(recoverable&&socialCommentsRecoveryCount<1&&socialSessionReady()){
socialCommentsRecoveryCount++;
if(status){status.style.color='var(--text-muted)';status.textContent='Server busy. Retrying comments…';}
clearTimeout(socialCommentsRecoveryTimer);
socialCommentsRecoveryTimer=setTimeout(()=>{
socialCommentsRecoveryTimer=0;
if(state.modalPostId===postId&&socialSessionReady())loadComments(postId);
},1500);
}
return;
}
socialCommentsRecoveryCount=0;
clearTimeout(socialCommentsRecoveryTimer);socialCommentsRecoveryTimer=0;
if(status){status.style.removeProperty('color');status.textContent='';}
const comments=Array.isArray(res.comments)?res.comments:[];
state.comments.set(postId,comments);
if(focusCommentId){
const byId=new Map(comments.map(comment=>[String(comment.id),comment]));
for(const wanted of focusIds){
let target=byId.get(wanted),depth=0;
while(target?.parentId&&depth++<25){
const parentId=String(target.parentId);
socialThreadState(postId,parentId).expanded=true;
target=byId.get(parentId);
}
}
}
const list=document.querySelector('#psn-social-modal-body .psn-social-comments-list');
if(!list)return;
reconcileSocialCommentRows(list,postId,JSON.stringify(comments));
if(focusCommentId&&state.focusReportedCommentId===focusCommentId){
state.focusReportedCommentId=null;state.focusCommentIds=[];
const rows=focusIds.map(cid=>list.querySelector(`[data-social-comment="${cid}"]`)).filter(Boolean);
const row=rows.shift();
if(rows.length){
for(const extra of rows)extra.classList.add('is-report-target');
setTimeout(()=>{for(const extra of rows)extra.classList.remove('is-report-target');},3200);
}
if(row){
window.highlightPsnItem(row,'is-report-target',3200);
const offset=row.getBoundingClientRect().top-list.getBoundingClientRect().top+list.scrollTop-(list.clientHeight-row.offsetHeight)/2;
list.scrollTo({top:Math.max(0,offset),behavior:'smooth'});
}else if(status)status.textContent='This comment is no longer available.';
}
})();
const entry={postId,request,promise:operation,dirty:false};
socialCommentsInFlight=entry;
try{return await operation;}
finally{
if(socialCommentsInFlight===entry){
socialCommentsInFlight=null;
if(entry.dirty&&state.modalPostId===postId)scheduleOpenSocialCommentsRefresh(postId);
}
}
}
function renderAttachments(){
const el=document.getElementById('psn-social-attachments');if(!el)return;
el.replaceChildren();
state.pendingImages.forEach((entry,index)=>{
const wrapper=document.createElement('div');wrapper.className='psn-social-attach-item';
const img=document.createElement('img');img.src=entry.preview;img.alt='Attached photo';
const btn=document.createElement('button');btn.type='button';btn.textContent='×';btn.setAttribute('aria-label','Remove attachment');
btn.onclick=()=>{const removed=state.pendingImages.splice(index,1)[0];if(removed?.file)URL.revokeObjectURL(removed.preview);renderAttachments();};
wrapper.append(img,btn);el.appendChild(wrapper);
});
const count=document.getElementById('psn-social-photo-count');if(count)count.textContent=state.pendingImages.length?`${state.pendingImages.length}/4 photos selected`:'';
}
const socialGifCache=new Map();
let socialGifTimer=null;
let socialGifRequest=0;
let socialGifAbort=null;
let socialGifCommentForm=null;
function closeSocialGifPicker(){
clearTimeout(socialGifTimer);socialGifTimer=null;
socialGifRequest++;
const picker=document.getElementById('psn-social-gif-picker');
if(picker){picker.hidden=true;picker.classList.remove('is-comment-picker');}
view()?.querySelectorAll('[data-social-gif]').forEach(button=>button.classList.remove('is-active'));
socialGifEditor=null;
socialGifCommentForm=null;
if(socialGifAbort){socialGifAbort.abort();socialGifAbort=null;}
}
let socialGifEditor=null;
function renderSocialEditGifs(){
if(!state.editId)return;
const row=document.querySelector(`[data-social-edit-attachments="${state.editId}"]`);
if(!row)return;
row.innerHTML=socialEditGifUrls.map((src,i)=>`<span class="psn-social-attach-item"><img src="${esc(src)}" alt="Selected GIF"><button type="button" data-social-edit-remove-gif="${i}" aria-label="Remove GIF">×</button></span>`).join('');
}
function socialGifPicker(){
let picker=document.getElementById('psn-social-gif-picker');if(picker)return picker;
picker=document.createElement('div');picker.className='psn-social-gif-picker';picker.id='psn-social-gif-picker';picker.hidden=true;
picker.innerHTML=`<input type="search" class="psn-social-gif-search" placeholder="Search GIPHY" aria-label="Search GIFs"><div class="psn-social-gif-results psn-scrollbar-polished" aria-live="polite"></div><div class="psn-social-muted" style="text-align:right;font-size:9px;margin-top:7px">POWERED BY GIPHY</div>`;
picker.addEventListener('load',event=>{
const image=event.target;if(image.tagName==='IMG')image.closest('.chat-gif-slot')?.classList.add('is-loaded');
},true);
picker.addEventListener('error',event=>{
const image=event.target;if(image.tagName==='IMG')image.closest('.chat-gif-slot')?.classList.add('is-loaded');
},true);
document.body.appendChild(picker);
picker.querySelector('input').addEventListener('input',event=>{
clearTimeout(socialGifTimer);
socialGifTimer=setTimeout(()=>searchSocialGifs(event.target.value.trim()),300);
});
picker.addEventListener('click',event=>{
const button=event.target.closest('[data-social-gif-url]');if(!button)return;
const url=safeImage(button.dataset.socialGifUrl);
if(!url||!/^media\d*\.giphy\.com$/i.test(new URL(url).hostname))return;
const commentForm=socialGifCommentForm;
if(commentForm?.isConnected){setSocialCommentAttachment(commentForm,{url});closeSocialGifPicker();if(typeof playUiClick==='function')playUiClick();return;}
const editId=idOf(socialGifEditor?.getAttribute('data-social-edit-input'));
if(editId&&state.editId===editId){
const post=state.posts.find(entry=>entry.id===editId);
if((post?.images?.length||0)+socialEditGifUrls.length>=4){notify('Maximum four photos or GIFs per post.',true);return;}
if(!socialEditGifUrls.includes(url))socialEditGifUrls.push(url);
renderSocialEditGifs();
}else{
if(state.pendingImages.length>=4){notify('Maximum four photos or GIFs per post.',true);return;}
state.pendingImages.push({url,preview:url});renderAttachments();
}
closeSocialGifPicker();
if(typeof playUiClick==='function')playUiClick();
});
return picker;
}
function socialGifSkeletons(){
return Array.from({length:6},()=>'<div class="pulse-skeleton modal-screenshot-skeleton chat-gif-skeleton" aria-hidden="true"></div>').join('');
}
function socialGifImagesLoaded(grid){
grid.querySelectorAll('.chat-gif-slot img').forEach(image=>{
if(image.complete)image.closest('.chat-gif-slot')?.classList.add('is-loaded');
});
}
async function searchSocialGifs(query){
const picker=socialGifPicker(),grid=picker.querySelector('.psn-social-gif-results');
if(socialGifAbort)socialGifAbort.abort();
const current=++socialGifRequest;
const cached=socialGifCache.get(query);
if(cached){
socialGifCache.delete(query);socialGifCache.set(query,cached);
grid.innerHTML=cached;socialGifImagesLoaded(grid);socialGifAbort=null;return;
}
const controller=new AbortController();socialGifAbort=controller;
grid.innerHTML=socialGifSkeletons();
grid.scrollTop=0;
const uri=getPsnGifSearchUrl(query,18);
try{
const response=await fetch(uri,{signal:controller.signal});if(!response.ok)throw Error('GIF search failed');
const data=await response.json();if(current!==socialGifRequest||picker.hidden)return;
const items=(Array.isArray(data.data)?data.data:[]).map(gif=>{
const url=safeImage(gif?.images?.downsized?.url),thumbnail=safeImage(gif?.images?.fixed_height_small?.url);
if(!url||!thumbnail)return '';
try{if(!/^media\d*\.giphy\.com$/i.test(new URL(url).hostname))return '';}catch(err){return '';}
return `<button type="button" class="chat-gif-slot" data-social-gif-url="${esc(url)}" title="Attach GIF"><span class="pulse-skeleton modal-screenshot-skeleton chat-gif-skeleton" aria-hidden="true"></span><img src="${esc(thumbnail)}" loading="lazy" decoding="async" alt="GIF"></button>`;
}).filter(Boolean).join('');
const markup=items||'<div class="psn-social-gif-message">No GIFs found.</div>';
socialGifCache.set(query,markup);
if(socialGifCache.size>10)socialGifCache.delete(socialGifCache.keys().next().value);
grid.innerHTML=markup;
socialGifImagesLoaded(grid);
}catch(err){if(err.name!=='AbortError'&&current===socialGifRequest)grid.innerHTML='<div class="psn-social-gif-message">Unable to load GIFs. Try again.</div>';}
finally{if(socialGifAbort===controller)socialGifAbort=null;}
}
function toggleSocialGifPicker(button){
const picker=socialGifPicker();
const open=picker.hidden;
const commentForm=button.closest('.psn-social-comment-form');
closeSocialGifPicker();
if(!open)return;
socialGifCommentForm=commentForm||null;
socialGifEditor=commentForm?null:socialEditorFor(button);
picker.hidden=false;
picker.classList.toggle('is-comment-picker',!!commentForm);
const rect=button.getBoundingClientRect();
const width=Math.min(320,window.innerWidth-18),height=Math.min(430,window.innerHeight*.7);
picker.style.left=Math.max(9,Math.min(window.innerWidth-width-9,rect.left))+'px';
picker.style.top=Math.max(9,rect.top-height-8<9?Math.min(rect.bottom+8,window.innerHeight-height-9):rect.top-height-8)+'px';
button.classList.add('is-active');
const input=picker.querySelector('input');if(input)input.value='';
searchSocialGifs('');
}
let socialComposerShortcutTimer=0;
function syncSocialComposerIdentity(){
const name=identity(),avatar=document.getElementById('psn-social-compose-avatar');
const prompt=document.getElementById('psn-social-compose-prompt');
const editor=document.getElementById('psn-social-new-text');
const first=name.split(/\s+/)[0]||'';
const label=first?`What's on your mind, ${first}?`:`What's on your mind?`;
if(prompt&&prompt.textContent!==label)prompt.textContent=label;
if(editor&&editor.dataset.placeholder!==label)editor.dataset.placeholder=label;
if(avatar){
const url=safeImage(typeof getResolvedUserAvatar==='function'?getResolvedUserAvatar(name):'');
const next=url||'https://raw.githubusercontent.com/PS3-Pro/PSN-Content/master/resources/interface/modern/images/avatars/default.png';
if(avatar.getAttribute('src')!==next)avatar.src=next;
if(avatar.dataset.user!==name)avatar.dataset.user=name;
const connected=!!(typeof socketChat!=='undefined'&&socketChat?.connected);
const ps3=window.myCurrentPS3Status;
const ring=connected?(ps3?.status==='playing'?'var(--ps-blue)':ps3?.status==='idle'?'#ffa500':'#4caf50'):'rgba(255,255,255,.2)';
if(avatar.dataset.presenceBorder!==ring){avatar.dataset.presenceBorder=ring;avatar.style.borderColor=ring;}
window.PSNAvatarFrames.apply(avatar,window.PSNAvatarFrames.selected(name));
const alt=name?`${name} avatar`:'Your avatar';
if(avatar.alt!==alt)avatar.alt=alt;
}
}
function setSocialComposerExpanded(expanded,focus=false){
const composer=view()?.querySelector('.psn-social-composer');
const fields=document.getElementById('psn-social-compose-fields');
const toggle=document.getElementById('psn-social-compose-toggle');
if(!composer||!fields||!toggle)return;
if(!expanded){releaseSocialFit?.();clearTimeout(socialComposerShortcutTimer);socialComposerShortcutTimer=0;}
composer.classList.toggle('is-collapsed',!expanded);
toggle.setAttribute('aria-expanded',String(expanded));
fields.inert=!expanded;
if(feed()?.firstElementChild?.classList.contains('psn-social-empty'))window.refreshPsnPageEmptyStates?.();
if(!expanded){
closeSocialGifPicker();
const emojiPicker=document.getElementById('chat-input-emoji-picker');
if(emojiPicker?.dataset.inputTarget==='social'&&typeof closeSharedChatEmojiPicker==='function')closeSharedChatEmojiPicker();
if(fields.contains(document.activeElement))toggle.focus({preventScroll:true});
}
else fitSocialEditor(document.getElementById('psn-social-new-text'),focus);
}
async function publish(){
if(state.uploading)return;
const textarea=document.getElementById('psn-social-new-text');
const text=socialEditorText(textarea);
if(!text&&!state.pendingImages.length&&!state.pendingPlaying)return notify('Write something, share a game or attach a photo.',true);
if(text.length>3000)return notify('Maximum 3000 characters.',true);
state.uploading=true;
const btn=document.getElementById('psn-social-publish');if(btn)btn.disabled=true;
const photos=[...state.pendingImages];const urls=[];
try{
if(photos.length){
if(photos.some(photo=>photo.file)&&typeof uploadToCloudinary!=='function')throw Error('Photo upload is not available.');
if(photos.some(photo=>photo.file))notify('Uploading photos…');
for(const[index,file]of photos.entries()){
const url=file.url || await uploadToCloudinary(file.file);
if(!url)throw Error('Photo '+(index+1)+' could not be uploaded.');
urls.push(url);
}
}
notify('Publishing…');
const playing=state.pendingPlaying,postSession=capturePsnAccountSession();
const res=await call('social_post_create',{text,images:urls,playing});
if(!res.success)throw Error(res.message||'Could not publish.');
if(!isPsnAccountSessionCurrent(postSession))return;
if(playing?.title)window.checkTrophyProgress?.('share_playing',1);
if(textarea)textarea.innerHTML='';
state.pendingImages.forEach(photo=>{if(photo.file)URL.revokeObjectURL(photo.preview);});state.pendingImages=[];state.pendingPlaying=null;
renderAttachments();renderSocialPlayingDraft();setSocialComposerExpanded(false);notify('Published successfully!');
if(typeof window.checkTrophyProgress==='function')window.checkTrophyProgress('social_first_post',1);
if(state.filter==='friends')setSocialFeedFilter('mine',false);
await insertPublishedPost(res.id);
if(state.filter==='mine'&&!socialFilterCache.get('mine')?.at)loadFeed(false,true,true);
}catch(err){notify(err.message||'Could not publish.',true);}
finally{state.uploading=false;if(btn)btn.disabled=false;}
}
const socialHeldLikeClicks=new WeakSet();
let socialLikePress=null;
function closeSocialReactionPopovers(except=null){
document.querySelectorAll('.psn-social-reaction-popover:not([hidden])').forEach(popover=>{
if(popover===except)return;
popover.hidden=true;
popover.closest('.psn-social-reaction-host')?.querySelector('[data-social-reaction-trigger]')?.setAttribute('aria-expanded','false');
});
}
function showSocialReactionPopover(button){
const popover=button?.closest('.psn-social-reaction-host')?.querySelector('.psn-social-reaction-popover');
if(!popover||!button.isConnected)return;
if(!popover.firstElementChild){
let counts;
try{counts=new Map(JSON.parse(popover.dataset.reactionCounts||'[]'));}catch(_){counts=new Map();}
const id=idOf(button.dataset.id),postId=idOf(button.dataset.post||id);
const commentId=button.dataset.socialAction==='comment-react'?id:'';
popover.innerHTML=cardReactions(counts,popover.dataset.myReaction||'',postId,commentId);
}
closeSocialReactionPopovers(popover);
popover.hidden=false;
button.setAttribute('aria-expanded','true');
}
function moveSocialLikePress(event){
const press=socialLikePress;
if(!press||event.pointerId!==press.pointerId)return;
const dx=event.clientX-press.x,dy=event.clientY-press.y;
if(dx*dx+dy*dy>144)cancelSocialLikePress();
}
function cancelSocialLikePress(){
if(socialLikePress){clearTimeout(socialLikePress.timer);socialLikePress=null;document.removeEventListener('pointermove',moveSocialLikePress);}
}
function installSocialLikePress(){
document.addEventListener('pointerdown',event=>{
const button=event.target.closest('[data-social-reaction-trigger]');
if(!button||event.button!==0||event.isPrimary===false)return;
cancelSocialLikePress();
const press={button,pointerId:event.pointerId,x:event.clientX,y:event.clientY,timer:0};
socialLikePress=press;
document.addEventListener('pointermove',moveSocialLikePress,{passive:true});
press.timer=setTimeout(()=>{
if(socialLikePress!==press||!button.isConnected)return;
socialHeldLikeClicks.add(button);
showSocialReactionPopover(button);
},450);
});
const finish=event=>{
const press=socialLikePress;
if(!press||event.pointerId!==press.pointerId)return;
cancelSocialLikePress();
if(socialHeldLikeClicks.has(press.button))setTimeout(()=>socialHeldLikeClicks.delete(press.button),800);
};
document.addEventListener('pointerup',finish);
document.addEventListener('pointercancel',finish);
window.addEventListener('blur',cancelSocialLikePress);
document.addEventListener('contextmenu',event=>{
if(event.target.closest('[data-social-reaction-trigger]'))event.preventDefault();
});
document.addEventListener('click',event=>{
const button=event.target.closest('[data-social-reaction-trigger]');
if(!button||!socialHeldLikeClicks.has(button))return;
socialHeldLikeClicks.delete(button);
event.preventDefault();
event.stopImmediatePropagation();
},true);
document.addEventListener('keydown',event=>{
const button=event.target.closest('[data-social-reaction-trigger]');
if(button&&(event.key==='ArrowDown'||event.key==='ContextMenu'||(event.shiftKey&&event.key==='F10'))){
event.preventDefault();event.stopPropagation();
showSocialReactionPopover(button);
button.closest('.psn-social-reaction-host')?.querySelector('.psn-social-reaction-popover button')?.focus({preventScroll:true});
return;
}
if(event.key==='Escape'){
const popover=document.querySelector('.psn-social-reaction-popover:not([hidden])');
if(!popover)return;
const trigger=popover.closest('.psn-social-reaction-host')?.querySelector('[data-social-reaction-trigger]');
closeSocialReactionPopovers();
if(trigger?.isConnected)trigger.focus({preventScroll:true});
event.preventDefault();event.stopImmediatePropagation();
}
},true);
}
async function performAction(action,btn){
const id=idOf(btn.dataset.id);const postId=idOf(btn.dataset.post||id);
if(action==='post-options'){toggleSocialPostMenu(btn);return;}
if(btn.closest('.psn-social-post-options'))closeSocialPostMenu(document.activeElement===btn);
if(action==='follow')return window.psnSetPostFollowing(id,btn.getAttribute('aria-pressed')!=='true');
if(action==='retry'){loadFeed(false);return;}
if(action==='translate'){toggleSocialTranslation(btn);return;}
if(action==='comment-edit'||action==='comment-edit-cancel'){
if(state.modalPostId!==postId)return;
if(action==='comment-edit-cancel'){
if(socialCommentEditing?.saving)return;
socialCommentEditing=null;
}else{
const comment=socialFindComment(postId,id);
if(!comment||comment.author!==identity())return;
socialCommentEditing={id,postId,value:s(comment.text),original:s(comment.text),saving:false,actor:identity()};
}
renderSocialCommentThreads(postId);
if(socialCommentEditing)fitSocialEditor(document.querySelector(`[data-social-comment-edit-input="${id}"]`));
return;
}
if(action==='comment-edit-save'){
const edit=socialCommentEditing;
if(!edit||edit.id!==id||edit.postId!==postId||edit.saving||edit.actor!==identity())return;
const comment=socialFindComment(postId,id);
const text=document.querySelector(`[data-social-comment-edit-input="${id}"]`)?.value.trim()??edit.value.trim();
if(!comment||comment.author!==identity())return;
if(!text&&!comment.playing&&!(Array.isArray(comment.images)&&comment.images.length))return notify('Comment cannot be empty.',true);
if(text.length>1200)return notify('Maximum 1200 characters.',true);
if(text===edit.original){socialCommentEditing=null;renderSocialCommentThreads(postId);return;}
edit.saving=true;edit.value=text;
const button=btn;button.disabled=true;
const res=await call('social_comment_edit',{id,postId,text,originalText:edit.original});
if(socialCommentEditing!==edit||state.modalPostId!==postId||edit.actor!==identity())return;
edit.saving=false;
if(!res.success){button.disabled=false;notify(res.message||'Could not edit comment.',true);return;}
socialUpdateCachedComment(postId,id,res.text??text,res.editedAt||new Date().toISOString());
socialCommentEditing=null;
renderSocialCommentThreads(postId);
notify('Comment updated.');
return;
}
if(action==='comment-reply'){
const comment=socialFindComment(postId,id);
if(comment&&state.modalPostId===postId)setSocialCommentReply(comment);
return;
}
if(action==='comment-image'){
const comment=socialFindComment(postId,id);
const list=Array.isArray(comment?.images)?comment.images.filter(safeImage):[];
if(list.length&&typeof openImageModal==='function')openImageModal(0,list,{gallery:false,sourceElement:btn.querySelector('img')||btn});
return;
}
if(action==='image'){
const card=btn.closest('[data-social-post]');const post=state.posts.find(p=>p.id===card?.dataset.socialPost);
const list=Array.isArray(post?.images)?post.images.filter(safeImage):[];
const index=Math.max(0,Number(btn.dataset.index)||0);
if(list.length&&typeof openImageModal==='function')openImageModal(index,list,{gallery:true,sourceElement:btn.querySelector('img')||btn});
return;
}
if(action==='profile'){
const name=s(btn.dataset.user).trim();
if(name&&typeof openProfileModal==='function')window.psnOpenProfileWithAvatarPress(btn,()=>openProfileModal(encodeURIComponent(name)));
return;
}
if(!id)return;
if(action==='pin'){
if(!window.canModerateSession?.()||btn.disabled)return;
if(!socialSessionReady())return notify('Wait for the server connection and try again.',true);
let post=state.posts.find(item=>item.id===id);
if(!post)return;
const owner=identity();
btn.disabled=true;
try{
// A cached post may predate the migration. Verify its current state instead
// of hiding the staff control or blindly inverting an unknown pin state.
if(!Object.prototype.hasOwnProperty.call(post,'pinnedAt')){
const current=await call('social_feed_list',{filter:'all',focusId:id});
if(owner!==identity()||!window.canModerateSession?.())return;
if(!current.success)return notify(current.message||'Could not verify post pinning.',true);
post=current.posts?.find(item=>String(item.id)===id);
if(!post)return notify('Post no longer exists.',true);
if(!Object.prototype.hasOwnProperty.call(post,'pinnedAt'))return notify('Post pinning requires the updated server. Update server.js and redeploy.',true);
}
if(owner!==identity()||!window.canModerateSession?.()||!socialSessionReady())return;
const pinned=!post.pinnedAt;
const res=await call('social_post_pin',{id,pinned});
if(owner!==identity())return;
if(!res.success){
if(res.code==='timeout')queueSocialPinRefresh();
return notify(res.message||'Could not update pinned post.',true);
}
notify(pinned?'Post pinned.':'Post unpinned.');
// The broadcast normally refreshes the feed; this also covers an unchanged acknowledgement.
if(res.unchanged||(!state.loading&&!!state.posts.find(item=>item.id===id)?.pinnedAt!==pinned))queueSocialPinRefresh();
}finally{if(btn.isConnected)btn.disabled=false;}
return;
}
if(action==='share'){
const url=new URL(location.href);url.hash='social-post-'+id;
try{await navigator.clipboard.writeText(url.href);notify('Post link copied.');}
catch(err){notify('Could not copy post link.',true);}
return;
}
if(action==='edit'||action==='edit-cancel'){
state.editId=action==='edit'?id:null;
socialEditGifUrls=[];socialSavedSelection=null;closeSocialGifPicker();
replacePostCard(id);
if(state.editId===id)fitSocialEditor(document.querySelector(`[data-social-edit-input="${id}"]`));
return;
}
if(action==='edit-save'){
const input=document.querySelector(`[data-social-edit-input="${id}"]`);
const post=state.posts.find(x=>x.id===id);
const value=socialEditorText(input);
if(!post||post.author!==identity())return;
if(!value&&!(Array.isArray(post.images)&&post.images.length)&&!post.playing)return notify('A text-only publication cannot be empty.',true);
if(value.length>3000)return notify('Maximum 3000 characters.',true);
btn.disabled=true;
const media=socialEditGifUrls.length?[...(post.images||[]),...socialEditGifUrls]:null;
const res=await call('social_post_edit',{id,text:value,...(media?{images:media}:{})});
if(!res.success){btn.disabled=false;return notify(res.message||'Could not save edit.',true);}
post.text=value;post.editedAt=res.editedAt||new Date().toISOString();
if(media)post.images=media;
state.editId=null;socialEditGifUrls=[];socialSavedSelection=null;closeSocialGifPicker();
replacePostCard(id);
notify('Publication updated.');
return;
}
if(action==='comments'){openCommentModal(id,btn);return;}
if(action==='reactors'){openSocialReactors(btn);return;}
if(action==='report'||action==='comment-report'){
const subject=action==='report'?'publication':'comment';
const reason=await askSocialAction({title:'Report '+subject,message:'Tell the moderators why this '+subject+' should be reviewed.',report:true,confirmLabel:'Send report',opener:btn});
if(reason===null)return;
const res=await call('social_report',{kind:action==='report'?'post':'comment',id,reason:reason.trim()});
notify(res.success?(res.unchanged?'This was already reported.':'Report sent to the moderators.'):(res.message||'Could not send report.'),!res.success);
return;
}
if(action==='delete'||action==='comment-delete'){
const actor=identity(),kind=action==='delete'?'post':'comment';
if(socialPendingDeletes.has(socialDeleteKey(kind,id)))return;
if(!await askSocialAction({title:kind==='post'?'Delete publication':'Delete comment',message:kind==='post'?'Delete this publication and its comments?':'Delete this comment?',opener:btn}))return;
if(actor!==identity())return;
if(!scheduleSocialDelete(kind,id,postId,actor)&&!socialPendingDeletes.has(socialDeleteKey(kind,id)))notify('Could not prepare deletion. Please try again.',true);
return;
}
if(action==='like'||action==='react'||action==='comment-react'){
if(action==='react'||(action==='comment-react'&&btn.classList.contains('psn-social-emoji')))closeSocialReactionPopovers();
const isComment=action==='comment-react';
const target=isComment?id:postId;
const reactKey=(isComment?'comment:':'post:')+target;
if(state.pendingReactions.has(reactKey))return;
const emoji=action==='like'?'❤️':btn.dataset.emoji;
if(!emojis.includes(emoji))return;
const entry=isComment?socialFindComment(postId,target):state.posts.find(item=>item.id===target);
if(!entry)return;
const saved={myReaction:entry.myReaction,reactions:(entry.reactions||[]).map(row=>({...row}))};
state.pendingReactions.add(reactKey);
socialApplyReaction(entry,emoji);
invalidateSocialReactorPages(isComment?'comment':'post',target);
socialPaintReaction(postId,isComment?target:'');
try{
const res=await call(isComment?'social_comment_react':'social_post_react',{id:target,emoji,desiredEmoji:entry.myReaction});
if(!res.success){
if(res.code!=='timeout'){
entry.myReaction=saved.myReaction;entry.reactions=saved.reactions;
socialPaintReaction(postId,isComment?target:'');
}
notify(res.code==='timeout'?'Reaction confirmation delayed. Refreshing the result...':(res.message||'Could not react.'),true);
if(res.code==='timeout'){
if(isComment&&state.modalPostId===postId)loadComments(postId);
else schedulePostRefresh(postId);
}
}else if(typeof res.reacted==='boolean'){
const expected=res.reacted?emoji:'';
if(entry.myReaction!==expected){entry.myReaction=expected;socialPaintReaction(postId,isComment?target:'');}
}
}finally{state.pendingReactions.delete(reactKey);refreshOpenSocialReactors(isComment?'comment':'post',target);}
return;
}
}
function socialApplyReactionDelta(entry,before,after,own){
if(before===after)return;
const counts=new Map((Array.isArray(entry.reactions)?entry.reactions:[]).map(x=>[x.emoji,Math.max(0,Number(x.count)||0)]));
if(before)counts.set(before,Math.max(0,(counts.get(before)||0)-1));
if(after)counts.set(after,(counts.get(after)||0)+1);
entry.reactions=[...counts].filter(([,count])=>count>0).map(([emoji,count])=>({emoji,count}));
if(own)entry.myReaction=after;
}
function socialApplyReaction(entry,emoji){
const before=String(entry.myReaction||'');
const after=before===emoji?'':emoji;
const counts=new Map((Array.isArray(entry.reactions)?entry.reactions:[]).map(x=>[x.emoji,Math.max(0,Number(x.count)||0)]));
if(before)counts.set(before,Math.max(0,(counts.get(before)||0)-1));
if(after)counts.set(after,(counts.get(after)||0)+1);
entry.myReaction=after;
entry.reactions=[...counts].filter(([,count])=>count>0).map(([emoji,count])=>({emoji,count}));
}
function socialPaintReaction(postId,commentId=''){
if(commentId){
if(state.modalPostId!==postId)return;
const comment=socialFindComment(postId,commentId);
const row=document.querySelector(`#psn-social-comments-modal [data-social-comment="${commentId}"]`);
const actions=row?.querySelector('.psn-social-comment-actions');
if(comment&&row){
setSocialReactionTone(row,comment.myReaction);
if(actions&&!socialUpdateReactionGroup(actions,comment)){const host=document.createElement('div');host.innerHTML=commentActionbar(comment,postId);actions.replaceWith(host.firstElementChild);}
}
return;
}
const post=state.posts.find(item=>item.id===postId);
const card=feed()?.querySelector(`[data-social-post="${postId}"]`);
const actions=card?.querySelector(':scope > .psn-social-actionbar');
if(post&&card){
setSocialReactionTone(card,post.myReaction);
if(state.modalPostId===postId)setSocialReactionTone(document.querySelector('#psn-social-comments-modal:not([hidden]) .psn-social-comments-dialog'),post.myReaction);
if(actions&&!socialUpdateReactionGroup(actions,post)){const host=document.createElement('div');host.innerHTML=postActionbar(post);actions.replaceWith(host.firstElementChild);}
}
}
function syncSocialPostCount(){
const element=document.getElementById('psn-social-post-count');
if(!element)return;
const value=state.counts?.[state.filter];
const count=Number(value);
const label=value==null||!Number.isFinite(count)?'':`(${count} ${count===1?'post':'posts'})`;
if(!label){if(element.textContent)element.textContent='';return;}
if(typeof window.setLiveCountText==='function')window.setLiveCountText(element,label,count,`${identity()}:social:${state.filter}`);
else if(element.textContent!==label)element.textContent=label;
}
function saveSocialPostCounts(counts){
if(!counts||!['all','friends','mine'].every(key=>Number.isInteger(counts[key])&&counts[key]>=0))return;
setSidebarPostTotal(counts.all);
if(state.counts&&state.counts.all===counts.all&&state.counts.friends===counts.friends&&state.counts.mine===counts.mine)return;
state.counts={all:counts.all,friends:counts.friends,mine:counts.mine};
if(feed()?.isConnected)window.updateScrollButtonsVisibility?.();
syncSocialPostCount();
}
function scheduleSocialCountRefresh(){
if(!visible()||!socialSessionReady())return;
if(state.countRefreshFlight){
if(state.countRefreshFlight.owner===identity()&&state.countRefreshFlight.socket===state.socket){
state.countRefreshQueued=true;
return;
}
state.countRefreshFlight=null;
state.countRefreshQueued=false;
state.countRefreshSerial++;
}
clearTimeout(state.countRefreshTimer);
state.countRefreshTimer=setTimeout(async()=>{
state.countRefreshTimer=0;
if(!visible()||!socialSessionReady())return;
if(state.countRefreshFlight){state.countRefreshQueued=true;return;}
const owner=identity(),socket=state.socket,serial=++state.countRefreshSerial;
const flight={owner,socket,serial};
state.countRefreshFlight=flight;
try{
const result=await emitAcknowledged(socket,'social_feed_counts',{},9000);
if(state.countRefreshFlight!==flight||serial!==state.countRefreshSerial||owner!==identity()||socket!==state.socket||!visible()||!result.success)return;
saveSocialPostCounts(result.counts);
}finally{
if(state.countRefreshFlight===flight){
state.countRefreshFlight=null;
const queued=state.countRefreshQueued;
state.countRefreshQueued=false;
if(queued)scheduleSocialCountRefresh();
}
}
},200);
}
function syncSocialFeedFilter(){
view()?.querySelectorAll('[data-social-filter]').forEach(button=>{
const selected=button.dataset.socialFilter===state.filter;
if(button.classList.contains('is-selected')!==selected)button.classList.toggle('is-selected',selected);
const pressed=String(selected);
if(button.getAttribute('aria-pressed')!==pressed)button.setAttribute('aria-pressed',pressed);
});
syncSocialPostCount();
window.updateSocialOnlineCount?.();
}
function setSocialFeedFilter(filter,load=true){
if(!['all','friends','mine'].includes(filter)||state.filter===filter)return;
closeSocialReactors();closeCommentModal();closeSocialGifPicker();
clearTimeout(state.refreshTimer);state.refreshTimer=0;
saveSocialFilterSnapshot();
state.activeRequest++;
state.requestSerial++;
state.loading=false;state.inflightMode=null;state.inflightOwner=null;
socialPinRefreshPending=false;
state.filter=filter;
const cached=socialFilterCache.get(filter);
if(cached&&filter==='friends'&&cached.friendsKey!==socialFriendsCacheKey())cached.dirty=true;
const canReuse=!!cached&&state.owner===identity()&&socialSessionReady()&&(cached.posts.length>0||(!cached.dirty&&Date.now()-cached.at<=SOCIAL_FILTER_CACHE_MS));
state.posts=canReuse?cached.posts.slice():[];
state.before=canReuse?cached.before:null;
state.loaded=canReuse;
state.stale=canReuse?cached.dirty:false;
socialFeedFetchedAt=canReuse?cached.at:0;
state.comments.clear();state.openComments.clear();state.editId=null;socialEditGifUrls=[];
notify('');
const moreLoading=document.getElementById('psn-social-loading-more');
if(moreLoading){moreLoading.hidden=true;moreLoading.innerHTML='';}
syncSocialFeedFilter();
const el=feed();
if(el){el.removeAttribute('aria-busy');if(canReuse)renderFeed();else{clearSocialEntryReveals();pauseSocialLinkPreviews(true);el.innerHTML='';}}
updateInfiniteFeed();
if(load&&(!canReuse||state.stale||Date.now()-cached.at>SOCIAL_FILTER_CACHE_MS))loadFeed(false,canReuse,canReuse);
}
function init(){
const root=view();if(!root||root.dataset.socialWired)return;
root.dataset.socialWired='1';
document.getElementById('psn-social-compose-fields')?.addEventListener('transitionend',event=>{
if(event.target===event.currentTarget&&event.propertyName==='grid-template-rows'&&feed()?.firstElementChild?.classList.contains('psn-social-empty'))window.refreshPsnPageEmptyStates?.();
});
if(typeof MutationObserver==='function'){
let wasSocialVisible=visible();
const navigationObserver=new MutationObserver(()=>{
const nowVisible=visible();
if(nowVisible===wasSocialVisible)return;
wasSocialVisible=nowVisible;
paintUnseen();
if(!nowVisible){releaseSocialFit?.();notify('');}
});
navigationObserver.observe(root,{attributes:true,attributeFilter:['style','class']});
}
root.querySelector('#psn-social-compose-profile')?.addEventListener('click',event=>{
 if(typeof playUiClick==='function')playUiClick();
 if(typeof openProfileModal==='function')window.psnOpenProfileWithAvatarPress(event.currentTarget,()=>openProfileModal());
});
root.querySelector('#psn-social-compose-toggle')?.addEventListener('click',()=>{
const isCollapsed=!!root.querySelector('.psn-social-composer.is-collapsed');
if(isCollapsed)setSocialComposerExpanded(true,true);
else fitSocialEditor(document.getElementById('psn-social-new-text'));
if(typeof playUiClick==='function')playUiClick();
});
root.querySelector('#psn-social-compose-close')?.addEventListener('click',()=>{
setSocialComposerExpanded(false);
if(typeof playUiClick==='function')playUiClick();
});
root.querySelectorAll('[data-social-compose-shortcut]').forEach(shortcut=>shortcut.addEventListener('click',()=>{
const kind=shortcut.dataset.socialComposeShortcut;
if(typeof playUiClick==='function')playUiClick();
if(kind==='playing'){toggleSocialPlayingDraft();return;}
clearTimeout(socialComposerShortcutTimer);
setSocialComposerExpanded(true,kind==='emoji');
if(kind==='photo'){document.getElementById('psn-social-photo-picker')?.click();return;}
if(kind==='gif'||kind==='emoji'){
const activate=()=>{
if(root.querySelector('.psn-social-composer.is-collapsed')||!visible())return;
const target=root.querySelector(`#psn-social-format-toolbar-host [${kind==='gif'?'data-social-gif':'data-social-emoji'}]`);
target?.click();
};
const reduced=window.matchMedia?.('(prefers-reduced-motion: reduce)').matches;
socialComposerShortcutTimer=setTimeout(activate,reduced?0:340);
}
}));
root.querySelector('#psn-social-attach-playing')?.addEventListener('click',()=>{if(typeof playUiClick==='function')playUiClick();toggleSocialPlayingDraft();});
root.querySelector('#psn-social-playing-preview')?.addEventListener('click',event=>{if(event.target.closest('[data-social-remove-playing]')){state.pendingPlaying=null;renderSocialPlayingDraft();if(typeof playUiClick==='function')playUiClick();}});
const toolbarHost=root.querySelector('#psn-social-format-toolbar-host');if(toolbarHost)toolbarHost.innerHTML=socialFormatToolbar();
root.querySelector('.psn-social-feed-filter')?.addEventListener('click',event=>{
const button=event.target.closest('[data-social-filter]');
if(!button||button.dataset.socialFilter===state.filter)return;
if(typeof playUiClick==='function')playUiClick();
setSocialFeedFilter(button.dataset.socialFilter);
});
syncSocialFeedFilter();
const file=document.getElementById('psn-social-photo-picker');
if(file)file.addEventListener('change',()=>{
const picks=Array.from(file.files||[]);file.value='';
for(const photo of picks){
if(state.pendingImages.length>=4){notify('Maximum four photos per post.',true);break;}
if(!['image/png','image/jpeg','image/webp','image/gif'].includes(photo.type)||photo.size>8*1024*1024){notify('Choose PNG, JPEG, WEBP or GIF files up to 8 MB.',true);continue;}
state.pendingImages.push({file:photo,preview:URL.createObjectURL(photo)});
}
renderAttachments();
});
root.addEventListener('pointerdown',event=>{
const button=event.target.closest('[data-social-format],[data-social-emoji],[data-social-gif]');
if(!button)return;
const editor=socialEditorFor(button);
saveSocialSelection(editor);
event.preventDefault();
});
root.addEventListener('keyup',event=>{const editor=event.target.closest('.psn-social-rich-editor');if(editor)saveSocialSelection(editor);});
root.addEventListener('mouseup',event=>{const editor=event.target.closest('.psn-social-rich-editor');if(editor)saveSocialSelection(editor);});
root.addEventListener('click',event=>{
const remove=event.target.closest('[data-social-edit-remove-gif]');
if(remove){socialEditGifUrls.splice(Number(remove.dataset.socialEditRemoveGif)||0,1);renderSocialEditGifs();return;}
const button=event.target.closest('[data-social-format],[data-social-emoji],[data-social-gif]');if(!button)return;
event.stopPropagation();
if(typeof playUiClick==='function')playUiClick();
if(button.dataset.socialFormat)socialFormatEditor(button);
else if(button.hasAttribute('data-social-emoji')){
socialEmojiEditor=socialEditorFor(button);
if(typeof window.psnSocialToggleEmojiPicker==='function')window.psnSocialToggleEmojiPicker(event,button);
}else toggleSocialGifPicker(button);
});
root.addEventListener('paste',event=>{
const editor=event.target.closest('.psn-social-rich-editor');if(!editor)return;
const text=event.clipboardData?.getData('text/plain');if(typeof text!=='string')return;
event.preventDefault();document.execCommand('insertText',false,text.slice(0,3000));
saveSocialSelection(editor);
});
document.addEventListener('pointerdown',event=>{
const picker=document.getElementById('psn-social-gif-picker');
if(picker&&!picker.hidden&&!picker.contains(event.target)&&!event.target.closest('[data-social-gif],[data-social-comment-gif]'))closeSocialGifPicker();
},{passive:true});
document.getElementById('psn-social-publish')?.addEventListener('click',publish);
document.getElementById('psn-social-more')?.addEventListener('click',()=>loadFeed(true));
root.addEventListener('click',e=>{
const playing=e.target.closest('[data-social-playing-title]');
if(playing){
if(typeof window.openProfilePlayingGame==='function')window.openProfilePlayingGame(playing.dataset.socialPlayingId||'',playing.dataset.socialPlayingTitle||'');
return;
}
if(handleSocialInternalLink(e))return;
const btn=e.target.closest('[data-social-action]');if(!btn)return;
if(typeof playUiClick==='function')playUiClick();
performAction(btn.dataset.socialAction,btn);
});
document.addEventListener('click',event=>{
if(!event.target.closest('.psn-social-reaction-host'))closeSocialReactionPopovers();
if(socialOpenPostMenu&&!socialOpenPostMenu.contains(event.target))closeSocialPostMenu();
});
document.addEventListener('focusin',event=>{
if(socialOpenPostMenu&&!socialOpenPostMenu.contains(event.target))closeSocialPostMenu();
});
document.addEventListener('keydown',event=>{
if(event.key==='Escape'&&socialOpenPostMenu?.isConnected&&visible()){
event.preventDefault();event.stopImmediatePropagation();closeSocialPostMenu(true);
}
},true);
installSocialLikePress();
ensureCommentModal();
if(document.body&&typeof MutationObserver==='function'){
let autoClass=document.body.classList.contains('interface-auto-translate-enabled');
let staffClass=!!window.canModerateSession?.();
const translatePreferenceObserver=new MutationObserver(()=>{
const nextStaff=!!window.canModerateSession?.();
if(nextStaff!==staffClass){staffClass=nextStaff;syncSocialPinPermissions();}
const next=document.body.classList.contains('interface-auto-translate-enabled');
if(next===autoClass)return;
autoClass=next;
if(next)socialRestoreTranslationsOnAutoEnable();
});
translatePreferenceObserver.observe(document.body,{attributes:true,attributeFilter:['class']});
}
}
window.psnSocialResetSessionState=function(){
socialMediaAmbientCache.clear();
resetUnseen('',true);
resetSidebarPostTotal();
if(state.socket){
state.socket.off('social_feed_changed',onChanged);state.socket.off('social_follow_changed',syncPostFollow);
state.socket.off('disconnect',onDisconnect);
state.socket=null;
}
clearTimeout(state.refreshTimer);state.refreshTimer=0;clearTimeout(state.countRefreshTimer);clearTimeout(socialCommentsRefreshTimer);
stopSocialInfiniteFeed();
state.countRefreshTimer=0;state.countRefreshFlight=null;state.countRefreshQueued=false;
state.countRefreshSerial++;state.requestSerial++;state.activeRequest++;state.modalRequest++;
for(const timer of state.postRefreshTimers.values())clearTimeout(timer);
state.postRefreshTimers.clear();state.postRefreshDirty.clear();state.postRefreshInFlight.clear();
socialFilterCache.clear();socialFeedFetchedAt=0;socialPendingOpenPost=null;
socialPinRefreshPending=false;
state.owner='';state.loaded=false;state.loading=false;state.stale=true;state.inflightOwner=null;state.inflightMode=null;
state.posts=[];state.before=null;state.counts=null;state.comments.clear();state.openComments.clear();
state.pendingPlaying=null;state.pendingImages.forEach(photo=>{if(photo.file)URL.revokeObjectURL(photo.preview);});state.pendingImages=[];
closeSocialReactors();closeCommentModal();closeSocialGifPicker();
const composer=document.getElementById('psn-social-new-text');if(composer)composer.innerHTML='';
const list=feed();pauseSocialLinkPreviews();if(list){clearSocialEntryReveals();list.innerHTML='';list.removeAttribute('aria-busy');}
};
window.psnSocialResetFeedFilter=function(){if(state.filter!=='all')setSocialFeedFilter('all',false);};
window.psnSocialOpen=function(){
window.psnSocialResetFeedFilter();
init();observeSocket();attachUnseen();syncSocialComposerIdentity();renderSocialPlayingDraft();window.updateSocialOnlineCount?.();
const current=identity();
if(state.owner!==current){
socialMediaAmbientCache.clear();
if(unseen.owner!==current){resetUnseen(current);refreshUnseen();}
state.requestSerial++;
state.activeRequest++;
state.loading=false;
socialFilterCache.clear();socialFeedFetchedAt=0;
state.filter='all';state.counts=null;state.countRefreshSerial++;clearTimeout(state.countRefreshTimer);
state.countRefreshTimer=0;state.countRefreshFlight=null;state.countRefreshQueued=false;syncSocialFeedFilter();
socialTranslationStates.clear();socialTranslationCache.clear();
closeSocialReactors();closeCommentModal();closeSocialGifPicker();
state.pendingImages.forEach(photo=>{if(photo.file)URL.revokeObjectURL(photo.preview);});state.pendingImages=[];state.pendingPlaying=null;renderSocialPlayingDraft();
for(const timer of state.postRefreshTimers.values())clearTimeout(timer);
state.postRefreshTimers.clear();state.postRefreshDirty.clear();state.postRefreshInFlight.clear();
stopSocialInfiniteFeed();
const draft=document.getElementById('psn-social-new-text');if(draft)draft.innerHTML='';
setSocialComposerExpanded(false);
renderAttachments();
state.owner=current;state.loaded=false;state.posts=[];state.comments.clear();state.openComments.clear();state.before=null;
}
// Preview observers for already mounted posts were paused on leave.
// Resume them here, after the shared tab entrance, rather than in prepare.
if(state.posts.length)hydrateSocialLinkPreviews(feed());
if(state.filter==='friends'&&socialFilterCache.get('friends')?.friendsKey!==socialFriendsCacheKey())state.stale=true;
if(!state.loaded||state.stale||Date.now()-socialFeedFetchedAt>SOCIAL_FILTER_CACHE_MS)loadFeed(false,state.loaded,state.loaded);
else updateInfiniteFeed();
socialEntryReady?.();
};
let socialPendingOpenPost=null,socialEntryReady=null,socialDestinationSerial=0;
window.psnSocialOpenPost=async function(postId,commentId=null,commentIds=[]){
const target=idOf(postId);if(!target)return;
notify('');
const serial=++socialDestinationSerial,owner=identity();
socialEntryReady?.();
if(!visible()){
const ready=new Promise(resolve=>{
const timer=setTimeout(()=>done(false),5000);
const done=(ok=true)=>{clearTimeout(timer);if(socialEntryReady===done)socialEntryReady=null;resolve(ok);};
socialEntryReady=done;
});
window.switchTab?.('social');
if(!await ready)return;
}
if(serial!==socialDestinationSerial||owner!==identity()||!visible())return;
if(!socialSessionReady()){socialPendingOpenPost={id:target,commentId,commentIds};return;}
socialPendingOpenPost=null;
const res=await call('social_feed_list',{focusId:target,filter:'all'});
if(state.loading&&socialFeedFlight)await socialFeedFlight.flight;
if(serial!==socialDestinationSerial||owner!==identity()||!visible())return;
if(res.code==='session_pending'){socialPendingOpenPost={id:target,commentId,commentIds};return;}
if(res.success&&Array.isArray(res.posts)&&res.posts[0]){
const post=res.posts[0];
const remaining=state.posts.filter(p=>p.id!==post.id);
const pins=remaining.filter(p=>p.pinnedAt);
if(post.pinnedAt){
pins.push(post);
pins.sort((a,b)=>Date.parse(b.pinnedAt)-Date.parse(a.pinnedAt)||(newer(a.id,b.id)?-1:1));
state.posts=[...pins,...remaining.filter(p=>!p.pinnedAt)];
}else state.posts=[...pins,post,...remaining.filter(p=>!p.pinnedAt)];
renderFeed();
const card=document.querySelector(`[data-social-post="${target}"]`);
if(card){
finishSocialEntry(card);
if(idOf(commentId)){
card.scrollIntoView({behavior:'smooth',block:'center'});
state.focusReportedCommentId=idOf(commentId);
state.focusCommentIds=Array.isArray(commentIds)?commentIds.slice(-20).map(idOf).filter(Boolean):[];
openCommentModal(target,card.querySelector('[data-social-action="comments"]'));
}else{

const sweep=document.createElement('span');
sweep.className='psn-post-focus-sweep';
sweep.setAttribute('aria-hidden','true');
card.append(sweep);
window.focusPsnNotificationDestination(card);
}
}
}else notify('This publication is no longer available.',true);
};
window.psnSocialRefresh=function(){if(visible())loadFeed(false,true,true);};
function openSocialDeepLink(){
const match=location.hash.match(/^#social-post-(\d{1,18})$/);
if(match){history.replaceState(null,'',location.pathname+location.search);window.psnSocialOpenPost(match[1]);}
}
function initSocialBackground(){
let tries=0;
const tick=()=>{if(attachUnseen())return;if(++tries<30)setTimeout(tick,1000);};
tick();
}
if(typeof window.runPsnAfterHomeInteractive==='function')window.runPsnAfterHomeInteractive(initSocialBackground);
else window.addEventListener('load',initSocialBackground,{once:true});
if(typeof window.runPsnAfterHomeInteractive==='function')window.runPsnAfterHomeInteractive(openSocialDeepLink);
else window.addEventListener('load',openSocialDeepLink,{once:true});
})();
