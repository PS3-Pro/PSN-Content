(function(){
let adminBroadcastMentionSearchRevision=-1,adminBroadcastMentionSearchIndex=[];
function adminToggleBroadcastMentionPicker(event){
if(event)event.stopPropagation();
adminCloseBroadcastPopovers('admin-broadcast-mention-picker');
const picker = document.getElementById('admin-broadcast-mention-picker');
if(!picker)return;
const willOpen = !picker.classList.contains('show');
picker.classList.toggle('show',willOpen);
if(!willOpen)return;
adminRenderBroadcastMentionPicker('');
setTimeout(()=> document.getElementById('admin-broadcast-mention-search')?.focus(),30);
};
function adminGetBroadcastMentionSearchIndex(){
if(adminBroadcastMentionSearchRevision === adminKnownUsersRevision)return adminBroadcastMentionSearchIndex;
adminBroadcastMentionSearchIndex =[];
const users = adminGetAllKnownUsers();
for(let i = 0;i < users.length;i++){
const user = users[i];
if(!user || !user.name)continue;
adminBroadcastMentionSearchIndex.push({user,lowerName:String(user.name).toLowerCase()});
}
adminBroadcastMentionSearchRevision = adminKnownUsersRevision;
return adminBroadcastMentionSearchIndex;
}
function adminEnsureBroadcastMentionPickerShell(picker){
let input = document.getElementById('admin-broadcast-mention-search');
let results = picker.querySelector('.admin-mention-results');
if(input && results && picker.contains(input))return{input,results};
picker.innerHTML = `
			<input id="admin-broadcast-mention-search" class="admin-mention-search" placeholder="Search user to mention..." onfocus="if(typeof playUiTextField === 'function') playUiTextField()" onblur="if(typeof playUiBack === 'function') playUiBack()" onkeydown="adminFieldKeydown(event)" oninput="adminRenderBroadcastMentionPicker(this.value)">
			<div class="admin-mention-results"></div>`;
input = document.getElementById('admin-broadcast-mention-search');
results = picker.querySelector('.admin-mention-results');
return{input,results};
}
function adminRenderBroadcastMentionPicker(term = ''){
const picker = document.getElementById('admin-broadcast-mention-picker');
if(!picker)return;
const shell = adminEnsureBroadcastMentionPickerShell(picker);
if(!shell.results)return;
const normalizedTerm = String(term || '').toLowerCase();
if(shell.input && document.activeElement !== shell.input && shell.input.value !== String(term || ''))shell.input.value = String(term || '');
const users =[];
const index = adminGetBroadcastMentionSearchIndex();
for(let i = 0;i < index.length && users.length < 40;i++){
const entry = index[i];
if(!normalizedTerm || entry.lowerName.includes(normalizedTerm))users.push(entry.user);
}
const list = users.length ? users.map(u =>{
const name = adminEscapeHtml(u.name);
const encoded = encodeURIComponent(u.name);
const avatar = adminEscapeHtml(u.avatar ||((typeof AVAILABLE_AVATARS !== 'undefined' && AVAILABLE_AVATARS[0])? AVAILABLE_AVATARS[0]:''));
return `<div class="admin-mention-item" onclick="adminSelectBroadcastMention('${encoded}')" onmouseenter="if(typeof playUiHover === 'function') playUiHover()">
				<img src="${avatar}" onerror="this.style.display='none'">
				<span class="admin-mention-name">${name}</span>
				<span class="admin-mention-state">${u.online ? 'online':'offline'}</span>
			</div>`;
}).join(''):'<div class="admin-empty" style="padding:14px;">No users found.</div>';
if(shell.results.innerHTML !== list)shell.results.innerHTML = list;
};
function adminSelectBroadcastMention(encodedName){
const name = decodeURIComponent(encodedName || '');
if(!name)return;
adminInsertBroadcastText(`@${name} `);
document.getElementById('admin-broadcast-mention-picker')?.classList.remove('show');
};
function adminToggleBroadcastEmojiPicker(event){
if(event)event.stopPropagation();
adminCloseBroadcastPopovers('admin-broadcast-emoji-picker');
const picker = document.getElementById('admin-broadcast-emoji-picker');
if(!picker)return;
const willOpen = !picker.classList.contains('show');
picker.classList.toggle('show',willOpen);
if(!willOpen)return;
const emojis =['😀','😂','🤣','😊','😍','😎','🥳','🔥','❤️','💙','✨','⭐','🎮','🏆','⚠️','✅','❌','👀','🙏','👍','👎','🚀','💀','😭'];
picker.innerHTML = emojis.map(e => `<button class="admin-emoji-chip" onclick="adminInsertBroadcastText('${e}')">${e}</button>`).join('');
};
function adminToggleBroadcastGifPicker(event){
if(event)event.stopPropagation();
adminCloseBroadcastPopovers('admin-broadcast-gif-picker');
const picker = document.getElementById('admin-broadcast-gif-picker');
if(!picker)return;
const willOpen = !picker.classList.contains('show');
picker.classList.toggle('show',willOpen);
if(!willOpen){closeBroadcastGifPicker();return;}
picker.innerHTML = `
			<input id="admin-gif-search-input" class="admin-gif-search" placeholder="Search GIPHY..." oninput="adminScheduleBroadcastGifSearch(this.value)">
			<div style="font-size:9px; color:var(--text-muted); text-align:right; margin:-2px 3px 7px 0; opacity:.65; font-weight:900;">POWERED BY GIPHY</div>
			<div id="admin-gif-grid" class="admin-gif-grid"></div>`;
adminFetchBroadcastGifs('');
};
let broadcastGifRequest=null,broadcastGifCache=null;
function closeBroadcastGifPicker(){
if(broadcastGifRequest){broadcastGifRequest.controller?.abort();broadcastGifRequest=null;}
if(window.adminGifSearchTimeout)clearTimeout(window.adminGifSearchTimeout);
window.adminGifSearchTimeout=null;
const grid=document.getElementById('admin-gif-grid');
if(grid)grid.replaceChildren();
}
function invalidateMentionIndex(){
adminBroadcastMentionSearchRevision=-1;
adminBroadcastMentionSearchIndex=[];
}
function invalidateBroadcastTools(){
closeBroadcastGifPicker();
if(broadcastGifCache)broadcastGifCache.clear();
invalidateMentionIndex();
}
async function adminFetchBroadcastGifs(query=''){
const grid=document.getElementById('admin-gif-grid');
const picker=document.getElementById('admin-broadcast-gif-picker');
if(!grid||!picker?.classList.contains('show'))return;
const draft=captureAdminBroadcastDraft();
if(!isAdminBroadcastDraftCurrent(draft))return;
const endpoint=getPsnGifSearchUrl(query,18);
if(broadcastGifRequest?.endpoint===endpoint&&broadcastGifRequest.grid===grid)return;
if(broadcastGifRequest)broadcastGifRequest.controller?.abort();
const controller=typeof AbortController==='function'?new AbortController():null;
const request={controller,endpoint,grid};
broadcastGifRequest=request;
const stillCurrent=()=>broadcastGifRequest===request&&isAdminBroadcastDraftCurrent(draft)&&picker.classList.contains('show')&&document.getElementById('admin-gif-grid')===grid;
const render=items=>{
if(!stillCurrent())return;
if(!items.length){
grid.innerHTML='<div style="grid-column:1/-1; text-align:center; padding:20px; color:var(--text-muted); font-size:11px;">No GIFs found.</div>';
return;
}
grid.innerHTML=items.map(({thumb,full})=>thumb?`<img src="${adminEscapeHtml(thumb)}" onclick="adminAddBroadcastImage('${encodeURIComponent(full)}')" onmouseenter="if(typeof playUiHover === 'function') playUiHover()">`:'').join('');
};
broadcastGifCache ||= new Map();
const cached=broadcastGifCache.get(endpoint);
if(cached&&Date.now()-cached.at<60000){
broadcastGifCache.delete(endpoint);broadcastGifCache.set(endpoint,cached);
render(cached.items);if(broadcastGifRequest===request)broadcastGifRequest=null;return;
}
grid.innerHTML='<div style="grid-column:1/-1; text-align:center; padding:25px; color:var(--ps-blue);"><i class="fas fa-circle-notch fa-spin"></i></div>';
try{
const res=await fetch(endpoint,controller?{signal:controller.signal}:undefined);
const json=await res.json();
if(!stillCurrent())return;
const items=(Array.isArray(json.data)?json.data:[]).map(gif=>{const thumb=gif.images?.fixed_height_small?.url||gif.images?.downsized?.url;return{thumb,full:gif.images?.downsized?.url||thumb};});
broadcastGifCache.delete(endpoint);broadcastGifCache.set(endpoint,{at:Date.now(),items});
while(broadcastGifCache.size>12)broadcastGifCache.delete(broadcastGifCache.keys().next().value);
render(items);
}catch(err){
if(!stillCurrent()||err?.name==='AbortError')return;
console.error('Admin GIPHY error:',err);
grid.innerHTML='<div style="grid-column:1/-1; text-align:center; padding:20px; color:#ff6666; font-size:11px;"><i class="fas fa-exclamation-triangle"></i> Failed to load GIFs.</div>';
}finally{if(broadcastGifRequest===request)broadcastGifRequest=null;}
}
function adminScheduleBroadcastGifSearch(query){
if(window.adminGifSearchTimeout)clearTimeout(window.adminGifSearchTimeout);
if(broadcastGifRequest){broadcastGifRequest.controller?.abort();broadcastGifRequest=null;}
window.adminGifSearchTimeout=setTimeout(()=>{window.adminGifSearchTimeout=null;adminFetchBroadcastGifs(query);},450);
}
function adminFileToDataUrl(file){
return new Promise((resolve,reject)=>{
const reader = new FileReader();
reader.onload =()=> resolve(reader.result);
reader.onerror = reject;
reader.readAsDataURL(file);
});
}
async function adminAddBroadcastFilesDirect(files,draft){
if(!isAdminBroadcastDraftCurrent(draft))return;
if(!files || !files.length)return;
const valid = Array.from(files).filter(file =>{
if(!file.type || !file.type.startsWith('image/'))return false;
if(file.size > 10 * 1024 * 1024){
alert(`File "${file.name}" is too large! Max 10MB.`);
return false;
}
return true;
});
if(!valid.length)return;
const preview = document.getElementById('admin-broadcast-preview');
if(preview)preview.innerHTML = '<div class="admin-preview-empty"><i class="fas fa-circle-notch fa-spin"></i><span>Uploading image...</span></div>';
try{
let urls;
if(typeof uploadToCloudinary === 'function'){
urls = await Promise.all(valid.map(file => uploadToCloudinary(file)));
}else{
urls = await Promise.all(valid.map(file => adminFileToDataUrl(file)));
}
if(!isAdminBroadcastDraftCurrent(draft))return;
window.adminBroadcastImages = Array.isArray(window.adminBroadcastImages)? window.adminBroadcastImages:[];
window.adminBroadcastImages.push(...urls.filter(Boolean));
if(typeof playUiSuccess === 'function')playUiSuccess();
}catch(err){
if(!isAdminBroadcastDraftCurrent(draft))return;
console.error('Admin broadcast upload failed:',err);
if(typeof playUiError === 'function')playUiError();
alert('Image upload failed.');
}
if(isAdminBroadcastDraftCurrent(draft))adminUpdateBroadcastPreview();
};
window.__psnAdminBroadcastTools={adminToggleBroadcastMentionPicker,adminRenderBroadcastMentionPicker,adminSelectBroadcastMention,adminToggleBroadcastEmojiPicker,adminToggleBroadcastGifPicker,adminFetchBroadcastGifs,adminAddBroadcastFilesDirect,adminScheduleBroadcastGifSearch,closeBroadcastGifPicker,invalidateMentionIndex,invalidateBroadcastTools};
})();
