(function(){
const ARTEMIS_CHEATS_TREE_URL = "https://api.github.com/repos/PS3-Pro/PSN-Content/git/trees/main?recursive=1";
const ARTEMIS_CHEATS_RAW_BASE = "https://raw.githubusercontent.com/PS3-Pro/PSN-Content/main/";
let artemisCheatsIndexPromise = null;
function escapeArtemisHtml(value){
return String(value || "").replace(/[&<>"']/g,psnEscapeHtmlEntityPadded);
}
function getArtemisTitleIds(value){
return[...new Set((String(value || "").match(/\b[A-Z]{4}\d{5}\b/gi)||[]).map(id => id.toUpperCase()))];
}
function getArtemisFileMeta(path){
const fileName = path.split('/').pop()|| path;
const titleIds = getArtemisTitleIds(fileName);
const appVersions =[...new Set([...fileName.matchAll(/\bav\s*(\d{1,2}\.\d{1,2})\b/gi)].map(m => normalizeGameVersion(m[1])).filter(Boolean))];
const versions =[...new Set([...fileName.matchAll(/(?:^|\s)v?\s*(\d{1,2}\.\d{1,2})(?=\s|\.ncl|$)/gi)].map(m => normalizeGameVersion(m[1])).filter(Boolean))]
.filter(v => !appVersions.includes(v)|| !new RegExp(`av\\s*${v.replace('.','\\.')}`,'i').test(fileName));
return{path,fileName,titleIds,versions,appVersions};
}
async function loadArtemisCheatsIndex(forceReload = false){
if(!forceReload && Array.isArray(window.artemisCheatsIndex))return window.artemisCheatsIndex;
if(!forceReload && artemisCheatsIndexPromise)return artemisCheatsIndexPromise;
const flight = fetch(ARTEMIS_CHEATS_TREE_URL,{cache:'force-cache'})
.then(res =>{
if(!res.ok)throw new Error(`GitHub returned ${res.status}`);
return res.json();
})
.then(data =>{
const files =(data.tree ||[])
.filter(item => item && item.type === 'blob' && item.path && item.path.startsWith('resources/database/cheats/')&& item.path.toLowerCase().endsWith('.ncl'))
.map(item => getArtemisFileMeta(item.path))
.filter(item => item.titleIds.length > 0);
window.artemisCheatsIndex = files;
return files;
}).finally(()=>{if(artemisCheatsIndexPromise === flight)artemisCheatsIndexPromise = null;});
artemisCheatsIndexPromise = flight;
return flight;
}
function getArtemisCandidateScore(file,cleanId,cleanVersion){
let score = 0;
if(!file.titleIds.includes(cleanId))return -1;
score += 1000;
if(cleanVersion){
if(file.appVersions.includes(cleanVersion))score += 300;
if(file.versions.includes(cleanVersion))score += 180;
if(!file.versions.length && !file.appVersions.length)score += 30;
}else if(!file.versions.length && !file.appVersions.length){
score += 25;
}
const exactSingleId = file.titleIds.length === 1 && file.titleIds[0]=== cleanId;
if(exactSingleId)score += 20;
return score;
}
function getArtemisVersionLabel(file){
const parts =[];
if(file.versions.length)parts.push(`Game v${file.versions.join(', v')}`);
if(file.appVersions.length)parts.push(`App v${file.appVersions.join(', v')}`);
return parts.length ? parts.join(' / '):'Version not specified';
}
function findArtemisCheatCandidates(index,titleId,appVersion){
const cleanId = String(titleId || "").toUpperCase();
const cleanVersion = normalizeGameVersion(appVersion);
const candidates = [];
for(const file of(index ||[])){
const score = getArtemisCandidateScore(file,cleanId,cleanVersion);
if(score >= 0)candidates.push({...file,score});
}
return candidates.sort((a,b)=> b.score - a.score || a.fileName.localeCompare(b.fileName));
}
function getRawArtemisUrl(path){
return ARTEMIS_CHEATS_RAW_BASE + path.split('/').map(part => encodeURIComponent(part)).join('/');
}
function parseArtemisNcl(text){
const normalized = String(text || "").replace(/\r\n/g,"\n").replace(/\r/g,"\n").trim();
if(!normalized)return[];
return normalized
.split(/\n\s*#\s*(?:\n|$)/g)
.map(block => block.trim())
.filter(Boolean)
.map((block,index)=>{
const lines = block.split('\n').map(line => line.trimEnd());
const nonEmpty = lines.map(line => line.trim()).filter(Boolean);
const name = nonEmpty[0]|| `Cheat ${index + 1}`;
let author = '';
if(nonEmpty[1]&& /^[01]$/.test(nonEmpty[1])&& nonEmpty[2]&& !/^[0-9A-FBD]{1}\s/i.test(nonEmpty[2])){
author = nonEmpty[2];
}
return{index,name,author,body:block};
});
}
function renderArtemisStatus(message,type = 'info'){
const status = document.getElementById('artemis-cheats-status');
if(!status)return;
const colors ={info:'var(--text-muted)',ok:'#4caf50',warn:'#ffcc00',error:'#ff4444'};
status.style.color = colors[type]|| colors.info;
status.innerHTML = message;
}
function renderArtemisCheatRows(){
const state = window.currentArtemisCheatState;
const list = document.getElementById('artemis-cheats-list');
if(!state || !list)return;
if(!state.cheats || !state.cheats.length){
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
async function loadSelectedArtemisFile(path){
const state = window.currentArtemisCheatState;
if(!state)return;
const selected = state.candidates.find(file => file.path === path)|| state.candidates[0];
if(!selected)return;
state.selectedFile = selected;
const fileRequestSerial=state.fileRequestSerial=(state.fileRequestSerial||0)+1;
const stillCurrent=()=>window.currentArtemisCheatState===state&&state.fileRequestSerial===fileRequestSerial;
state.cheats =[];
renderArtemisStatus(`<i class="fas fa-circle-notch fa-spin"></i> Loading ${escapeArtemisHtml(selected.fileName)}...`);
const list = document.getElementById('artemis-cheats-list');
if(list){
list.innerHTML = `
				<div class="artemis-loading-state">
					<i class="fas fa-circle-notch fa-spin"></i>
					<div>Reading NCL file...</div>
				</div>`;
}
let text;
try{
const res = await fetch(getRawArtemisUrl(selected.path),{cache:'force-cache'});
if(!res.ok)throw new Error(`Could not load NCL (${res.status})`);
text = await res.text();
}catch(err){
if(!stillCurrent())return;
console.error('[ARTEMIS] NCL download failed:',err);
renderArtemisStatus(`<i class="fas fa-times-circle"></i> Failed to load cheat file.`,'error');
if(list){
list.innerHTML = `
					<div class="artemis-empty-state">
						<i class="fas fa-plug-circle-xmark"></i>
						<div>Could not download the NCL from GitHub.</div>
					</div>`;
}
return;
}
if(!stillCurrent())return;
try{
state.rawText = text;
state.cheats = parseArtemisNcl(text);
const meta = `${escapeArtemisHtml(getArtemisVersionLabel(selected))} • ${state.cheats.length} cheat${state.cheats.length === 1 ? '':'s'}`;
renderArtemisStatus(`<i class="fas fa-check-circle"></i> ${meta}`,'ok');
renderArtemisCheatRows();
}catch(err){
console.error('[ARTEMIS] NCL read/parse failed:',err);
renderArtemisStatus(`<i class="fas fa-times-circle"></i> Failed to read cheat file.`,'error');
if(list){
list.innerHTML = `
					<div class="artemis-empty-state">
						<i class="fas fa-exclamation-triangle"></i>
						<div>Could not read the NCL file.</div>
					</div>`;
}
}
}
window.loadSelectedArtemisFile = loadSelectedArtemisFile;
function getSelectedArtemisCheats(){
const state = window.currentArtemisCheatState;
if(!state || !Array.isArray(state.cheats))return[];
const selectedIndexes = new Set(Array.from(document.querySelectorAll('#artemis-cheats-list .artemis-cheat-toggle:checked'))
.map(input => Number(input.dataset.cheatIndex))
.filter(Number.isFinite));
return state.cheats.filter(cheat => selectedIndexes.has(cheat.index));
}
function getSelectedArtemisNclText(){
const selectedBlocks = getSelectedArtemisCheats().map(cheat => cheat.body.trim()).filter(Boolean);
return selectedBlocks.length ? `${selectedBlocks.join('\n#\n')}\n#\n`:"";
}
async function sendWebmanCommand(path){
const ip = document.getElementById('ps3-ip')?.value?.trim();
if(!ip)throw new Error('PS3 IP is empty.');
await fetch(`http://${ip}${path}`,{mode:'no-cors',cache:'no-store'});
}
window.applySelectedArtemisCheats = async function(){
const activeState=window.currentArtemisCheatState;
const state=activeState?{titleId:activeState.titleId,title:activeState.title,selectedFile:activeState.selectedFile}:{};
const selectedCheats = getSelectedArtemisCheats();
const nclText = getSelectedArtemisNclText();
if(!nclText){
if(typeof playUiError === 'function')playUiError();
renderArtemisStatus(`<i class="fas fa-exclamation-circle"></i> Select at least one cheat first.`,'warn');
return;
}
const webmanText = nclText.replace(/\r/g,'').replace(/\n/g,'|');
if(webmanText.length > 7000){
if(typeof playUiError === 'function')playUiError();
renderArtemisStatus(`<i class="fas fa-exclamation-triangle"></i> Too many cheats selected. Select fewer to keep the webMAN write URL safe.`,'warn');
return;
}
try{
if(typeof playUiClick === 'function')playUiClick();
renderArtemisStatus(`<i class="fas fa-circle-notch fa-spin"></i> Writing /dev_hdd0/tmp/art.txt and attaching Artemis...`);
await sendWebmanCommand('/artemis.ps3?detach');
await waitForDelay(300);
await sendWebmanCommand(`/write.ps3/dev_hdd0/tmp/art.txt&t=${encodeURIComponent(webmanText)}`);
await waitForDelay(600);
await sendWebmanCommand('/artemis.ps3?attach');
await sendWebmanCommand('/popup.ps3?Artemis%20cheats%20attached!&icon=0&snd=5');
if(window.currentArtemisCheatState===activeState)renderArtemisStatus(`<i class="fas fa-check-circle"></i> Cheats sent. Open in-game XMB/start combo if your Artemis setup still requires manual attach.`,'ok');
if(typeof window.emitFriendActivityContentAction === 'function'){
window.emitFriendActivityContentAction('cheat',{
titleId:String(state.titleId || ''),
title:String(state.title || 'Current Game'),
category:'games'
},'use',{
cheatCount:selectedCheats.length,
cheatSignature:[String(state.selectedFile && state.selectedFile.path || ''),selectedCheats.map(cheat => String(cheat.index)).sort(function(a,b){return Number(a)-Number(b);}).join(',')].filter(Boolean).join('|')
});
}
}catch(err){
console.error(err);
if(typeof playUiError === 'function')playUiError();
if(window.currentArtemisCheatState===activeState)renderArtemisStatus(`<i class="fas fa-times-circle"></i> Could not send commands to webMAN. Check the PS3 IP and webMAN MOD.`,'error');
}
};
window.detachArtemisCheats = async function(){
try{
if(typeof playUiBack === 'function')playUiBack();
renderArtemisStatus(`<i class="fas fa-circle-notch fa-spin"></i> Detaching Artemis...`);
await sendWebmanCommand('/artemis.ps3?detach');
await sendWebmanCommand('/popup.ps3?Artemis%20detached&icon=0&snd=9');
renderArtemisStatus(`<i class="fas fa-check-circle"></i> Artemis detached. Some one-shot cheats may need a game reload to fully undo.`,'ok');
}catch(err){
console.error(err);
if(typeof playUiError === 'function')playUiError();
renderArtemisStatus(`<i class="fas fa-times-circle"></i> Could not detach Artemis.`,'error');
}
};
window.reloadCurrentPS3Game = async function(){
if(!confirm('Are you sure you want to relaunch the game?'))return;
try{
if(typeof playUiClick === 'function')playUiClick();
await sendWebmanCommand('/xmb.ps3$reloadgame');
}catch(err){
console.error(err);
if(typeof playUiError === 'function')playUiError();
}
};
window.__psnArtemisCheck = async function(button,titleId,title,appVersion = '',startedAt = null,stillCurrent = ()=>true){
const cleanTitleId = String(titleId || window.myCurrentPS3Status?.titleId || '').toUpperCase().trim();
const cleanTitle = String(title || window.myCurrentPS3Status?.title || 'Current Game').trim();
const cleanVersion = normalizeGameVersion(appVersion || window.myCurrentPS3Status?.appVersion || '');
if(!cleanTitleId || !/^[A-Z]{4}\d{5}$/.test(cleanTitleId)){
setArtemisCheatsButtonState(button,'error');
if(typeof playUiError === 'function')playUiError();
alert('No valid PS3 Title ID was detected for the current game.');
return;
}
try{
if(startedAt === null){
if(typeof playUiClick === 'function')playUiClick();
setArtemisCheatsButtonState(button,'loading');
}
const[index]= await Promise.all([
loadArtemisCheatsIndex(),
waitForDelay(startedAt === null ? 450:Math.max(0,450-(performance.now()-startedAt)))
]);
if(!stillCurrent()){setArtemisCheatsButtonState(button,'idle');return;}
const candidates = findArtemisCheatCandidates(index,cleanTitleId,cleanVersion);
if(!candidates.length){
setArtemisCheatsButtonState(button,'missing');
if(typeof playUiError === 'function')playUiError();
if(typeof showNotification === 'function')showNotification(`No Artemis cheats found for ${cleanTitleId}.`,'warning');
return;
}
setArtemisCheatsButtonState(button,'found');
await waitForDelay(180);
if(!stillCurrent()){setArtemisCheatsButtonState(button,'idle');return;}
window.__psnArtemisOpen(cleanTitleId,cleanTitle,cleanVersion,candidates);
}catch(err){
if(!stillCurrent()){setArtemisCheatsButtonState(button,'idle');return;}
console.error(err);
setArtemisCheatsButtonState(button,'error');
if(typeof playUiError === 'function')playUiError();
if(typeof showNotification === 'function')showNotification('Could not check the Artemis cheat database.','error');
}
};
window.__psnArtemisOpen = async function(titleId,title,appVersion = '',preloadedCandidates = null){
const cleanTitleId = String(titleId || window.myCurrentPS3Status?.titleId || '').toUpperCase().trim();
const cleanTitle = String(title || window.myCurrentPS3Status?.title || 'Current Game').trim();
const cleanVersion = normalizeGameVersion(appVersion || window.myCurrentPS3Status?.appVersion || '');
if(!cleanTitleId || !/^[A-Z]{4}\d{5}$/.test(cleanTitleId)){
if(typeof playUiError === 'function')playUiError();
alert('No valid PS3 Title ID was detected for the current game.');
return;
}
const oldModal = document.getElementById('modal-sys-cheats');
if(oldModal)oldModal.remove();
window.currentArtemisCheatState=null;
const modal = document.createElement('div');
modal.id = 'modal-sys-cheats';
const modalIsCurrent=()=>document.getElementById('modal-sys-cheats')===modal&&!modal.dataset.artemisClosing;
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
requestAnimationFrame(()=> requestAnimationFrame(()=> modal.classList.add('show')));
if(typeof playUiModal === 'function')playUiModal();
try{
const candidates = Array.isArray(preloadedCandidates)
? preloadedCandidates
:findArtemisCheatCandidates(await loadArtemisCheatsIndex(),cleanTitleId,cleanVersion);
if(!modalIsCurrent())return;
window.currentArtemisCheatState ={titleId:cleanTitleId,title:cleanTitle,appVersion:cleanVersion,candidates,selectedFile:null,cheats:[],rawText:''};
if(!candidates.length){
renderArtemisStatus(`<i class="fas fa-exclamation-triangle"></i> No NCL file found for ${escapeArtemisHtml(cleanTitleId)}.`,'warn');
const list = document.getElementById('artemis-cheats-list');
if(list){
list.innerHTML = `
						<div class="artemis-empty-state">
							<i class="fas fa-magnifying-glass"></i>
							<div>No compatible cheat file was found in the database.</div>
						</div>`;
}
return;
}
const pickerWrap = document.getElementById('artemis-file-picker-wrap');
if(pickerWrap){
pickerWrap.style.display = candidates.length > 1 ? 'block':'none';
pickerWrap.innerHTML = `
					<label>Compatible NCL File</label>
					<select id="artemis-cheat-file-select" onchange="loadSelectedArtemisFile(this.value)">
						${candidates.map(file => `<option value="${escapeArtemisHtml(file.path)}">${escapeArtemisHtml(file.fileName)} — ${escapeArtemisHtml(getArtemisVersionLabel(file))}</option>`).join('')}
					</select>`;
}
await loadSelectedArtemisFile(candidates[0].path);
}catch(err){
if(!modalIsCurrent())return;
console.error(err);
window.currentArtemisCheatState = null;
renderArtemisStatus(`<i class="fas fa-times-circle"></i> Could not load the cheat index from GitHub.`,'error');
const list = document.getElementById('artemis-cheats-list');
if(list){
list.innerHTML = `
					<div class="artemis-empty-state">
						<i class="fas fa-wifi"></i>
						<div>Check the internet connection or GitHub rate limit.</div>
					</div>`;
}
}
};
})();
