(function(){
function formatFileManagerByteCount(bytes){
const value = Number(bytes);
if(!Number.isFinite(value)|| value < 0)return '';
return `${Math.trunc(value)} bytes`;
}
let fileManagerMd5Shifts = null,fileManagerMd5Constants = null;
function createFileManagerMd5(){
const FILE_MANAGER_MD5_SHIFTS = fileManagerMd5Shifts ||= [7,12,17,22,7,12,17,22,7,12,17,22,7,12,17,22,5,9,14,20,5,9,14,20,5,9,14,20,5,9,14,20,4,11,16,23,4,11,16,23,4,11,16,23,4,11,16,23,6,10,15,21,6,10,15,21,6,10,15,21,6,10,15,21];
const FILE_MANAGER_MD5_CONSTANTS = fileManagerMd5Constants ||=  Uint32Array.from({length:64},(_,i)=> Math.floor(Math.abs(Math.sin(i + 1))* 0x100000000)>>> 0);
const words = new Uint32Array(16);
const rotateLeft =(value,shift)=>((value << shift)|(value >>>(32 - shift)))>>> 0;
let a0 = 0x67452301,b0 = 0xefcdab89,c0 = 0x98badcfe,d0 = 0x10325476;
const tail = new Uint8Array(128);
let tailLength = 0,totalBytes = 0;
function compressBlock(data,offset){
for(let j = 0;j < 16;j++){
const pos = offset + j * 4;
words[j]=(data[pos]|(data[pos + 1]<< 8)|(data[pos + 2]<< 16)|(data[pos + 3]<< 24))>>> 0;
}
let A = a0,B = b0,C = c0,D = d0;
for(let i = 0;i < 64;i++){
let F,g;
if(i < 16){F =((B & C)|(~B & D))>>> 0;g = i;}
else if(i < 32){F =((D & B)|(~D & C))>>> 0;g =(5 * i + 1)& 15;}
else if(i < 48){F =(B ^ C ^ D)>>> 0;g =(3 * i + 5)& 15;}
else{F =(C ^(B | ~D))>>> 0;g =(7 * i)& 15;}
const sum =(A + F + FILE_MANAGER_MD5_CONSTANTS[i]+ words[g])>>> 0;
A = D;D = C;C = B;
B =(B + rotateLeft(sum,FILE_MANAGER_MD5_SHIFTS[i]))>>> 0;
}
a0 =(a0 + A)>>> 0;
b0 =(b0 + B)>>> 0;
c0 =(c0 + C)>>> 0;
d0 =(d0 + D)>>> 0;
}
return{
update(buffer){
const bytes = buffer instanceof Uint8Array ? buffer:new Uint8Array(buffer);
totalBytes += bytes.length;
let offset = 0;
if(tailLength){
const take = Math.min(64 - tailLength,bytes.length);
tail.set(bytes.subarray(0,take),tailLength);
tailLength += take;
if(tailLength !== 64)return;
compressBlock(tail,0);
tailLength = 0;
offset = take;
}
for(;offset + 64 <= bytes.length;offset += 64)compressBlock(bytes,offset);
tailLength = bytes.length - offset;
if(tailLength)tail.set(bytes.subarray(offset),0);
},
digest(){
const end = tailLength < 56 ? 64:128;
tail.fill(0,tailLength);
tail[tailLength]= 0x80;
const view = new DataView(tail.buffer);
view.setUint32(end - 8,(totalBytes << 3)>>> 0,true);
view.setUint32(end - 4,Math.floor(totalBytes / 0x20000000)>>> 0,true);
compressBlock(tail,0);
if(end === 128)compressBlock(tail,64);
const wordHex = value =>[value & 255,(value >>> 8)& 255,(value >>> 16)& 255,(value >>> 24)& 255]
.map(byte => byte.toString(16).padStart(2,'0')).join('');
return wordHex(a0)+ wordHex(b0)+ wordHex(c0)+ wordHex(d0);
}
};
}
function fileManagerMd5TooLarge(){
const error = new Error('File is too large for browser-side MD5.');
error.code = 'FM_MD5_TOO_LARGE';
return error;
}
async function calculateFileManagerMd5FromFile(ip,path,signal,resultHost){
const fileUrl = `http://${ip}${encodeWebmanFilePath(path)}`;
if(resultHost)resultHost.innerHTML = '<div class="fm-info-loading"><i class="fas fa-spinner fa-spin"></i><span>Reading file to calculate MD5…</span></div>';
const response = await fetch(fileUrl,{signal,cache:'no-store'});
const contentLength = Number(response.headers.get('content-length')|| 0);
const maxLocalBytes = 16 * 1024 * 1024;
if(contentLength > maxLocalBytes){
response.body?.cancel?.().catch(()=>{});
throw fileManagerMd5TooLarge();
}
const md5 = createFileManagerMd5();
let size = 0;
if(response.body && typeof response.body.getReader === 'function'){
const reader = response.body.getReader();
try{
while(true){
const{done,value}= await reader.read();
if(done)break;
size += value.byteLength;
if(size > maxLocalBytes){
await reader.cancel().catch(()=>{});
throw fileManagerMd5TooLarge();
}
md5.update(value);
}
}finally{
reader.releaseLock();
}
}else{
const buffer = await response.arrayBuffer();
size = buffer.byteLength;
if(size > maxLocalBytes)throw fileManagerMd5TooLarge();
md5.update(buffer);
}
return{
file:normalizeFileManagerPath(path),
size:formatFileManagerByteCount(size),
hash:md5.digest(),
valid:true,
local:true
};
}
function renderFileManagerInfoResult(resultHost,copyButton,kind,result,requestedPath){
if(kind === 'md5'){
if(!result?.valid || !result.hash)return false;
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
copyButton.onclick =()=> copyFileManagerInfoValue(copyButton,result.hash);
return true;
}
if(!result?.valid || !result.value)return false;
resultHost.innerHTML = `<div class="fm-info-value-wrap"><div class="fm-info-label">Statistics</div><div class="fm-info-value" data-no-translate="true" translate="no"></div></div>`;
resultHost.querySelector('.fm-info-value').textContent = result.value;
copyButton.hidden = false;
copyButton.onclick =()=> copyFileManagerInfoValue(copyButton,result.value);
return true;
}
async function copyFileManagerInfoValue(button,value){
try{
await navigator.clipboard.writeText(String(value || ''));
if(typeof playUiSuccess === 'function')playUiSuccess();
const span = button.querySelector('span');
const iconElement = button.querySelector('i');
button.classList.remove('is-copied');
void button.offsetWidth;
button.classList.add('is-copied');
if(span)span.textContent = 'Copied';
if(iconElement)iconElement.className = 'fas fa-check';
setTimeout(()=>{
if(!document.body.contains(button))return;
button.classList.remove('is-copied');
if(span)span.textContent = 'Copy';
if(iconElement)iconElement.className = 'fas fa-copy';
},1250);
}catch(error){
console.error('[File Manager] Copy result failed:',error);
}
}
async function openFileManagerInfoModal(kind,path){
const ip = String(document.getElementById('ps3-ip')?.value || '').trim();
if(!ip){alert('Please enter the PS3™ IP address first!');return false;}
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
requestAnimationFrame(()=> overlay.classList.add('show'));
if(typeof window.scheduleInterfaceTranslationScan === 'function')window.scheduleInterfaceTranslationScan(overlay);
const close =()=>{if(typeof playUiBack === 'function')playUiBack();closeFileManagerInfoModal();};
overlay.querySelector('.fm-info-close')?.addEventListener('click',close);
overlay.addEventListener('click',event =>{if(event.target === overlay)close();});
overlay._fmKeyHandler = event =>{
if(event.key !== 'Escape' || !document.getElementById('fm-info-modal'))return;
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
try{
const response = await fetch(directUrl,{signal:controller.signal,cache:'no-store'});
const html = await response.text();
if(!document.body.contains(overlay))return false;
const result = parseFileManagerWebmanInfoHtml(html,kind,path);
if(!renderFileManagerInfoResult(resultHost,copyButton,kind,result,path))throw new Error('webMAN result was not readable.');
return true;
}catch(error){
if(error?.name === 'AbortError')return false;
if(kind === 'md5'){
try{
const localResult = await calculateFileManagerMd5FromFile(ip,path,controller.signal,resultHost);
if(!document.body.contains(overlay))return false;
if(renderFileManagerInfoResult(resultHost,copyButton,kind,localResult,path))return true;
}catch(localError){
if(localError?.name === 'AbortError')return false;
console.warn('[File Manager] Browser-side MD5 fallback failed:',localError);
}
}
console.warn(`[File Manager] ${title} could not be read directly:`,error);
if(!document.body.contains(overlay))return false;
copyButton.hidden = true;
if(kind === 'md5'){
resultHost.innerHTML = `<div class="fm-info-webman-fallback"><iframe src="${escapeFileManagerHtml(directUrl)}" title="webMAN MD5 result" scrolling="no" frameborder="0"></iframe></div>`;
return true;
}
resultHost.innerHTML = `
				<div class="fm-info-error">
					<i class="fas fa-triangle-exclamation"></i>
					<span>This browser could not read the webMAN result.</span>
					<button type="button" class="action-btn fm-info-open-webman"><i class="fas fa-arrow-up-right-from-square"></i><span>Open webMAN Result</span></button>
				</div>`;
resultHost.querySelector('.fm-info-open-webman')?.addEventListener('click',()=> window.open(directUrl,'_blank','noopener'));
return false;
}
}
async function openTextEditor(url,filename,fullPath,skipClick = false){
if(!skipClick && typeof playUiClick === 'function')playUiClick();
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
const updateCounter =()=>{
const bytes = new Blob([textarea.value]).size;
byteCounter.innerText = `BYTES: ${bytes} / 1300`;
if(bytes > 1300){
byteCounter.style.color = "#ff4444";
saveBtn.style.opacity = "0.3";
saveBtn.style.pointerEvents = "none";
}else{
byteCounter.style.color = "var(--ps-blue)";
saveBtn.style.opacity = "1";
saveBtn.style.pointerEvents = "auto";
}
};
textarea.addEventListener('input',updateCounter);
try{
const res = await fetch(url);
textarea.value = await res.text();
updateCounter();
}catch(e){textarea.value = "Error loading file...";}
saveBtn.onclick = async()=>{
if(typeof playUiClick === 'function')playUiClick();
const content = encodeURIComponent(textarea.value);
const saveUrl = `http://${ip}/edit.ps3?f=${fullPath}&t=${content}`;
saveBtn.innerHTML = '<i class="fas fa-spinner fa-spin"></i> SAVING...';
saveBtn.disabled = true;
try{
await fetch(saveUrl,{mode:'no-cors'});
if(typeof playUiSuccess === 'function')playUiSuccess();
saveBtn.innerHTML = '<i class="fas fa-check"></i> SAVED!';
setTimeout(()=>{saveBtn.innerHTML = '<i class="fas fa-save"></i> SAVE TO PS3™';saveBtn.disabled = false;},2000);
}catch(err){saveBtn.disabled = false;}
};
document.getElementById('close-text-modal').onclick =()=>{
if(typeof playUiBack === 'function')playUiBack();
scrollStyle.remove();
overlay.remove();
};
};
function openHtmlModal(url,filename,fullPath,skipClick = false){
if(!skipClick && typeof playUiClick === 'function')playUiClick();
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
					<iframe src="${(String(url || '').startsWith('file:')? 'about:blank':url)}" style="width:100%; height:100%; border:none;"></iframe>
				</div>
				<div style="padding: 10px; background: var(--bg-dark); text-align: center; font-size: 10px; color: var(--text-muted); border-top: 1px solid rgba(255,255,255,0.05); font-weight:bold; letter-spacing:1px; text-transform: uppercase;">
					LIVE RENDER FROM PS3™ <span style="margin: 0 10px; opacity: 0.3;">|</span> PATH: <span data-no-translate="true" translate="no" style="color: #fff;">${fullPath}</span>
				</div>
			</div>`;
document.body.appendChild(overlay);
};
function openPkgModal(url,filename,fullPath,skipClick = false){
if(!skipClick && typeof playUiClick === 'function')playUiClick();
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
document.getElementById('close-pkg-modal').onclick =()=>{
if(typeof playUiBack === 'function')playUiBack();
overlay.style.opacity = '0';
setTimeout(()=> overlay.remove(),200);
};
};
window.__psnFileManagerDetailActions={openFileManagerInfoModal,openTextEditor,openHtmlModal,openPkgModal};
})();
