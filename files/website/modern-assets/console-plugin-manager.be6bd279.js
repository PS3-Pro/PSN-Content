(function(){
function renderConsolePluginList(plugins =[],preview = false){
const list = document.getElementById('console-plugin-list');
if(!list)return false;
const normalizedPlugins = Array.isArray(plugins)? plugins:[];
const signatureData = normalizedPlugins.map(plugin =>[Number(plugin && plugin.slot)|| 0,String(plugin && plugin.name || ''),String(plugin && plugin.path || ''),plugin && plugin.active === true ? 1:0]);
const signature = typeof window.getLiveRenderSignature === 'function' ? window.getLiveRenderSignature([preview ? 1:0,signatureData]):JSON.stringify([preview ? 1:0,signatureData]);
const expectedRows = Math.max(1,normalizedPlugins.length);
if(list.dataset.consolePluginListSignature === signature && list.querySelectorAll(':scope > .console-plugin-row').length === expectedRows)return false;
if(!normalizedPlugins.length){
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
let consoleTaskManagerReadBusy = false;
let consoleTaskManagerReadIp = '';
let consoleTaskManagerReadToken = 0;
let consoleTaskManagerLastReadAt = 0;
let consoleTaskManagerLastReadIp = '';
let consoleTaskManagerLastSession = null;
let consolePluginPreferredPage = null;
async function refreshConsoleTaskManagerImpl(force = false){
if(!isConsolePluginManagerViewActive())return false;
if(typeof isUserSessionReadyForConsole === 'function' && !isUserSessionReadyForConsole()){
renderConsolePluginList([],false);
setConsoleTaskPill('Offline',false);
setConsoleTaskStatus('Log in to read PS3™ VSH plugins.','#ffcc00');
return false;
}
const readIp = String(getCurrentPs3Ip()|| '').trim();
const session=typeof capturePsnAccountSession==='function'?capturePsnAccountSession():null;
const sessionCurrent=()=>!session||typeof isPsnAccountSessionCurrent!=='function'||isPsnAccountSessionCurrent(session);
const sameSession=consoleTaskManagerLastSession?.name===session?.name&&consoleTaskManagerLastSession?.generation===session?.generation;
if(!readIp ||(consoleTaskManagerReadBusy && consoleTaskManagerReadIp === readIp))return false;
if(!force && sameSession && consoleTaskManagerLastReadIp === readIp && consoleTaskManagerLastReadAt > 0 &&(Date.now()- consoleTaskManagerLastReadAt)< 30000)return false;
const token = ++consoleTaskManagerReadToken;
const stillCurrent =()=> token === consoleTaskManagerReadToken && String(getCurrentPs3Ip()|| '').trim()=== readIp && sessionCurrent() && isConsolePluginManagerViewActive();
consoleTaskManagerReadBusy = true;
consoleTaskManagerReadIp = readIp;
try{
setConsoleTaskPill('webMAN',true);
setConsoleTaskStatus('Reading VSH plugin table from webMAN...','#ffcc00','fa-circle-notch fa-spin');
const pluginPages =['/home.ps3mapi/sman.ps3','/home.ps3mapi','/sman.ps3?','/ps3mapi.ps3'];
if(consolePluginPreferredPage?.ip === readIp && pluginPages.includes(consolePluginPreferredPage.page)){
pluginPages.splice(pluginPages.indexOf(consolePluginPreferredPage.page),1);
pluginPages.unshift(consolePluginPreferredPage.page);
}
let plugins =[];
let lastHtml = '';
let workingPage = '';
for(const page of pluginPages){
if(!stillCurrent())return false;
try{
lastHtml = await fetchConsoleReadableText(page,12000,readIp);
if(!stillCurrent())return false;
plugins = parseConsolePluginListFromWebmanHtml(lastHtml);
if(plugins.length){workingPage = page;break;}
}catch(pageErr){
console.warn(`[Console Plugins Manager] Plugin page failed: ${page}`,pageErr);
}
}
if(!stillCurrent())return false;
if(!plugins.length)throw new Error(`No VSH plugin rows found in webMAN table. HTML length: ${lastHtml.length}`);
consolePluginPreferredPage ={ip:readIp,page:workingPage};
renderConsolePluginList(plugins,false);
if(typeof syncFpsCounterFromPluginList === 'function')syncFpsCounterFromPluginList(plugins,(typeof fpsCounterDetectionChecked !== 'undefined' && fpsCounterDetectionChecked)? fpsCounterPluginDetected:null);
consoleTaskManagerLastReadAt = Date.now();
consoleTaskManagerLastReadIp = readIp;
consoleTaskManagerLastSession = session;
setConsoleTaskStatus('VSH plugin list updated from webMAN.','#4caf50','fa-circle-check');
}catch(err){
if(!stillCurrent())return false;
console.warn('[Console Plugins Manager] webMAN table read failed, trying PS3MAPI commands:',err);
try{
setConsoleTaskPill('PS3MAPI',true);
const plugins =[];
for(const slot of CONSOLE_VSH_PLUGIN_SLOTS){
if(!stillCurrent())return false;
try{
const raw = await fetchConsoleReadableText(buildPs3MapiCommand(`MODULE GETVSHPLUGINFO ${slot}`),7000,readIp);
if(!stillCurrent())return false;
plugins.push(parseConsolePluginInfo(raw,slot));
}catch(_){
plugins.push({slot,name:`Empty slot ${slot}`,path:'Could not read this slot',active:false});
}
}
if(!stillCurrent())return false;
renderConsolePluginList(plugins,false);
if(typeof syncFpsCounterFromPluginList === 'function')syncFpsCounterFromPluginList(plugins,(typeof fpsCounterDetectionChecked !== 'undefined' && fpsCounterDetectionChecked)? fpsCounterPluginDetected:null);
consoleTaskManagerLastReadAt = Date.now();
consoleTaskManagerLastReadIp = readIp;
consoleTaskManagerLastSession = session;
setConsoleTaskStatus('VSH plugin list updated.','#4caf50','fa-circle-check');
}catch(fallbackErr){
if(!stillCurrent())return false;
console.warn('[Console Plugins Manager] Could not read plugins:',fallbackErr);
renderConsolePluginList([],false);
setConsoleTaskStatus('Could not read plugins. Check webMAN MOD / PS3MAPI.','#ff7777','fa-triangle-exclamation');
}
}finally{
if(token === consoleTaskManagerReadToken){
consoleTaskManagerReadBusy = false;
consoleTaskManagerReadIp = '';
}
}
return true;
};
async function unloadConsolePluginSlotImpl(slot){
if(!isConsolePluginManagerViewActive())return;
const session=typeof capturePsnAccountSession==='function'?capturePsnAccountSession():null;
if(!consoleTaskManagerLastReadAt||consoleTaskManagerLastReadIp!==String(getCurrentPs3Ip()||'').trim()||consoleTaskManagerLastSession?.name!==session?.name||consoleTaskManagerLastSession?.generation!==session?.generation){
refreshConsoleTaskManagerImpl(true);return;
}
if(!confirm(`Unload VSH plugin slot ${slot}?`))return;
const stillSameConsole=captureConsolePluginActionGuard();
try{
setConsoleTaskStatus(`Unloading slot ${slot}...`,'#ffcc00','fa-circle-notch fa-spin');
await sendConsoleDashboardCommand(`/vshplugin.ps3mapi?unload_slot=${Number(slot)}`,12000);
if(!stillSameConsole())return;
invalidateConsolePluginList();
await sendConsoleDashboardCommand(`/popup.ps3?Plugin%20slot%20${Number(slot)}%20unloaded&icon=0&snd=8`,5000);
if(!stillSameConsole())return;
setConsoleTaskStatus(`Slot ${slot} unload command sent.`,'#4caf50','fa-circle-check');
setTimeout(()=>{if(stillSameConsole()&&isConsolePluginManagerViewActive())refreshConsoleTaskManagerImpl(true);},900);
}catch(err){
if(!stillSameConsole())return;
console.warn('[Console Plugins Manager] Unload failed:',err);
setConsoleTaskStatus('Unload failed.','#ff7777','fa-triangle-exclamation');
if(typeof playUiError === 'function')playUiError();
}
};
async function loadConsolePluginFromManagerImpl(slot,path){
if(!isConsolePluginManagerViewActive())return;
const stillSameConsole=captureConsolePluginActionGuard();
if(!path || !path.startsWith('/')){
setConsoleTaskStatus('Enter a valid /dev_hdd0/... .sprx path.','#ff7777','fa-triangle-exclamation');
if(typeof playUiError === 'function')playUiError();
return;
}
try{
setConsoleTaskStatus(`Loading plugin into slot ${slot}...`,'#ffcc00','fa-circle-notch fa-spin');
await sendConsoleDashboardCommand(`/vshplugin.ps3mapi?prx=${encodeURIComponent(path)}&load_slot=${slot}`,12000);
if(!stillSameConsole())return;
invalidateConsolePluginList();
await sendConsoleDashboardCommand(`/popup.ps3?Plugin%20loaded%20slot%20${slot}&icon=0&snd=8`,5000);
if(!stillSameConsole())return;
setConsoleTaskStatus(`Load command sent to slot ${slot}.`,'#4caf50','fa-circle-check');
setTimeout(()=>{if(stillSameConsole()&&isConsolePluginManagerViewActive())refreshConsoleTaskManagerImpl(true);},900);
}catch(err){
if(!stillSameConsole())return;
console.warn('[Console Plugins Manager] Load failed:',err);
setConsoleTaskStatus('Load failed.','#ff7777','fa-triangle-exclamation');
if(typeof playUiError === 'function')playUiError();
}
};
function invalidateConsolePluginList(){consoleTaskManagerLastReadAt=0;consoleTaskManagerReadToken++;consoleTaskManagerReadBusy=false;consoleTaskManagerReadIp='';}
function acceptConsolePluginSnapshot(ip,session,managerState){
if(!isConsolePluginManagerViewActive()||String(getCurrentPs3Ip()||'').trim()!==ip||!managerState?.complete||!Array.isArray(managerState.plugins)||managerState.plugins.length!==CONSOLE_VSH_PLUGIN_SLOTS.length)return false;
if(session&&typeof isPsnAccountSessionCurrent==='function'&&!isPsnAccountSessionCurrent(session))return false;
invalidateConsolePluginList();
if(managerState.page)consolePluginPreferredPage={ip,page:managerState.page};
renderConsolePluginList(managerState.plugins,false);
consoleTaskManagerLastReadAt=Date.now();
consoleTaskManagerLastReadIp=ip;
consoleTaskManagerLastSession=session;
setConsoleTaskPill(managerState.page?'webMAN':'PS3MAPI',true);
setConsoleTaskStatus(managerState.page?'VSH plugin list updated from webMAN.':'VSH plugin list updated.','#4caf50','fa-circle-check');
return true;
}
window.__psnConsolePluginManager={refresh:refreshConsoleTaskManagerImpl,unload:unloadConsolePluginSlotImpl,load:loadConsolePluginFromManagerImpl,invalidate:invalidateConsolePluginList,acceptSnapshot:acceptConsolePluginSnapshot};
})();
