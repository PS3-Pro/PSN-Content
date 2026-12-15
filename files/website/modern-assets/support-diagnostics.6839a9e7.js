/* On-demand, read-only support snapshot. Never send raw state or user identifiers. */
(function(){
'use strict';
const el = id => document.getElementById('psn-support-' + id);
const read = fn => {try{return fn();}catch(_){return undefined;}};
const state = (value,yes,no) => value === true ? yes : value === false ? no : 'Unknown';
const count = value => value && typeof value === 'object' && !Array.isArray(value) ? Object.keys(value).length : 'Unknown';
const number = n => Number.isSafeInteger(n) && n >= 0 ? String(n) : 'Unknown';
const asset = name => {
  for(const script of document.scripts){
    const match = (script.getAttribute('src') || '').match(new RegExp('(?:^|/)'+name+'\\.([a-f0-9]{8})\\.js$'));
    if(match)return match[1];
  }
  return 'Unknown';
};
let reportSession, reportRevision = 0;
function build(){
  const profile = read(()=>window.isProfileLoaded);
  const connected = read(()=>typeof isPs3CurrentlyConnected === 'function' ? isPs3CurrentlyConnected() : undefined);
  const server = read(()=>typeof socketChat !== 'undefined' ? (socketChat === null ? false : socketChat?.connected) : undefined);
  const offline = read(()=>window.__psnOfflineModeActive);
  const queue = read(()=>window.getPs3DownloadQueueHealth?.());
  const sync = profile === true ? read(()=>count(window.readPersistentProfileSyncPending?.()?.sections)) : 'Unknown';
  const notification = profile === true ? read(()=>typeof readPersistentProfileNotificationPending === 'function' ? count(readPersistentProfileNotificationPending()) : 'Unknown') : 'Unknown';
  const plugin = read(()=>typeof isCompanionPluginEnabled === 'function' ? isCompanionPluginEnabled() : undefined);
  const memory = read(()=>window.__collectionMemoryOptimizationEnabled);
  const blur = read(()=>document.querySelector('input[name="psn-blur-mode"]:checked')?.value);
  const lines = [
    'PSN-Content — Support Diagnostics',
    'Frontend: '+read(()=>asset('boot-and-interface'))+' / '+read(()=>asset('catalog-and-home')),
    'Browser network: '+state(read(()=>navigator.onLine),'Online (browser status)','Offline (browser status)'),
    'Server socket: '+state(server,'Connected','Disconnected'),
    'Profile: '+state(profile,'Loaded','Not loaded'),
    'Offline mode: '+state(offline,'Active','Inactive'),
    'PS3: '+state(connected,'Connected (last known)','Not connected (last known)'),
    'Companion plugin preference: '+state(plugin,'Enabled','Disabled'),
    'PS3 Pro plugin detected: '+(connected === true ? state(read(()=>typeof companionPluginPs3ProDetected !== 'undefined' ? companionPluginPs3ProDetected : undefined),'Yes','Not detected') : 'Not checked'),
    'Profile sync sections pending: '+(typeof sync === 'number' ? number(sync) : 'Unknown'),
    'Notification categories pending: '+(typeof notification === 'number' ? number(notification) : 'Unknown'),
    'Download queue (current scope): '+(queue ? 'Queued '+number(queue.queued)+' | Running '+number(queue.running)+' | Review '+number(queue.review)+(queue.paused === true && (queue.queued || queue.running || queue.review) ? ' | Paused' : '') : 'Not initialized / unavailable'),
    'Memory Optimization: '+state(memory,'On','Off'),
    'Blur preference: '+(blur === '1' ? 'On' : blur === 'medium' ? 'Medium' : blur === '0' ? 'Off' : 'Unknown'),
    '',
    'Local snapshot only. No active connection tests, sync, or console commands were sent.'
  ];
  return lines.join('\n');
}
function run(){
  const report = el('report'),panel = el('panel');
  if(!report || !panel)return;
  ++reportRevision;
  reportSession = window.__psnAccountSessionGeneration;
  report.value = build();
  panel.hidden = false;
  el('status').textContent = '';
}
async function copy(){
  const report = el('report'),panel = el('panel'),status = el('status');
  if(!report || !panel || panel.hidden || !report.value)return;
  if(reportSession !== window.__psnAccountSessionGeneration){window.psnClearSupportDiagnostics?.();return;}
  const revision = reportRevision,session = reportSession,value = report.value;
  const current = ()=>revision === reportRevision && session === window.__psnAccountSessionGeneration && !panel.hidden && report.value === value;
  // Preserve user activation and select immediately: some browsers leave the
  // async Clipboard API pending while waiting for permission.
  let copied = false;
  try{report.focus();report.select();copied = document.execCommand('copy') === true;}catch(_){}
  if(copied){if(current())status.textContent = 'Report copied.';return;}
  if(!current())return;
  status.textContent = 'Report selected. Copy it manually if automatic copying is unavailable.';
  try{
    if(navigator.clipboard?.writeText){
      await navigator.clipboard.writeText(value);
      if(current())status.textContent = 'Report copied.';
      return;
    }
  }catch(_){}
  if(current())status.textContent = 'Copy was blocked. Select and copy the report manually.';
}
window.psnSupportDiagnostics = {run,copy,invalidate(){++reportRevision;}};
})();
