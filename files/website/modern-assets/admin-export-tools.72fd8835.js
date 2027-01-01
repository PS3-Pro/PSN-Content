(function(){
function adminRequestUsersExportPage(offset = 0,limit = 1000){
return new Promise((resolve,reject)=>{
if(typeof socketChat === 'undefined' || !socketChat || !socketChat.connected){
reject(new Error('Socket is offline.'));
return;
}
if(window.__adminUsersExportPageWaiter){
reject(new Error('Another user export page is still pending.'));
return;
}
const safeOffset = Math.max(0,Number(offset)|| 0);
const safeLimit = Math.max(1,Math.min(1000,Number(limit)|| 1000));
const timer = setTimeout(()=>{
const waiter = window.__adminUsersExportPageWaiter;
if(waiter && waiter.offset === safeOffset)window.__adminUsersExportPageWaiter = null;
reject(new Error('Timed out while loading all users.'));
},15000);
window.__adminUsersExportPageWaiter ={offset:safeOffset,resolve,reject,timer};
socketChat.emit('search_users',{query:'@all',purpose:'admin',filter:'all',offset:safeOffset,limit:safeLimit});
});
}
async function adminExportUsers(){
if(!adminGuard())return;
if(window.__adminUsersExportInFlight){
adminToast('Export All Users','A full user export is already running.');
return;
}
if(typeof socketChat === 'undefined' || !socketChat || !socketChat.connected){
if(typeof playUiError === 'function')playUiError();
adminToast('Export All Users','Server is offline. Full export requires the registered-user database.');
return;
}
const stillCurrent=captureAdminExportGuard();
window.__adminUsersExportInFlight = true;
adminToast('Export All Users','Loading every registered user from the server...');
try{
const pageSize = 1000;
let offset = 0;
let total = null;
const databaseUsers =[];
while(total === null || offset < total){
if(!stillCurrent())return;
const payload = await adminRequestUsersExportPage(offset,pageSize);
if(!stillCurrent())return;
const results = payload && Array.isArray(payload.results)? payload.results:[];
const pageOffset = Math.max(0,Number(payload && payload.offset)|| 0);
const reportedTotal = Math.max(0,Number(payload && payload.total)|| 0);
if(total === null)total = reportedTotal;
else total = Math.max(total,reportedTotal);
if(pageOffset !== offset)throw new Error('Unexpected user export page.');
databaseUsers.push(...results);
if(!results.length)break;
offset += results.length;
}
if(total !== null && databaseUsers.length < total){
throw new Error(`Incomplete user export (${databaseUsers.length}/${total}).`);
}
const onlineList =(typeof currentOnlineList !== 'undefined' && Array.isArray(currentOnlineList))? currentOnlineList:[];
const users = adminBuildKnownUsers(databaseUsers,onlineList);
adminDownloadJson(`psn-admin-users-${new Date().toISOString().replace(/[:.]/g,'-')}.json`,users);
adminAddLog('export',`Exported all users (${users.length})`);
if(typeof playUiSuccess === 'function')playUiSuccess();
adminToast('Export All Users',`${users.length} registered user${users.length === 1 ? '':'s'} exported.`);
}catch(err){
if(!stillCurrent())return;
console.error('Full users export failed:',err);
if(typeof playUiError === 'function')playUiError();
adminToast('Export All Users',err && err.message ? err.message:'Could not export all registered users.');
}finally{
const waiter = window.__adminUsersExportPageWaiter;
if(waiter && waiter.timer)clearTimeout(waiter.timer);
window.__adminUsersExportPageWaiter = null;
window.__adminUsersExportInFlight = false;
}
};
function adminGetActiveServerBaseUrl(){
try{
if(typeof serverUrls !== 'undefined' && Array.isArray(serverUrls)&& serverUrls.length){
const index = typeof currentServerIndex !== 'undefined' ? Math.max(0,Number(currentServerIndex)|| 0):0;
return String(serverUrls[index]|| serverUrls[0]|| '').replace(/\/+$/,'');
}
}catch(err){}
return '';
}
function adminDownloadPostgresBackup(){
if(!adminGuard())return;
if(window.__adminPostgresBackupRequestInFlight){
adminToast('PostgreSQL Backup','A backup request is already being prepared.');
return;
}
if(typeof socketChat === 'undefined' || !socketChat || !socketChat.connected){
if(typeof playUiError === 'function')playUiError();
adminToast('PostgreSQL Backup','Server is offline. Connect before creating a database backup.');
return;
}
const serverBase = adminGetActiveServerBaseUrl();
if(!serverBase){
if(typeof playUiError === 'function')playUiError();
adminToast('PostgreSQL Backup','Could not resolve the active server address.');
return;
}
const stillCurrent=captureAdminExportGuard();
window.__adminPostgresBackupRequestInFlight = true;
adminToast('PostgreSQL Backup','Preparing a secure one-time download...');
let settled = false;
const timer = setTimeout(()=>{
if(settled)return;
settled = true;
window.__adminPostgresBackupRequestInFlight = false;
if(!stillCurrent())return;
if(typeof playUiError === 'function')playUiError();
adminToast('PostgreSQL Backup','The server took too long to prepare the backup link.');
},15000);
socketChat.emit('admin_create_postgres_backup',{},response =>{
if(settled)return;
settled = true;
clearTimeout(timer);
window.__adminPostgresBackupRequestInFlight = false;
if(!stillCurrent())return;
if(!response || response.success !== true || !response.url){
if(typeof playUiError === 'function')playUiError();
adminToast('PostgreSQL Backup',response && response.message ? response.message:'Could not prepare the PostgreSQL backup.');
return;
}
const path = String(response.url || '').trim();
const downloadUrl = /^https?:\/\//i.test(path)? path:`${serverBase}${path.startsWith('/')? '':'/'}${path}`;
const frame = document.createElement('iframe');
frame.style.display = 'none';
frame.setAttribute('aria-hidden','true');
frame.src = downloadUrl;
document.body.appendChild(frame);
setTimeout(()=>{try{frame.remove();}catch(err){}},2 * 60 * 1000);
adminAddLog('export','Started PostgreSQL backup download');
if(typeof playUiSuccess === 'function')playUiSuccess();
adminToast('PostgreSQL Backup','Plain SQL backup download started. You can open the .sql file directly or import it into another PostgreSQL server.');
});
};
window.__psnAdminExportTools={adminExportUsers,adminDownloadPostgresBackup};
})();
