window.__psnRenderAdminPanelImpl = function(options ={}){
const content = document.getElementById('admin-dashboard-content');
const lock = document.getElementById('admin-access-lock');
const adminView = document.getElementById('view-admin');
const adminEntryActive = !!(adminView &&(adminView.classList.contains('view-entry-prep')|| adminView.classList.contains('anim-up')));
if(!content)return;
if(!document.body.classList.contains('is-admin')){
window.psnAdminVirtualLists?.stop();
content.style.display = 'none';
if(lock)lock.style.display = 'block';
return;
}
if(content.style.display !== 'flex')content.style.display = 'flex';
if(lock && lock.style.display !== 'none')lock.style.display = 'none';
const forceFull = options && options.forceFull === true;
if(adminEntryActive && !forceFull){
window.__adminDeferredFullRender = true;
adminRenderConnectionPill();
if(typeof adminRenderHealthCard === 'function')adminRenderHealthCard();
return;
}
window.__adminDeferredFullRender = false;
const allKnownUsers = adminGetAllKnownUsers();
const data = adminGetDiagnostics(allKnownUsers);
const onlineUserCount = data.onlineUsers.length;
const messages = window.messageHistory ||[];
const pinnedCount = typeof pinnedMessages !== 'undefined' && Array.isArray(pinnedMessages)? pinnedMessages.length:0;
setTextContentById('admin-stat-online',onlineUserCount);
setTextContentById('admin-stat-users',Math.max(allKnownUsers.length,Number(window.adminRegisteredUsers)|| 0));
setTextContentById('admin-stat-messages',messages.length);
setTextContentById('admin-stat-database',data.loadedItems);
setTextContentById('admin-stat-pins',pinnedCount);
const countryList = document.getElementById('admin-country-list');
if(typeof window.adminRenderCountryStats === 'function' &&(!adminEntryActive || countryList?.closest('.admin-card')?.classList.contains('admin-entry-visible')))window.adminRenderCountryStats();
setTextContentById('admin-kv-user',data.admin);
setTextContentById('admin-kv-server',data.server);
setTextContentById('admin-kv-ps3',data.ps3Ip || 'Not set');
setTextContentById('admin-kv-wishlist',data.wishlist);
setTextContentById('admin-kv-downloads',data.downloads);
setTextContentById('admin-kv-favorites',data.favorites);
setTextContentById('admin-kv-library',data.library);
setTextContentById('admin-kv-trophies',data.trophiesUnlocked);
setTextContentById('admin-last-refresh',formatPsnLocalClock(new Date()));
adminRenderConnectionPill();
const list = document.getElementById('admin-online-list');
if(list &&(!adminEntryActive || list.closest('.admin-card')?.classList.contains('admin-entry-visible'))){
const myName = localStorage.getItem('psn_username')|| '';
const filterInput = document.getElementById('admin-user-search');
const filter =(filterInput ? filterInput.value:'').trim().toLowerCase();
const userFilterMode = adminGetUserFilterMode();
adminSyncUserFilterControls(userFilterMode);
const fastBatchSize = adminGetUsersBatchSize();
const fastRenderLimit = Math.max(1,parseInt(window.adminRenderLimit || fastBatchSize,10)|| fastBatchSize);
const fastFriends = Array.isArray(window.friendsList)? window.friendsList:[];
let fastFriendSignature = '';
for(const friend of fastFriends)fastFriendSignature += `${String(friend &&(friend.name || friend)|| '')}|`;
const adminUsersFastSignature =[
adminKnownUsersRevision,filter,userFilterMode,fastRenderLimit,window.adminUsersLoading ? 1:0,
Number(window.adminUsersResultTotal || 0),Number(window.adminRegisteredUsers || 0),
Array.isArray(window.adminAllUsers)? window.adminAllUsers.length:0,fastFriendSignature,myName,
Math.floor(Date.now()/ 60000)
].join('~');
if(list.__adminUsersFastSignature === adminUsersFastSignature && list.childNodes.length > 0){
}else{
list.__adminUsersFastSignature = adminUsersFastSignature;
const{visibleUsers,filteredUserCount,onlineTotal}= adminSelectVisibleUsers(allKnownUsers,filter,userFilterMode,fastRenderLimit,onlineUserCount);
const countPill = document.getElementById('admin-user-count-pill');
const hasLoadedUserBatch = Array.isArray(window.adminAllUsers)&& window.adminAllUsers.length > 0;
const batchSize = fastBatchSize;
const renderLimit = fastRenderLimit;
const friendNames = new Set();
for(const friend of(Array.isArray(window.friendsList)? window.friendsList:[])){
const name = friend &&(friend.name || friend);
if(name)friendNames.add(String(name));
}
const resultTotal = Math.max(0,Number(window.adminUsersResultTotal)|| 0);
const loadedServerUsers = Array.isArray(window.adminAllUsers)? window.adminAllUsers.length:0;
const remoteHiddenCount = Math.max(0,resultTotal - loadedServerUsers);
const localHiddenCount = Math.max(0,filteredUserCount - visibleUsers.length);
const hiddenCount = Math.max(remoteHiddenCount,localHiddenCount);
const note = document.getElementById('admin-user-load-note');
if(countPill){
const authoritativeTotal =(!filter && userFilterMode === 'all')?(Number(window.adminRegisteredUsers)|| 0):resultTotal;
const denominator = Math.max(authoritativeTotal,resultTotal,visibleUsers.length);
const nextCountText = `Showing ${visibleUsers.length}/${denominator}`;
if(countPill.textContent !== nextCountText)countPill.textContent = nextCountText;
}
if(note){
let nextNoteHtml = '';
if(window.adminUsersLoading)nextNoteHtml = '<i class="fas fa-circle-notch fa-spin"></i> Loading user batch...';
else if(!hasLoadedUserBatch)nextNoteHtml = '<i class="fas fa-layer-group"></i> Users load in batches. The Load field controls how many the server sends per request.';
else if(hiddenCount > 0)nextNoteHtml = `<i class="fas fa-layer-group"></i> Showing ${visibleUsers.length} users now. ${hiddenCount} more available.`;
else nextNoteHtml = '<i class="fas fa-check-circle"></i> User list loaded.';
if(note.innerHTML !== nextNoteHtml)note.innerHTML = nextNoteHtml;
}
const buildAdminUsersEmpty =(title,desc,icon = 'fa-users')=> `
				<div class="admin-users-empty-state">
					<div class="admin-users-empty-icon"><i class="fas ${icon}"></i></div>
					<div class="admin-users-empty-title">${title}</div>
					<p class="admin-users-empty-desc">${desc}</p>
				</div>
			`;
const renderAdminUsersHtml = html =>{
if(list.__adminPlayersHtml === html && list.childNodes.length > 0)return false;
list.__adminPlayersHtml = html;
window.psnAdminVirtualLists?.beforeWrite(list);
if(typeof window.reconcileLiveRenderHtml === 'function'){
window.reconcileLiveRenderHtml(list,html,':scope > .admin-user-row[data-live-render-key]',{preserveScroll:true,markReused:true});
}else{
const previousScrollTop = list.scrollTop;
list.innerHTML = html;
if(previousScrollTop > 0)list.scrollTop = previousScrollTop;
}
return true;
};
const userFilterLabels ={
all:{name:'users',title:'No users found',icon:'fa-users'},
online:{name:'online users',title:'No online users',icon:'fa-signal'},
offline:{name:'offline users',title:'No offline users',icon:'fa-user-clock'},
admin:{name:'administrators',title:'No administrators found',icon:'fa-user-shield'},
mod:{name:'moderators',title:'No moderators found',icon:'fa-user-gear'},
developer:{name:'developers',title:'No developers found',icon:'fa-code'},
supporter:{name:'supporters',title:'No supporters found',icon:'fa-heart'},
banned:{name:'banned users',title:'No banned users',icon:'fa-user-slash'},
user:{name:'regular users',title:'No regular users found',icon:'fa-user'}
};
if(allKnownUsers.length === 0 &&(userFilterMode === 'all' || window.adminUsersLoading)){
renderAdminUsersHtml(buildAdminUsersEmpty('No users loaded yet','Use Refresh Users to request the complete registered list from the server.','fa-users-viewfinder'));
}else if(filteredUserCount === 0){
const emptyMeta = userFilterLabels[userFilterMode]|| userFilterLabels.all;
const searchText = filter ? adminEscapeHtml(filter):'';
const desc = searchText
? `No ${emptyMeta.name} match "${searchText}". Try another search or switch filters.`
:`There are no ${emptyMeta.name} to show right now. Try another filter or refresh users.`;
renderAdminUsersHtml(buildAdminUsersEmpty(emptyMeta.title,desc,emptyMeta.icon));
}else{
const renderAdminUserRow =(u,idx)=>{
const name = String(u.name || 'Unknown');
const safeName = adminEscapeHtml(name);
const encodedName = encodeURIComponent(name);
const avatar = u.avatar ||(typeof AVAILABLE_AVATARS !== 'undefined' ? AVAILABLE_AVATARS[0]:'');
const socketId = u.id || '';
const encodedSocketId = encodeURIComponent(socketId);
const isMe = name === myName;
const isOnline = u.online === true;
const sessionCount = isOnline ? Math.max(1,Number(u.sessionCount)|| 1):0;
const isTargetAdmin = u.isAdmin === true;
const isSupporter = adminUserMatchesFilter(u,'supporter');
const donationDisabled = isSupporter || adminDonationPending.has(name);
const donationTitle = isSupporter ? 'Donation already confirmed':'Confirm donation';
const isProtected = isMe || isTargetAdmin;
const isBanned = typeof window.isPsnUserBanned === 'function' ? window.isPsnUserBanned(name,u):u.isBanned === true;
const level = parseInt(u.level,10)|| 1;
const ps3 = u.ps3Status || null;
const role = adminGetUserRole(name,u);
const isFriend = friendNames.has(name);
const encodedAvatar = encodeURIComponent(avatar);
let avatarBorder = isOnline ? '#4caf50':'#8b96a8';
const activity = getPsnPresenceActivity(u,isMe);
let statusColor = activity.color;
let statusText = activity.text;
const onlineSinceText = isOnline && typeof window.formatOnlineSince === 'function' ? window.formatOnlineSince(u):'';
if(!isOnline && u.lastSeen){
statusText = `Last seen: ${typeof formatLastSeen === 'function' ? formatLastSeen(u.lastSeen):u.lastSeen}`;
}
if(isMe){
avatarBorder = 'var(--ps-blue)';
}else if(isTargetAdmin){
avatarBorder = '#ff4444';
}
if(activity.kind === 'playing')avatarBorder = isMe ? 'var(--ps-blue)':(isTargetAdmin ? '#ff4444':'#FF1493');
else if(activity.kind === 'xmb')avatarBorder = isMe ? 'var(--ps-blue)':'#ffa500';
if(isBanned){
statusColor = '#ff7777';
statusText = isOnline ? 'Banned • Online':'Banned';
}
const rowClass = `${isOnline ? '':' is-offline'}${isMe ? ' is-me':''}${isTargetAdmin ? ' is-admin-user':''}${isBanned ? ' is-banned':''}`;
const youTag = isMe ? '<span style="font-size:10px; opacity: 0.8; font-style: italic; margin-left: 3px;">(You)</span>':'';
const roleTag = typeof window.buildPsnRoleBadge === 'function' ? window.buildPsnRoleBadge(name,u,'name'):(role && role !== 'user' ? `<span class="admin-role-pill role-${adminEscapeAttr(role)}" data-no-translate="true" translate="no"><i class="fas fa-user-tag"></i>${adminEscapeHtml(role)}</span>`:'');
const sessionCountHtml = sessionCount > 1 ? `<span class="admin-session-count" title="Inspect ${sessionCount} active sessions" onclick="event.stopPropagation(); adminOpenSessionInspector(decodeURIComponent('${encodeURIComponent(name)}'))"><i class="fas fa-layer-group"></i>${sessionCount} sessions</span>`:'';
const banActionButton = isBanned
? `<button class="btn-mini-round admin-unban-action" title="Unban user" ${isMe ? 'disabled':''} onclick="event.stopPropagation(); adminUnbanUser('${encodedName}', '${encodedSocketId}')"><i class="fas fa-unlock"></i></button>`
:`<button class="btn-mini-round admin-ban-action" title="Ban user" ${isProtected ? 'disabled':''} onclick="event.stopPropagation(); adminBanUser('${encodedName}', '${encodedSocketId}')"><i class="fas fa-ban"></i></button>`;
const adminUserLiveSignature = typeof window.getLiveRenderSignature === 'function'
? window.getLiveRenderSignature([name,avatar,socketId,isMe ? 1:0,isOnline ? 1:0,sessionCount,isTargetAdmin ? 1:0,isBanned ? 1:0,level,role,roleTag,isSupporter ? 1:0,donationDisabled ? 1:0,isFriend ? 1:0,statusText,onlineSinceText,avatarBorder,ps3 ? String(ps3.status || ''):'',ps3 ? String(ps3.title || ''):''])
:'';
return `
						<div class="admin-user-row online-user-item${rowClass}" data-live-render-key="admin:${encodedName}" data-live-render-signature="${adminUserLiveSignature}" style="--tile-idx:${idx % 50};">
							<div class="admin-user-main" onclick="adminOpenUserProfile('${encodedName}')">
								<div class="admin-user-avatar-wrap">
									<img src="${adminEscapeHtml(avatar)}" class="online-user-avatar" data-user="${safeName}" alt="" loading="lazy" decoding="async" style="border-color: ${avatarBorder}; border-width: 2px; border-style: solid;">
									<span class="psn-avatar-presence-dot${isOnline ? ' online':''}" data-user="${safeName}" aria-hidden="true"></span>
									<div class="admin-user-level-badge"><i class="fas fa-star"></i><span>${level}</span></div>
								</div>
								<div class="admin-user-info online-user-info">
									<div class="admin-user-name online-user-name" style="${isMe ? 'color: var(--ps-blue); font-weight: 900;':(isTargetAdmin ? 'color: #ff4444; font-weight: bold;':(isOnline ? 'color:#fff;':'color:#fff; opacity:0.72;'))}"><span>${safeName}</span>${youTag}${roleTag}</div>
									<span class="admin-user-status-line online-user-status" style="color: ${statusColor};">
										${isBanned ? '<i class="fas fa-ban" style="font-size:7px;color:#ff4444;margin-right:5px;vertical-align:middle;"></i>':''}<span class="psn-presence-status-text" title="${adminEscapeHtml(statusText)}">${adminEscapeHtml(statusText)}</span>${sessionCountHtml}
									</span>
									${onlineSinceText ? `<span class="online-user-since" style="display:block;color:var(--text-muted);font-size:10px;margin-top:2px;">${adminEscapeHtml(onlineSinceText)}</span>`:''}
								</div>
							</div>
							<div class="admin-user-actions">
								<button class="btn-mini-round" title="Open profile" onclick="event.stopPropagation(); adminOpenUserProfile('${encodedName}')"><i class="fas fa-id-card"></i></button>
								<button class="btn-mini-round admin-private-message-action" title="Private message" ${isMe ? 'disabled':''} onclick="event.stopPropagation(); adminPrivateMessageUser('${encodedName}')"><i class="fas fa-comment-dots"></i></button>
								<button class="btn-mini-round ${isFriend ? 'btn-friend-remove':'btn-friend-add'}" title="${isFriend ? 'Remove friend':'Add friend'}" ${isMe ? 'disabled':''} onclick="event.stopPropagation(); adminToggleFriend('${encodedName}', '${encodedAvatar}')"><i class="fas ${isFriend ? 'fa-user-minus':'fa-user-plus'}"></i></button>
								<button class="btn-mini-round admin-reset-action" title="Reset password" ${isMe ? 'disabled':''} onclick="event.stopPropagation(); adminResetUserPassword('${encodedName}')"><i class="fas fa-key"></i></button>
								<button class="btn-mini-round admin-role-action" title="Change role" ${isMe ? 'disabled':''} onclick="event.stopPropagation(); adminSetUserRole('${encodedName}')"><i class="fas fa-user-tag"></i></button>
								<button class="btn-mini-round admin-donation-action" title="${donationTitle}" aria-label="${donationTitle}" ${donationDisabled ? 'disabled':''} onclick="event.stopPropagation(); adminConfirmDonation('${encodedName}', this)"><i class="fas fa-hand-holding-heart"></i></button>
								${(isOnline && !isMe && socketId)? `<button class="btn-mini-round btn-kick-action" title="Kick from session" onclick="event.stopPropagation(); adminKickUser('${encodedSocketId}', '${encodedName}')"><i class="fas fa-user-slash"></i></button>`:''}
								${banActionButton}
								<button class="btn-mini-round admin-delete-action" title="Delete account permanently" ${isProtected ? 'disabled':''} onclick="event.stopPropagation(); adminDeleteAccount('${encodedName}', '${encodedSocketId}')"><i class="fas fa-trash-alt"></i></button>
							</div>
						</div>`;
};
const offlineTotal = filteredUserCount - onlineTotal;
const onlineSection =[];
const offlineSection =[];
for(const u of visibleUsers)(u && u.online === true ? onlineSection:offlineSection).push(u);
const parts =[];
if(onlineSection.length > 0){
parts.push(`<div class="admin-user-divider online">PLAYERS ONLINE (${onlineTotal})</div>`);
for(let i = 0;i < onlineSection.length;i++)parts.push(renderAdminUserRow(onlineSection[i],i));
}
if(offlineSection.length > 0){
parts.push(`<div class="admin-user-divider offline">PLAYERS OFFLINE / REGISTERED (${offlineTotal})</div>`);
for(let i = 0;i < offlineSection.length;i++)parts.push(renderAdminUserRow(offlineSection[i],i + onlineSection.length + 100));
}
if(hiddenCount > 0){
const nextBatch = Math.min(batchSize,hiddenCount);
parts.push(`<button class="admin-load-more" onclick="adminShowMoreUsers()" onmouseenter="if(typeof playUiHover === 'function') playUiHover()"><i class="fas fa-chevron-down"></i> Show ${nextBatch} more users (${hiddenCount} hidden)</button>`);
}
renderAdminUsersHtml(parts.join(''));
}
}
}
const activity = document.getElementById('admin-recent-activity');
if(activity &&(!adminEntryActive || activity.closest('.admin-card')?.classList.contains('admin-entry-visible'))){
const start = Math.max(0,messages.length - 30);
let activitySignature = `${messages.length}|`;
for(let i = messages.length - 1;i >= start;i--){
const m = messages[i]||{};
activitySignature += `${String(m.time || '')}~${String(m.user || '')}~${String(m.type || '')}~${String(m.text || '').slice(0,180)}|`;
}
if(activity.__adminActivitySignature !== activitySignature){
activity.__adminActivitySignature = activitySignature;
const rows=[];
for(let i=messages.length-1;i>=start;i--)rows.push(messages[i]||{});
if(!rows.length)setAdminHtmlIfChanged(activity,'<div class="admin-empty">No cached chat activity yet.</div>');
else adminSetLazyLogRows(activity,rows,m=>{
const time = adminFormatLogTimestamp(m.time);
const text = String(m.text ||(m.type === 'image' ? '[Image]':'')).replace(/<[^>]+>/g,'').slice(0,180);
const userName = String(m.user || 'Unknown');
const msgId = m.time ? String(new Date(m.time).getTime()):'';
const userHtml = userName && userName !== 'Unknown'
? `<b class="admin-log-user-link" onclick="event.stopPropagation(); adminOpenUserProfile('${encodeURIComponent(userName)}')">${adminEscapeHtml(userName)}</b>`
:`<b>${adminEscapeHtml(userName)}</b>`;
const jumpable = msgId && msgId !== 'NaN';
return `<div class="admin-log-item${jumpable ? ' admin-log-jumpable':''}"${jumpable ? ` onclick="adminJumpToReportedMessage('${adminEscapeAttr(msgId)}', 'Recent Activity')"`:''}><div class="admin-log-head"><div class="admin-log-main">${userHtml}</div><span class="admin-log-time">${adminEscapeHtml(time)}</span></div><div class="admin-log-message">${adminEscapeHtml(text)}</div></div>`;
});
}
}
if(typeof adminRenderControlPanels === 'function')adminRenderControlPanels(adminEntryActive);
};
function adminRenderControlPanels(visibleOnly = false){
const cardCanRender = el => !visibleOnly || !!el?.closest('.admin-card')?.classList.contains('admin-entry-visible');
const maintInput = document.getElementById('admin-maintenance-message');
if(cardCanRender(maintInput)){
const maintenance = adminGetMaintenanceState();
if(maintInput && document.activeElement !== maintInput){
const nextValue = maintenance.message || maintInput.value;
if(maintInput.value !== nextValue)maintInput.value = nextValue;
}
const schedule = adminNormalizeMaintenanceSchedule(maintenance.schedule ||{});
const scheduleEnabled = document.getElementById('admin-maintenance-schedule-enabled');
if(scheduleEnabled && scheduleEnabled.checked !== !!schedule.enabled)scheduleEnabled.checked = !!schedule.enabled;
const scheduleStart = document.getElementById('admin-maintenance-start-time');
if(scheduleStart && document.activeElement !== scheduleStart){
const nextValue = schedule.startTime || '02:00';
if(scheduleStart.value !== nextValue)scheduleStart.value = nextValue;
}
const scheduleEnd = document.getElementById('admin-maintenance-end-time');
if(scheduleEnd && document.activeElement !== scheduleEnd){
const nextValue = schedule.endTime || '03:00';
if(scheduleEnd.value !== nextValue)scheduleEnd.value = nextValue;
}
document.querySelectorAll('.admin-maintenance-day').forEach(cb =>{
const nextChecked = schedule.days.includes(parseInt(cb.value,10));
if(cb.checked !== nextChecked)cb.checked = nextChecked;
});
const scheduleStatus = document.getElementById('admin-maintenance-schedule-status');
if(scheduleStatus){
const label = adminMaintenanceScheduleLabel(schedule);
const countdown = maintenance.activeUntil ? adminFormatMaintenanceTimeLeft(maintenance.activeUntil):'';
const suppressedCountdown = maintenance.scheduleSuppressedUntil ? adminFormatMaintenanceTimeLeft(maintenance.scheduleSuppressedUntil):'';
const nextHtml = schedule.enabled
? `<i class="fas fa-calendar-check"></i> ${adminEscapeHtml(label)}${maintenance.scheduledActive && countdown ? ` • Live again in ${adminEscapeHtml(countdown)}`:(suppressedCountdown ? ` • Current window skipped (${adminEscapeHtml(suppressedCountdown)})`:'')}`
:'Schedule is off.';
if(scheduleStatus.innerHTML !== nextHtml)scheduleStatus.innerHTML = nextHtml;
}
const maintPill = document.getElementById('admin-maintenance-pill');
if(maintPill){
const nextClass = maintenance.enabled ? 'admin-pill danger':(schedule.enabled ? 'admin-pill warning':'admin-pill online');
const nextHtml = maintenance.manualEnabled
? '<i class="fas fa-circle"></i> Manual Active'
:(maintenance.scheduledActive ? '<i class="fas fa-calendar-day"></i> Scheduled Active':(schedule.enabled ? '<i class="fas fa-calendar-alt"></i> Scheduled':'<i class="fas fa-circle"></i> Off'));
if(maintPill.className !== nextClass)maintPill.className = nextClass;
if(maintPill.innerHTML !== nextHtml)maintPill.innerHTML = nextHtml;
}
const maintBtn = document.getElementById('admin-maintenance-toggle');
if(maintBtn && !window.__adminMaintenanceCommitInFlight){
if(maintBtn.disabled)maintBtn.disabled = false;
if(maintBtn.style.pointerEvents)maintBtn.style.pointerEvents = '';
if(maintBtn.style.opacity)maintBtn.style.opacity = '';
const nextClass = maintenance.enabled ? 'admin-action-btn danger':'admin-action-btn warning';
const nextHtml = maintenance.enabled ? '<i class="fas fa-power-off"></i> Disable Now':'<i class="fas fa-power-off"></i> Enable Now';
if(maintBtn.className !== nextClass)maintBtn.className = nextClass;
if(maintBtn.innerHTML !== nextHtml)maintBtn.innerHTML = nextHtml;
}
const pinned = adminGetPinnedAnnouncement();
const pinnedStatus = document.getElementById('admin-pinned-status');
if(pinnedStatus){
const nextHtml = pinned?.text ? `<i class="fas fa-thumbtack"></i> ${adminEscapeHtml(pinned.text)}`:'No custom announcement pinned.';
if(pinnedStatus.innerHTML !== nextHtml)pinnedStatus.innerHTML = nextHtml;
}
const pinnedColor = adminNormalizeAnnouncementColor(pinned?.color || '#ffcc00');
const pinnedColorInput = document.getElementById('admin-pinned-announcement-color');
if(pinnedColorInput && document.activeElement !== pinnedColorInput && pinnedColorInput.value !== pinnedColor)pinnedColorInput.value = pinnedColor;
if(typeof window.adminPreviewPinnedAnnouncementColor === 'function')window.adminPreviewPinnedAnnouncementColor(pinnedColor);
}
const lockToggle = document.getElementById('admin-chat-lock-toggle');
if(cardCanRender(lockToggle)){
const controls = window.adminGetChatControls();
const slowInput = document.getElementById('admin-slowmode-seconds');
if(lockToggle && lockToggle.checked !== !!controls.locked)lockToggle.checked = !!controls.locked;
if(slowInput && document.activeElement !== slowInput && String(slowInput.value)!== String(controls.slowSeconds || 0))slowInput.value = controls.slowSeconds || 0;
if(typeof adminUpdateChatControlsPanelStatus === 'function')adminUpdateChatControlsPanelStatus();
}
const healthList = document.getElementById('admin-health-list');
if(cardCanRender(healthList))adminRenderHealthCard();
adminRenderMessageReportCenter(cardCanRender);
adminRenderMetadataSuggestions(cardCanRender);
adminRenderMetadataOverrides(cardCanRender);
adminRenderContentReportPanels(cardCanRender);
const serverLogEl = document.getElementById('admin-server-log');
if(serverLogEl && cardCanRender(serverLogEl)){
const log = adminGetServerLog();
adminSyncServerLogFilter(log);
if(serverLogEl.__adminLogSource !== log || serverLogEl.__adminLogFilter !== adminServerLogFilter || serverLogEl.childNodes.length === 0){
serverLogEl.__adminLogSource = log;
serverLogEl.__adminLogFilter = adminServerLogFilter;
const filtered =[];
const limit = adminGetLogLimit('server');
let foundMatch = false;
for(const item of log){
if(adminServerLogFilter !== 'all' && String(item?.type || 'server').toLowerCase()!== adminServerLogFilter)continue;
foundMatch = true;
if(item)filtered.push(item);
if(limit && filtered.length >= limit)break;
}
if(!foundMatch)setAdminHtmlIfChanged(serverLogEl,`<div class="admin-empty">${log.length ? 'No events of this type.':'No server events yet. Logins and disconnects will appear here.'}</div>`);
else adminSetLazyLogRows(serverLogEl,filtered,item =>{
const time = adminFormatLogTimestamp(item.time);
const userName = String(item.user || 'Server');
const detail = item.detail && typeof item.detail === 'object' ? item.detail:{};
const targetName = String(detail.targetName || detail.targetUser || '');
const msgId = detail.msgId ? String(detail.msgId):'';
const userHtml = userName && userName !== 'Server' && userName !== 'System'
? `<b class="admin-log-user-link" onclick="event.stopPropagation(); adminOpenUserProfile('${encodeURIComponent(userName)}')">${adminEscapeHtml(userName)}</b>`
:`<b>${adminEscapeHtml(userName)}</b>`;
const targetHtml = targetName && targetName !== userName
? `<span class="admin-log-target-sep"><i class="fas fa-chevron-right"></i></span><b class="admin-log-user-link" onclick="event.stopPropagation(); adminOpenUserProfile('${encodeURIComponent(targetName)}')">${adminEscapeHtml(targetName)}</b>`
:'';
return `<div class="admin-log-item${msgId ? ' admin-log-jumpable':''}"${msgId ? ` onclick="adminJumpToReportedMessage('${adminEscapeAttr(msgId)}', 'Server Log')"`:''}><div class="admin-log-head"><div class="admin-log-main"><span class="admin-server-log-type" data-log-type="${adminEscapeAttr(String(item.type || 'server').toLowerCase())}">${adminEscapeHtml(item.type || 'server')}</span>${userHtml}${targetHtml}</div><span class="admin-log-time">${adminEscapeHtml(time)}</span></div><div class="admin-log-message">${adminEscapeHtml(item.message || '')}</div></div>`;
});
}
}
const modLog = document.getElementById('admin-moderation-log');
if(modLog && cardCanRender(modLog)){
const log = adminGetModerationLog();
if(modLog.__adminLogSource === log && modLog.childNodes.length > 0){
}else if(!log.length){
modLog.__adminLogSource = log;
setAdminHtmlIfChanged(modLog,'<div class="admin-empty">No moderation actions logged yet.</div>');
}else{
modLog.__adminLogSource = log;
adminSetLazyLogRows(modLog,adminTrimLog(log,'moderation'),item =>{
const time = adminFormatLogTimestamp(item.time);
const adminName = String(item.admin || 'Admin');
const detail = item.detail && typeof item.detail === 'object' ? item.detail:{};
const targetName = String(detail.targetName || detail.targetUser || '');
const msgId = detail.msgId ? String(detail.msgId):'';
const adminHtml = adminName && adminName !== 'System'
? `<b class="admin-log-user-link" onclick="event.stopPropagation(); adminOpenUserProfile('${encodeURIComponent(adminName)}')">${adminEscapeHtml(adminName)}</b>`
:`<b>${adminEscapeHtml(adminName)}</b>`;
const targetHtml = targetName && targetName !== adminName
? `<span class="admin-log-target-sep"><i class="fas fa-chevron-right"></i></span><b class="admin-log-user-link" onclick="event.stopPropagation(); adminOpenUserProfile('${encodeURIComponent(targetName)}')">${adminEscapeHtml(targetName)}</b>`
:'';
return `<div class="admin-log-item${msgId ? ' admin-log-jumpable':''}"${msgId ? ` onclick="adminJumpToReportedMessage('${adminEscapeAttr(msgId)}', 'Moderation Log')"`:''}><div class="admin-log-head"><div class="admin-log-main"><span class="admin-log-type" data-log-type="${adminEscapeAttr(String(item.type || 'log').toLowerCase())}">${adminEscapeHtml(item.type || 'log')}</span>${adminHtml}${targetHtml}</div><span class="admin-log-time">${adminEscapeHtml(time)}</span></div><div class="admin-log-message">${adminEscapeHtml(item.message || '')}</div></div>`;
});
}
}
if(!visibleOnly){
adminUpdateMaintenanceOverlay();
adminUpdateAnnouncementBanner();
adminUpdateChatControlsBanner();
}
}
