
(function () {
const HOLDABLE = new Set(['up','down','left','right','l1','l2','r1','r2','l3','r3','triangle','square','circle','cross']);
const PAD_GAME_MODE_STORAGE_KEY = 'psn_virtual_pad_game_mode';
const PHYSICAL_PAD_AXIS_DEADZONE = 0.42;
const PHYSICAL_PAD_HOLD_DELAY = 170;
const PHYSICAL_PAD_BUTTON_MAP = {
0:'cross',1:'circle',2:'square',3:'triangle',
4:'l1',5:'r1',6:'l2',7:'r2',
8:'select',9:'start',10:'l3',11:'r3',
12:'up',13:'down',14:'left',15:'right',16:'psbtn'
};
const PHYSICAL_PAD_BUTTON_ENTRIES = Object.entries(PHYSICAL_PAD_BUTTON_MAP).map(([index,command]) => [Number(index),command]);
let padGameMode = false;
let physicalPadIndex = null;
let physicalPadFrame = 0;
let physicalPadCurrentHoldKey = null;
let physicalPadResumeTimer = 0;
const physicalPadActiveInputs = new Map();
const physicalPadInputOrder = [];
const physicalPadButtonStates = new Map();
const physicalPadAnalogStates = {left:null,right:null};
const physicalPadAnalogNeutralTimers = {left:0,right:0};
const physicalPadHoldTimers = new Map();
let physicalPadEventsBound = false;
let manualCloseUntilPortrait = false;
let manualPadOpen = false;
let padOpenedByButton = false;
let previousOverflow = '';
let padHistoryActive = false;
let virtualPadShutdownPending = null;


function isLandscapeNow() {
return window.innerWidth > window.innerHeight || (window.matchMedia && window.matchMedia('(orientation: landscape)').matches);
}

function isPadUserLoggedIn() {
const username = String(localStorage.getItem('psn_username') || '').trim();

if (!username || username === 'null' || username === 'undefined' || !document.body?.classList.contains('psn-home-interactive')) return false;

const blockingScreens = [
document.getElementById('ps5-boot-container'),
document.getElementById('name-input-overlay'),
document.getElementById('login-input-overlay')
];

const hasBlockingScreen = blockingScreens.some(function (el) {
if (!el) return false;
if (el.id === 'ps5-boot-container') {
// Released boot is explicitly display:none (including its CSS release override).
if (el.style.display === 'none' || el.classList.contains('psn-boot-released')) return false;
} else {
// Auth overlays are hidden by default in CSS. Visible/hiding
// classes may override inline display and animate opacity.
const transitioning = el.classList.contains('is-visible') || el.classList.contains('is-hiding');
if (!transitioning && (el.style.display === 'none' ||
(!el.style.display && !el.style.visibility && !el.style.opacity))) return false;
}
const style = getComputedStyle(el);
return style.display !== 'none' && style.visibility !== 'hidden' && Number(style.opacity || 1) !== 0;
});

return !hasBlockingScreen;
}

function markMobilePadCapability(connectedOverride = null) {
const padSessionActive = document.body.classList.contains('ps3-pad-page-active') || manualPadOpen || padHistoryActive;
const userLogged = padSessionActive || isPadUserLoggedIn();
const consoleConnected = connectedOverride === null ? isPs3LinkedForPad():connectedOverride;

if (!document.body.classList.contains('ps3-pad-mobile-capable')) document.body.classList.add('ps3-pad-mobile-capable');
if (document.body.classList.contains('ps3-pad-user-logged') !== userLogged) document.body.classList.toggle('ps3-pad-user-logged',userLogged);
if (document.body.classList.contains('ps3-pad-console-connected') !== consoleConnected) document.body.classList.toggle('ps3-pad-console-connected',consoleConnected);

if (!consoleConnected && (document.body.classList.contains('ps3-pad-page-active') || manualPadOpen || padHistoryActive)) {
closePadDueToDisconnect();
return;
}

if (!userLogged && document.body.classList.contains('ps3-pad-page-active')) {
manualPadOpen = false;
padOpenedByButton = false;
setPadPageOpen(false);
}
}

function getPadPs3Ip() {
const fieldIp = (document.getElementById('ps3-ip')?.value || '').trim();
if (fieldIp) return fieldIp;

try {
if (typeof loadState === 'function') return String(loadState('ps3_ip') || '').trim();
} catch (err) {}

return String(localStorage.getItem('ps3_ip') || '').trim();
}

function isPs3LinkedForPad() {
try {
if (typeof isPs3CurrentlyConnected === 'function' && isPs3CurrentlyConnected()) return true;
} catch (err) {}

const icon = document.getElementById('global-status-icon');
const hasGreenIcon = !!(icon && icon.classList.contains('status-dot-connected'));

let hasState = false;
try {
hasState = typeof window._lastConnectionState !== 'undefined' && window._lastConnectionState === true;
} catch (err) {}

return hasGreenIcon || hasState;
}

function shouldOpenPadPage(linkedState = null) {
const linked = linkedState === null ? isPs3LinkedForPad():linkedState === true;
return manualPadOpen && linked;
}

function setPadPageOpen(open,linkedState = null) {
const page = document.getElementById('ps3-pad-page');
const linked = open ? (linkedState === null ? isPs3LinkedForPad():linkedState === true):false;

if (open && !linked) {
manualPadOpen = false;
padOpenedByButton = false;
open = false;
}

const nextOpen = !!open;
const wasOpen = document.body.classList.contains('ps3-pad-page-active');
if (nextOpen && !wasOpen) previousOverflow = document.body.style.overflow || '';
if (wasOpen !== nextOpen) document.body.classList.toggle('ps3-pad-page-active',nextOpen);

if (page) {
const nextAriaHidden = nextOpen ? 'false':'true';
if (page.getAttribute('aria-hidden') !== nextAriaHidden) page.setAttribute('aria-hidden',nextAriaHidden);
const nextOpenedByButton = !!(nextOpen && padOpenedByButton);
if (page.classList.contains('opened-by-button') !== nextOpenedByButton) page.classList.toggle('opened-by-button',nextOpenedByButton);
}

if (!nextOpen) {
if (wasOpen) {
releaseKeyboardPadKeys();
stopPhysicalGamepadPolling(false);
disableVirtualPadSession();
updatePhysicalPadStatus(null);
setPhysicalKeyboardPillDetected(false);
closePadControllerInfo();
closePadKeyboardSettings();
setPadKeyboardGuideOpen(false);
if (document.body.style.overflow !== previousOverflow) document.body.style.overflow = previousOverflow;
}
return wasOpen;
}

const ip = getPadPs3Ip();
const status = document.getElementById('ps3-pad-page-status');
if (status) {
const nextStatusText = ip ? `Connected • ${ip}`:'Connected';
if (status.textContent !== nextStatusText) status.textContent = nextStatusText;
}
startPhysicalGamepadPolling();
return !wasOpen;
}

function refreshPadPage() {
const linked = isPs3LinkedForPad();
if (!linked) {
if (document.body.classList.contains('ps3-pad-page-active') || manualPadOpen || padHistoryActive) closePadDueToDisconnect();
return;
}

if (!isLandscapeNow()) {
manualCloseUntilPortrait = false;

if (!padOpenedByButton) {
manualPadOpen = false;
}
}

setPadPageOpen(shouldOpenPadPage(linked),linked);
}

function isVirtualPadPageActive() {
return !!(document.body && document.body.classList.contains('ps3-pad-page-active'));
}

function sendPadPath(path,options = null) {
const opts = options && typeof options === 'object' ? options:{};
if (!opts.allowInactive && !isVirtualPadPageActive()) return false;

const ip = getPadPs3Ip();
if (!ip) return false;

const cleanIp = ip.replace(/^https?:\/\//i,'').replace(/\/$/,'');
try {
const request = fetch(`http://${cleanIp}${path}`,{
mode:'no-cors',
cache:'no-store',
keepalive:opts.keepalive === true
}).then(function () {
return true;
}).catch(function () {
return false;
});
return opts.waitForCompletion === true ? request:true;
} catch (err) {
return false;
}
}

function disableVirtualPadSession(options = null) {
const opts = options && typeof options === 'object' ? options:{};
const request = sendPadPath('/pad.ps3?off',{
allowInactive:true,
keepalive:opts.keepalive !== false,
waitForCompletion:true
});

virtualPadShutdownPending = request && typeof request.then === 'function'
? request
:Promise.resolve(request === true);
return virtualPadShutdownPending;
}

async function waitForVirtualPadShutdown() {
const pending = virtualPadShutdownPending;
if (!pending) return;

try {
await pending;
} catch (err) {}

if (virtualPadShutdownPending === pending) virtualPadShutdownPending = null;
}

function sendTap(command) {
sendPadPath(`/pad.ps3?${encodeURIComponent(command)}`);
}

function sendHold(command) {
sendPadPath(`/pad.ps3?${encodeURIComponent(command)}_hold`);
}

function sendAnalogHold(stick,direction) {
const prefix = stick === 'right' ? 'AnalogR':'AnalogL';
sendPadPath(`/pad.ps3?${prefix}_${encodeURIComponent(direction)}_hold`);
}

function sendAnalogTap(stick,direction) {
const prefix = stick === 'right' ? 'AnalogR':'AnalogL';
sendPadPath(`/pad.ps3?${prefix}_${encodeURIComponent(direction)}`);
}

function releaseHold() {
sendPadPath('/pad.ps3?release');
}

function getBrowserGamepads() {
try {
return typeof navigator.getGamepads === 'function' ? (navigator.getGamepads() || []):[];
} catch (err) {
return [];
}
}

function getPhysicalGamepad() {
const pads = getBrowserGamepads();

if (physicalPadIndex !== null) {
const selected = pads[physicalPadIndex];
if (selected && selected.connected !== false) return selected;
physicalPadIndex = null;
}

let next = null;
for (let i = 0;i < pads.length;i++) {
const pad = pads[i];
if (!pad || pad.connected === false) continue;
if (pad.mapping === 'standard') {next = pad;break;}
if (!next) next = pad;
}

if (next) physicalPadIndex = next.index;
return next;
}

let physicalPadStatusNode = null,physicalPadStatusLabel = null;
let physicalPadStatusRawName = null,physicalPadStatusName = '';
function updatePhysicalPadStatus(gamepad) {
if (!physicalPadStatusNode?.isConnected) {
physicalPadStatusNode = document.getElementById('ps3-pad-physical-status');
physicalPadStatusLabel = null;
}
const status = physicalPadStatusNode;
if (!status) return;

const connected = !!gamepad;
if (status.classList.contains('is-connected') !== connected) status.classList.toggle('is-connected',connected);
const hidden = connected ? 'false':'true';
if (status.getAttribute('aria-hidden') !== hidden) status.setAttribute('aria-hidden',hidden);

if (!connected) {
if (status.title) status.title = '';
return;
}

const rawName = gamepad.id || 'Physical controller';
if (physicalPadStatusRawName !== rawName) {
physicalPadStatusRawName = rawName;
physicalPadStatusName = String(rawName).replace(/\s+/g,' ').trim();
}
if (status.title !== physicalPadStatusName) status.title = physicalPadStatusName;
if (!physicalPadStatusLabel?.isConnected) physicalPadStatusLabel = status.querySelector('span');
const label = physicalPadStatusLabel;
const labelText = `PAD ${Number(gamepad.index) + 1}`;
if (label && label.textContent !== labelText) label.textContent = labelText;
}

function setPhysicalPadButtonVisual(command,active) {
const button = getKeyboardPadButton(command);
if (button) button.classList.toggle('ps3-pad-keyboard-active',!!active);
}

function physicalEntryUsesHold(entry) {
return !!entry && (entry.type === 'analog' || HOLDABLE.has(entry.command));
}

function clearPhysicalPadHoldTimer(key) {
const timer = physicalPadHoldTimers.get(key);
if (timer) clearTimeout(timer);
physicalPadHoldTimers.delete(key);
}

function sendPhysicalPadPulse(entry) {
if (!entry) return;
if (entry.type === 'analog') {
sendAnalogTap(entry.stick,entry.direction);
return;
}
sendTap(entry.command);
}

function promotePhysicalPadHold(key,entry) {
clearPhysicalPadHoldTimer(key);

const current = physicalPadActiveInputs.get(key);
if (!current || current !== entry || padGameMode) return;

if (entry.type === 'analog') {
sendAnalogHold(entry.stick,entry.direction);
} else {
sendHold(entry.command);
}
physicalPadCurrentHoldKey = key;
}

function schedulePhysicalPadHold(key,entry) {
clearPhysicalPadHoldTimer(key);
physicalPadHoldTimers.set(key,setTimeout(function () {
physicalPadHoldTimers.delete(key);
promotePhysicalPadHold(key,entry);
},PHYSICAL_PAD_HOLD_DELAY));
}

function dispatchPhysicalPadEntry(key,entry) {
if (!entry) return;

if (padGameMode) {
if (entry.type === 'analog') sendAnalogHold(entry.stick,entry.direction);
else if (HOLDABLE.has(entry.command)) sendHold(entry.command);
else sendTap(entry.command);

if (physicalEntryUsesHold(entry)) physicalPadCurrentHoldKey = key;
return;
}

if (physicalEntryUsesHold(entry)) {
sendPhysicalPadPulse(entry);
schedulePhysicalPadHold(key,entry);
return;
}

sendTap(entry.command);

if (physicalPadResumeTimer) clearTimeout(physicalPadResumeTimer);
physicalPadResumeTimer = setTimeout(function () {
physicalPadResumeTimer = 0;
if (!padGameMode && document.body.classList.contains('ps3-pad-page-active')) {
restartLastPhysicalPadHold();
}
},90);
}

function restartLastPhysicalPadHold() {
if (padGameMode || physicalPadCurrentHoldKey) return;

for (let i = physicalPadInputOrder.length - 1;i >= 0;i--) {
const key = physicalPadInputOrder[i];
const entry = physicalPadActiveInputs.get(key);
if (!entry || !physicalEntryUsesHold(entry)) continue;

clearPhysicalPadHoldTimer(key);
if (entry.type === 'analog') sendAnalogHold(entry.stick,entry.direction);
else sendHold(entry.command);
physicalPadCurrentHoldKey = key;
return;
}
}

function pressPhysicalPadInput(key,entry) {
if (!key || !entry || physicalPadActiveInputs.has(key)) return;

physicalPadActiveInputs.set(key,entry);
const oldIndex = physicalPadInputOrder.indexOf(key);
if (oldIndex !== -1) physicalPadInputOrder.splice(oldIndex,1);
physicalPadInputOrder.push(key);

if (entry.type === 'button') setPhysicalPadButtonVisual(entry.command,true);
dispatchPhysicalPadEntry(key,entry);
}

function replacePhysicalPadInput(key,entry) {
if (!key || !entry) return;

clearPhysicalPadHoldTimer(key);
physicalPadActiveInputs.set(key,entry);

if (padGameMode || physicalPadCurrentHoldKey === key) {
if (entry.type === 'analog') sendAnalogHold(entry.stick,entry.direction);
else sendHold(entry.command);
physicalPadCurrentHoldKey = key;
return;
}

dispatchPhysicalPadEntry(key,entry);
}

function releasePhysicalPadInput(key) {
const entry = physicalPadActiveInputs.get(key);
if (!entry) return;

clearPhysicalPadHoldTimer(key);
physicalPadActiveInputs.delete(key);
const orderIndex = physicalPadInputOrder.indexOf(key);
if (orderIndex !== -1) physicalPadInputOrder.splice(orderIndex,1);

if (entry.type === 'button') setPhysicalPadButtonVisual(entry.command,false);

if (padGameMode) return;

if (physicalPadCurrentHoldKey === key && physicalEntryUsesHold(entry)) {
releaseHold();
physicalPadCurrentHoldKey = null;
restartLastPhysicalPadHold();
}
}

function resetPhysicalGamepadInputState(sendRelease = false) {
if (physicalPadResumeTimer) {
clearTimeout(physicalPadResumeTimer);
physicalPadResumeTimer = 0;
}

physicalPadHoldTimers.forEach(function (timer) {
clearTimeout(timer);
});
physicalPadHoldTimers.clear();

physicalPadActiveInputs.forEach(function (entry) {
if (entry && entry.type === 'button') setPhysicalPadButtonVisual(entry.command,false);
});

physicalPadActiveInputs.clear();
physicalPadInputOrder.length = 0;
physicalPadButtonStates.clear();
['left','right'].forEach(function (stick) {
if (physicalPadAnalogNeutralTimers[stick]) {
clearTimeout(physicalPadAnalogNeutralTimers[stick]);
physicalPadAnalogNeutralTimers[stick] = 0;
}
physicalPadAnalogStates[stick] = null;
});
physicalPadCurrentHoldKey = null;
resetPhysicalPadAnalogVisuals();

if (sendRelease) releaseHold();
}

function getPhysicalPadDirection(x,y) {
const horizontal = Math.abs(x) >= PHYSICAL_PAD_AXIS_DEADZONE ? (x > 0 ? 'right':'left'):'';
const vertical = Math.abs(y) >= PHYSICAL_PAD_AXIS_DEADZONE ? (y > 0 ? 'down':'up'):'';

if (horizontal && vertical) return `${vertical}_${horizontal}`;
return horizontal || vertical || null;
}

const physicalPadAnalogNodes = {left:null,right:null};
function getPhysicalPadAnalogNodes(stick) {
const cached = physicalPadAnalogNodes[stick];
if (cached?.analog.isConnected && cached.knob.isConnected) return cached;
const analog = document.getElementById(stick === 'right' ? 'ps3-pad-right-analog':'ps3-pad-left-analog');
const knob = analog?.querySelector('.ps3-pad-knob');
return (physicalPadAnalogNodes[stick] = analog && knob ? {analog,knob,applied:'',serialized:''}:null);
}

function updatePhysicalPadAnalogVisual(stick,x,y) {
const nodes = getPhysicalPadAnalogNodes(stick);
if (!nodes) return;
const {analog,knob} = nodes;

let axisX = Math.max(-1,Math.min(1,Number(x) || 0));
let axisY = Math.max(-1,Math.min(1,Number(y) || 0));
const magnitude = Math.hypot(axisX,axisY);

if (magnitude < 0.08) {
axisX = 0;
axisY = 0;
} else if (magnitude > 1) {
axisX /= magnitude;
axisY /= magnitude;
}

const max = (axisX || axisY) ? Math.max(0,(analog.clientWidth / 2) - (knob.clientWidth / 2) - 8):0;
const dx = axisX * max;
const dy = axisY * max;
const transform = `translate(calc(-50% + ${dx}px), calc(-50% + ${dy}px))`;
if (nodes.applied !== transform || nodes.serialized !== knob.style.transform) {
knob.style.transform = transform;
nodes.applied = transform;
nodes.serialized = knob.style.transform;
}
}

function resetPhysicalPadAnalogVisuals() {
['left','right'].forEach(function (stick) {
const nodes = getPhysicalPadAnalogNodes(stick);
if (nodes) {
nodes.knob.style.transform = 'translate(-50%, -50%)';
nodes.applied = '';
nodes.serialized = '';
}
});
}

function syncPhysicalPadAnalog(stick,direction) {
const key = `analog:${stick}`;
const previous = physicalPadAnalogStates[stick];
const pendingNeutral = physicalPadAnalogNeutralTimers[stick];

if (direction) {
if (pendingNeutral) {
clearTimeout(pendingNeutral);
physicalPadAnalogNeutralTimers[stick] = 0;
}

if (previous === direction) return;
physicalPadAnalogStates[stick] = direction;

if (previous && physicalPadActiveInputs.has(key)) {
replacePhysicalPadInput(key,{
type:'analog',
stick:stick,
direction:direction
});
return;
}

pressPhysicalPadInput(key,{
type:'analog',
stick:stick,
direction:direction
});
return;
}

if (!previous || pendingNeutral) return;

physicalPadAnalogNeutralTimers[stick] = setTimeout(function () {
physicalPadAnalogNeutralTimers[stick] = 0;
if (physicalPadAnalogStates[stick] !== previous) return;

physicalPadAnalogStates[stick] = null;
releasePhysicalPadInput(key);
},65);
}

function updatePhysicalGamepad(gamepad) {
if (!gamepad) return;

const buttons = gamepad.buttons;
PHYSICAL_PAD_BUTTON_ENTRIES.forEach(function ([index,command]) {
const button = buttons && buttons[index];
const pressed = !!(button && (button.pressed || Number(button.value || 0) > 0.35));
const previous = physicalPadButtonStates.get(index) === true;
if (pressed === previous) return;

physicalPadButtonStates.set(index,pressed);
const key = `button:${index}`;

if (pressed) {
pressPhysicalPadInput(key,{type:'button',command:command});
} else {
releasePhysicalPadInput(key);
}
});

const axes = Array.isArray(gamepad.axes) ? gamepad.axes:[];
const leftX = Number(axes[0] || 0);
const leftY = Number(axes[1] || 0);
const rightX = Number(axes[2] || 0);
const rightY = Number(axes[3] || 0);

updatePhysicalPadAnalogVisual('left',leftX,leftY);
updatePhysicalPadAnalogVisual('right',rightX,rightY);
syncPhysicalPadAnalog('left',getPhysicalPadDirection(leftX,leftY));
syncPhysicalPadAnalog('right',getPhysicalPadDirection(rightX,rightY));
}

function physicalGamepadLoop() {
physicalPadFrame = 0;

if (document.hidden || !document.body.classList.contains('ps3-pad-page-active') || !isPs3LinkedForPad()) {
return;
}

const gamepad = getPhysicalGamepad();
updatePhysicalPadStatus(gamepad);

if (!gamepad) return;

updatePhysicalGamepad(gamepad);
physicalPadFrame = requestAnimationFrame(physicalGamepadLoop);
}

function startPhysicalGamepadPolling() {
if (physicalPadFrame || document.hidden || !document.body.classList.contains('ps3-pad-page-active')) return;

const gamepad = getPhysicalGamepad();
updatePhysicalPadStatus(gamepad);

if (!gamepad) return;

physicalPadFrame = requestAnimationFrame(physicalGamepadLoop);
}

function stopPhysicalGamepadPolling(sendRelease = false) {
if (physicalPadFrame) cancelAnimationFrame(physicalPadFrame);
physicalPadFrame = 0;
resetPhysicalGamepadInputState(sendRelease);
}

function bindPhysicalGamepadEvents() {
if (physicalPadEventsBound || !('getGamepads' in navigator)) return;
physicalPadEventsBound = true;

window.addEventListener('gamepadconnected',function (event) {
const gamepad = event.gamepad || null;
if (!gamepad) return;
if (physicalPadIndex === null) physicalPadIndex = gamepad.index;
updatePhysicalPadStatus(getPhysicalGamepad());
startPhysicalGamepadPolling();
});

window.addEventListener('gamepaddisconnected',function (event) {
if (event.gamepad && physicalPadIndex === event.gamepad.index) {
physicalPadIndex = null;
stopPhysicalGamepadPolling(true);
updatePhysicalPadStatus(getPhysicalGamepad());
startPhysicalGamepadPolling();
}
});

document.addEventListener('visibilitychange',function () {
if (document.hidden) {
const wasPadActive = isVirtualPadPageActive();
stopPhysicalGamepadPolling(false);
if (wasPadActive) disableVirtualPadSession();
} else if (isVirtualPadPageActive()) {
startPhysicalGamepadPolling();
}
});

window.addEventListener('blur',function () {
if (isVirtualPadPageActive()) {
stopPhysicalGamepadPolling(false);
disableVirtualPadSession();
}
});

window.addEventListener('focus',function () {
if (isVirtualPadPageActive()) {
startPhysicalGamepadPolling();
}
});

window.addEventListener('pagehide',function () {
if (isVirtualPadPageActive()) disableVirtualPadSession({keepalive:true});
});
}

function loadPadGameMode() {
try {padGameMode = localStorage.getItem(PAD_GAME_MODE_STORAGE_KEY) === '1';}
catch (err) {padGameMode = false;}
updatePadGameModeUi();
}

function updatePadGameModeUi() {
const button = document.getElementById('ps3-pad-mode-toggle');
if (!button) return;
button.classList.toggle('is-game-mode',padGameMode);
button.setAttribute('aria-pressed',padGameMode ? 'true':'false');
button.setAttribute('aria-label',padGameMode ? 'Disable Game Mode':'Enable Game Mode');
button.title = padGameMode
? 'Game Mode • Holds each command until the next command'
:'Normal Mode • Best for XMB';
if (typeof window.scheduleInterfaceTranslationScan === 'function') window.scheduleInterfaceTranslationScan(button);
}

function setPadGameMode(enabled) {
const next = enabled === true;
if (padGameMode === next) return;
releaseHold();
resetPhysicalGamepadInputState(false);
padGameMode = next;
try {localStorage.setItem(PAD_GAME_MODE_STORAGE_KEY,padGameMode ? '1':'0');} catch (err) {}
updatePadGameModeUi();
startPhysicalGamepadPolling();
}

function bindPadGameModeToggle() {
const button = document.getElementById('ps3-pad-mode-toggle');
if (!button || button.dataset.bound === '1') return;
button.dataset.bound = '1';
button.addEventListener('click',function (event) {
event.preventDefault();
event.stopPropagation();
setPadGameMode(!padGameMode);
if (typeof playSystemSound === 'function') playSystemSound(padGameMode ? 'sound-ui-switch-on':'sound-ui-switch-off',0.58);
},{passive:false});
}

function setupPadPageAudioFeedback() {
const page = document.getElementById('ps3-pad-page');
if (!page || page.dataset.audioReady === '1') return;

page.dataset.audioReady = '1';

function playPadSound(soundId,volume) {
if (typeof playSystemSound === 'function') {
playSystemSound(soundId,volume);
}
}

function getPadButtonFromEvent(event) {
const target = event && event.target;
if (!target || typeof target.closest !== 'function') return null;
const button = target.closest('button');
return button && page.contains(button) ? button:null;
}

page.addEventListener('pointerdown',function (event) {
const button = getPadButtonFromEvent(event);
if (!button) return;

if (button.id === 'ps3-pad-exit' || button.id === 'ps3-pad-keyboard-settings-close') {
playPadSound('sound-ui-back',0.6);
return;
}

playPadSound('sound-ui-enter',0.55);
},{capture:true,passive:true});

page.addEventListener('mouseover',function (event) {
const button = getPadButtonFromEvent(event);
if (!button) return;

const related = event.relatedTarget;
if (related && button.contains(related)) return;

playPadSound('sound-ui-hover',0.6);
},{passive:true});

page.querySelectorAll('.ps3-pad-analog').forEach(function (analog) {
if (analog.dataset.audioReady === '1') return;
analog.dataset.audioReady = '1';

analog.addEventListener('pointerdown',function () {
playPadSound('sound-ui-enter',0.5);
},{passive:true});

analog.addEventListener('mouseenter',function () {
playPadSound('sound-ui-hover',0.55);
},{passive:true});
});
}

function bindPadButton(button) {
const command = button.getAttribute('data-ps3-pad-command');
if (!command) return;

const start = function (event) {
event.preventDefault();

if (padGameMode || HOLDABLE.has(command)) {
sendHold(command);
} else {
sendTap(command);
}
};

const end = function (event) {
event.preventDefault();

if (!padGameMode && HOLDABLE.has(command)) {
releaseHold();
}
};

button.addEventListener('pointerdown',start,{passive:false});
button.addEventListener('pointerup',end,{passive:false});
button.addEventListener('pointercancel',end,{passive:false});
}

function bindPadAnalog(analog) {
const knob = analog.querySelector('.ps3-pad-knob');
if (!knob) return;

let pointerId = null;
let currentDir = null;
let analogHoldActive = false;
let dragGeometry = null;
let moveFrame = 0;
let pendingPoint = null;

function maxRadius() {
return (analog.clientWidth / 2) - (knob.clientWidth / 2) - 8;
}

function stopAnalogHold(forceRelease = false) {
if (!analogHoldActive) return;
if (forceRelease || !padGameMode) releaseHold();
analogHoldActive = false;
}

function startAnalogHold(direction) {
if (!direction) {
stopAnalogHold();
return;
}

const stick = analog.getAttribute('data-ps3-pad-stick') || 'left';

if (analogHoldActive) {
sendAnalogHold(stick,direction);
return;
}

analogHoldActive = true;
sendAnalogHold(stick,direction);
}

function reset() {
if (moveFrame) cancelAnimationFrame(moveFrame);
moveFrame = 0;
pendingPoint = null;
dragGeometry = null;
knob.style.transform = 'translate(-50%, -50%)';
stopAnalogHold();
currentDir = null;
}

function updateDirection(dx,dy,max) {
const threshold = max * .30;
let dir = null;
const horizontal = Math.abs(dx) >= threshold ? (dx > 0 ? 'right':'left'):'';
const vertical = Math.abs(dy) >= threshold ? (dy > 0 ? 'down':'up'):'';

if (horizontal && vertical) {
dir = `${vertical}_${horizontal}`;
} else {
dir = horizontal || vertical || null;
}

if (dir !== currentDir) {
currentDir = dir;
startAnalogHold(currentDir);
}
}

function captureAnalogGeometry() {
const rect = analog.getBoundingClientRect();
return {
centerX:rect.left + rect.width / 2,
centerY:rect.top + rect.height / 2,
max:maxRadius()
};
}

function move(clientX,clientY) {
const geometry = dragGeometry || (dragGeometry = captureAnalogGeometry());
let dx = clientX - geometry.centerX;
let dy = clientY - geometry.centerY;
const max = geometry.max;
const distance = Math.hypot(dx,dy) || 1;

if (distance > max) {
dx = dx / distance * max;
dy = dy / distance * max;
}

knob.style.transform = `translate(calc(-50% + ${dx}px), calc(-50% + ${dy}px))`;
updateDirection(dx,dy,max);
}

function renderAnalogMove() {
moveFrame = 0;
if (pointerId === null || !pendingPoint) return;
const point = pendingPoint;
pendingPoint = null;
move(point.x,point.y);
}

analog.addEventListener('pointerdown',function (event) {
event.preventDefault();
pointerId = event.pointerId;
dragGeometry = captureAnalogGeometry();
analog.setPointerCapture(pointerId);
move(event.clientX,event.clientY);
},{passive:false});

analog.addEventListener('pointermove',function (event) {
if (event.pointerId !== pointerId) return;
event.preventDefault();
pendingPoint = {x:event.clientX,y:event.clientY};
if (!moveFrame) moveFrame = requestAnimationFrame(renderAnalogMove);
},{passive:false});

const end = function (event) {
if (event.pointerId !== pointerId) return;
event.preventDefault();
pointerId = null;
reset();
};

analog.addEventListener('pointerup',end,{passive:false});
analog.addEventListener('pointercancel',end,{passive:false});
}


const KEYBOARD_PAD_STORAGE_KEY = 'ps3_pad_keyboard_bindings_v1';
const KEYBOARD_PAD_FIXED_MAP = {ArrowUp:'up',ArrowDown:'down',ArrowLeft:'left',ArrowRight:'right'};
const KEYBOARD_PAD_DEFAULTS = {
up:'KeyW',left:'KeyA',down:'KeyS',right:'KeyD',
triangle:'KeyI',square:'KeyJ',cross:'KeyK',circle:'KeyL',
l1:'KeyQ',r1:'KeyE',l2:'Digit1',r2:'Digit2',l3:'KeyZ',r3:'KeyC',
start:'Enter',select:'Tab',psbtn:'KeyP'
};
const KEYBOARD_PAD_FACE_LABELS = {
triangle:'<span class="ps3-pad-face-label ps3-pad-face-triangle"><svg viewBox="0 0 40 40"><path d="M20 7 L33 31 H7 Z"/></svg></span>',
square:'<span class="ps3-pad-face-label ps3-pad-face-square"><svg viewBox="0 0 40 40"><rect x="8" y="8" width="24" height="24" rx="0.5"/></svg></span>',
cross:'<span class="ps3-pad-face-label ps3-pad-face-cross"><svg viewBox="0 0 40 40"><path d="M10 10 L30 30"/><path d="M30 10 L10 30"/></svg></span>',
circle:'<span class="ps3-pad-face-label ps3-pad-face-circle"><svg viewBox="0 0 40 40"><circle cx="20" cy="20" r="12"/></svg></span>'
};
const KEYBOARD_PAD_COMMAND_LABELS = {
up:'Up',left:'Left',down:'Down',right:'Right',
triangle:KEYBOARD_PAD_FACE_LABELS.triangle,
square:KEYBOARD_PAD_FACE_LABELS.square,
cross:KEYBOARD_PAD_FACE_LABELS.cross,
circle:KEYBOARD_PAD_FACE_LABELS.circle,
l1:'L1',r1:'R1',l2:'L2',r2:'R2',l3:'L3',r3:'R3',
start:'Start',select:'Select',psbtn:'PS'
};
const KEYBOARD_PAD_SETTINGS_ORDER = ['up','left','down','right','triangle','square','cross','circle','l1','r1','l2','r2','l3','r3','start','select','psbtn'];
let KEYBOARD_PAD_MAP = {};
let keyboardPadCustomBindings = {};
let capturingPadKeyCommand = null;
const activeKeyboardPadKeys = new Map();
let keyboardPadBound = false;

function formatPadKeyCode(code) {
const special = {Space:'Space',Enter:'Enter',Tab:'Tab',Backspace:'Backspace',Escape:'Esc',ArrowUp:'↑',ArrowDown:'↓',ArrowLeft:'←',ArrowRight:'→'};
if (special[code]) return special[code];
if (/^Key[A-Z]$/.test(code)) return code.slice(3);
if (/^Digit[0-9]$/.test(code)) return code.slice(5);
if (/^Numpad[0-9]$/.test(code)) return code.slice(6);
return String(code || '').replace(/^Key|^Digit|^Numpad/,'');
}

function loadPadKeyboardBindings() {
try {
const parsed = JSON.parse(localStorage.getItem(KEYBOARD_PAD_STORAGE_KEY) || '{}');
if (!parsed || typeof parsed !== 'object') return {};
if (parsed.cross === 'Space') delete parsed.cross;
if (parsed.circle === 'Backspace') delete parsed.circle;
return parsed;
} catch (error) {
return {};
}
}

function savePadKeyboardBindings() {
safeLocalStorageSet(KEYBOARD_PAD_STORAGE_KEY,JSON.stringify(keyboardPadCustomBindings));
}

function rebuildPadKeyboardMap() {
KEYBOARD_PAD_MAP = {...KEYBOARD_PAD_FIXED_MAP};
KEYBOARD_PAD_SETTINGS_ORDER.forEach(function (command) {
const code = keyboardPadCustomBindings[command] || KEYBOARD_PAD_DEFAULTS[command];
if (code) KEYBOARD_PAD_MAP[code] = command;
});
}

function isPadWindowsDesktop() {
const ua = String(navigator.userAgent || '');
const platform = String(navigator.userAgentData?.platform || navigator.platform || '');
const isWindows = /Windows/i.test(platform) || /Windows NT/i.test(ua);
const isMobile = navigator.userAgentData?.mobile === true || /Android|iPhone|iPad|iPod|Mobile/i.test(ua);
return isWindows && !isMobile;
}

function setPhysicalKeyboardPillDetected(detected) {
const hint = document.querySelector('#ps3-pad-page .ps3-pad-page-hint');
if (!hint) return;
hint.classList.toggle('has-physical-keyboard',detected === true);
if (detected === true) {
hint.textContent = 'Keyboard • ESC closes';
hint.setAttribute('aria-hidden','false');
} else {
hint.setAttribute('aria-hidden','true');
}
}

function markPhysicalKeyboardDetected(event) {
if (!event || event.isTrusted !== true) return;
if (!document.body.classList.contains('ps3-pad-page-active')) return;
setPhysicalKeyboardPillDetected(true);
}

function isPadControllerInfoOpen() {
const panel = document.getElementById('ps3-pad-controller-info');
return !!(panel && panel.classList.contains('is-open'));
}

function closePadControllerInfo() {
const panel = document.getElementById('ps3-pad-controller-info');
if (!panel) return;
panel.classList.remove('is-open');
panel.setAttribute('aria-hidden','true');
}

function openPadControllerInfo() {
const panel = document.getElementById('ps3-pad-controller-info');
if (!panel) return;
const dsHidMiniInfo = document.getElementById('ps3-pad-dshidmini-info');
if (dsHidMiniInfo) dsHidMiniInfo.style.display = isPadWindowsDesktop() ? '':'none';
closePadKeyboardSettings();
panel.classList.add('is-open');
panel.setAttribute('aria-hidden','false');
if (typeof window.scheduleInterfaceTranslationScan === 'function') window.scheduleInterfaceTranslationScan(panel);
}

function bindPadControllerInfo() {
const button = document.getElementById('ps3-pad-info-btn');
const closeBtn = document.getElementById('ps3-pad-controller-info-close');
const panel = document.getElementById('ps3-pad-controller-info');
if (button) button.addEventListener('click',function (event) {
event.preventDefault();
event.stopPropagation();
openPadControllerInfo();
});
if (closeBtn) closeBtn.addEventListener('click',closePadControllerInfo);
if (panel) panel.addEventListener('click',function (event) {
if (event.target === panel) closePadControllerInfo();
});
}

function isPadKeyboardSettingsOpen() {
const panel = document.getElementById('ps3-pad-keyboard-settings');
return !!(panel && panel.classList.contains('is-open'));
}

function closePadKeyboardSettings() {
const panel = document.getElementById('ps3-pad-keyboard-settings');
if (!panel) return;
panel.classList.remove('is-open');
panel.setAttribute('aria-hidden','true');
capturingPadKeyCommand = null;
renderPadKeyboardSettingsGrid();
}

function openPadKeyboardSettings() {
const panel = document.getElementById('ps3-pad-keyboard-settings');
if (!panel) return;
closePadControllerInfo();
renderPadKeyboardSettingsGrid();
panel.classList.add('is-open');
panel.setAttribute('aria-hidden','false');
}

function getPadGuideMoveText() {
const labels = ['up','left','down','right'].map(function (command) {
return formatPadKeyCode(keyboardPadCustomBindings[command] || KEYBOARD_PAD_DEFAULTS[command]);
});
const allSingle = labels.every(function (value) {return value && value.length === 1;});
const arrowsStillMove = KEYBOARD_PAD_MAP.ArrowUp === 'up' && KEYBOARD_PAD_MAP.ArrowDown === 'down' && KEYBOARD_PAD_MAP.ArrowLeft === 'left' && KEYBOARD_PAD_MAP.ArrowRight === 'right';
const main = allSingle ? labels.join(''):labels.join(' ');
return arrowsStillMove ? `${main} / Arrows`:main;
}

function renderPadKeyboardGuide() {
const guide = document.getElementById('ps3-pad-keyboard-guide');
if (!guide) return;
const guideRows = [
{label:'Move',value:getPadGuideMoveText()},
{label:KEYBOARD_PAD_FACE_LABELS.cross,value:formatPadKeyCode(keyboardPadCustomBindings.cross || KEYBOARD_PAD_DEFAULTS.cross)},
{label:KEYBOARD_PAD_FACE_LABELS.circle,value:formatPadKeyCode(keyboardPadCustomBindings.circle || KEYBOARD_PAD_DEFAULTS.circle)},
{label:KEYBOARD_PAD_FACE_LABELS.square,value:formatPadKeyCode(keyboardPadCustomBindings.square || KEYBOARD_PAD_DEFAULTS.square)},
{label:KEYBOARD_PAD_FACE_LABELS.triangle,value:formatPadKeyCode(keyboardPadCustomBindings.triangle || KEYBOARD_PAD_DEFAULTS.triangle)},
{label:'L1',value:formatPadKeyCode(keyboardPadCustomBindings.l1 || KEYBOARD_PAD_DEFAULTS.l1)},
{label:'R1',value:formatPadKeyCode(keyboardPadCustomBindings.r1 || KEYBOARD_PAD_DEFAULTS.r1)},
{label:'L2',value:formatPadKeyCode(keyboardPadCustomBindings.l2 || KEYBOARD_PAD_DEFAULTS.l2)},
{label:'R2',value:formatPadKeyCode(keyboardPadCustomBindings.r2 || KEYBOARD_PAD_DEFAULTS.r2)},
{label:'L3',value:formatPadKeyCode(keyboardPadCustomBindings.l3 || KEYBOARD_PAD_DEFAULTS.l3)},
{label:'R3',value:formatPadKeyCode(keyboardPadCustomBindings.r3 || KEYBOARD_PAD_DEFAULTS.r3)},
{label:'Start',value:formatPadKeyCode(keyboardPadCustomBindings.start || KEYBOARD_PAD_DEFAULTS.start)},
{label:'Select',value:formatPadKeyCode(keyboardPadCustomBindings.select || KEYBOARD_PAD_DEFAULTS.select)},
{label:'PS',value:formatPadKeyCode(keyboardPadCustomBindings.psbtn || KEYBOARD_PAD_DEFAULTS.psbtn)}
];
guide.innerHTML = guideRows.map(function (row) {return `<span><b>${row.label}</b><em>${row.value}</em></span>`;}).join('');
}

function setPadKeyboardGuideOpen(open) {
const page = document.getElementById('ps3-pad-page');
const handle = document.getElementById('ps3-pad-guide-handle');
if (!page || !handle) return;

page.classList.toggle('ps3-pad-guide-open',!!open);
handle.setAttribute('aria-expanded',open ? 'true':'false');
handle.setAttribute('title',open ? 'Hide keyboard shortcuts':'Show keyboard shortcuts');
}

function togglePadKeyboardGuide() {
const page = document.getElementById('ps3-pad-page');
setPadKeyboardGuideOpen(!(page && page.classList.contains('ps3-pad-guide-open')));
}

function bindPadKeyboardGuideHandle() {
const handle = document.getElementById('ps3-pad-guide-handle');
if (!handle || handle.dataset.bound === '1') return;
handle.dataset.bound = '1';

handle.addEventListener('click',function (event) {
event.preventDefault();
event.stopPropagation();
togglePadKeyboardGuide();
},{passive:false});
}

function renderPadKeyboardSettingsGrid() {
const grid = document.getElementById('ps3-pad-keyboard-settings-grid');
if (!grid) return;
grid.innerHTML = KEYBOARD_PAD_SETTINGS_ORDER.map(function (command) {
const label = KEYBOARD_PAD_COMMAND_LABELS[command] || command.toUpperCase();
const code = keyboardPadCustomBindings[command] || KEYBOARD_PAD_DEFAULTS[command];
const display = command === capturingPadKeyCommand ? 'Press key…':formatPadKeyCode(code);
const listeningClass = command === capturingPadKeyCommand ? ' is-listening':'';
return `<div class="ps3-pad-keyboard-settings-row"><label>${label}</label><button type="button" class="ps3-pad-keyboard-settings-key${listeningClass}" data-pad-key-command="${command}">${display}</button></div>`;
}).join('');
}

function bindPadKeyboardSettings() {
const button = document.getElementById('ps3-pad-key-settings-btn');
const closeBtn = document.getElementById('ps3-pad-keyboard-settings-close');
const resetBtn = document.getElementById('ps3-pad-keyboard-settings-reset');
const grid = document.getElementById('ps3-pad-keyboard-settings-grid');

if (button) button.addEventListener('click',function (event) {
event.preventDefault();
event.stopPropagation();
openPadKeyboardSettings();
});

if (closeBtn) closeBtn.addEventListener('click',function () {
closePadKeyboardSettings();
});

if (resetBtn) resetBtn.addEventListener('click',function () {
keyboardPadCustomBindings = {};
savePadKeyboardBindings();
rebuildPadKeyboardMap();
renderPadKeyboardGuide();
capturingPadKeyCommand = null;
renderPadKeyboardSettingsGrid();
});


if (grid) grid.addEventListener('click',function (event) {
const btn = event.target.closest('[data-pad-key-command]');
if (!btn) return;
capturingPadKeyCommand = btn.getAttribute('data-pad-key-command');
renderPadKeyboardSettingsGrid();
});
}

function handlePadKeyboardSettingsCapture(event) {
if (!capturingPadKeyCommand) return false;

event.preventDefault();
event.stopPropagation();

if (event.code === 'Escape') {
capturingPadKeyCommand = null;
renderPadKeyboardSettingsGrid();
return true;
}

Object.keys(keyboardPadCustomBindings).forEach(function (command) {
if (keyboardPadCustomBindings[command] === event.code) delete keyboardPadCustomBindings[command];
});

keyboardPadCustomBindings[capturingPadKeyCommand] = event.code;
savePadKeyboardBindings();
rebuildPadKeyboardMap();
renderPadKeyboardGuide();
capturingPadKeyCommand = null;
renderPadKeyboardSettingsGrid();
return true;
}

function isKeyboardPadActive() {
return document.body.classList.contains('ps3-pad-page-active') && isPs3LinkedForPad();
}

function shouldIgnorePadKeyboardTarget(target) {
if (!target) return false;
return !!target.closest('input, textarea, select, [contenteditable="true"], .ps3-pad-keyboard-settings, .ps3-pad-key-settings-btn');
}

function getKeyboardPadButton(command) {
try {
return document.querySelector(`[data-ps3-pad-command="${CSS.escape(command)}"]`);
} catch (err) {
return document.querySelector(`[data-ps3-pad-command="${command}"]`);
}
}

function setKeyboardButtonActive(command,active) {
const button = getKeyboardPadButton(command);
if (button) button.classList.toggle('ps3-pad-keyboard-active',!!active);
}

function restartLastKeyboardHold() {
const remaining = Array.from(activeKeyboardPadKeys.values()).filter(function (command) {
return padGameMode || HOLDABLE.has(command);
});

if (remaining.length) {
sendHold(remaining[remaining.length - 1]);
}
}

function releaseKeyboardPadKeys() {
if (!activeKeyboardPadKeys.size) return;

activeKeyboardPadKeys.forEach(function (command) {
setKeyboardButtonActive(command,false);
});

activeKeyboardPadKeys.clear();
releaseHold();
}

function bindPadKeyboard() {
if (keyboardPadBound) return;
keyboardPadBound = true;

document.addEventListener('keydown',function (event) {
if (!document.body.classList.contains('ps3-pad-page-active')) return;
markPhysicalKeyboardDetected(event);

if (capturingPadKeyCommand) {
handlePadKeyboardSettingsCapture(event);
return;
}

if (isPadKeyboardSettingsOpen()) {
if (event.code === 'Escape') {
event.preventDefault();
event.stopPropagation();
if (typeof playSystemSound === 'function') playSystemSound('sound-ui-back',0.6);
closePadKeyboardSettings();
}
return;
}

if (!isKeyboardPadActive() || shouldIgnorePadKeyboardTarget(event.target)) return;

if (event.code === 'Escape') {
event.preventDefault();
event.stopPropagation();
if (typeof playSystemSound === 'function') playSystemSound('sound-ui-back',0.6);
releaseKeyboardPadKeys();
if (isPadControllerInfoOpen()) {
closePadControllerInfo();
} else if (isPadKeyboardSettingsOpen()) {
closePadKeyboardSettings();
} else {
closePadLikeBackButton();
}
return;
}

const command = KEYBOARD_PAD_MAP[event.code];
if (!command) return;

event.preventDefault();
event.stopPropagation();

if (activeKeyboardPadKeys.has(event.code)) return;

activeKeyboardPadKeys.set(event.code,command);
setKeyboardButtonActive(command,true);

if (typeof playSystemSound === 'function') {
playSystemSound('sound-ui-enter',0.55);
}

if (padGameMode || HOLDABLE.has(command)) {
sendHold(command);
} else {
sendTap(command);
}
},true);

document.addEventListener('keyup',function (event) {
const command = activeKeyboardPadKeys.get(event.code);
if (!command) return;

event.preventDefault();
event.stopPropagation();

activeKeyboardPadKeys.delete(event.code);
setKeyboardButtonActive(command,false);

if (padGameMode || HOLDABLE.has(command)) {
releaseHold();
restartLastKeyboardHold();
}
},true);

window.addEventListener('blur',function () {
releaseKeyboardPadKeys();
if (padGameMode) releaseHold();
if (capturingPadKeyCommand) {
capturingPadKeyCommand = null;
renderPadKeyboardSettingsGrid();
}
});
}


function pushPadHistory() {
if (padHistoryActive) return;

try {
window.history.pushState({ps3VirtualPad:true},'',window.location.href);
padHistoryActive = true;
} catch (err) {}
}

function closePadFromBackGesture() {
manualCloseUntilPortrait = true;
manualPadOpen = false;
padOpenedByButton = false;
padHistoryActive = false;
setPadPageOpen(false);
restorePreviousOrientation();
}

function closePadLikeBackButton() {
const hadPadHistory = padHistoryActive;

closePadFromBackGesture();

if (hadPadHistory) {
try {window.history.back();} catch (err) {}
}
}

function closePadDueToDisconnect() {
manualCloseUntilPortrait = false;
manualPadOpen = false;
padOpenedByButton = false;
padHistoryActive = false;
setPadPageOpen(false);
restorePreviousOrientation();
}

function handlePadFullscreenExit() {
const stillFullscreen = !!(document.fullscreenElement || document.webkitFullscreenElement);
if (stillFullscreen) return;

if (document.body.classList.contains('ps3-pad-page-active') || manualPadOpen || padHistoryActive) {
releaseKeyboardPadKeys();
closePadLikeBackButton();
}
}

async function enterControllerOrientation() {
const page = document.getElementById('ps3-pad-page');
const root = document.documentElement;

try {
if (!document.fullscreenElement && !document.webkitFullscreenElement) {
if (root.requestFullscreen) {
await root.requestFullscreen();
} else if (root.webkitRequestFullscreen) {
root.webkitRequestFullscreen();
}
}
} catch (err) {}

if (manualPadOpen) setPadPageOpen(true);

try {
if (screen.orientation && screen.orientation.lock) {
await screen.orientation.lock('landscape');
if (page) page.classList.remove('landscape-lock-failed');
}
} catch (err) {
if (page) page.classList.add('landscape-lock-failed');
}

if (manualPadOpen) setPadPageOpen(true);
}

async function restorePreviousOrientation() {
try {
if (screen.orientation && screen.orientation.lock) {
await screen.orientation.lock('portrait-primary');
}
} catch (err) {
try {
if (screen.orientation && screen.orientation.lock) {
await screen.orientation.lock('portrait');
}
} catch (err2) {}
}

setTimeout(async function () {
try {
if (screen.orientation && screen.orientation.unlock) {
screen.orientation.unlock();
}
} catch (err) {}

try {
if (document.fullscreenElement && document.exitFullscreen) {
await document.exitFullscreen();
} else if (document.webkitFullscreenElement && document.webkitExitFullscreen) {
document.webkitExitFullscreen();
}
} catch (err) {}
},250);
}

function setupPadLauncherDragHint(button) {
const hint = document.getElementById('ps3-pad-drag-hint');
if (!button || !hint || hint.dataset.ready === '1') return;

hint.dataset.ready = '1';

let alreadySeen = false;
let showTimer = null;
let hideTimer = null;
let resizeFrame = null;
let hoverTimer = null;
let hoverVisible = false;
let hoverSuppressed = false;
const autoHintText = hint.textContent;

function launcherIsAvailable() {
const body = document.body;
return !!(
!button.classList.contains('psn-pad-drag-positioning') &&
!button.classList.contains('ps3-pad-dragging') &&
body &&
body.classList.contains('ps3-pad-user-logged') &&
body.classList.contains('ps3-pad-console-connected') &&
!body.classList.contains('ps3-pad-page-active') &&
!body.classList.contains('ps3-pad-disclaimer-pending') &&
!body.classList.contains('ps3-pad-session-exiting')
);
}

function launcherCanShowHint() {
return !alreadySeen && launcherIsAvailable();
}

function positionHint() {
const buttonRect = button.getBoundingClientRect();
const hintRect = hint.getBoundingClientRect();
const viewportWidth = Math.max(1,window.innerWidth || document.documentElement.clientWidth || 1);
const viewportHeight = Math.max(1,window.innerHeight || document.documentElement.clientHeight || 1);
const edge = 10;
const gap = 13;

const centeredLeft = buttonRect.left + (buttonRect.width / 2) - (hintRect.width / 2);
const left = Math.max(edge,Math.min(viewportWidth - edge - hintRect.width,centeredLeft));

const fitsAbove = buttonRect.top - gap - hintRect.height >= edge;
const top = fitsAbove
? buttonRect.top - gap - hintRect.height
:Math.min(viewportHeight - edge - hintRect.height,buttonRect.bottom + gap);

const buttonCenterX = buttonRect.left + (buttonRect.width / 2);
const tailX = Math.max(18,Math.min(hintRect.width - 18,buttonCenterX - left));

if (hint.classList.contains('ps3-pad-drag-hint-above') !== fitsAbove) hint.classList.toggle('ps3-pad-drag-hint-above',fitsAbove);
if (hint.classList.contains('ps3-pad-drag-hint-below') === fitsAbove) hint.classList.toggle('ps3-pad-drag-hint-below',!fitsAbove);
const leftValue = `${left}px`;
const topValue = `${top}px`;
const tailValue = `${tailX}px`;
if (hint.style.left !== leftValue) hint.style.left = leftValue;
if (hint.style.top !== topValue) hint.style.top = topValue;
if (hint.style.getPropertyValue('--ps3-pad-tail-x') !== tailValue) hint.style.setProperty('--ps3-pad-tail-x',tailValue);
}

function hideHint() {
if (showTimer !== null) clearTimeout(showTimer);
if (hideTimer !== null) clearTimeout(hideTimer);
if (hoverTimer !== null) clearTimeout(hoverTimer);
showTimer = null;
hideTimer = null;
hoverTimer = null;
hoverVisible = false;
if (hint.classList.contains('is-visible')) hint.classList.remove('is-visible');
}

function showHint() {
showTimer = null;
if (!launcherCanShowHint() || hoverVisible) return;

hint.textContent = autoHintText;
positionHint();

requestAnimationFrame(function () {
requestAnimationFrame(function () {
if (!launcherCanShowHint() || hoverVisible) return;

hint.classList.add('is-visible');
alreadySeen = true;

hideTimer = setTimeout(function () {
hideHint();
},6000);
});
});
}

function scheduleHint() {
if (alreadySeen || showTimer || hint.classList.contains('is-visible')) return;
if (!launcherCanShowHint()) return;

showTimer = setTimeout(showHint,850);
}

function schedulePosition() {
if (document.hidden || !launcherIsAvailable() || !hint.classList.contains('is-visible') || resizeFrame) return;
resizeFrame = requestAnimationFrame(function () {
resizeFrame = null;
if (!document.hidden && launcherIsAvailable() && hint.classList.contains('is-visible')) positionHint();
});
}

button.hidePs3PadDragHint = function () {
hoverSuppressed = true;
hideHint();
};

button.addEventListener('pointerenter',function (event) {
if (event.pointerType && event.pointerType !== 'mouse' && event.pointerType !== 'pen') return;
if (hoverSuppressed || hoverTimer || !launcherIsAvailable()) return;
hoverTimer = setTimeout(function () {
hoverTimer = null;
if (hoverSuppressed || !launcherIsAvailable()) return;
hoverVisible = true;
clearTimeout(hideTimer);
hideTimer = null;
hint.textContent = 'Drag to reposition • Click to open';
positionHint();
hint.classList.add('is-visible');
},550);
});

button.addEventListener('pointerleave',function () {
hoverSuppressed = false;
clearTimeout(hoverTimer);
hoverTimer = null;
if (hoverVisible) {
hideHint();
hint.textContent = autoHintText;
scheduleHint();
}
});

const bodyObserver = new MutationObserver(function () {
const body = document.body;

if (!body.classList.contains('ps3-pad-user-logged')) {
alreadySeen = false;
hideHint();
return;
}

if (body.classList.contains('ps3-pad-disclaimer-pending') || body.classList.contains('ps3-pad-session-exiting')) {
alreadySeen = false;
hideHint();
return;
}

if (body.classList.contains('ps3-pad-page-active') || !body.classList.contains('ps3-pad-console-connected')) {
hideHint();
return;
}

scheduleHint();
});

bodyObserver.observe(document.body,{attributes:true,attributeFilter:['class']});

window.addEventListener('resize',schedulePosition,{passive:true});
window.addEventListener('orientationchange',schedulePosition,{passive:true});

if (window.visualViewport) {
window.visualViewport.addEventListener('resize',schedulePosition,{passive:true});
window.visualViewport.addEventListener('scroll',schedulePosition,{passive:true});
}

scheduleHint();
}

function setupPadLauncherAudioFeedback(button) {
if (!button || button.dataset.audioReady === '1') return;

button.dataset.audioReady = '1';

let wasVisible = false;
let syncFrame = null;

function isLauncherVisibleForAudio() {
const body = document.body;
return !!(
body &&
body.classList.contains('ps3-pad-user-logged') &&
body.classList.contains('ps3-pad-console-connected') &&
!body.classList.contains('ps3-pad-page-active') &&
!body.classList.contains('ps3-pad-disclaimer-pending') &&
!body.classList.contains('ps3-pad-session-exiting')
);
}

function syncAppearanceSound() {
syncFrame = null;
const isVisible = isLauncherVisibleForAudio();

if (isVisible && !wasVisible && typeof playSystemSound === 'function') {
playSystemSound('sound-ui-modal',0.5);
}

wasVisible = isVisible;
}

function scheduleAppearanceSound() {
if (syncFrame || isLauncherVisibleForAudio() === wasVisible) return;
syncFrame = requestAnimationFrame(syncAppearanceSound);
}

button.addEventListener('mouseenter',function () {
if (!isLauncherVisibleForAudio() || button.classList.contains('ps3-pad-dragging')) return;
if (typeof playUiHover === 'function') playUiHover();
},{passive:true});

const bodyObserver = new MutationObserver(scheduleAppearanceSound);
bodyObserver.observe(document.body,{attributes:true,attributeFilter:['class']});

scheduleAppearanceSound();
}

function makePadLauncherDraggable(button,onLauncherTap) {
if (button.dataset.dragReady === '1') return;
button.dataset.dragReady = '1';

const STORAGE_KEY = 'ps3_pad_launcher_pos_v2';
const LEGACY_STORAGE_KEY = 'ps3_pad_launcher_pos';
const scrollArrows = document.querySelector('.scroll-buttons');
const scrollArrowButtons = scrollArrows ? Array.from(scrollArrows.querySelectorAll('button')):[];
const mobileNav = document.querySelector('.nps-liquid-switcher');
let savedLayout = null;
let pendingLegacyPosition = null;
let resizeFrame = 0;

function launcherIsVisible() {
const classes = document.body?.classList;
return !document.hidden && !!classes &&
classes.contains('ps3-pad-user-logged') &&
classes.contains('ps3-pad-console-connected') &&
!classes.contains('ps3-pad-page-active') &&
!classes.contains('ps3-pad-disclaimer-pending') &&
!classes.contains('ps3-pad-session-exiting');
}

function viewportSize() {
return {
width:Math.max(1,window.innerWidth || document.documentElement.clientWidth || 1),
height:Math.max(1,window.innerHeight || document.documentElement.clientHeight || 1)
};
}

function launcherSize() {
// Layout dimensions are stable even during the launch / press scale animations.
return {width:button.offsetWidth || 52,height:button.offsetHeight || 52};
}

function getMobileBottomNavSafeTop(viewport) {
if (!mobileNav) return viewport.height - 8;
const navRect = mobileNav.getBoundingClientRect();
if (!navRect.width || !navRect.height || getComputedStyle(mobileNav).visibility === 'hidden') {
return viewport.height - 8;
}
return Math.max(8,navRect.top - 10);
}

function measureLauncherBounds() {
const viewport = viewportSize();
const size = launcherSize();
return {
viewport,size,
maxX:Math.max(8,viewport.width - size.width - 8),
maxY:Math.min(Math.max(8,viewport.height - size.height - 8),
Math.max(8,getMobileBottomNavSafeTop(viewport) - size.height))
};
}

function clampLauncherToViewport(x,y,bounds = measureLauncherBounds()) {
return {
x:Math.max(8,Math.min(bounds.maxX,Number(x))),
y:Math.max(8,Math.min(bounds.maxY,Number(y)))
};
}

function positionToResponsiveLayout(x,y,bounds) {
const {viewport,size} = bounds;
const pos = clampLauncherToViewport(x,y,bounds);
return {
rx:Math.max(0,Math.min(1,(pos.x + size.width / 2) / viewport.width)),
ry:Math.max(0,Math.min(1,(pos.y + size.height / 2) / viewport.height))
};
}

function responsiveLayoutToPosition(layout,bounds) {
const {viewport,size} = bounds;
return clampLauncherToViewport(
(layout.rx * viewport.width) - (size.width / 2),
(layout.ry * viewport.height) - (size.height / 2),
bounds
);
}

function scrollArrowsActive() {
return document.documentElement.classList.contains('psn-scroll-nav-active') &&
!!scrollArrows && scrollArrows.style.display !== 'none' &&
scrollArrowButtons.some(arrow => arrow.classList.contains('scroll-nav-visible'));
}

function avoidScrollArrowOverlap(x,y,size) {
if (!scrollArrowsActive()) return {x,y};
const arrows = scrollArrowButtons
.filter(el => el.classList.contains('scroll-nav-visible'))
.map(el => el.getBoundingClientRect())
.filter(rect => rect.width > 0 && rect.height > 0 && x < rect.right && x + size.width > rect.left);
if (!arrows.some(rect => y < rect.bottom && y + size.height > rect.top)) return {x,y};
return {x,y:Math.max(8,Math.min(...arrows.map(rect => rect.top)) - size.height - 10)};
}

function setDefaultArrowShift(shift) {
if (button.style.getPropertyValue('--psn-pad-arrow-shift') !== shift) {
button.style.setProperty('--psn-pad-arrow-shift',shift);
}
}

function measureDefaultArrowShift() {
if (!scrollArrowsActive()) return '0px';
const style = window.getComputedStyle(button);
const size = launcherSize();
const viewport = viewportSize();
const x = viewport.width - (parseFloat(style.right) || 0) - size.width;
const y = viewport.height - (parseFloat(style.bottom) || 0) - size.height;
const adjusted = avoidScrollArrowOverlap(x,y,size);
return `${Math.min(0,adjusted.y - y)}px`;
}

function writeLauncherCoordinates(pos) {
const left = `${pos.x}px`,top = `${pos.y}px`;
if (button.style.left !== left) button.style.left = left;
if (button.style.top !== top) button.style.top = top;
if (button.style.right !== 'auto') button.style.right = 'auto';
if (button.style.bottom !== 'auto') button.style.bottom = 'auto';
}

function saveLauncherLayout(layout) {
savedLayout = layout;
pendingLegacyPosition = null;
button.classList.add('psn-pad-custom-position');
try {
safeLocalStorageSet(STORAGE_KEY,JSON.stringify(savedLayout));
localStorage.removeItem(LEGACY_STORAGE_KEY);
} catch (err) {}
}

function applyLauncherPosition(x,y,persist) {
const bounds = measureLauncherBounds();
let pos = clampLauncherToViewport(x,y,bounds);
if (persist) {
const layout = positionToResponsiveLayout(pos.x,pos.y,bounds);
const desired = avoidScrollArrowOverlap(pos.x,pos.y,bounds.size);
pos = clampLauncherToViewport(desired.x,desired.y,bounds);
saveLauncherLayout(layout);
}
writeLauncherCoordinates(pos);
}

// Read actual geometry only for a visible launcher that needs JS positioning.
// Use the shared read/write frame queue so the button cannot invalidate its own measurements.
function measureResponsiveReposition() {
if (!launcherIsVisible() || button.classList.contains('ps3-pad-dragging')) return;
if (savedLayout || pendingLegacyPosition || (button.style.left && button.style.top)) {
const bounds = measureLauncherBounds();
const legacy = pendingLegacyPosition || (!savedLayout ? {
x:parseFloat(button.style.left),y:parseFloat(button.style.top)
}:null);
const layout = savedLayout || positionToResponsiveLayout(legacy.x,legacy.y,bounds);
const pos = responsiveLayoutToPosition(layout,bounds);
const desired = avoidScrollArrowOverlap(pos.x,pos.y,bounds.size);
const finalPos = clampLauncherToViewport(desired.x,desired.y,bounds);
return () => {
if (!launcherIsVisible() || button.classList.contains('ps3-pad-dragging')) return;
if (!savedLayout) saveLauncherLayout(layout);
writeLauncherCoordinates(finalPos);
};
}
const shift = measureDefaultArrowShift();
return () => {
if (launcherIsVisible() && !button.classList.contains('ps3-pad-dragging')) setDefaultArrowShift(shift);
};
}

function scheduleResponsiveReposition() {
if (resizeFrame || !launcherIsVisible() || button.classList.contains('ps3-pad-dragging')) return;
if (!savedLayout && !pendingLegacyPosition && !(button.style.left && button.style.top) &&
!scrollArrowsActive()) {
// Default CSS already tracks viewport size. Clear only a previous arrow offset.
const previousShift = button.style.getPropertyValue('--psn-pad-arrow-shift');
if (!previousShift || previousShift === '0px') return;
}
resizeFrame = window.psnQueueScrollFrame('pad-launcher-position',() => {
resizeFrame = 0;
return measureResponsiveReposition();
});
}

try {
const saved = localStorage.getItem(STORAGE_KEY);
if (saved) {
const layout = JSON.parse(saved);
if (Number.isFinite(layout?.rx) && Number.isFinite(layout?.ry)) {
savedLayout = {
rx:Math.max(0,Math.min(1,layout.rx)),
ry:Math.max(0,Math.min(1,layout.ry))
};
button.classList.add('psn-pad-custom-position');
}
} else {
const legacy = localStorage.getItem(LEGACY_STORAGE_KEY);
if (legacy) {
const pos = JSON.parse(legacy);
if (Number.isFinite(pos?.x) && Number.isFinite(pos?.y)) pendingLegacyPosition = pos;
}
}
} catch (err) {}

function getScrollNavLayoutState() {
return [document.documentElement.classList.contains('psn-scroll-nav-active'),scrollArrows?.style.display,...scrollArrowButtons.map(arrow => arrow.classList.contains('scroll-nav-visible'))].join('|');
}
let scrollNavLayoutState = getScrollNavLayoutState();
const scrollNavObserver = new MutationObserver(function() {
if (!launcherIsVisible()) return;
const nextState = getScrollNavLayoutState();
if (nextState === scrollNavLayoutState) return;
scrollNavLayoutState = nextState;
scheduleResponsiveReposition();
});
function observeLauncherScrollNav() {
scrollNavObserver.observe(document.documentElement,{attributes:true,attributeFilter:['class']});
if (scrollArrows) scrollNavObserver.observe(scrollArrows,{attributes:true,attributeFilter:['style']});
scrollArrowButtons.forEach(arrow => scrollNavObserver.observe(arrow,{attributes:true,attributeFilter:['class']}));
}

let wasLauncherVisible = launcherIsVisible();
if (wasLauncherVisible) observeLauncherScrollNav();
function syncLauncherVisibility() {
const visible = launcherIsVisible();
if (visible === wasLauncherVisible) return;
wasLauncherVisible = visible;
if (!visible) {
scrollNavObserver.disconnect();
if (resizeFrame) window.psnCancelScrollFrame(resizeFrame);
resizeFrame = 0;
return;
}
scrollNavLayoutState = getScrollNavLayoutState();
observeLauncherScrollNav();
scheduleResponsiveReposition();
}
const launcherVisibilityObserver = new MutationObserver(syncLauncherVisibility);
launcherVisibilityObserver.observe(document.body,{attributes:true,attributeFilter:['class']});
document.addEventListener('visibilitychange',syncLauncherVisibility);
scheduleResponsiveReposition();

window.addEventListener('resize',scheduleResponsiveReposition,{passive:true});
window.addEventListener('orientationchange',function () {
if (!launcherIsVisible()) return;
setTimeout(scheduleResponsiveReposition,80);
setTimeout(scheduleResponsiveReposition,320);
},{passive:true});

if (window.visualViewport) {
window.visualViewport.addEventListener('resize',scheduleResponsiveReposition,{passive:true});
window.visualViewport.addEventListener('scroll',scheduleResponsiveReposition,{passive:true});
}

let pointerId = null;
let startX = 0;
let startY = 0;
let startLeft = 0;
let startTop = 0;
let moved = false;
let dragMoveFrame = 0;
let pendingDragPoint = null;

const applyPendingLauncherDrag = function() {
if (dragMoveFrame) cancelAnimationFrame(dragMoveFrame);
dragMoveFrame = 0;
if (!pendingDragPoint) return;
const point = pendingDragPoint;
pendingDragPoint = null;
const dx = point.x - startX;
const dy = point.y - startY;
const pos = clampLauncherToViewport(startLeft + dx,startTop + dy);
const left = `${pos.x}px`,top = `${pos.y}px`;
if (button.style.left !== left) button.style.left = left;
if (button.style.top !== top) button.style.top = top;
if (button.style.right !== 'auto') button.style.right = 'auto';
if (button.style.bottom !== 'auto') button.style.bottom = 'auto';
};

button.addEventListener('pointerdown',function (event) {
event.preventDefault();

pointerId = event.pointerId;
startX = event.clientX;
startY = event.clientY;

const rect = button.getBoundingClientRect();
startLeft = rect.left;
startTop = rect.top;
moved = false;
pendingDragPoint = null;
if (dragMoveFrame) cancelAnimationFrame(dragMoveFrame);
dragMoveFrame = 0;

button.classList.add('ps3-pad-dragging');
button.setPointerCapture(pointerId);
},{passive:false});

button.addEventListener('pointermove',function (event) {
if (event.pointerId !== pointerId) return;
event.preventDefault();

const dx = event.clientX - startX;
const dy = event.clientY - startY;

if (Math.abs(dx) > 4 || Math.abs(dy) > 4) {
if (!moved) {
if (typeof button.hidePs3PadDragHint === 'function') button.hidePs3PadDragHint();
button.style.left = `${startLeft}px`;
button.style.top = `${startTop}px`;
button.style.right = 'auto';
button.style.bottom = 'auto';
button.classList.add('psn-pad-drag-positioning');
}
moved = true;
}

if (!moved) return;
pendingDragPoint = {x:event.clientX,y:event.clientY};
if (!dragMoveFrame) dragMoveFrame = requestAnimationFrame(function() {
dragMoveFrame = 0;
applyPendingLauncherDrag();
});
},{passive:false});

function endDrag(event) {
if (event.pointerId !== pointerId) return;
event.preventDefault();

applyPendingLauncherDrag();
const wasMoved = moved;
pointerId = null;

if (wasMoved) {
button.dataset.dragged = '1';
applyLauncherPosition(parseFloat(button.style.left),parseFloat(button.style.top),true);
button.classList.remove('psn-pad-drag-positioning','ps3-pad-dragging');
setTimeout(function () {
button.dataset.dragged = '0';
},280);
return;
}

button.classList.remove('psn-pad-drag-positioning','ps3-pad-dragging');
scheduleResponsiveReposition();
if (typeof onLauncherTap === 'function') {
button.dataset.tapHandled = '1';
setTimeout(function () {
button.dataset.tapHandled = '0';
},360);
onLauncherTap(event);
}
}

button.addEventListener('pointerup',endDrag,{passive:false});
button.addEventListener('pointercancel',endDrag,{passive:false});
}

function bootPadPage() {
keyboardPadCustomBindings = loadPadKeyboardBindings();
rebuildPadKeyboardMap();
renderPadKeyboardGuide();
renderPadKeyboardSettingsGrid();
loadPadGameMode();
bindPadGameModeToggle();
bindPadKeyboardSettings();
bindPadControllerInfo();
bindPadKeyboardGuideHandle();
setupPadPageAudioFeedback();
bindPhysicalGamepadEvents();
document.querySelectorAll('[data-ps3-pad-command]').forEach(bindPadButton);
document.querySelectorAll('.ps3-pad-analog').forEach(bindPadAnalog);
bindPadKeyboard();

const exit = document.getElementById('ps3-pad-exit');
if (exit) {
exit.addEventListener('click',function () {
closePadLikeBackButton();
},{passive:false});
}

const launcher = document.getElementById('ps3-pad-launch-btn');
if (launcher) {
async function openPadFromLauncher() {
if (!isPadUserLoggedIn() || !isPs3LinkedForPad()) return;

await waitForVirtualPadShutdown();
if (!isPadUserLoggedIn() || !isPs3LinkedForPad()) return;

if (typeof playUiClick === 'function') playUiClick();

manualCloseUntilPortrait = false;
manualPadOpen = true;
padOpenedByButton = true;
pushPadHistory();
setPadPageOpen(true);
refreshPadPage();
await enterControllerOrientation();
setPadPageOpen(true);
setTimeout(refreshPadPage,80);
setTimeout(refreshPadPage,220);
setTimeout(refreshPadPage,650);
}

setupPadLauncherDragHint(launcher);
setupPadLauncherAudioFeedback(launcher);
makePadLauncherDraggable(launcher,openPadFromLauncher);

launcher.addEventListener('click',async function () {
if (launcher.dataset.dragged === '1') {
launcher.dataset.dragged = '0';
return;
}

if (launcher.dataset.tapHandled === '1') {
launcher.dataset.tapHandled = '0';
return;
}

await openPadFromLauncher();
},{passive:false});
}

['resize','orientationchange'].forEach(function (eventName) {
window.addEventListener(eventName,function () {
markMobilePadCapability();

if (!isLandscapeNow() && manualCloseUntilPortrait) {
manualCloseUntilPortrait = false;
}

if (document.body.classList.contains('ps3-pad-page-active') || manualPadOpen || padHistoryActive) {
setTimeout(refreshPadPage,120);
setTimeout(refreshPadPage,450);
}
},{passive:true});
});

window.addEventListener('popstate',function () {
if (document.body.classList.contains('ps3-pad-page-active') || padHistoryActive || manualPadOpen) {
closePadFromBackGesture();
}
});

document.addEventListener('fullscreenchange',handlePadFullscreenExit);
document.addEventListener('webkitfullscreenchange',handlePadFullscreenExit);

const globalStatusIcon = document.getElementById('global-status-icon');
if (globalStatusIcon && window.MutationObserver) {
let padConsoleWasConnected = isPs3LinkedForPad();
if (padConsoleWasConnected && !isVirtualPadPageActive()) disableVirtualPadSession();

const connectionObserver = new MutationObserver(function syncPadConnectionCapability() {
const started = performance.now();
const padConsoleConnected = isPs3LinkedForPad();
if (padConsoleConnected && !padConsoleWasConnected && !isVirtualPadPageActive()) {
disableVirtualPadSession();
}
padConsoleWasConnected = padConsoleConnected;

markMobilePadCapability(padConsoleConnected);
if (document.body.classList.contains('ps3-pad-page-active') || manualPadOpen || padHistoryActive) {
refreshPadPage();
}
window.psnReportSlowLayoutTask('Pad connection observer',started);
});
connectionObserver.observe(globalStatusIcon,{attributes:true,attributeFilter:['class','style']});
}

function isPadBackgroundRefreshUseful() {
if (document.hidden) return false;
if (document.body.classList.contains('ps3-pad-page-active') || manualPadOpen || padHistoryActive) return true;
return isPadUserLoggedIn() && isPs3LinkedForPad();
}

function lightPadBackgroundRefresh() {
if (!isPadBackgroundRefreshUseful()) return;
markMobilePadCapability();
refreshPadPage();
}

document.addEventListener('visibilitychange',function () {
if (!document.hidden) lightPadBackgroundRefresh();
});
setTimeout(function initializePadCapability() {
const started = performance.now();
markMobilePadCapability();
if (document.body.classList.contains('ps3-pad-page-active') || manualPadOpen || padHistoryActive) {
refreshPadPage();
}
window.psnReportSlowLayoutTask('Pad initial capability',started);
},900);
}

if (document.readyState === 'loading') {
document.addEventListener('DOMContentLoaded',bootPadPage);
} else {
bootPadPage();
}
})();
