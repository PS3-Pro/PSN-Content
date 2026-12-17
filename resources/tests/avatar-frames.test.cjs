const assert=require('node:assert/strict'),fs=require('fs'),vm=require('vm'),path=require('path');
const root=path.resolve(__dirname,'../..');
const base=path.join(root,'files/website/modern-assets');
const modern=fs.readFileSync(path.join(root,'files/website/modern.html'),'utf8');
const asset=(name)=>{const m=modern.match(new RegExp('modern-assets/('+name+'\\.[0-9a-f]{8}\\.js)'));assert.ok(m,name);return path.join(base,m[1]);};
const read=f=>fs.readFileSync(f,'utf8');
const storage=new Map([['psn_username','Tester']]);const localStorage={getItem:k=>storage.get(k)||null,setItem:(k,v)=>storage.set(k,v)};
const mk=(id='')=>({id,attrs:new Map(),setAttribute(k,v){this.attrs.set(k,v)},getAttribute(k){return this.attrs.get(k)||null},hasAttribute(k){return this.attrs.has(k)},removeAttribute(k){this.attrs.delete(k)}});
const avatar=mk('card-avatar');avatar.parentElement=mk();avatar.setAttribute('data-user','Tester');const chat=mk();chat.setAttribute('data-user','Friend');const sidebar=mk();
const document={querySelector:()=>sidebar,querySelectorAll:()=>[avatar,chat]};
let dirty=0,broadcast=0,sounds=0,awards=0;const ctx={window:{__trophiesHydrated:true,userTrophies:{}},localStorage,document,queueMicrotask:f=>f(),Date,Map,Set,Math,JSON,playUiSuccess:()=>sounds++,markProfileSettingsChanged:()=>dirty++,broadcastProfileUpdate:()=>broadcast++};ctx.window.checkTrophyProgress=(id,amount)=>{assert.equal(id,'frame_first');assert.equal(amount,1);assert.equal(ctx.window.__trophiesHydrated,true);assert.notEqual(ctx.window.userTrophies[id]?.unlocked,true);ctx.window.userTrophies[id]={unlocked:true};awards++;broadcast++;};vm.createContext(ctx);vm.runInContext(read(asset('avatar-frames')),ctx);const f=ctx.window.PSNAvatarFrames;
assert.equal(f.frames.length,8);assert.equal(f.normalize('__proto__'),'none');assert.equal(f.save('diamond'),false);assert.equal(dirty,0);assert.equal(awards,0);assert.equal(f.checkEquippedTrophy(),false);
ctx.window.userTrophies.level_3={unlocked:true};assert.equal(f.save('bronze'),true);assert.equal(dirty,1);assert.equal(broadcast,1);assert.equal(awards,1);assert.equal(f.checkEquippedTrophy(),false);assert.equal(f.save('bronze'),true);assert.equal(awards,1);assert.equal(avatar.getAttribute('data-psn-avatar-frame'),'bronze');assert.equal(avatar.parentElement.getAttribute('data-psn-frame-design'),'bronze');assert.equal(sidebar.getAttribute('data-psn-avatar-frame'),'bronze');
const stamp=f.payload('Tester').profileAvatarFrameUpdatedAt;assert.equal(f.ingest('Tester',{profileAvatarFrame:'none',profileAvatarFrameUpdatedAt:stamp-1}),false);assert.equal(f.selected('Tester'),'bronze');assert.equal(f.ingest('Friend',{profileAvatarFrame:'cosmic',profileAvatarFrameUpdatedAt:123}),true);assert.equal(chat.getAttribute('data-psn-avatar-frame'),'cosmic');assert.equal(f.attribute('Friend'),' data-psn-avatar-frame="cosmic"');assert.equal(f.ingest('Friend',{profileAvatarFrame:'none',profileAvatarFrameUpdatedAt:122}),false);assert.equal(f.ingest('Friend',{profileAvatarFrame:'none',profileAvatarFrameUpdatedAt:124}),true);assert.equal(chat.hasAttribute('data-psn-avatar-frame'),false);
assert.equal(f.save('none'),true);assert.equal(avatar.hasAttribute('data-psn-avatar-frame'),false);assert.equal(avatar.parentElement.hasAttribute('data-psn-frame-design'),false);assert.equal(f.save('none'),true);assert.equal(dirty,2);assert.equal(awards,1);
localStorage.setItem('psn_username','Other');assert.equal(f.selected('Other'),'none');assert.equal(Object.keys(f.payload('Other')).length,0);
// Returning users with an already equipped frame receive the achievement once.
// No award for a remote user's frame, a locked frame, or an unhydrated account.
ctx.window.userTrophies={};ctx.window.__trophiesHydrated=false;
assert.equal(f.ingest('Other',{profileAvatarFrame:'bronze',profileAvatarFrameUpdatedAt:123}),true);
assert.equal(f.checkEquippedTrophy(),false);assert.equal(awards,1);
ctx.window.__trophiesHydrated=true;
assert.equal(f.checkEquippedTrophy(),false);assert.equal(awards,1);
ctx.window.userTrophies.level_3={unlocked:true};
assert.equal(f.checkEquippedTrophy(),true);assert.equal(awards,2);
assert.equal(f.checkEquippedTrophy(),false);assert.equal(awards,2);

const t=read(asset('trophies'));const tc={window:{__trophiesHydrated:true,userTrophies:{}},calculateMyXp:()=>0};vm.createContext(tc);vm.runInContext(t.slice(t.indexOf('const TROPHY_DATA'),t.indexOf('const TROPHY_COLORS'))+'\nthis.definitions=TROPHY_DATA;',tc);
const defs=tc.definitions;const xp={bronze:15,silver:30,gold:90,platinum:300};const milestone=['level_3','level_5','level_8','public_figure','level_12','level_15','level_18'];const start=t.indexOf('const LEVEL_TROPHY_IDS');const end=t.indexOf('window.checkTrophyProgress = function',start);vm.runInContext(t.slice(start,end),tc);
for(let baseXp=0;baseXp<=2300;baseXp+=5){
 tc.window.userTrophies={};tc.calculateMyXp=()=>baseXp+Object.keys(tc.window.userTrophies).filter(id=>tc.window.userTrophies[id].unlocked).reduce((a,id)=>a+xp[defs[id].type],0);
 tc.window.checkTrophyProgress=(id,level)=>{tc.window.userTrophies[id]={progress:Math.min(level,defs[id].max),unlocked:level>=defs[id].max};if(tc.window.userTrophies[id].unlocked)tc.window.checkPublicFigureProgress();};
 tc.window.checkPublicFigureProgress();
 for(const id of milestone)assert.equal(tc.window.userTrophies[id].unlocked,tc.window.userTrophies[id].progress>=defs[id].max);
 const before=JSON.stringify(tc.window.userTrophies);tc.window.checkPublicFigureProgress();assert.equal(JSON.stringify(tc.window.userTrophies),before);
}
for(let i=1;i<milestone.length;i++)assert.ok(xp[defs[milestone[i]].type]>=xp[defs[milestone[i-1]].type], 'Level trophy grades must not decrease');
assert.deepEqual(milestone.map(id=>defs[id].type),['bronze','bronze','silver','silver','silver','gold','gold']);
const nonLevelXp=Object.entries(defs).filter(([id,d])=>id!=='platinum'&&!d.optional&&!milestone.includes(id)).reduce((a,[id,d])=>a+xp[d.type],0);
assert.ok(nonLevelXp>=1700);assert.equal(defs.public_figure.optional,undefined);assert.equal(defs.frame_first.type,'bronze');assert.equal(defs.frame_first.max,1);assert.equal(defs.frame_first.optional,undefined);
const server=read(path.join(root,'resources/server/server.js'));
const sc={normalizeTimestampValue:v=>Number.isFinite(Number(v))&&Number(v)>0?Number(v):0,normalizeText:(v,def)=>String(v||def),normalizeThemeColorServer:v=>v,queryDbWithRetry:async(sql,args)=>{assert.equal(args[0],'Tester');return {rows:[{unlocked:args[1]==='level_3'?'true':'false'}]};}};
vm.createContext(sc);
const s0=server.indexOf('const VALID_PROFILE_CARD_STYLES'),s1=server.indexOf('function getPublicProfileSettings',s0);
vm.runInContext(server.slice(s0,s1),sc);
const s2=server.indexOf('function hasRealtimeSettingsPayload'),s3=server.indexOf('function emitPublicProfileBannerUpdate',s2);
vm.runInContext('function getProfileSettingsUpdatedAt(s){return normalizeTimestampValue(s.settingsUpdatedAt)};function getProfileThemeColorUpdatedAt(s){return normalizeTimestampValue(s.themeColorUpdatedAt)};'+server.slice(s2,s3),sc);
(async()=>{
const now=Date.now(),cur={profileAvatarFrame:'bronze',profileAvatarFrameUpdatedAt:now-50,settingsUpdatedAt:now-100,audio:'1'};
assert.equal(await sc.validateIncomingAvatarFrame('Tester',{settingsData:cur},{profileAvatarFrame:'platinum',profileAvatarFrameUpdatedAt:now}),false);
assert.equal(await sc.validateIncomingAvatarFrame('Tester',{settingsData:{}},{profileAvatarFrame:'bronze',profileAvatarFrameUpdatedAt:now}),true);
assert.equal(await sc.validateIncomingAvatarFrame('Tester',{settingsData:cur},{profileAvatarFrame:'none',profileAvatarFrameUpdatedAt:now}),true);
assert.equal(await sc.validateIncomingAvatarFrame('Tester',{settingsData:cur},{profileAvatarFrame:'evil',profileAvatarFrameUpdatedAt:now}),false);
const merge=(incoming,opts={})=>sc.mergeProfileSettingsByTimestamp(cur,incoming,opts);
assert.equal(merge({settingsUpdatedAt:now,audio:'0'}).settingsData.profileAvatarFrame,'bronze');
assert.equal(merge({profileAvatarFrame:'none',profileAvatarFrameUpdatedAt:now}).settingsData.profileAvatarFrame,'none');
assert.equal(merge({profileAvatarFrame:'gold',profileAvatarFrameUpdatedAt:now},{frameRejected:true}).settingsData.profileAvatarFrame,'bronze');
assert.equal(merge({profileAvatarFrame:'gold',profileAvatarFrameUpdatedAt:now-100}).frameRejected,true);
assert.equal(merge({profileAvatarFrame:'bronze',profileAvatarFrameUpdatedAt:now}).settingsData.audio,'1');
console.log('OK: client selection, locked frames, presence-safe attrs, profile design, remote updates, account separation, first-frame trophy exactly once and retroactive hydration, 461 XP thresholds and server validation/merge. Baseline XP before platinum:',nonLevelXp);
})().catch(e=>{console.error(e);process.exit(1)});
