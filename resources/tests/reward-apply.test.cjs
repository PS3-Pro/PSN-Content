const assert=require('node:assert/strict'),fs=require('node:fs'),vm=require('node:vm'),path=require('node:path');
const root=path.resolve(__dirname,'../..'),modern=fs.readFileSync(path.join(root,'files/website/modern.html'),'utf8');
const script=fs.readFileSync(path.join(root,'files/website',modern.match(/modern-assets\/trophies\.[0-9a-f]{8}\.js/)[0]),'utf8');
const source=script.slice(script.indexOf('const psnRewardApplyLabels'),script.indexOf('let rewardsRevealPrepToken'))+script.slice(script.indexOf('window.applyRewardAvatar = function'));
const make=(kind,value)=>({dataset:{rewardApplyKind:kind,rewardApplyValue:value},classes:new Set(),attrs:{},classList:{toggle(key,enabled){if(enabled)this.owner.classes.add(key);else this.owner.classes.delete(key)}},setAttribute(key,value){this.attrs[key]=value},innerHTML:''});
const buttons=[make('frame','bronze'),make('frame','silver'),make('avatar','a'),make('avatar','b'),make('banner','matrix'),make('banner','lovely'),make('theme','rgb')];
for(const b of buttons)b.classList.owner=b;
const [bronze,silver,a,b,matrix,lovely,rgb]=buttons;
let visible=true,session=1,account='Tester',frame='none',banner='default',avatar='',theme='#0070cc',serial=0,clicks=0,success=0,commits=0,failFrame=false;
const timers=new Map();
const storage={getItem(key){if(key==='psn_username')return account;if(key===account+'_psn_avatar')return avatar;if(key===account+'_psn_theme_color')return theme;return null;}};
const ctx={window:{},localStorage:storage,document:{getElementById:()=>({querySelectorAll:()=>buttons})},psnIsViewVisible:()=>visible,
capturePsnAccountSession:()=>session,isPsnAccountSessionCurrent:x=>x===session,readProfileCardStyleLocalValue:()=>banner,normalizeSystemTheme:x=>x,
setTimeout(fn){timers.set(++serial,fn);return serial},clearTimeout(id){timers.delete(id)},playUiClick:()=>clicks++,playUiSuccess:()=>success++,
updateMyAvatar:x=>{avatar=x;commits++;ctx.window.syncPsnRewardApplyButtons('avatar')},setProfileCardStyle:x=>{banner=x;commits++;ctx.window.syncPsnRewardApplyButtons('banner')},console};
ctx.window.PSNAvatarFrames={selected:()=>frame,save(x){if(failFrame)return false;frame=x;commits++;ctx.window.syncPsnRewardApplyButtons('frame');return true;}};
let resolveTheme;ctx.window.commitRewardSystemTheme=()=>new Promise(resolve=>{resolveTheme=resolve;});
vm.createContext(ctx);vm.runInContext(source,ctx);
const flush=()=>{for(const [id,fn] of [...timers]){timers.delete(id);fn();}};
const click=(handler,button,value)=>ctx.window[handler](button,value,{stopPropagation(){}});
const state=(button,value)=>{assert.equal(button.dataset.rewardApplyState,value);assert.equal(button.classes.has('applied'),value==='applied');assert.equal(button.classes.has('applying'),value==='applying');assert.equal(button.attrs['aria-pressed'],String(value==='applied'));};
(async()=>{
ctx.window.syncPsnRewardApplyButtons();
state(bronze,'idle');state(silver,'idle');
click('applyRewardAvatarFrame',bronze,'bronze');assert.equal(frame,'bronze');state(bronze,'applying');
click('applyRewardAvatarFrame',silver,'silver');assert.equal(frame,'silver');state(bronze,'idle');state(silver,'applying');
flush();state(silver,'applied');state(bronze,'idle');assert.equal(timers.size,0);
click('applyRewardAvatarFrame',silver,'silver');assert.equal(commits,2);state(silver,'applied');
failFrame=true;click('applyRewardAvatarFrame',bronze,'bronze');state(bronze,'idle');state(silver,'applied');failFrame=false;
click('applyRewardAvatar',a,'a');flush();state(a,'applied');state(silver,'applied');
click('applyRewardAvatar',b,'b');flush();state(a,'idle');state(b,'applied');
click('applyRewardProfileBanner',matrix,'matrix');flush();state(matrix,'applied');state(b,'applied');
click('applyRewardProfileBanner',lovely,'lovely');flush();state(matrix,'idle');state(lovely,'applied');
click('applyRewardSystemTheme',rgb,'rgb');state(rgb,'applying');assert.equal(theme,'#0070cc');resolveTheme(false);await Promise.resolve();state(rgb,'idle');
click('applyRewardSystemTheme',rgb,'rgb');theme='rgb';resolveTheme(true);await Promise.resolve();flush();state(rgb,'applied');
frame='none';ctx.window.syncPsnRewardApplyButtons('frame');state(silver,'idle');
visible=false;frame='bronze';ctx.window.syncPsnRewardApplyButtons('frame');state(bronze,'idle');visible=true;ctx.window.syncPsnRewardApplyButtons();state(bronze,'applied');
click('applyRewardAvatarFrame',silver,'silver');session++;account='Other';frame='none';avatar='';banner='default';theme='#0070cc';ctx.window.syncPsnRewardApplyButtons();flush();
for(const button of buttons)state(button,'idle');
assert.ok(clicks>0);assert.ok(success>0);console.log('OK: exclusive per category, rapid switches, immediate commit, green state class, duplicate no-op, rejected frame/async theme, external change, hidden/reopen, session isolation');
})().catch(e=>{console.error(e);process.exit(1)});
