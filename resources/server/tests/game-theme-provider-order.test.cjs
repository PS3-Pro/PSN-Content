const fs=require('node:fs'),vm=require('node:vm'),assert=require('node:assert/strict');
const s=fs.readFileSync(require('node:path').resolve(__dirname,'../server.js'),'utf8');
const foreign=s.slice(s.indexOf('function gameThemeArchiveForeignMenu('),s.indexOf('function gameThemeArchiveTrackTier('));
const resolve=s.slice(s.indexOf('function gameThemeSavedUsable('),s.indexOf("app.options('/api/game-theme'"));
const track=provider=>({ok:true,found:true,provider,url:'https://example.test/'+provider+'.mp3',title:'Synthetic Theme'});
async function run({archive=null,audius=null,saved=null,skip=new Set()}={}){
 const calls=[],writes=[],repairs=[];
 const ctx={gameThemeMemory:new Map(),gameThemePending:new Map(),gameThemeRepairCooldown:new Map(),
  gameThemeActiveLookups:0,DB_READ_ADMISSION_ENABLED:false,pool:{waitingCount:0,idleCount:1,totalCount:1},PG_POOL_MAX:5,
  queryDbWithRetry:async()=>({rows:saved?[{payload:saved,expires_at:new Date(Date.now()+600000).toISOString()}]:[]}),
  queryOptionalMediaCache:async x=>{writes.push(x);return{rowCount:1}},
  gameThemePersistRepair:(key,entry)=>{repairs.push(entry.repairWrite)},gameThemeRemember:(key,result,ttl)=>{ctx.gameThemeMemory.set(key,{result,expires:Date.now()+(ttl||600000)});return result},
  gameThemeCanonicalGameTitle:x=>x,gameThemeProviderReady:()=>true,gameThemeSourceStatus:()=> 'temporarily_unavailable',
  gameThemeFromArchive:async()=>{calls.push('archive');if(archive instanceof Error)throw archive;return archive},
  gameThemeFromAudius:async()=>{calls.push('audius');if(audius instanceof Error)throw audius;return audius},
  gameThemeChooseReachable:async x=>({...x,availability:'verified'}),GAME_THEME_MISS_TTL:600000};
 vm.createContext(ctx);vm.runInContext(foreign+resolve+';globalThis.resolve=gameThemeResolve;',ctx);
 return {result:await ctx.resolve('Synthetic Game','key',skip),calls,writes,repairs};
}
(async()=>{
 const both=await run({archive:track('Internet Archive'),audius:track('Audius')});
 assert.deepEqual(both.calls,['archive']);assert.equal(both.result.provider,'Internet Archive');
 assert.equal(both.result.archiveDiscovery,'identity-rank-v2');
 const fallback=await run({audius:track('Audius')});
 assert.deepEqual(fallback.calls,['archive','audius']);assert.equal(fallback.result.provider,'Audius');
 const offline=await run({archive:new Error('timeout'),audius:track('Audius')});
 assert.deepEqual(offline.calls,['archive','audius']);assert.equal(offline.result.found,true);
 const miss=await run({archive:{ok:true,found:false,reason:'no_browser_compatible_audio'}});
 assert.deepEqual(miss.calls,['archive','audius']);assert.equal(miss.result.reason,'no_browser_compatible_audio');
 const retry=await run({archive:new Error('timeout')});
 assert.equal(retry.result.retry,true);assert.equal(retry.writes.length,0);
 const skipArchive=await run({archive:track('Internet Archive'),audius:track('Audius'),skip:new Set(['internetarchive'])});
 assert.deepEqual(skipArchive.calls,['audius']);assert.equal(skipArchive.result.provider,'Audius');
 const cached=await run({archive:track('Internet Archive'),saved:{...track('Audius'),availability:'verified'}});
 assert.deepEqual(cached.calls,[]);assert.equal(cached.result.provider,'Audius');assert.equal(cached.writes.length,0);
 const cachedMenu={...track('Internet Archive'),title:'Main Menu - The Nathan Drake Collection',url:'https://example.test/wrong.mp3',availability:'verified'};
 const fixedMenu=await run({archive:track('Internet Archive'),saved:cachedMenu});
 assert.deepEqual(fixedMenu.calls,['archive']);assert.equal(fixedMenu.result.title,'Synthetic Theme');assert.equal(fixedMenu.repairs[0].previous,JSON.stringify(cachedMenu));
 const noReplacement=await run({saved:cachedMenu});assert.equal(noReplacement.result.found,false);assert.equal(noReplacement.result.retry,true);assert.equal(noReplacement.writes.length,0);
 const oldMiss=await run({archive:{ok:true,found:false,reason:'no_browser_compatible_audio'},saved:{ok:true,found:false,reason:'no_playable_theme',archiveDiscovery:'six-search-v1'}});
 assert.deepEqual(oldMiss.calls,['archive','audius']);assert.match(oldMiss.writes[0].text,/game_theme_cache.payload->>'found'='false'/);
 console.log('PASS: Archive-first short circuit, Audius fallback, provider outage, miss diagnostic, skips, positive cache and old-miss refresh.');
})().catch(e=>{console.error(e);process.exitCode=1});
