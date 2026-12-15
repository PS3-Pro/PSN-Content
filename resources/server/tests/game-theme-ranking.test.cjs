const fs=require('node:fs'),vm=require('node:vm'),assert=require('node:assert/strict');
const s=fs.readFileSync(require('node:path').resolve(__dirname,'../server.js'),'utf8');
const normalize=s.slice(s.indexOf('function stripGameTechnicalAnnotations('),s.indexOf('function normalizeLiveMetadataTitle('))+s.slice(s.indexOf('function gameThemeSearchTitle('),s.indexOf('function gameThemeRequest('));
const archive=s.slice(s.indexOf('function gameThemeArchiveFlag('),s.indexOf('// Bounded header-only media check'));
const reach=s.slice(s.indexOf('function gameThemeMediaUnavailable('),s.indexOf('async function gameThemeFromArchive('));
const cache=s.slice(s.indexOf('function gameThemeSavedUsable('),s.indexOf('async function gameThemeResolve('));
const lookup=s.slice(s.indexOf('async function gameThemeFromArchive('),s.indexOf('function gameThemeRemember('));
const license='https://creativecommons.org/licenses/by/4.0/';
const file=(title,opts={})=>({name:title+'.mp3',title,source:'original',size:'2100000',length:'180',format:'VBR MP3',...opts});
const album=(title,files,opts={})=>({metadata:{title,mediatype:'audio',licenseurl:license,...opts},files});
const listing=(identifier,title,extra={})=>({identifier,title,mediatype:'audio',...extra});
function run(config){
 const calls=[],cooldowns=[];
 const ctx={URL,URLSearchParams,Date,console,gameThemeProbeMedia:async(url)=>config.statuses?.[url]||'verified',gameThemeProviderReady:()=>true,gameThemeProviderError:x=>cooldowns.push(x),gameThemeCooldownError:x=>new Error(x),gameThemeRequest:async(url,options)=>{
  const u=new URL(url);
  if(u.hostname==='api.deezer.com'){
   calls.push('deezer');
   assert.ok(options.deadline-Date.now()<=1500);
   if(config.deezerError)throw Error('rank failed');
   return{data:config.deezer||[]};
  }
  if(u.pathname==='/advancedsearch.php'){
   const broad=!u.searchParams.get('q').includes('title:"');
   calls.push(broad?'broad':'exact');
   if(config.broadError&&broad)throw Error('timeout');
   return{response:{docs:broad?(config.broad||[]):(config.exact||[])}};
  }
  const id=decodeURIComponent(u.pathname.split('/').pop());calls.push('meta:'+id);
  if(config.failMeta===id)throw Error('archive failed');
  return config.albums?.[id]||{};
 }};
 vm.createContext(ctx);vm.runInContext(normalize+archive+reach+cache+lookup+';globalThis.api={gameThemeFromArchive,gameThemeArchiveIdentity,gameThemeArchiveTrackFiles,gameThemeArchiveTrackTier,gameThemeSavedUsable,gameThemeChooseReachable};',ctx);
 return{api:ctx.api,calls,cooldowns};
}
(async()=>{
 const asc='God of War: Ascension';
 const a=run({exact:[listing('asc-1',asc+' OST')],albums:{'asc-1':album(asc+' OST',[file('Warrior’s Truth'),file('Ascension'),file('Final Battle')])}});
 const x=await a.api.gameThemeFromArchive(asc);
 assert.equal(x.title,'Ascension');assert.deepEqual(a.calls,['exact','meta:asc-1']);
 const b=run({exact:[listing('dmc-3','Devil May Cry 3 OST')],albums:{'dmc-3':album('Devil May Cry 3 OST',[file('Battle A'),file('Devils Never Cry'),file('Battle B')])}});
 assert.equal((await b.api.gameThemeFromArchive('Devil May Cry III')).title,'Devils Never Cry');assert.ok(!b.calls.includes('deezer'));
 const c=run({exact:[listing('sonic-1','Sonic Generations Original Soundtrack')],albums:{'sonic-1':album('Sonic Generations Original Soundtrack',[file('Green Hill Zone'),file('Chemical Plant Zone'),file('Sky Sanctuary Zone')])},deezer:[{title_short:'Chemical Plant Zone',rank:20000,album:{title:'Sonic Generations Original Soundtrack'}},{title_short:'Green Hill Zone',rank:999999,album:{title:'Sonic Adventure 2 Original Soundtrack'}}]});
 assert.equal((await c.api.gameThemeFromArchive('Sonic Generations')).title,'Chemical Plant Zone');assert.deepEqual(c.calls,['exact','meta:sonic-1','deezer','broad']);
 const global=run({exact:[listing('album-one','Synthetic Hero OST'),listing('album-two','Synthetic Hero Soundtrack'),listing('album-three','Synthetic Hero Original Soundtrack')],albums:{
  'album-one':album('Synthetic Hero OST',[file('Wandering'),file('Battle One')]),
  'album-two':album('Synthetic Hero Soundtrack',[file('Opening')]),
  'album-three':album('Synthetic Hero Original Soundtrack',[file('Main Theme')])
 }});
 assert.equal((await global.api.gameThemeFromArchive('Synthetic Hero')).title,'Main Theme');
 assert.ok(global.calls.includes('meta:album-three'));assert.equal(global.calls.filter(x=>x==='deezer').length,1);
 const broadBetter=run({exact:[listing('weak-1','Synthetic Hero OST')],broad:[listing('strong-1','Synthetic Hero Main Theme',{subject:'soundtrack'})],albums:{
 'weak-1':album('Synthetic Hero OST',[file('Wandering')]),
 'strong-1':album('Synthetic Hero Main Theme',[file('Main Theme')],{subject:'soundtrack'})
 }});
 assert.equal((await broadBetter.api.gameThemeFromArchive('Synthetic Hero')).title,'Main Theme');
 const broadFail=run({exact:[listing('weak-1','Synthetic Hero OST')],broadError:true,albums:{'weak-1':album('Synthetic Hero OST',[file('Wandering')])}});
 assert.equal((await broadFail.api.gameThemeFromArchive('Synthetic Hero')).title,'Wandering');
 assert.equal(a.api.gameThemeArchiveIdentity('God of War',{title:'God of War Ascension OST',mediatype:'audio'}),-999);
 assert.ok(a.api.gameThemeArchiveIdentity('God of War',{title:'God of War Complete Original Soundtrack',mediatype:'audio'})>=75);
 const fname=run({exact:[listing('sonic-1','Sonic Generations OST')],albums:{'sonic-1':album('Sonic Generations OST',[file('Green Hill Zone'),file('Artist - Chemical Plant Zone',{name:'02 Chemical Plant Zone.mp3'}),file('End Credits')])},deezer:[{title_short:'Chemical Plant Zone',rank:70000,album:{title:'Sonic Generations OST'}}]});
 assert.equal((await fname.api.gameThemeFromArchive('Sonic Generations')).title,'Artist - Chemical Plant Zone');
 const onlyFiller=run({exact:[listing('filler','Synthetic Hero OST')],albums:{filler:album('Synthetic Hero OST',[file('End Credits'),file('Fanfare'),file('Game Over')])}});
 assert.equal((await onlyFiller.api.gameThemeFromArchive('Synthetic Hero')).found,false);
 const d=run({exact:[],broad:[listing('wrong','God of War III Main Theme'),listing('pod','God of War Ascension Podcast'),listing('good','God of War Ascension - The Marked One',{subject:['soundtrack']})],albums:{good:album('God of War Ascension - The Marked One',[file('The Marked One')],{subject:'soundtrack'})}});
 assert.equal((await d.api.gameThemeFromArchive(asc)).found,true);assert.deepEqual(d.calls,['exact','broad','meta:good']);
 // Archive catalog entries checked 2026-12-15; no playback URL or files copied.
 const docs=[listing('asc-ost-a','God of War: Ascension OST'),listing('asc-ost-b','God of War®: Ascension™ Original Soundtrack'),listing('asc-single','God of War: Ascension - The Marked One')];
 const unlicensed=run({exact:docs,broad:docs,albums:Object.fromEntries(docs.map(d=>[d.identifier,album(d.title,[file('Ascension')],{licenseurl:null})]))});
 const publicMatch=await unlicensed.api.gameThemeFromArchive(asc);assert.equal(publicMatch.found,true);assert.equal(publicMatch.title,'Ascension');assert.ok(publicMatch.url);assert.ok(!unlicensed.calls.includes('deezer'));
 for(const opts of [{'access-restricted-item':'true'},{private:'1'},{is_dark:true},{rights:'No streaming'}]){
  const restricted=run({exact:[docs[0]],albums:{[docs[0].identifier]:album(docs[0].title,[file('Ascension')],{licenseurl:null,...opts})}});
  const result=await restricted.api.gameThemeFromArchive(asc);assert.equal(result.reason,'source_restricted');assert.ok(!('url' in result));
 }
 const privateOnly=run({exact:[docs[0]],albums:{[docs[0].identifier]:album(docs[0].title,[file('Ascension',{private:'yes'})],{licenseurl:null})}});
 assert.equal((await privateOnly.api.gameThemeFromArchive(asc)).reason,'no_browser_compatible_audio');
 const reach=run({statuses:{blocked:'blocked',live:'verified',gone:'missing'}});
 const selected=await reach.api.gameThemeChooseReachable({found:true,provider:'Internet Archive',url:'blocked',alternatives:[{url:'live'},{url:'gone'}]});
 assert.equal(selected.url,'live');assert.ok(!selected.alternatives.some(x=>x.url==='blocked'));
 const denied=await reach.api.gameThemeChooseReachable({found:true,provider:'Internet Archive',url:'blocked'});
 assert.equal(denied.found,false);assert.ok(!('url' in denied));
 const saved=reach.api.gameThemeSavedUsable;
 assert.equal(saved({found:true,availability:'verified'},new Set()),true);
 assert.equal(saved({found:false,reason:'reuse_permission_not_verified'},new Set()),false);
 assert.equal(saved({found:false,archiveDiscovery:'public-v1'},new Set()),true);
 assert.equal(saved({found:false},new Set(['internetarchive'])),true);
 const f=run({exact:[listing('demos','Uncharted 2 Original Soundtrack')],albums:{demos:album('Uncharted 2 Original Soundtrack',[file('Opening',{private:'true'}),file('Main Theme',{source:'derivative',format:'VBR MP3'}),file('SFX')])}});
 assert.equal((await f.api.gameThemeFromArchive('Uncharted 2')).title,'Main Theme');assert.ok(!f.calls.includes('deezer'));
 const g=run({exact:[listing('sonic-1','Sonic Generations OST')],albums:{'sonic-1':album('Sonic Generations OST',[file('Green Hill Zone'),file('Chemical Plant Zone')])},deezerError:true});
 assert.equal((await g.api.gameThemeFromArchive('Sonic Generations')).found,true);assert.ok(g.cooldowns.includes('deezer'));
 const h=run({exact:[listing('missing','Sonic Generations OST')],failMeta:'missing'});await assert.rejects(h.api.gameThemeFromArchive('Sonic Generations'),/incomplete/);
 const lots=Array.from({length:10},(_,i)=>listing('album-'+i,'Sonic Generations OST'));
 const j=run({exact:lots,broad:lots,albums:Object.fromEntries(lots.map(d=>[d.identifier,album(d.title,[],{licenseurl:null})]))});assert.equal((await j.api.gameThemeFromArchive('Sonic Generations')).found,false);assert.equal(j.calls.filter(x=>x.startsWith('meta:')).length,6);assert.ok(!j.calls.includes('broad'));
 const video=run({exact:[listing('blood','007 Blood Stone Original Soundtrack',{mediatype:'movies'})],albums:{blood:album('007 Blood Stone Original Soundtrack',[{name:'theme.mp4',size:4000000,source:'original'}],{mediatype:'movies'})}});assert.equal((await video.api.gameThemeFromArchive('007 Blood Stone')).mediaType,'video');
 assert.equal(a.api.gameThemeArchiveIdentity(asc,{title:'Ascension',subject:'soundtrack'}),-999);
 console.log('PASS: cross-album winner, broad fallback, named sequel guard, filename rank, filler exclusion; Ascension theme in licensed fixture; preserved DMC3; Deezer tie and wrong sequel rejection; fallback; missing-license public Ascension accepted; restricted/private and denied URLs rejected; lazy negative-cache refresh; private file and MP3 derivative; ranking fallback; metadata failure; six-item cap; licensed 007 video');
})().catch(e=>{console.error(e);process.exitCode=1});
