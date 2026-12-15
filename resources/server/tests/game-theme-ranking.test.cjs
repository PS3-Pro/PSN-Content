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
 const calls=[],cooldowns=[],queries=[];
 let activeListings=0,maxListings=0;
 const ctx={URL,URLSearchParams,Date,console,gameThemeProbeMedia:async(url)=>config.statuses?.[url]||'verified',gameThemeProviderReady:()=>true,gameThemeProviderError:x=>cooldowns.push(x),gameThemeCooldownError:x=>new Error(x),gameThemeRequest:async(url,options)=>{
  const u=new URL(url);
  if(u.hostname==='api.deezer.com'){
   calls.push('deezer');
   assert.ok(options.deadline-Date.now()<=1500);
   if(config.deezerError||(config.deezerFirstError&&!u.searchParams.get('q').endsWith(' soundtrack')))throw Error('rank failed');
   return{data:config.deezer||[]};
  }
  if(u.pathname==='/advancedsearch.php'){
   const index=queries.length;
   const q=u.searchParams.get('q');
   queries.push(q);calls.push(index===0?'exact':'broad');
   activeListings++;maxListings=Math.max(maxListings,activeListings);
   try{
    await Promise.resolve();
    assert.ok(Number(u.searchParams.get('rows'))<=(index===0?40:20));
    if(config.failListings?.includes(index)||(config.broadError&&index>0))throw Error('timeout');
    return{response:{docs:config.queryDocs?.[index]||(index===0?(config.exact||[]):(config.broad||[]))}};
   }finally{activeListings--;}
  }
  const id=decodeURIComponent(u.pathname.split('/').pop());calls.push('meta:'+id);
  if(config.failMeta===id)throw Error('archive failed');
  return config.albums?.[id]||{};
 }};
 vm.createContext(ctx);vm.runInContext(normalize+archive+reach+cache+lookup+';globalThis.api={gameThemeFromArchive,gameThemeArchiveIdentity,gameThemeArchiveTrackFiles,gameThemeArchiveTrackTier,gameThemeSavedUsable,gameThemeChooseReachable};',ctx);
 return{api:ctx.api,calls,cooldowns,queries,get maxListings(){return maxListings}};
}
(async()=>{
 const asc='God of War: Ascension';
 const searches=['exact','broad','broad','broad','broad','broad'];
 const a=run({exact:[listing('asc-1',asc+' OST')],albums:{'asc-1':album(asc+' OST',[file('Warrior’s Truth'),file('Ascension'),file('Final Battle')])}});
 const x=await a.api.gameThemeFromArchive(asc);
 assert.equal(x.title,'Ascension');assert.deepEqual(a.calls,[...searches,'meta:asc-1']);assert.equal(new Set(a.queries).size,6);assert.equal(a.maxListings,3);
 const mgsName='Metal Gear Solid 4: Guns of the Patriots';
 const mgsAlbum='METAL GEAR SOLID 4 GUNS OF THE PATRIOTS ORIGINAL SOUNDTRACK';
 assert.ok(a.api.gameThemeArchiveIdentity(mgsName,{title:mgsAlbum,mediatype:'audio',subject:'Original Soundtrack'})>=75);
 assert.ok(a.api.gameThemeArchiveIdentity('Metal Gear Solid 4',{title:'MGS4 Promo Soundtrack',mediatype:'audio'})>=75);
 assert.equal(a.api.gameThemeArchiveIdentity('Metal Gear Solid 3',{title:mgsAlbum,mediatype:'audio'}),-999);
 const mgs=run({exact:[listing('mgs4-ost',mgsAlbum)],albums:{'mgs4-ost':album(mgsAlbum,[
   file('Old Snake',{name:'CD1/01. Old Snake.flac',format:'Flac',source:'original',size:17000000}),
   file('Old Snake',{name:'CD1/01. Old Snake.mp3',format:'VBR MP3',source:'derivative',size:5200000}),
   file('Love Theme',{name:'CD1/02. Love Theme.flac',format:'Flac',source:'original',size:35000000})
 ])},deezer:[{title_short:'Old Snake',rank:100000,album:{title:mgsAlbum}}],deezerFirstError:true});
 const matchMgs=await mgs.api.gameThemeFromArchive(mgsName);
 assert.equal(matchMgs.title,'Old Snake');assert.ok(matchMgs.url.endsWith('.mp3'));assert.ok(!matchMgs.alternatives.some(x=>x.title==='Old Snake'));assert.ok(!mgs.cooldowns.includes('deezer'));assert.ok(mgs.queries.some(q=>q.includes('MGS4')));
 const titleTheme=run({exact:[listing('mgs4-ost',mgsAlbum)],albums:{'mgs4-ost':album(mgsAlbum,[file('Old Snake'),file('Guns of the Patriots')])}});
 assert.equal((await titleTheme.api.gameThemeFromArchive(mgsName)).title,'Guns of the Patriots');
 const fallbackOrder=run({exact:[listing('first-ost','Synthetic Hero OST')],albums:{'first-ost':album('Synthetic Hero OST',[file('First Track'),file('Love Theme')])}});
 assert.equal((await fallbackOrder.api.gameThemeFromArchive('Synthetic Hero')).title,'First Track');
 const format=run({exact:[listing('format-ost','Synthetic Hero OST')],albums:{'format-ost':album('Synthetic Hero OST',[
   file('Wandering'),file('Main Theme',{name:'Main Theme.flac',format:'Flac',source:'original',size:12000000}),
   file('Main Theme',{name:'Main Theme.mp3',format:'VBR MP3',source:'derivative',size:3000000})
 ])}});
 const formatMatch=await format.api.gameThemeFromArchive('Synthetic Hero');assert.equal(formatMatch.title,'Main Theme');assert.ok(formatMatch.url.endsWith('.mp3'));assert.equal(formatMatch.alternatives.filter(x=>x.title==='Main Theme').length,0);
 const onlyFlac=run({exact:[listing('flac-ost','Synthetic Hero OST')],albums:{'flac-ost':album('Synthetic Hero OST',[file('Main Theme',{name:'Main Theme.flac',format:'Flac',size:12000000})])}});
 assert.ok((await onlyFlac.api.gameThemeFromArchive('Synthetic Hero')).url.endsWith('.flac'));
 const menu=run({exact:[listing('uncharted-ost',"Uncharted Drake's Fortune OST")],albums:{'uncharted-ost':album("Uncharted Drake's Fortune OST",[file('Main Menu - The Nathan Drake Collection'),file('Opening Theme'),file('Main Menu')])}});
 assert.equal((await menu.api.gameThemeFromArchive("Uncharted: Drake's Fortune")).title,'Opening Theme');
 const b=run({exact:[listing('dmc-3','Devil May Cry 3 OST')],albums:{'dmc-3':album('Devil May Cry 3 OST',[file('Battle A'),file('Devils Never Cry'),file('Battle B')])}});
 assert.equal((await b.api.gameThemeFromArchive('Devil May Cry III')).title,'Devils Never Cry');assert.ok(!b.calls.includes('deezer'));
 const c=run({exact:[listing('sonic-1','Sonic Generations Original Soundtrack')],albums:{'sonic-1':album('Sonic Generations Original Soundtrack',[file('Green Hill Zone'),file('Chemical Plant Zone'),file('Sky Sanctuary Zone')])},deezer:[{title_short:'Chemical Plant Zone',rank:20000,album:{title:'Sonic Generations Original Soundtrack'}},{title_short:'Green Hill Zone',rank:999999,album:{title:'Sonic Adventure 2 Original Soundtrack'}}]});
 assert.equal((await c.api.gameThemeFromArchive('Sonic Generations')).title,'Chemical Plant Zone');assert.deepEqual(c.calls,[...searches,'meta:sonic-1','deezer','deezer']);
 const global=run({exact:[listing('album-one','Synthetic Hero OST'),listing('album-two','Synthetic Hero Soundtrack'),listing('album-three','Synthetic Hero Original Soundtrack')],albums:{
  'album-one':album('Synthetic Hero OST',[file('Wandering'),file('Battle One')]),
  'album-two':album('Synthetic Hero Soundtrack',[file('Opening')]),
  'album-three':album('Synthetic Hero Original Soundtrack',[file('Main Theme')])
 }});
 assert.equal((await global.api.gameThemeFromArchive('Synthetic Hero')).title,'Main Theme');
 assert.ok(global.calls.includes('meta:album-three'));assert.equal(global.calls.filter(x=>x==='deezer').length,2);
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
 assert.equal((await d.api.gameThemeFromArchive(asc)).found,true);assert.deepEqual(d.calls,[...searches,'meta:good']);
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
 assert.equal(saved({found:false,archiveDiscovery:'public-v1'},new Set()),false);
 assert.equal(saved({found:false,archiveDiscovery:'six-search-v1'},new Set()),false);
 assert.equal(saved({found:false,archiveDiscovery:'identity-rank-v2'},new Set()),true);
 assert.equal(saved({found:false},new Set(['internetarchive'])),true);
 const f=run({exact:[listing('demos','Uncharted 2 Original Soundtrack')],albums:{demos:album('Uncharted 2 Original Soundtrack',[file('Opening',{private:'true'}),file('Main Theme',{source:'derivative',format:'VBR MP3'}),file('SFX')])}});
 assert.equal((await f.api.gameThemeFromArchive('Uncharted 2')).title,'Main Theme');assert.ok(!f.calls.includes('deezer'));
 const g=run({exact:[listing('sonic-1','Sonic Generations OST')],albums:{'sonic-1':album('Sonic Generations OST',[file('Green Hill Zone'),file('Chemical Plant Zone')])},deezerError:true});
 assert.equal((await g.api.gameThemeFromArchive('Sonic Generations')).found,true);assert.ok(g.cooldowns.includes('deezer'));
 const h=run({exact:[listing('missing','Sonic Generations OST')],failMeta:'missing'});await assert.rejects(h.api.gameThemeFromArchive('Sonic Generations'),/incomplete/);
 const lots=Array.from({length:10},(_,i)=>listing('album-'+i,'Sonic Generations OST'));
 const j=run({exact:lots,broad:lots,albums:Object.fromEntries(lots.map(d=>[d.identifier,album(d.title,[],{licenseurl:null})]))});assert.equal((await j.api.gameThemeFromArchive('Sonic Generations')).found,false);assert.equal(j.calls.filter(x=>x.startsWith('meta:')).length,6);assert.equal(j.queries.length,6);
 const sixth=run({queryDocs:[[],[],[],[],[],[listing('last-query','Synthetic Hero OST')]],albums:{'last-query':album('Synthetic Hero OST',[file('Main Theme')])}});
 assert.equal((await sixth.api.gameThemeFromArchive('Synthetic Hero')).title,'Main Theme');assert.deepEqual(sixth.calls,[...searches,'meta:last-query']);
 const crowded=Array.from({length:6},(_,i)=>listing('crowd-'+i,'Synthetic Hero OST'));
 const crowdedTheme=run({queryDocs:[crowded,[],[],[],[],[listing('exact-theme','Synthetic Hero Main Theme',{subject:'soundtrack'})]],albums:{
  ...Object.fromEntries(crowded.map(d=>[d.identifier,album(d.title,[file('Wandering')])])),
  'exact-theme':album('Synthetic Hero Main Theme',[file('Main Theme')],{subject:'soundtrack'})
 }});
 assert.equal((await crowdedTheme.api.gameThemeFromArchive('Synthetic Hero')).title,'Main Theme');assert.equal(crowdedTheme.calls.filter(x=>x.startsWith('meta:')).length,6);
 const dedupe=run({queryDocs:Array.from({length:6},()=>[listing('same-item','Synthetic Hero OST')]),albums:{'same-item':album('Synthetic Hero OST',[file('Main Theme')])}});
 assert.equal((await dedupe.api.gameThemeFromArchive('Synthetic Hero')).found,true);assert.equal(dedupe.calls.filter(x=>x==='meta:same-item').length,1);
 const partial=run({failListings:[0,1,2,3,4]});await assert.rejects(partial.api.gameThemeFromArchive('Synthetic Hero'),/incomplete/);
 const total=run({failListings:[0,1,2,3,4,5]});await assert.rejects(total.api.gameThemeFromArchive('Synthetic Hero'),/incomplete/);
 const video=run({exact:[listing('blood','007 Blood Stone Original Soundtrack',{mediatype:'movies'})],albums:{blood:album('007 Blood Stone Original Soundtrack',[{name:'theme.mp4',size:4000000,source:'original'}],{mediatype:'movies'})}});assert.equal((await video.api.gameThemeFromArchive('007 Blood Stone')).mediaType,'video');
 assert.equal(a.api.gameThemeArchiveIdentity(asc,{title:'Ascension',subject:'soundtrack'}),-999);
 console.log('PASS: numbered subtitle, compact abbreviation, cross-format dedup, FLAC fallback, compilation menu, partial Deezer; six distinct queries, concurrency cap, sixth-only discovery, deduplication, partial/total failures, cross-album winner, broad fallback, named sequel guard, filename rank, filler exclusion; Ascension theme in licensed fixture; preserved DMC3; Deezer tie and wrong sequel rejection; fallback; missing-license public Ascension accepted; restricted/private and denied URLs rejected; lazy negative-cache refresh; private file and MP3 derivative; ranking fallback; metadata failure; six-item cap; licensed 007 video');
})().catch(e=>{console.error(e);process.exitCode=1});
