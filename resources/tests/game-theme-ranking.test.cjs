const fs=require('node:fs'),vm=require('node:vm'),assert=require('node:assert/strict');
const s=fs.readFileSync(require('node:path').resolve(__dirname,'../server/server.js'),'utf8');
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
 let activeListings=0,maxListings=0,activeRanks=0,metadataDuringRank=false;
 const probes=[];
 const ctx={URL,URLSearchParams,Date,console,gameThemeProbeMedia:async(url)=>{probes.push(url);return config.statuses?.[url]||'verified'},gameThemeProviderReady:()=>true,gameThemeProviderError:x=>cooldowns.push(x),gameThemeCooldownError:x=>new Error(x),gameThemeRequest:async(url,options)=>{
  const u=new URL(url);
  if(u.hostname==='api.deezer.com'){
   calls.push('deezer');
   assert.ok(options.deadline-Date.now()<=1500);
   activeRanks++;
   try {
    await Promise.resolve();
    if(config.deezerError||(config.deezerFirstError&&!u.searchParams.get('q').endsWith(' soundtrack')))throw Error('rank failed');
    return{data:config.deezer||[]};
   } finally {activeRanks--}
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
  if(activeRanks)metadataDuringRank=true;
  if(config.failMeta===id)throw Error('archive failed');
  return config.albums?.[id]||{};
 }};
 vm.createContext(ctx);vm.runInContext(normalize+archive+reach+cache+lookup+';globalThis.api={gameThemeFromArchive,gameThemeArchiveIdentity,gameThemeArchiveTrackFiles,gameThemeArchiveTrackTier,gameThemeSavedUsable,gameThemeChooseReachable};',ctx);
 return{api:ctx.api,calls,cooldowns,queries,probes,get metadataDuringRank(){return metadataDuringRank},get maxListings(){return maxListings}};
}
(async()=>{
 const asc='God of War: Ascension';
 const searches=['exact','broad','broad','broad','broad','broad'];
 const a=run({exact:[listing('asc-1',asc+' OST')],albums:{'asc-1':album(asc+' OST',[file('Warrior’s Truth'),file('Ascension'),file('Final Battle')])}});
 const x=await a.api.gameThemeFromArchive(asc);
 assert.equal(x.title,'Ascension');assert.deepEqual(a.calls,[...searches,'deezer','deezer','meta:asc-1']);assert.equal(new Set(a.queries).size,6);assert.equal(a.maxListings,3);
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
 const catalogTitle='The Music of Grand Theft Auto IV (5239936)';
 const gta='Grand Theft Auto IV';
 assert.ok(a.api.gameThemeArchiveIdentity(gta,{title:catalogTitle,mediatype:'audio'})>=75);
 assert.equal(a.api.gameThemeArchiveIdentity('Grand Theft Auto V',{title:catalogTitle,mediatype:'audio'}),-999);
 assert.equal(a.api.gameThemeArchiveIdentity(gta,{title:'Grand Theft Auto V OST (5239936)',mediatype:'audio'}),-999);
 assert.equal(a.api.gameThemeArchiveIdentity(gta,{title:'Grand Theft Auto IV (5) OST',mediatype:'audio'}),-999);
 const gtaAlbums=run({exact:[listing('radio','Vladivostok FM - Music From and Inspired by Grand Theft Auto IV'),listing('catalog-ost',catalogTitle)],albums:{
  radio:album('Vladivostok FM - Music From and Inspired by Grand Theft Auto IV',[file('Liberty City: The Invasion')]),
  'catalog-ost':album(catalogTitle,[file('Soviet Connection (Theme from Grand Theft Auto IV)'),file('Dirty New Yorker')])
 }});
 assert.equal((await gtaAlbums.api.gameThemeFromArchive(gta)).title,'Soviet Connection (Theme from Grand Theft Auto IV)');
 const rdr=run({exact:[listing('rdr-ost','Red Dead Redemption Soundtrack')],albums:{
   'rdr-ost':album('Red Dead Redemption Soundtrack',[file('Born Unto Trouble'),file('(Theme From) Red Dead Redemption')])
 }});
 assert.equal((await rdr.api.gameThemeFromArchive('Red Dead Redemption')).title,'(Theme From) Red Dead Redemption');
 assert.equal(a.api.gameThemeArchiveTrackTier('(Theme From) Red Dead Redemption','Red Dead Redemption',220),1);
 assert.notEqual(a.api.gameThemeArchiveTrackTier('(Theme From) Red Dead Redemption 2','Red Dead Redemption',220),1);
 const sonicShort=run({exact:[listing('sonic-ost','Sonic Generations Complete Video Game Soundtrack')],albums:{
  'sonic-ost':album('Sonic Generations Complete Video Game Soundtrack',[file('Opening Demo',{length:'41.76'}),file('Theme of Sonic Generations',{length:'21.21',size:564285}),file('Theme of Sonic Generations (Short Ver.)',{length:'12.75'}),file('Short Main Theme',{length:'20'})])
 }});
 const shortTheme=await sonicShort.api.gameThemeFromArchive('Sonic Generations');
 assert.equal(shortTheme.title,'Theme of Sonic Generations');
 assert.equal(a.api.gameThemeArchiveTrackTier('Short Main Theme','Sonic Generations',20),6);
 assert.equal(a.api.gameThemeArchiveTrackTier('Theme of Sonic Generations','Sonic Generations',10),6);
 const mixed='Sonic Pocket Adventure/Sonic Generations OST - Chaotic Sanctuary Zone (Modern)';
 assert.equal(a.api.gameThemeArchiveIdentity('Sonic Generations',{title:mixed,mediatype:'audio'}),-999);
 assert.equal(a.api.gameThemeArchiveTrackTier(mixed,'Sonic Generations',180),6);
 assert.ok(a.api.gameThemeArchiveIdentity('Sonic Generations',{title:'Sonic Generations / Original Soundtrack',mediatype:'audio'})>=75);
 assert.ok(a.api.gameThemeArchiveIdentity('Metal Gear Solid 4',{title:'MGS4 / Metal Gear Solid IV OST',mediatype:'audio'})>=75);
 const mixedAlbum=run({exact:[listing('mixed-sonic',mixed),listing('real-sonic','Sonic Generations OST')],albums:{
  'mixed-sonic':album(mixed,[file(mixed)]),
  'real-sonic':album('Sonic Generations OST',[file('Theme of Sonic Generations',{length:'21.21',size:564285})])
 }});
 assert.equal((await mixedAlbum.api.gameThemeFromArchive('Sonic Generations')).title,'Theme of Sonic Generations');
 assert.ok(!mixedAlbum.calls.includes('meta:mixed-sonic'));
 const journey='Journey';
 assert.equal(a.api.gameThemeArchiveIdentity(journey,{title:'The Longest Journey OST',mediatype:'audio'}),-999);
 assert.equal(a.api.gameThemeArchiveIdentity(journey,{title:'Care Bears: Journey To Joke-A-Lot (Remastered Soundtrack)',mediatype:'audio'}),-999);
 assert.ok(a.api.gameThemeArchiveIdentity(journey,{title:'Journey Original Video Game Soundtrack (2012)',mediatype:'audio'})>=75);
 assert.ok(a.api.gameThemeArchiveIdentity('LittleBigPlanet',{title:'LittleBigPlanet (PS3) Soundtrack 2008',mediatype:'audio'})>=75);
 const journeyResult=run({exact:[listing('wrong-journey','The Longest Journey OST'),listing('right-journey','Journey Original Video Game Soundtrack')],albums:{
  'wrong-journey':album('The Longest Journey OST',[file('Main Theme')]),
  'right-journey':album('Journey Original Video Game Soundtrack',[file('Nascence')])
 }});
 assert.equal((await journeyResult.api.gameThemeFromArchive(journey)).title,'Nascence');
 assert.ok(!journeyResult.calls.includes('meta:wrong-journey'));assert.ok(journeyResult.queries[0].includes('title:"Journey soundtrack"'));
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
 assert.equal((await c.api.gameThemeFromArchive('Sonic Generations')).title,'Chemical Plant Zone');assert.deepEqual(c.calls,[...searches,'deezer','deezer','meta:sonic-1']);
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
 const evidence=run({exact:[listing('desc-only','God of War Ascension - The Marked One',{description:'God of War Ascension original soundtrack.',creator:'Tyler Bates',collection:['videogame_music']})],albums:{
  'desc-only':album('God of War Ascension - The Marked One',[file('The Marked One')],{description:'God of War Ascension original soundtrack.',creator:'Tyler Bates',collection:['videogame_music']})
 }});
 assert.equal((await evidence.api.gameThemeFromArchive(asc)).title,'The Marked One');
 assert.ok(evidence.metadataDuringRank,'Deezer request must be in flight while fetching Archive metadata');
 const baseScore=a.api.gameThemeArchiveIdentity(asc,{title:asc+' OST',mediatype:'audio'});
 const richScore=a.api.gameThemeArchiveIdentity(asc,{title:asc+' OST',mediatype:'audio',creator:'Tyler Bates',collection:'videogame_music',description:'God of War Ascension original soundtrack.'});
 assert.ok(richScore>baseScore&&richScore-baseScore<=16);
 assert.equal(a.api.gameThemeArchiveIdentity(asc,{title:'God of War 3 OST',description:'God of War Ascension original soundtrack',creator:'Tyler Bates',collection:'vgm'}),-999);
 assert.equal(a.api.gameThemeArchiveIdentity(asc,{title:asc+' - The Marked One',description:'God of War III soundtrack',creator:'Tyler Bates',collection:'vgm'}),-999);
 assert.equal(a.api.gameThemeArchiveIdentity(asc,{title:'The Marked One',description:'God of War Ascension original soundtrack',creator:'Tyler Bates'}),-999);
 const broadFail=run({exact:[listing('weak-1','Synthetic Hero OST')],broadError:true,albums:{'weak-1':album('Synthetic Hero OST',[file('Wandering')])}});
 assert.equal((await broadFail.api.gameThemeFromArchive('Synthetic Hero')).title,'Wandering');
 assert.equal(a.api.gameThemeArchiveIdentity('God of War',{title:'God of War Ascension OST',mediatype:'audio'}),-999);
 assert.ok(a.api.gameThemeArchiveIdentity('God of War',{title:'God of War Complete Original Soundtrack',mediatype:'audio'})>=75);
 const fname=run({exact:[listing('sonic-1','Sonic Generations OST')],albums:{'sonic-1':album('Sonic Generations OST',[file('Green Hill Zone'),file('Artist - Chemical Plant Zone',{name:'02 Chemical Plant Zone.mp3'}),file('End Credits')])},deezer:[{title_short:'Chemical Plant Zone',rank:70000,album:{title:'Sonic Generations OST'}}]});
 assert.equal((await fname.api.gameThemeFromArchive('Sonic Generations')).title,'Artist - Chemical Plant Zone');
 const onlyFiller=run({exact:[listing('filler','Synthetic Hero OST')],albums:{filler:album('Synthetic Hero OST',[file('End Credits'),file('Fanfare'),file('Game Over')])}});
 assert.equal((await onlyFiller.api.gameThemeFromArchive('Synthetic Hero')).found,false);
 const d=run({exact:[],broad:[listing('wrong','God of War III Main Theme'),listing('pod','God of War Ascension Podcast'),listing('good','God of War Ascension - The Marked One',{subject:['soundtrack']})],albums:{good:album('God of War Ascension - The Marked One',[file('The Marked One')],{subject:'soundtrack'})}});
 assert.equal((await d.api.gameThemeFromArchive(asc)).found,true);assert.deepEqual(d.calls,[...searches,'deezer','deezer','meta:good']);
 // Archive catalog entries checked 2026-12-15; no playback URL or files copied.
 const docs=[listing('asc-ost-a','God of War: Ascension OST'),listing('asc-ost-b','God of War®: Ascension™ Original Soundtrack'),listing('asc-single','God of War: Ascension - The Marked One')];
 const unlicensed=run({exact:docs,broad:docs,albums:Object.fromEntries(docs.map(d=>[d.identifier,album(d.title,[file('Ascension')],{licenseurl:null})]))});
 const publicMatch=await unlicensed.api.gameThemeFromArchive(asc);assert.equal(publicMatch.found,true);assert.equal(publicMatch.title,'Ascension');assert.ok(publicMatch.url);assert.equal(unlicensed.calls.filter(x=>x==='deezer').length,2);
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
 const crossAlbum=run({statuses:{blocked:'blocked',missing:'missing',maybe:'uncertain',live:'verified'}});
 const grouped={found:true,provider:'Internet Archive',url:'blocked',album:'First Album',sourceUrl:'first',alternatives:[{url:'missing'}],
  archiveCandidates:[{found:true,provider:'Internet Archive',url:'maybe',album:'Second Album',sourceUrl:'second'},
   {found:true,provider:'Internet Archive',url:'live',album:'Third Album',sourceUrl:'third',alternatives:[{url:'later'}]}]};
 const recovered=await crossAlbum.api.gameThemeChooseReachable(grouped);
 assert.equal(recovered.url,'live');assert.equal(recovered.album,'Third Album');assert.equal(recovered.sourceUrl,'third');
 assert.equal(recovered.availability,'verified');assert.ok(!('archiveCandidates' in recovered));
 assert.deepEqual(crossAlbum.probes,['blocked','missing','maybe','live','later']);
 const noProbes=run({});
 const excluded=await noProbes.api.gameThemeChooseReachable(grouped,new Set(['blocked','missing','maybe','live','later']));
 assert.equal(excluded.found,false);assert.equal(excluded.retry,true);assert.equal(noProbes.probes.length,0);
 assert.ok(!('archiveCandidates' in excluded));assert.ok(!('url' in excluded));
 const fallbackFixture=run({statuses:Object.fromEntries(Array.from({length:24},(_,i)=>['u'+i,'missing']))});
 const albums=Array.from({length:6},(_,i)=>({found:true,provider:'Internet Archive',url:'u'+(4*i),album:'Album '+i,alternatives:Array.from({length:3},(_,j)=>({url:'u'+(4*i+j+1)}))}));
 const capped=await fallbackFixture.api.gameThemeChooseReachable({...albums[0],archiveCandidates:albums.slice(1)});
 assert.equal(capped.retry,true);assert.equal(capped.found,false);assert.equal(fallbackFixture.probes.length,8);assert.ok(!('archiveCandidates' in capped));
 const winner=run({});
 const firstWinner=await winner.api.gameThemeChooseReachable(grouped);
 assert.equal(firstWinner.album,'First Album');assert.deepEqual(winner.probes,['blocked','missing']);assert.ok(!('archiveCandidates' in firstWinner));
 const actualBackup=run({exact:[listing('first-hero','Synthetic Hero OST'),listing('other-hero','Synthetic Hero soundtrack')],albums:{
   'first-hero':album('Synthetic Hero OST',[file('Main Theme')]),
   'other-hero':album('Synthetic Hero soundtrack',[file('Opening')])
 },statuses:{'https://archive.org/download/first-hero/Main%20Theme.mp3':'blocked'}});
 const raw=await actualBackup.api.gameThemeFromArchive('Synthetic Hero');
 assert.equal(raw.title,'Main Theme');assert.equal(raw.archiveCandidates.length,1);
 const replacement=await actualBackup.api.gameThemeChooseReachable(raw);
 assert.equal(replacement.title,'Opening');assert.equal(replacement.album,'Synthetic Hero soundtrack');
 assert.ok(!('archiveCandidates' in replacement));
 const saved=reach.api.gameThemeSavedUsable;
 assert.equal(saved({found:true,availability:'verified'},new Set()),true);
 assert.equal(saved({found:false,reason:'reuse_permission_not_verified'},new Set()),false);
 assert.equal(saved({found:false,archiveDiscovery:'public-v1'},new Set()),false);
 assert.equal(saved({found:false,archiveDiscovery:'six-search-v1'},new Set()),false);
 assert.equal(saved({found:false,archiveDiscovery:'identity-rank-v2'},new Set()),false);
 assert.equal(saved({found:false,archiveDiscovery:'metadata-rank-v3'},new Set()),true);
 assert.equal(saved({found:false},new Set(['internetarchive'])),true);
 const f=run({exact:[listing('demos','Uncharted 2 Original Soundtrack')],albums:{demos:album('Uncharted 2 Original Soundtrack',[file('Opening',{private:'true'}),file('Main Theme',{source:'derivative',format:'VBR MP3'}),file('SFX')])}});
 assert.equal((await f.api.gameThemeFromArchive('Uncharted 2')).title,'Main Theme');assert.equal(f.calls.filter(x=>x==='deezer').length,2);
 const g=run({exact:[listing('sonic-1','Sonic Generations OST')],albums:{'sonic-1':album('Sonic Generations OST',[file('Green Hill Zone'),file('Chemical Plant Zone')])},deezerError:true});
 assert.equal((await g.api.gameThemeFromArchive('Sonic Generations')).found,true);assert.ok(g.cooldowns.includes('deezer'));
 const h=run({exact:[listing('missing','Sonic Generations OST')],failMeta:'missing'});await assert.rejects(h.api.gameThemeFromArchive('Sonic Generations'),/incomplete/);
 const lots=Array.from({length:10},(_,i)=>listing('album-'+i,'Sonic Generations OST'));
 const j=run({exact:lots,broad:lots,albums:Object.fromEntries(lots.map(d=>[d.identifier,album(d.title,[],{licenseurl:null})]))});assert.equal((await j.api.gameThemeFromArchive('Sonic Generations')).found,false);assert.equal(j.calls.filter(x=>x.startsWith('meta:')).length,6);assert.equal(j.queries.length,6);
 const sixth=run({queryDocs:[[],[],[],[],[],[listing('last-query','Synthetic Hero OST')]],albums:{'last-query':album('Synthetic Hero OST',[file('Main Theme')])}});
 assert.equal((await sixth.api.gameThemeFromArchive('Synthetic Hero')).title,'Main Theme');assert.deepEqual(sixth.calls,[...searches,'deezer','deezer','meta:last-query']);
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
