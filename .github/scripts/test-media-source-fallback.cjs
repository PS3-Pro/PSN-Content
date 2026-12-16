'use strict';
const test=require('node:test'),assert=require('node:assert/strict');
const fs=require('node:fs'),vm=require('node:vm'),path=require('node:path');
const {createMediaSources,sourceUrl,exactPage,exactSteam,fileNameMatches,commonsImage,steamTrailers,steamFormat}=require('../../resources/server/media-source-fallback.cjs');
const name='Batman: Arkham City',system=59,logo='https://shared.akamai.steamstatic.com/store_item_assets/steam/apps/123/logo.png',trailer='https://video.akamai.steamstatic.com/store_trailers/steam/apps/123/microtrailer.mp4',cover='https://upload.wikimedia.org/wikipedia/commons/thumb/a/ab/Batman_Arkham_City_cover.png/450px-Batman_Arkham_City_cover.png';
const page={title:'Batman: Arkham City',pageid:1,description:'2011 video game',extract:'Batman: Arkham City is a video game released for PlayStation 3, Xbox 360 and Microsoft Windows.',pageimage:'Batman_Arkham_City_cover.png'};
const info={imageinfo:[{mime:'image/png',width:700,height:1000,thumbwidth:450,thumbheight:643,thumburl:cover,extmetadata:{LicenseShortName:{value:'Public domain'}}}]};
const asset={appid:123,item_type:0,assets:{asset_url_format:'steam/apps/123/$'+'{FILENAME}',library_logo:'logo.png'},trailers:{highlights:[{trailer_url_format:'steam/apps/123/$'+'{FILENAME}',microtrailer:[{filename:'microtrailer.webm'},{filename:'microtrailer.mp4'}],trailer_480p:[{filename:'movie480.mp4'}]}]}};
function fixture({pages={one:page},steamItems=[{id:123,name}],item=asset,headSize=800000,failHost='',wiki=info}={}){
  const calls=[],heads=[];
  const requestJson=async(u,opts)=>{
    calls.push(u.href);assert.equal(u.protocol,'https:');assert.ok(opts.hardDeadline);assert.ok(opts.timeoutMs<=3000);
    if(u.hostname===failHost)return{ok:false,status:503};
    let data;
    if(u.hostname==='en.wikipedia.org')data={query:{pages}};
    else if(u.hostname==='store.steampowered.com'&&u.pathname.includes('storesearch'))data={items:steamItems};
    else if(u.hostname==='api.steampowered.com')data={response:{store_items:[item]}};
    else if(u.hostname==='commons.wikimedia.org')data={query:{pages:{one:{...wiki,title:'File:Batman Arkham City logo.png'}}}};
    else if(u.pathname.includes('appdetails'))data={'123':{success:true,data:{movies:[]}}};
    else throw Error('unexpected URL '+u);
    return {ok:true,status:200,data};
  };
  const head=async(u,opts)=>{heads.push(u);assert.equal(opts.method,'HEAD');assert.equal(opts.redirect,'error');return{ok:true,status:200,headers:new Headers({'content-length':String(headSize),'content-type':'video/mp4'})}};
  return {source:createMediaSources({requestJson,head}),calls,heads};
}
test('exact title, correct platform and disambiguation',()=>{
  assert.equal(exactPage({a:page},name,59),page);
  assert.equal(exactPage({a:page},name,58),null);
  assert.equal(exactPage({a:page},'Batman Arkham Asylum',59),null);
  assert.equal(exactPage({a:page,b:{...page,pageid:2}},name,59),null);
  assert.equal(exactPage({a:{...page,pageprops:{disambiguation:''}}},name,59),null);
});
test('exact Steam ID with GOTY-only fallback, no sequel/remaster prefix or ambiguity',()=>{
  assert.equal(exactSteam([{id:1,name:'Batman Arkham City GOTY'},{id:123,name}],name),123);
  assert.equal(exactSteam([{id:1,name},{id:123,name}],name),null);
  assert.equal(exactSteam([{id:1,name:'Batman Arkham City GOTY'}],name),1);
  assert.equal(exactSteam([{id:1,name:'Batman Arkham City Remastered'}],name),null);
});
test('URL restrictions reject other hosts and paths',()=>{
  assert.equal(sourceUrl(logo,'logo'),logo);assert.equal(sourceUrl(trailer,'trailer'),trailer);assert.equal(sourceUrl(cover,'cover'),cover);
  for(const u of ['http://video.akamai.steamstatic.com/store_trailers/a.mp4','https://evil.test/store_trailers/a.mp4','https://video.akamai.steamstatic.com.evil.test/store_trailers/a.mp4','https://u:p@video.akamai.steamstatic.com/store_trailers/a.mp4','https://video.akamai.steamstatic.com/not-media/a.mp4'])assert.equal(sourceUrl(u,'trailer'),'');
});
test('exact Commons filename, public domain only, correct dimensions',()=>{
  assert.equal(fileNameMatches('Batman_Arkham_City_cover.png',name,'cover'),true);
  assert.equal(fileNameMatches('Batman Arkham City 2 logo.png',name,'logo'),false);
  assert.equal(commonsImage(info,'cover'),cover);
  assert.equal(commonsImage({imageinfo:[{...info.imageinfo[0],extmetadata:{LicenseShortName:{value:'CC BY-SA 4.0'}}}]},'cover'),'');
  assert.equal(commonsImage({imageinfo:[{...info.imageinfo[0],thumbwidth:1000,thumbheight:100}]},'cover'),'');
});
test('Steam store format prefers short MP4, no WebM or invalid format',()=>{
  assert.equal(steamFormat(asset.assets.asset_url_format,'logo.png','logo'),logo);
  assert.equal(steamTrailers(asset.trailers)[0],trailer);
  assert.ok(steamTrailers(asset.trailers).every(u=>u.endsWith('.mp4')));
  assert.equal(steamFormat('https://evil.test/$'+'{FILENAME}','logo.png','logo'),'');
});
test('verified Steam preview and shared memo, no repeated network',async()=>{
  const f=fixture();const [a,b]=await Promise.all([f.source.lookup(name,system,'trailer'),f.source.lookup(name,system,'trailer')]);
  assert.deepEqual(a,[trailer]);assert.deepEqual(b,[trailer]);assert.equal(f.heads.length,1);
  const count=f.calls.length;assert.deepEqual(await f.source.lookup(name,system,'trailer'),a);assert.equal(f.calls.length,count);
  assert.deepEqual(await f.source.lookup(name,system,'logo'),[logo]);assert.equal(f.calls.length,count);
});
test('platform category corroboration when article intro omits platform',async()=>{const f=fixture({pages:{one:{...page,extract:'A 2011 video game.',categories:[{title:'Category:PlayStation 3 games'},{title:'Category:Windows games'}]}}});assert.deepEqual(await f.source.lookup(name,system,'trailer'),[trailer]);});
test('no Steam lookup for exclusive title',async()=>{
  const f=fixture({pages:{one:{...page,extract:'A video game for PlayStation 3 only.'}}});
  assert.deepEqual(await f.source.lookup(name,system,'trailer'),[]);assert.equal(f.calls.length,1);
});
test('large trailers never returned',async()=>{const f=fixture({headSize:50*1024*1024});assert.deepEqual(await f.source.lookup(name,system,'trailer'),[]);});
test('licensed cover fallback and no Steam requests',async()=>{const f=fixture();assert.deepEqual(await f.source.lookup(name,system,'cover'),[cover]);assert.equal(f.calls.length,2);assert.ok(f.calls.every(u=>u.includes('wikipedia.org')||u.includes('wikimedia.org')));});
test('Commons logo fallback without Steam',async()=>{const f=fixture({pages:{one:{...page,extract:'A video game for PlayStation 3 only.'}}});assert.deepEqual(await f.source.lookup(name,system,'logo'),[cover]);assert.equal(f.calls.length,2);});
test('explicit Wikimedia fallback does not search Steam',async()=>{const f=fixture();assert.deepEqual(await f.source.lookup(name,system,'wiki-logo'),[cover]);assert.equal(f.calls.length,2);});
test('no negative cache on upstream failure',async()=>{const f=fixture({failHost:'en.wikipedia.org'});await assert.rejects(f.source.lookup(name,system,'cover'));await assert.rejects(f.source.lookup(name,system,'cover'));assert.equal(f.calls.length,2);});
test('classic Steam API still used when StoreBrowse fails',async()=>{
 const f=fixture({failHost:'api.steampowered.com'});
 await assert.rejects(f.source.lookup(name,system,'trailer'));
 assert.ok(f.calls.some(u=>u.includes('/api/appdetails')));
});
test('global work bound, no startup calls',async()=>{const f=fixture();assert.equal(f.calls.length,0);const a=f.source.lookup(name,system,'cover'),b=f.source.lookup(name,system,'logo');await assert.rejects(f.source.lookup(name,system,'trailer'));await Promise.all([a,b]);});
test('browser source validation, primary video and negative result precedence',async()=>{
 const root=path.resolve(__dirname,'../..'),html=fs.readFileSync(path.join(root,'files/website/modern.html'),'utf8');
 const read=prefix=>fs.readFileSync(path.join(root,'files/website',html.match(new RegExp('\\./modern-assets/'+prefix+'\\.[a-f0-9]+\\.js'))[0]),'utf8');
 const m=read('game-media'),p=read('gameplay-preview');
 const chunk=(s,a,b)=>s.slice(s.indexOf(a),s.indexOf(b,s.indexOf(a)));
 let calls=0,primary={ok:true,found:true,fallbackUrl:'/api/gameplay-video?token=x'};
 const context=vm.createContext({URL,document:{hidden:false},window:{__psnResolveExtraMedia:async()=>{calls++;return[trailer];}},getScreenScraperResult:async()=>primary,validProxy:()=>'/api/gameplay-video?token=x',isLocalSource:()=>false});
 vm.runInContext(chunk(m,'const extraSteamHosts=','window.__psnResolveExtraMedia=function')+chunk(p,'function validSource(data)','function getScreenScraperResult('),context);
 const info={name,system,key:'59:TEST'};
 assert.equal(await context.getResult(info),primary);assert.equal(calls,0);
 primary={ok:true,found:false,reason:'no_video'};
 const fallback=await context.getResult(info);
 assert.equal(fallback.provider,'steam');assert.equal(context.validSource(fallback),trailer);assert.equal(calls,1);
 assert.equal(await context.getResult({...info,isMinis:true}),primary);assert.equal(calls,1);
 assert.equal(await context.getResult(info,false,()=>false),primary);assert.equal(calls,1);
 primary={ok:false,retry:true,reason:'api_unavailable'};
 assert.equal(await context.getResult(info),primary);assert.equal(calls,1);
 assert.equal(context.validSource({provider:'steam',fallbackUrl:'https://evil.test/a.mp4'}),'');
});
