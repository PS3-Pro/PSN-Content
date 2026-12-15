const assert = require('node:assert/strict'), vm = require('node:vm'), fs = require('node:fs');
const path = require('node:path');
const root = process.argv[2] || path.resolve(__dirname,'../..');
const website = path.join(root,'files','website');
const html = fs.readFileSync(path.join(website,'modern.html'),'utf8');
const ref = name => html.match(new RegExp('\\./modern-assets/'+name+'\\.[a-f0-9]{8}\\.js'))[0];
const source=fs.readFileSync(path.join(website,ref('support-diagnostics')),'utf8'), catalog=fs.readFileSync(path.join(website,ref('catalog-and-home')),'utf8');
const loader=html.match(/<script id="psn-support-diagnostics-loader">([\s\S]*?)<\/script>/)[1];
const nodes=Object.fromEntries(['run','status','panel','report'].map(n=>[n,{hidden:n==='panel',disabled:false,value:'',textContent:'',setAttribute(){},removeAttribute(){},focus(){},select(){}}]));
let scripts=[], view='view-guides', copied='', rejects=false, legacy=false, commands=0;
const context={window:null, navigator:{onLine:true,clipboard:{async writeText(v){if(rejects)throw Error('denied');copied=v;}}}, document:{getElementById:id=>nodes[id.replace('psn-support-','')],querySelector:()=>({value:'medium'}),scripts:[{getAttribute:()=> ref('boot-and-interface')},{getAttribute:()=> ref('catalog-and-home')},{getAttribute:()=> 'https://host/SECRET-URL'}],createElement:()=>({remove(){this.removed=true;}}),head:{appendChild(s){scripts.push(s);}},execCommand(){return legacy;}}, __psnAccountSessionGeneration:1, isProfileLoaded:true,__psnOfflineModeActive:false, __collectionMemoryOptimizationEnabled:true, socketChat:{connected:true,id:'SECRET-SOCKET'},getCurrentPsnViewElement:()=>({id:view}),isPs3CurrentlyConnected:()=>true,isCompanionPluginEnabled:()=>true,companionPluginPs3ProDetected:true,readPersistentProfileSyncPending:()=>({username:'SECRET-ACCOUNT',sections:{a:1,b:2}}),readPersistentProfileNotificationPending:()=>({a:1}),getPs3DownloadQueueHealth:()=>({queued:2,running:1,review:1,paused:true,secret:'SECRET-TOKEN'}),fetch(){commands++;throw Error('network');},setTimeout(){commands++;throw Error('timer');},addEventListener(){commands++;throw Error('listener');},localStorage:{setItem(){commands++;throw Error('storage');}},console};
context.window=context;vm.createContext(context);
vm.runInContext(loader,context);
assert.equal(scripts.length,0);assert.equal(nodes.panel.hidden,true);
async function main(){
 const p1=context.psnRunSupportDiagnostics(), p2=context.psnRunSupportDiagnostics();assert.equal(scripts.length,1);await p2;
 context.psnClearSupportDiagnostics();view='view-home';vm.runInContext(source,context);scripts[0].onload();await p1;assert.equal(nodes.panel.hidden,true);assert.equal(nodes.report.value,'');
 view='view-guides';await context.psnRunSupportDiagnostics();assert.equal(scripts.length,1);assert.equal(nodes.panel.hidden,false);let r=nodes.report.value;
 assert.ok(r.includes(ref('boot-and-interface').match(/[a-f0-9]{8}/)[0]+' / '+ref('catalog-and-home').match(/[a-f0-9]{8}/)[0]));assert.match(r,/Server socket: Connected/);assert.match(r,/PS3: Connected/);assert.match(r,/Profile sync sections pending: 2/);assert.match(r,/Notification categories pending: 1/);assert.match(r,/Queued 2 \| Running 1 \| Review 1 \| Paused/);assert.match(r,/Blur preference: Medium/);assert.doesNotMatch(r,/SECRET/);assert.equal(commands,0);
 await context.psnSupportDiagnostics.copy();assert.equal(copied,r);assert.equal(nodes.status.textContent,'Report copied.');
 rejects=true;await context.psnSupportDiagnostics.copy();assert.match(nodes.status.textContent,/Copy was blocked/);legacy=true;await context.psnSupportDiagnostics.copy();assert.equal(nodes.status.textContent,'Report copied.');
 legacy=false;const originalWrite=context.navigator.clipboard.writeText;let resume;
 context.navigator.clipboard.writeText=()=>new Promise(resolve=>{resume=resolve;});
 const pendingCopy=context.psnSupportDiagnostics.copy();assert.match(nodes.status.textContent,/Report selected/);
 context.psnClearSupportDiagnostics();resume();await pendingCopy;assert.equal(nodes.status.textContent,'');
 context.navigator.clipboard.writeText=originalWrite;await context.psnRunSupportDiagnostics();
 context.__psnAccountSessionGeneration++;await context.psnSupportDiagnostics.copy();assert.equal(nodes.panel.hidden,true);assert.equal(nodes.report.value,'');
 context.isProfileLoaded=false;context.socketChat=null;context.isPs3CurrentlyConnected=()=>false;context.getPs3DownloadQueueHealth=()=>null;await context.psnRunSupportDiagnostics();r=nodes.report.value;assert.match(r,/Profile sync sections pending: Unknown/);assert.match(r,/Server socket: Disconnected/);assert.match(r,/Not initialized \/ unavailable/);assert.match(r,/PS3 Pro plugin detected: Not checked/);context.psnClearSupportDiagnostics();
 // A separate page where the first lazy module request fails.
 context.psnSupportDiagnostics=undefined;vm.runInContext(loader,context);const failed=context.psnRunSupportDiagnostics();scripts[1].onerror();await failed;assert.match(nodes.status.textContent,/Please try again/);assert.equal(nodes.run.disabled,false);assert.equal(scripts[1].removed,true);
 const retry=context.psnRunSupportDiagnostics();vm.runInContext(source,context);scripts[2].onload();await retry;assert.equal(nodes.panel.hidden,false);assert.equal(scripts.length,3);assert.equal(commands,0);
 const accessor=catalog.match(/window.getPs3DownloadQueueHealth =\(\)=>\{[\s\S]*?\n\};/)[0];
 const queue={window:null,scope:'a',currentScope:()=> 'a',jobs:[{status:'queued'},{status:'running'},{status:'committing',reviewVerified:false},{status:'committing',reviewVerified:true},{status:'review'},{status:'done'}],paused:true,busyStatus:j=>j.status==='running'||(j.status==='committing'&&!j.reviewVerified)};queue.window=queue;vm.runInNewContext(accessor,queue);
 assert.deepEqual(JSON.parse(JSON.stringify(queue.getPs3DownloadQueueHealth())),{queued:1,running:2,review:2,paused:true});queue.scope='b';assert.equal(queue.getPs3DownloadQueueHealth(),null);
 console.log('PASS: lazy boot, duplicate clicks, navigation race, connected/offline, privacy, clipboard/fallback, account generation, request failure/retry, read-only queue scope; zero network/timers/listeners/storage writes.');
}
main().catch(e=>{console.error(e);process.exitCode=1;});
