const assert=require('node:assert/strict'),fs=require('node:fs'),vm=require('node:vm'),path=require('node:path');
function section(s,a,b){const i=s.indexOf(a),j=s.indexOf(b,i+1);assert(i>=0&&j>i,a);return s.slice(i,j);}
function clock(){
 let now=1000,id=0,timers=new Map();
 return {Date:{now:()=>now},setTimeout(fn,ms){const key=++id;timers.set(key,{fn,at:now+ms});return key;},clearTimeout(k){timers.delete(k);},
 move(ms){const end=now+ms;for(;;){const next=[...timers].sort((a,b)=>a[1].at-b[1].at)[0];if(!next||next[1].at>end)break;now=Math.max(now,next[1].at);timers.delete(next[0]);next[1].fn();}now=end;},count:()=>timers.size,now:()=>now};
}
function queueFixture(source){
 const t=clock(),calls=[],key='Tester:downloads',pending=new Set([key]),inflight={owner:'Tester',category:'downloads',payload:{mutationId:'stable-id',category:'downloads'},attempt:0,sending:false,ackTimer:null};
 let owner='Tester',clears=0,applied=0;
 const socket={id:'connection-1',connected:true,emit(event,payload,cb){calls.push({event,payload,cb,at:t.now()});}};
 const window={isProfileLoaded:true,__profileNotificationSyncTimers:{},__profileNotificationInFlight:{[key]:inflight},__profileNotificationPendingOps:{},__profileNotificationPendingSyncCategories:pending,
 applyProfileNotificationStateFromServer(){applied++;}};
 const ctx=vm.createContext({window,socketChat:socket,Date:t.Date,setTimeout:t.setTimeout,clearTimeout:t.clearTimeout,
 localStorage:{getItem:()=>owner},getProfileNotificationRuntimeOwner:(name=owner)=>name,getProfileNotificationRuntimeKey:(category,name)=>name+':'+category,
 clearPersistentProfileNotificationPending(){clears++;},buildProfileNotificationSyncPayload:(category,op)=>({category,mutationId:'next-id',dot:op.dot})});
 vm.runInContext(section(source,'function scheduleProfileNotificationInflightRetry','function queueProfileNotificationStateSync'),ctx);
 const flush=()=>vm.runInContext("flushProfileNotificationCategoryState('downloads','Tester')",ctx);
 return {t,calls,window,socket,pending,inflight,flush,ack:(ok=true,i=calls.length-1)=>calls[i].cb({ok,notificationState:{}}),switchOwner:x=>owner=x,
 stats:()=>({clears,applied}),newPending(){window.__profileNotificationPendingOps[key]={hasDot:true,dot:true,addItems:new Set(),removeItems:new Set()};}};
}
const args=process.argv.slice(2);
const web=path.resolve(__dirname,'../../files/website');
const html=args.length?null:fs.readFileSync(path.join(web,'modern.html'),'utf8');
const old=fs.readFileSync(args[0]||path.join(web,'modern-assets/boot-and-interface.fa14b883.js'),'utf8');
const next=fs.readFileSync(args[1]||path.join(web,html.match(/modern-assets\/boot-and-interface\.[a-f0-9]+\.js/)[0]),'utf8');
let f=queueFixture(next);
assert(f.flush());assert.equal(f.calls.length,1);f.ack();assert.equal(f.t.count(),0);assert.equal(f.stats().clears,1);assert.equal(f.stats().applied,1);assert.equal(f.pending.size,0);
f=queueFixture(next);f.flush();f.ack(false);for(const delay of [900,1800,3600,7200,14400,28800,30000,30000]){
 const before=f.calls.length;f.t.move(delay-1);f.flush();assert.equal(f.calls.length,before);f.t.move(1);assert.equal(f.calls.length,before+1);assert.equal(f.calls.at(-1).payload.mutationId,'stable-id');f.ack(false);
}assert.equal(f.t.count(),1);f.ack(true);assert.equal(f.t.count(),0);assert.equal(f.stats().clears,1);
f=queueFixture(next);f.flush();f.t.move(4500);assert.equal(f.inflight.retryAt,f.t.now()+900);f.ack(false);assert.equal(f.inflight.retryFailures,1);f.t.move(899);assert.equal(f.calls.length,1);f.t.move(1);assert.equal(f.calls.length,2);f.ack(true,0);assert.equal(f.stats().clears,0);f.ack();assert.equal(f.stats().clears,1);
f=queueFixture(next);f.flush();f.t.move(4500);f.ack(true);assert.equal(f.t.count(),0);assert.equal(f.stats().clears,1);
f=queueFixture(next);f.flush();f.ack(false);f.t.move(200);f.socket.id='connection-2';assert(f.flush());assert.equal(f.calls.length,2);assert.equal(f.inflight.retryFailures,0);f.ack(false);assert.equal(f.inflight.retryAt,f.t.now()+900);
f=queueFixture(next);f.flush();f.socket.id='connection-2';assert(f.flush());assert.equal(f.calls.length,2);f.ack(true,0);assert.equal(f.stats().clears,0);f.ack();assert.equal(f.stats().clears,1);assert.equal(f.t.count(),0);
f=queueFixture(next);f.flush();f.socket.connected=false;f.ack(false);assert.equal(f.t.count(),0);assert.equal(f.pending.size,1);f.t.move(60000);assert.equal(f.calls.length,1);f.socket.connected=true;f.socket.id='connection-2';assert(f.flush());f.ack();assert.equal(f.stats().clears,1);
f=queueFixture(next);f.flush();f.ack(false);f.switchOwner('Other');f.t.move(900);assert.equal(f.calls.length,1);assert.equal(f.t.count(),0);f.switchOwner('Tester');assert(f.flush());f.ack();assert.equal(f.stats().clears,1);
f=queueFixture(next);f.flush();f.newPending();f.ack();assert.equal(f.stats().clears,0);f.t.move(44);assert.equal(f.calls.length,1);f.t.move(1);assert.equal(f.calls.length,2);assert.equal(f.calls[1].payload.mutationId,'next-id');f.ack();assert.equal(f.pending.size,0);assert.equal(f.t.count(),0);
function rejectedFor120s(source){const f=queueFixture(source);f.flush();f.ack(false);for(let second=0;second<1200;second++){f.t.move(100);if(f.inflight.sending)f.ack(false);}return f.calls.length;}
const before=rejectedFor120s(old),after=rejectedFor120s(next);assert.equal(before,134);assert(after<=10);
console.log('9 sync scenarios passed; persistent immediate rejections over 120s: '+before+' -> '+after+' emits per category (simulated)');
