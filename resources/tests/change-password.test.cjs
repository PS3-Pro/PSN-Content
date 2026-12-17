'use strict';
const assert=require('node:assert/strict');
const {test}=require('node:test');
const {createChangePasswordHandler,validateNewPassword,SELECT_SQL,UPDATE_SQL}=require('../server/auth/change-password');
const bcrypt=process.env.PSN_TEST_BCRYPT_MODULE?require(process.env.PSN_TEST_BCRYPT_MODULE):require('../server/node_modules/bcrypt');
const old='old fixture password! 123', next='new fixture password! 456', other='another fixture password! 789';
const socket=(name='Tester')=>({userName:name,connected:true});
const call=(handler,s,data)=>new Promise((resolve,reject)=>handler(s,data,resolve).catch(reject));
function fixture(query, extra={}){
  const ended=[],active=new Set();
  const handler=createChangePasswordHandler({
    bcrypt,queryDbWithRetry:query,runSerializedUserRowMutation:async(_name,task)=>task(),
    takeAuthAttempt:(s)=>{if(active.has(s)||extra.limited)return false;active.add(s);return true;},
    finishAuthAttempt:s=>active.delete(s),
    disconnectUserSessions:(...args)=>ended.push(args),instanceId:'isolated-test',
  });
  return {handler,ended,active};
}
test('policy byte and character bounds',()=>{
  for(const invalid of ['abc',' '+next,next+' ','a'.repeat(33),'\u0800'.repeat(25),'Tester','tEsTeR'])assert.equal(validateNewPassword(invalid,'Tester'),false);
  for(const valid of ['abcd',next,'a'.repeat(32),'\u0800'.repeat(24)])assert.equal(validateNewPassword(valid,'Tester'),true);
});
test('real bcrypt, own identity, incorrect/same/invalid, concurrent CAS and notification',async()=>{
  let hash=await bcrypt.hash(old,10), writes=0, reads=0, notices=[],reset=false;
  const f=fixture(async(sql,params)=>{
    assert.equal(params[0],'Tester');
    if(sql===SELECT_SQL){reads++;return {rows:[{passwordHash:hash,resetRequired:String(reset)}]};}
    assert.equal(sql,UPDATE_SQL);
    if(params[1]!==hash||reset)return {rows:[]};
    writes++;hash=params[2];notices.push(JSON.parse(params[3]));return {rows:[{name:'Tester'}]};
  });
  assert.equal((await call(f.handler,socket(''),{currentPassword:old,newPassword:next})).success,false);
  assert.equal((await call(f.handler,{...socket(),__sessionRevoked:true},{currentPassword:old,newPassword:next})).success,false);
  assert.equal((await call(f.handler,socket(),{currentPassword:old,newPassword:old})).success,false);
  assert.equal(reads,0);
  assert.equal((await call(f.handler,socket(),{currentPassword:'wrong',newPassword:next})).success,false);
  reset=true;
  assert.equal((await call(f.handler,socket(),{currentPassword:old,newPassword:next})).success,false);reset=false;
  const results=await Promise.all([call(f.handler,socket(),{name:'Victim',currentPassword:old,newPassword:next}),call(f.handler,socket(),{currentPassword:old,newPassword:other})]);
  assert.equal(results.filter(x=>x.success).length,1);
  assert.equal(writes,1);
  assert.equal(await bcrypt.compare(old,hash),false);
  assert.equal(await bcrypt.compare(results[0].success?next:other,hash),true);
  assert.deepEqual(notices,[{name:'Tester',instanceId:'isolated-test',changes:{passwordChanged:true}}]);
  assert.equal(f.ended.length,1);assert.equal(f.ended[0][1],'password_changed');assert.equal(f.active.size,0);
});
test('rate limit and uncertain write',async()=>{
  const limited=fixture(()=>{throw Error('must not query');},{limited:true});
  assert.equal((await call(limited.handler,socket(),{currentPassword:old,newPassword:next})).success,false);
  const hash=await bcrypt.hash(old,10);
  const f=fixture(async(sql)=>{if(sql===SELECT_SQL)return {rows:[{passwordHash:hash}]};throw Error('simulated transport loss');});
  assert.equal((await call(f.handler,socket(),{currentPassword:old,newPassword:next})).success,false);
  assert.equal(f.ended[0][2].uncertain,true);assert.equal(f.active.size,0);
});
test('PostgreSQL atomic CAS and notification, using only isolated loopback database',{skip:!process.env.PSN_PASSWORD_TEST_DB},async()=>{
  const uri=new URL(process.env.PSN_PASSWORD_TEST_DB);
  assert.equal(uri.hostname,'127.0.0.1');assert.equal(uri.pathname,'/password_test');
  const {Client}=require('../server/node_modules/pg');
  const db=new Client({connectionString:uri.href}), listener=new Client({connectionString:uri.href});
  await db.connect();await listener.connect();
  try{
    await db.query('CREATE TEMP TABLE users(name text PRIMARY KEY,data jsonb NOT NULL)');
    await db.query('INSERT INTO users VALUES ($1,$2)', ['Tester',{passwordHash:await bcrypt.hash(old,10),password:'legacy fixture',avatar:'keep-me',trophiesData:{first:{unlocked:true}}}]);
    await listener.query('LISTEN profile_sync');
    const event=new Promise(resolve=>listener.once('notification',resolve));
    const f=fixture((sql,params)=>db.query(sql,params));
    const result=await call(f.handler,socket(),{currentPassword:old,newPassword:next});
    assert.equal(result.success,true);
    const actual=(await db.query('SELECT data FROM users')).rows[0].data;
    assert.equal(await bcrypt.compare(next,actual.passwordHash),true);
    assert.equal(await bcrypt.compare(old,actual.passwordHash),false);
    assert.equal(actual.password,undefined);assert.equal(actual.avatar,'keep-me');assert.equal(actual.trophiesData.first.unlocked,true);
    let timer;try{const received=await Promise.race([event,new Promise((_,reject)=>{timer=setTimeout(()=>reject(Error('missing notify')),3000);})]);
      assert.deepEqual(JSON.parse(received.payload),{name:'Tester',instanceId:'isolated-test',changes:{passwordChanged:true}});}finally{clearTimeout(timer);}
    const stale=await db.query(UPDATE_SQL,['Tester','stale-hash','invalid-hash','{}']);assert.equal(stale.rowCount,0);
    await db.query("UPDATE users SET data=data||'{\"passwordResetRequired\":true}'::jsonb");
    assert.equal((await call(f.handler,socket(),{currentPassword:next,newPassword:other})).success,false);
  }finally{await listener.end();await db.end();}
});
