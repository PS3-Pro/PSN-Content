'use strict';
const assert=require('node:assert/strict'),{test}=require('node:test');
const {SCHEMA,normalizeEmail,saveSignupRecoveryEmail,createMailer,createRecoveryEmail}=require('../server/auth/recovery-email');
test('provider adapter: fixed HTTPS endpoint, private key only in authorization, real request format, error',async()=>{
  const seen=[];
  for(const provider of ['brevo','resend']){
    const config={RECOVERY_EMAIL_PROVIDER:provider,RECOVERY_EMAIL_FROM:'sender@example.test',BREVO_API_KEY:'fixture-only',RESEND_API_KEY:'fixture-only'};
    const mail=createMailer(k=>config[k]||'',async(url,opts)=>{seen.push({url,opts});return {ok:true};});
    await mail({to:'recipient@example.test',kind:'reset',token:'A'.repeat(24)});
  }
  assert.equal(seen[0].url,'https://api.brevo.com/v3/smtp/email');
  assert.equal(seen[1].url,'https://api.resend.com/emails');
  assert.equal(JSON.parse(seen[0].opts.body).to[0].email,'recipient@example.test');
  assert.ok(JSON.parse(seen[1].opts.body).text.includes('A'.repeat(24)));
  assert.equal(createMailer(()=>''),null);
  assert.equal(normalizeEmail(' x@example.test '),'x@example.test');
  for(const value of ['bad','a@b','a\n@example.test','x..y@example.test',{},'a@b@c.test'])assert.equal(normalizeEmail(value),'');
});
test('signup email is mandatory and persisted outside profile',async()=>{
  const queries=[],client={query:async(...args)=>queries.push(args)};
  for(const v of ['',undefined,'invalid'])await assert.rejects(saveSignupRecoveryEmail(client,'Tester',v));
  assert.equal(queries.length,0);
  await saveSignupRecoveryEmail(client,'Tester',' Test@Example.test ');
  assert.deepEqual(queries,[["INSERT INTO psn_recovery_email(name,pending_email) VALUES($1,$2)",['Tester','test@example.test']]]);
});
test('PostgreSQL: signup, verified email, expiry, mismatch, password reset CAS and private data isolation',{skip:!process.env.PSN_PASSWORD_TEST_DB},async()=>{
  const {Pool,Client}=require('../server/node_modules/pg'),bcrypt=require('../server/node_modules/bcrypt');
  const uri=new URL(process.env.PSN_PASSWORD_TEST_DB);assert.equal(uri.hostname,'127.0.0.1');assert.equal(uri.pathname,'/password_test');
  const pool=new Pool({connectionString:uri.href,max:6});
  const transaction=async(_label,fn)=>{const c=await pool.connect();try{await c.query('BEGIN');const r=await fn(c);await c.query('COMMIT');return r;}catch(e){await c.query('ROLLBACK');throw e;}finally{c.release();}};
  const old='fixture-old',next='test',email='first@example.test',email2='second@example.test',sent=[],revoked=[];
  const service=createRecoveryEmail({transaction,bcrypt,mailer:async m=>sent.push(m),takeAuthAttempt:()=>true,finishAuthAttempt:()=>{},disconnectUserSessions:(...args)=>revoked.push(args),instanceId:'fixture',isValidName:n=>typeof n==='string'&&/^[a-zA-Z]{3,16}$/.test(n)});
  const socket=()=>({connected:true,userName:'Tester'}),pre=()=>({connected:true});
  const waitMail=async count=>{for(let i=0;i<200&&sent.length<count;i++)await new Promise(r=>setTimeout(r,10));assert.equal(sent.length,count);return sent.at(-1);};
  const clearCooldown=()=>pool.query("UPDATE psn_recovery_email SET enrollment_after=NULL,reset_after=NULL,reset_expires=NULL WHERE name='Tester'");
  const hash=await bcrypt.hash(old,10);
  try{
    // Dedicated CI database only, separate from change-password test.
    await pool.query('CREATE TABLE users(name text PRIMARY KEY,data jsonb NOT NULL)');
    await pool.query(SCHEMA);await pool.query('INSERT INTO users VALUES($1,$2)',['Tester',{passwordHash:hash,avatar:'keep',trophiesData:{x:true}}]);
    await saveSignupRecoveryEmail(pool,'Tester',email);
    const pending=await service.status(socket());
    assert.equal(pending.pendingEmail,email);assert.equal(pending.verifiedEmail,'');assert.equal(pending.verificationCodeActive,false);
    assert.equal((await service.enroll(pre(),email,old)).success,false);
    assert.equal((await service.enroll(socket(),email,'wrong')).success,false);
    assert.equal((await service.enroll(socket(),email,null,hash)).success,true);
    assert.equal(sent[0].kind,'verify');
    assert.equal((await service.status(socket())).verifiedEmail,'');
    assert.equal((await service.verify(socket(),{code:'A'.repeat(24)})).success,false);
    assert.equal((await service.verify(socket(),{code:sent[0].token})).success,true);
    assert.equal((await service.verify(socket(),{code:sent[0].token})).success,false);
    assert.equal((await service.status(socket())).verifiedEmail,email);
    await clearCooldown();
    assert.equal((await service.enroll(socket(),email2,old)).success,true);
    assert.equal((await service.status(socket())).verifiedEmail,email);
    const verify2=sent.at(-1).token;
    await pool.query("UPDATE psn_recovery_email SET verification_expires=NOW()-interval '1 second'");
    assert.equal((await service.verify(socket(),{code:verify2})).success,false);
    const wrong=await service.issueReset(pre(),{name:'Tester',email:email2});
    const missing=await service.issueReset(pre(),{name:'Missing',email});
    const good=await service.issueReset(pre(),{name:'Tester',email});
    assert.deepEqual(wrong,good);assert.deepEqual(missing,good);
    const mail=await waitMail(3);assert.equal(mail.kind,'reset');assert.equal(mail.to,email);
    assert.equal((await service.completeReset(pre(),{name:'Tester',email:email2,code:mail.token,newPassword:next})).success,false);
    assert.equal((await service.completeReset(pre(),{name:'Tester',email,code:mail.token,newPassword:'abc'})).success,false);
    assert.equal((await service.completeReset(pre(),{name:'Tester',email,code:mail.token,newPassword:old})).success,false);
    const raw=(await pool.query('SELECT * FROM psn_recovery_email')).rows[0];assert.notEqual(raw.reset_hash,mail.token);assert.notEqual(raw.reset_password_hash,hash);
    const results=await Promise.all([service.completeReset(pre(),{name:'Tester',email,code:mail.token,newPassword:next}),service.completeReset(pre(),{name:'Tester',email,code:mail.token,newPassword:'test2'})]);
    assert.equal(results.filter(r=>r.success).length,1);assert.equal(revoked.length,1);
    const user=(await pool.query('SELECT data FROM users')).rows[0].data;
    assert.equal(await bcrypt.compare(old,user.passwordHash),false);
    assert.equal(await bcrypt.compare(results[0].success?next:'test2',user.passwordHash),true);
    assert.equal(user.avatar,'keep');assert.deepEqual(user.trophiesData,{x:true});assert.equal(user.email,undefined);
    assert.equal((await service.completeReset(pre(),{name:'Tester',email,code:mail.token,newPassword:'zxcv'})).success,false);
    await pool.query("DELETE FROM users WHERE name='Tester'");assert.equal((await pool.query('SELECT * FROM psn_recovery_email')).rowCount,0);
  }finally{await pool.query('DROP TABLE IF EXISTS psn_recovery_email,psn_recovery_mail_budget,psn_recovery_recipient_budget,users');await pool.end();}
});
