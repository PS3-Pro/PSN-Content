'use strict';
const assert=require('node:assert/strict'),{test}=require('node:test');
const {createMailer}=require('../server/auth/recovery-email');
const {renderRecoveryMail,BRAND}=require('../server/auth/mail');
const cfg={RECOVERY_EMAIL_PROVIDER:'gmail',RECOVERY_EMAIL_FROM:'sender@example.test',GMAIL_CLIENT_ID:'fixture-id',GMAIL_CLIENT_SECRET:'fixture-secret',GMAIL_REFRESH_TOKEN:'fixture-refresh'};
const get=k=>cfg[k]||'';
const token='ABCDEF0123456789ABCDEF01';
test('branded HTML and plaintext share the full code, reject injection',()=>{
  for(const kind of ['verify','reset']){
    const m=renderRecoveryMail(kind,token);
    assert.ok(m.html.includes(token));assert.ok(m.text.includes(token));assert.ok(m.text.includes(BRAND));
    assert.ok(m.html.includes('NoPayStation'));assert.ok(m.html.includes('10 minutes'));
  }
  assert.throws(()=>renderRecoveryMail('verify','<script>'));
});
test('Gmail refresh, concurrent reuse, MIME, error rejection, token invalidation',async()=>{
  const calls=[];let fail=false;
  const mail=createMailer(get,async(url,opts)=>{
    calls.push({url,opts});
    if(url.includes('oauth2.'))return {ok:true,json:async()=>({access_token:'fixture-access',expires_in:3600})};
    return {ok:!fail,status:fail?401:200};
  });
  const payload={to:'receiver@example.test',kind:'verify',token};
  await Promise.all([mail(payload),mail({...payload,kind:'reset'})]);
  assert.equal(calls.filter(x=>x.url.includes('oauth2.')).length,1);
  const refresh=calls[0];assert.equal(refresh.url,'https://oauth2.googleapis.com/token');
  assert.equal(refresh.opts.body.get('refresh_token'),'fixture-refresh');
  const send=calls[1];assert.equal(send.url,'https://gmail.googleapis.com/gmail/v1/users/me/messages/send');
  assert.equal(send.opts.headers.Authorization,'Bearer fixture-access');
  const mime=Buffer.from(JSON.parse(send.opts.body).raw,'base64url').toString('utf8');
  assert.match(mime,/From: NoPayStation Network Database <sender@example.test>/);
  assert.match(mime,/To: receiver@example.test/);
  const parts=[...mime.matchAll(/Content-Transfer-Encoding: base64\r\n\r\n([A-Za-z0-9+/=\r\n]+)\r\n--/g)].map(x=>Buffer.from(x[1].replace(/\r\n/g,''),'base64').toString('utf8'));
  assert.equal(parts.length,2);assert.ok(parts.every(x=>x.includes(token)));
  fail=true;await assert.rejects(mail(payload),/Gmail delivery rejected/);
  fail=false;await mail(payload);assert.equal(calls.filter(x=>x.url.includes('oauth2.')).length,2);
  await assert.rejects(mail({...payload,to:'a@example.test\r\nBcc:evil@example.test'}));
  assert.equal(createMailer(k=>k==='GMAIL_REFRESH_TOKEN'?'':get(k)),null);
});
test('OAuth failures do not send mail or expose response',async()=>{
  const urls=[];const mail=createMailer(get,async url=>{urls.push(url);return {ok:false,status:400};});
  await assert.rejects(mail({to:'receiver@example.test',kind:'reset',token}),/Gmail authorization failed/);
  assert.deepEqual(urls,['https://oauth2.googleapis.com/token']);
});
