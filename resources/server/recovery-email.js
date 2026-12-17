'use strict';
const crypto = require('node:crypto');
const {validateNewPassword}=require('./change-password');

// Kept outside users.data: no email, code or verifier can be included in profile sync.
const SCHEMA = `
CREATE TABLE IF NOT EXISTS psn_recovery_email (
  name text PRIMARY KEY REFERENCES users(name) ON DELETE CASCADE,
  verified_email text,
  pending_email text,
  verification_hash text,
  verification_password_hash text,
  verification_expires timestamptz,
  enrollment_after timestamptz,
  reset_hash text,
  reset_password_hash text,
  reset_expires timestamptz,
  reset_after timestamptz
);
CREATE TABLE IF NOT EXISTS psn_recovery_mail_budget (
  id integer PRIMARY KEY CHECK(id=1), window_start timestamptz NOT NULL, count integer NOT NULL
);
CREATE TABLE IF NOT EXISTS psn_recovery_recipient_budget (
  recipient_hash text PRIMARY KEY, window_start timestamptz NOT NULL, count integer NOT NULL
);`;
const GENERIC={success:true,message:'If the Online ID and verified email match, a recovery code will be sent. Check your inbox and spam folder.'};
const INVALID={success:false,message:'Invalid or expired recovery code. Request a new code and try again.'};
const UNAVAILABLE={success:false,message:'Email recovery is currently unavailable. Contact an administrator for help.'};
function normalizeEmail(raw){
  if(typeof raw!=='string')return '';
  const s=raw.trim();
  if(s.length>254||! /^[A-Za-z0-9.!#$%&'*+/=?^_`{|}~-]{1,64}@[A-Za-z0-9](?:[A-Za-z0-9.-]*[A-Za-z0-9])?\.[A-Za-z]{2,63}$/.test(s)||s.includes('..'))return '';
  return s.toLowerCase();
}
async function saveSignupRecoveryEmail(client,name,email){
  const to=normalizeEmail(email);
  if(!to)throw Error('Invalid signup recovery email');
  await client.query('INSERT INTO psn_recovery_email(name,pending_email) VALUES($1,$2)',[name,to]);
}
const code=()=>crypto.randomBytes(12).toString('hex').toUpperCase();
const digest=s=>crypto.createHash('sha256').update(s).digest('hex');
const codeDigest=s=>typeof s==='string'&&/^[a-f0-9]{24}$/i.test(s.trim())?digest(s.trim().toUpperCase()):'';
const validAccount=r=>!!r?.hash&&r.banned!=='true'&&r.admin_reset!=='true';
function createMailer(get, fetchImpl=fetch){
  const provider=get('RECOVERY_EMAIL_PROVIDER').toLowerCase();
  const from=normalizeEmail(get('RECOVERY_EMAIL_FROM'));
  const key=provider==='resend'?get('RESEND_API_KEY'):provider==='brevo'?get('BREVO_API_KEY'):'';
  if(!from||!key)return null;
  return async ({to,kind,token})=>{
    const subject=kind==='verify'?'Verify your recovery email':'Reset your PSN-Content password';
    const text=`Your PSN-Content ${kind==='verify'?'email verification':'password recovery'} code is:\n\n${token}\n\nIt expires in 10 minutes and works only once. Never share this code. If you did not request it, ignore this message.`;
    const resend=provider==='resend';
    const res=await fetchImpl(resend?'https://api.resend.com/emails':'https://api.brevo.com/v3/smtp/email',{
      method:'POST',redirect:'error',signal:AbortSignal.timeout(8000),
      headers:{'Content-Type':'application/json',...(resend?{Authorization:'Bearer '+key}:{'api-key':key})},
      body:JSON.stringify(resend?{from:'PSN-Content <'+from+'>',to:[to],subject,text}:{sender:{name:'PSN-Content',email:from},to:[{email:to}],subject,textContent:text})
    });
    // No provider body, recipient or tokens in logs.
    try{await res.body?.cancel();}catch(_){}
    if(!res.ok)throw Error('Transactional email rejected');
  };
}
function createRecoveryEmail({transaction,bcrypt,mailer,takeAuthAttempt,finishAuthAttempt,disconnectUserSessions,instanceId,isValidName,mailLimit=60}){
  const enabled=!!mailer;
  let active=0;
  const budget=Math.max(1,Math.min(300,Number(mailLimit)||60));
  // Separate unauthenticated recovery throttles from the login attempt bucket.
  // A recovery request must never lock somebody out of their normal login.
  const recoveryAttempts=new Map();
  function allowRecoveryAttempt(n,kind){
    const k=kind+':'+n.toLowerCase(),now=Date.now();
    let e=recoveryAttempts.get(k);
    if(!e||e.until<=now){
      if(!e&&recoveryAttempts.size>=4096){
        for(const [key,v] of recoveryAttempts)if(v.until<=now)recoveryAttempts.delete(key);
        if(recoveryAttempts.size>=4096)return false;
      }
      e={count:0,until:now+60000};recoveryAttempts.set(k,e);
    }
    if(e.count>=(kind==='request'?4:8))return false;
    e.count++;return true;
  }

  const account=async(c,name)=>(await c.query(`SELECT data->>'passwordHash' AS hash,data->>'banned' AS banned,data->>'passwordResetRequired' AS admin_reset FROM users WHERE name=$1 FOR UPDATE`,[name])).rows[0];
  const row=async(c,name)=>(await c.query('SELECT *,verification_expires>NOW() AS verify_live,reset_expires>NOW() AS reset_live,enrollment_after>NOW() AS enroll_cooldown,reset_after>NOW() AS reset_cooldown FROM psn_recovery_email WHERE name=$1 FOR UPDATE',[name])).rows[0];
  const reserve=async (c,to)=>{
    const recipient=(await c.query(`INSERT INTO psn_recovery_recipient_budget(recipient_hash,window_start,count) VALUES($1,NOW(),1)
    ON CONFLICT(recipient_hash) DO UPDATE SET count=CASE WHEN psn_recovery_recipient_budget.window_start<=NOW()-interval '1 hour' THEN 1 ELSE psn_recovery_recipient_budget.count+1 END,
    window_start=CASE WHEN psn_recovery_recipient_budget.window_start<=NOW()-interval '1 hour' THEN NOW() ELSE psn_recovery_recipient_budget.window_start END
    WHERE psn_recovery_recipient_budget.window_start<=NOW()-interval '1 hour' OR psn_recovery_recipient_budget.count<3 RETURNING recipient_hash`,[digest(to)])).rowCount===1;
    if(!recipient)return false;
    return (await c.query(`INSERT INTO psn_recovery_mail_budget(id,window_start,count) VALUES(1,NOW(),1)
    ON CONFLICT(id) DO UPDATE SET count=CASE WHEN psn_recovery_mail_budget.window_start<=NOW()-interval '1 hour' THEN 1 ELSE psn_recovery_mail_budget.count+1 END,
    window_start=CASE WHEN psn_recovery_mail_budget.window_start<=NOW()-interval '1 hour' THEN NOW() ELSE psn_recovery_mail_budget.window_start END
    WHERE psn_recovery_mail_budget.window_start<=NOW()-interval '1 hour' OR psn_recovery_mail_budget.count<$1 RETURNING id`,[budget])).rowCount===1;
  };
  const own=(s,name)=>s.connected&&s.userName===name&&!s.__sessionRevoked&&!s.__passwordResetRevoked;
  const tx=fn=>transaction('EMAIL RECOVERY',fn,{attempts:1});
  async function send(payload){
    try{await mailer(payload);return true;}catch(_){return false;}
  }
  async function enroll(socket, email, password, newAccountHash=null){
    const name=socket.userName, to=normalizeEmail(email);
    if(!enabled)return UNAVAILABLE;
    if(!name||!own(socket,name)||!to)return {success:false,message:'Enter a valid email address.'};
    if(!newAccountHash&& (typeof password!=='string'||!password||password.length>256))return {success:false,message:'Enter your current password.'};
    if(active>=4||(!newAccountHash&&!takeAuthAttempt(socket,name)))return {success:false,message:'Try again shortly.'};
    active++;
    try{
      let issue=await tx(async c=>{
        const a=await account(c,name);
        if(!validAccount(a)||!own(socket,name))return {error:'Account state changed. Sign in again.'};
        if(newAccountHash ? a.hash!==newAccountHash : !await bcrypt.compare(password,a.hash))return {error:'Incorrect current password.'};
        if(!own(socket,name))return {error:'Session ended.'};
        const e=await row(c,name);
        if(e?.verified_email===to)return {verified:true};
        if(e?.enroll_cooldown)return {error:'Please wait a minute before requesting another code.'};
        if(!await reserve(c,to))return {error:'Email service is busy. Try again later.'};
        const token=code(), hash=digest(token);
        await c.query(`INSERT INTO psn_recovery_email(name,pending_email,verification_hash,verification_password_hash,verification_expires,enrollment_after)
        VALUES($1,$2,$3,$4,NOW()+interval '10 minutes',NOW()+interval '1 minute')
        ON CONFLICT(name) DO UPDATE SET pending_email=EXCLUDED.pending_email,verification_hash=EXCLUDED.verification_hash,
        verification_password_hash=EXCLUDED.verification_password_hash,verification_expires=EXCLUDED.verification_expires,enrollment_after=EXCLUDED.enrollment_after`,[name,to,hash,digest(a.hash)]);
        return {token,hash};
      });
      if(issue.error)return {success:false,message:issue.error};
      if(issue.verified)return {success:true,verified:true,message:'This recovery email is already verified.'};
      if(!await send({to,kind:'verify',token:issue.token})){
        // Token may have been delivered despite a transport timeout. Keep it valid,
        // but clearly report uncertainty and allow resend after the cooldown.
        return {success:false,pending:true,message:'Could not confirm email delivery. Check your inbox or try again in a minute.'};
      }
      return {success:true,pending:true,message:'Verification code sent. Check your inbox.'};
    }catch(_){return {success:false,message:'Could not configure recovery email. Try again.'};}
    finally{active--;if(!newAccountHash)finishAuthAttempt(socket);}
  }
  async function status(s){
    const n=s.userName;if(!n||!own(s,n))return {success:false};
    if(Date.now()-(s.__recoveryStatusAt||0)<1000)return {success:false,message:'Try again shortly.'};s.__recoveryStatusAt=Date.now();
    try{
      const result=await tx(async c=>{
        const a=await account(c,n);if(!validAccount(a)||!own(s,n))return {success:false};
        const e=await row(c,n);
        return {success:true,available:enabled,verifiedEmail:e?.verified_email||'',pendingEmail:e?.pending_email||'',verificationCodeActive:!!(e?.verify_live&&e.verification_password_hash===digest(a.hash))};
      });
      return own(s,n)?result:{success:false};
    }catch(_){return {success:false,message:'Could not load recovery email.'};}
  }
  async function verify(s,data){
    const n=s.userName,d=codeDigest(data?.code);if(!enabled)return UNAVAILABLE;
    if(!n||!d||!own(s,n)||active>=4||!takeAuthAttempt(s,n))return INVALID;
    active++;
    try{
      return await tx(async c=>{
        const a=await account(c,n),e=a&&await row(c,n);
        if(!validAccount(a)||!own(s,n)||!e?.verify_live||!e.pending_email||e.verification_hash!==d||e.verification_password_hash!==digest(a.hash))return INVALID;
        await c.query(`UPDATE psn_recovery_email SET verified_email=pending_email,pending_email=NULL,verification_hash=NULL,verification_password_hash=NULL,verification_expires=NULL,reset_hash=NULL,reset_password_hash=NULL,reset_expires=NULL,reset_after=NULL WHERE name=$1`,[n]);
        return {success:true,verified:true,message:'Recovery email verified.'};
      });
    }catch(_){return {success:false,message:'Could not confirm verification. Try again.'};}
    finally{active--;finishAuthAttempt(s);}
  }
  async function issueReset(socket,data){
    if(!enabled)return UNAVAILABLE;
    const n=data?.name, to=normalizeEmail(data?.email);
    if(!isValidName(n)||!to||socket.userName)return GENERIC;
    // Acknowledge before lookup or mail delivery, identical for unknown IDs and mismatched emails.
    if(active>=4||!allowRecoveryAttempt(n,'request'))return GENERIC;
    active++;
    void (async()=>{
      try{
        const issue=await tx(async c=>{
          const a=await account(c,n);if(!validAccount(a))return null;
          const e=await row(c,n);
          if(!e||e.verified_email!==to||e.reset_cooldown||e.reset_live&&e.reset_password_hash===digest(a.hash))return null;
          if(!await reserve(c,to))return null;
          const token=code();
          await c.query(`UPDATE psn_recovery_email SET reset_hash=$2,reset_password_hash=$3,reset_expires=NOW()+interval '10 minutes',reset_after=NOW()+interval '1 minute' WHERE name=$1`,[n,digest(token),digest(a.hash)]);
          return {token};
        });
        if(issue)await send({to,kind:'reset',token:issue.token});
      }catch(_){}finally{active--;}
    })();
    return GENERIC;
  }
  async function completeReset(s,data){
    if(!enabled)return UNAVAILABLE;
    const n=data?.name,to=normalizeEmail(data?.email),d=codeDigest(data?.code),next=data?.newPassword;
    if(!isValidName(n)||!to||!d||!validateNewPassword(next,n)||s.userName||active>=4||!allowRecoveryAttempt(n,'complete'))return INVALID;
    active++;let wrote=false,success=false;
    try{
      const result=await tx(async c=>{
        const a=await account(c,n),e=a&&await row(c,n);
        if(!validAccount(a)||!e?.reset_live||e.verified_email!==to||e.reset_hash!==d||e.reset_password_hash!==digest(a.hash))return INVALID;
        if(await bcrypt.compare(next,a.hash))return {success:false,message:'Choose a different new password.'};
        const hash=await bcrypt.hash(next,10);
        // Lock order is users -> recovery row; consume the code in the same transaction.
        wrote=true;
        await c.query(`UPDATE users SET data=(data-'password')||jsonb_build_object('passwordHash',$2::text) WHERE name=$1`,[n,hash]);
        await c.query(`UPDATE psn_recovery_email SET reset_hash=NULL,reset_password_hash=NULL,reset_expires=NULL,pending_email=NULL,verification_hash=NULL,verification_password_hash=NULL,verification_expires=NULL WHERE name=$1`,[n]);
        await c.query('SELECT pg_notify($1,$2)',['profile_sync',JSON.stringify({name:n,instanceId,changes:{passwordChanged:true}})]);
        return {success:true,message:'Password changed. Sign in with your new password.'};
      });
      success=result.success===true;return result;
    }catch(_){return {success:false,uncertain:wrote,message:wrote?'Could not confirm the change. Try signing in with your new password.':'Could not reset the password. Try again.'};}
    finally{active--;if(success||wrote)disconnectUserSessions(n,'password_changed',{targetName:n,uncertain:!success});}
  }
  return {enabled,status,enroll,verify,issueReset,completeReset};
}
module.exports={SCHEMA,normalizeEmail,saveSignupRecoveryEmail,createMailer,createRecoveryEmail};
