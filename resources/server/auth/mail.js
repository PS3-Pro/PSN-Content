'use strict';
function normalizeEmail(raw){
  if(typeof raw!=='string')return '';
  const s=raw.trim();
  if(s.length>254||! /^[A-Za-z0-9.!#$%&'*+/=?^_`{|}~-]{1,64}@[A-Za-z0-9](?:[A-Za-z0-9.-]*[A-Za-z0-9])?\.[A-Za-z]{2,63}$/.test(s)||s.includes('..'))return '';
  return s.toLowerCase();
}

const BRAND='NoPayStation Network Database';
const SITE='https://ps3-pro.github.io/PSN-Content/files/website/modern.html';
const LOGO='https://raw.githubusercontent.com/PS3-Pro/PSN-Content/main/resources/interface/modern/images/favicon/apple-touch-icon.png';
function renderRecoveryMail(kind,token){
  if(!['verify','reset'].includes(kind)||typeof token!=='string'||!/^[A-F0-9]{24}$/.test(token))throw Error('Invalid recovery mail');
  const verify=kind==='verify';
  const subject=verify?'Verify your recovery email':'Reset your password';
  const intro=verify?'Confirm your email address to enable account recovery.':'We received a request to reset your account password. Enter the recovery code below to continue.';
  const text=BRAND+'\n\n'+subject+'\n\n'+intro+'\n\n'+token+'\n\nThis code expires in 10 minutes and can only be used once. Never share it. If you did not request this, ignore this message.\n\n'+SITE;
  // Inline styles and table layout support desktop/mobile mail clients; plaintext fallback included.
  const html=`<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>${subject}</title></head><body style="margin:0;padding:0;background:#060c16;color:#fff;font-family:Arial,Helvetica,sans-serif;"><table role="presentation" width="100%" cellspacing="0" cellpadding="0" style="background:#060c16;"><tr><td align="center" style="padding:24px 12px;"><table role="presentation" width="100%" cellspacing="0" cellpadding="0" style="max-width:540px;background:#101c2d;border:1px solid #2a405d;border-radius:20px;"><tr><td align="center" style="padding:28px 18px 22px;background:#0d3156;border-radius:19px 19px 0 0;"><img width="64" height="64" alt="" src="${LOGO}" style="display:block;margin:0 auto 12px;border-radius:14px;"><div style="font-size:21px;font-weight:bold;color:#fff;">NoPayStation</div><div style="font-size:11px;letter-spacing:2px;color:#b8d7f5;line-height:1.6;">NETWORK DATABASE</div></td></tr><tr><td align="center" style="padding:28px 18px;"><h1 style="font-size:24px;line-height:1.3;color:#fff;margin:0 0 14px;">${subject}</h1><p style="font-size:14px;line-height:1.6;color:#c8d6e7;margin:0 0 22px;">${intro}</p><table role="presentation" width="100%" cellspacing="0" cellpadding="0" style="background:#142f50;border:1px solid #365679;border-radius:12px;"><tr><td align="center" style="padding:18px 8px;"><div style="font-size:11px;letter-spacing:1.5px;color:#a8c8e9;margin-bottom:12px;">${verify?'VERIFICATION':'RECOVERY'} CODE</div><div style="font-family:Consolas,monospace;font-size:19px;line-height:1.7;font-weight:bold;color:#fff;word-break:break-all;overflow-wrap:anywhere;">${token}</div></td></tr></table><p style="font-size:13px;color:#b8cce1;line-height:1.5;margin:16px 0 24px;">This code expires in 10 minutes and works only once. Never share it.</p><a href="${SITE}" style="color:#fff;background:#2066a9;border-radius:24px;padding:12px 22px;display:inline-block;text-decoration:none;font-size:14px;font-weight:bold;">Open NoPayStation</a></td></tr><tr><td align="center" style="padding:20px 18px;border-top:1px solid #2a405d;color:#a8b8cd;font-size:12px;line-height:1.6;">If you did not request this, you can ignore this email.<br><br>NoPayStation Network Database</td></tr></table></td></tr></table></body></html>`;
  return {subject,text,html};
}

const {randomBytes}=require('node:crypto');
const TOKEN_URL='https://oauth2.googleapis.com/token';
const SEND_URL='https://gmail.googleapis.com/gmail/v1/users/me/messages/send';
const encodePart=s=>Buffer.from(s,'utf8').toString('base64').match(/.{1,76}/g).join('\r\n');
function makeMime(from,to,{subject,text,html}){
  // Addresses are validated by the caller; keep defense in depth for MIME headers.
  if([from,to,subject].some(v=>typeof v!=='string'||/[\r\n]/.test(v)))throw Error('Invalid mail header');
  const boundary='psn_'+randomBytes(18).toString('hex');
  return [`From: ${BRAND} <${from}>`,`To: ${to}`,`Subject: ${subject}`,'MIME-Version: 1.0',`Content-Type: multipart/alternative; boundary="${boundary}"`,'',`--${boundary}`,'Content-Type: text/plain; charset=UTF-8','Content-Transfer-Encoding: base64','',encodePart(text),`--${boundary}`,'Content-Type: text/html; charset=UTF-8','Content-Transfer-Encoding: base64','',encodePart(html),`--${boundary}--`,''].join('\r\n');
}
function createGmailMailer(get,from,fetchImpl=fetch){
  const id=get('GMAIL_CLIENT_ID'),secret=get('GMAIL_CLIENT_SECRET'),refresh=get('GMAIL_REFRESH_TOKEN');
  if(!from||!id||!secret||!refresh)return null;
  let token='',expiry=0,pending=null;
  async function accessToken(){
    if(token&&Date.now()<expiry)return token;
    if(pending)return pending;
    pending=(async()=>{
      const res=await fetchImpl(TOKEN_URL,{method:'POST',redirect:'error',signal:AbortSignal.timeout(6000),headers:{'Content-Type':'application/x-www-form-urlencoded'},body:new URLSearchParams({client_id:id,client_secret:secret,refresh_token:refresh,grant_type:'refresh_token'})});
      if(!res.ok){try{await res.body?.cancel();}catch(_){}throw Error('Gmail authorization failed');}
      const data=await res.json();
      if(typeof data.access_token!=='string'||!data.access_token||!Number.isFinite(Number(data.expires_in)))throw Error('Invalid Gmail authorization response');
      token=data.access_token;expiry=Date.now()+Math.max(0,Number(data.expires_in)-60)*1000;
      return token;
    })();
    try{return await pending;}finally{pending=null;}
  }
  return async(to,message)=>{
    const access=await accessToken();
    const res=await fetchImpl(SEND_URL,{method:'POST',redirect:'error',signal:AbortSignal.timeout(6000),headers:{Authorization:'Bearer '+access,'Content-Type':'application/json'},body:JSON.stringify({raw:Buffer.from(makeMime(from,to,message),'utf8').toString('base64url')})});
    try{await res.body?.cancel();}catch(_){}
    if(res.status===401&&token===access){token='';expiry=0;}
    if(!res.ok)throw Error('Gmail delivery rejected');
  };
}

function createMailer(get, fetchImpl=fetch){
  const provider=get('RECOVERY_EMAIL_PROVIDER').toLowerCase();
  const from=normalizeEmail(get('RECOVERY_EMAIL_FROM'));
  const key=provider==='resend'?get('RESEND_API_KEY'):provider==='brevo'?get('BREVO_API_KEY'):'';
  const gmail=provider==='gmail'?createGmailMailer(get,from,fetchImpl):null;
  if(!from||(!gmail&&!key))return null;
  return async ({to,kind,token})=>{
    to=normalizeEmail(to);
    if(!to)throw Error('Invalid recovery recipient');
    const message=renderRecoveryMail(kind,token);
    if(gmail)return gmail(to,message);
    const {subject,text,html}=message;
    const resend=provider==='resend';
    const res=await fetchImpl(resend?'https://api.resend.com/emails':'https://api.brevo.com/v3/smtp/email',{
      method:'POST',redirect:'error',signal:AbortSignal.timeout(8000),
      headers:{'Content-Type':'application/json',...(resend?{Authorization:'Bearer '+key}:{'api-key':key})},
      body:JSON.stringify(resend?{from:BRAND+' <'+from+'>',to:[to],subject,text,html}:{sender:{name:BRAND,email:from},to:[{email:to}],subject,textContent:text,htmlContent:html})
    });
    try{await res.body?.cancel();}catch(_){}
    if(!res.ok)throw Error('Transactional email rejected');
  };
}
module.exports={BRAND,renderRecoveryMail,normalizeEmail,createMailer};
