// Run on your own desktop: node gmail-authorize.cjs "path/to/client_secret.json"
'use strict';
const fs=require('node:fs'),path=require('node:path'),http=require('node:http'),crypto=require('node:crypto');
const EMAIL='nopaystation.database@gmail.com';
const SCOPE='https://www.googleapis.com/auth/gmail.send';
const AUTH='https://accounts.google.com/o/oauth2/v2/auth';
const TOKEN='https://oauth2.googleapis.com/token';
const out=path.resolve(process.cwd(),'gmail-render-config.json');
async function main(){
  const input=process.argv[2];
  if(!input){console.log('Usage: node gmail-authorize.cjs "path/to/client_secret.json"');return;}
  if(fs.existsSync(out))throw Error('Output already exists. Move it to a private folder before running again.');
  const cfg=JSON.parse(fs.readFileSync(input,'utf8')).installed;
  if(!cfg||typeof cfg.client_id!=='string'||!cfg.client_id.endsWith('.apps.googleusercontent.com')||typeof cfg.client_secret!=='string'||!cfg.client_secret)throw Error('Expected the Desktop app OAuth client JSON.');
  const state=crypto.randomBytes(32).toString('base64url'),verifier=crypto.randomBytes(64).toString('base64url');
  const challenge=crypto.createHash('sha256').update(verifier).digest('base64url');
  let listener,timeout;
  try{
    let resolveCallback,rejectCallback;
    const callback=new Promise((resolve,reject)=>{resolveCallback=resolve;rejectCallback=reject;});
    listener=http.createServer((req,res)=>{
      const url=new URL(req.url,'http://127.0.0.1');
      if(req.method!=='GET'||url.pathname!=='/oauth2callback'||url.searchParams.get('state')!==state){res.writeHead(400,{'Content-Type':'text/plain','Cache-Control':'no-store'});res.end('Invalid authorization callback.');return;}
      if(url.searchParams.has('error')||!url.searchParams.get('code')){res.writeHead(400,{'Content-Type':'text/plain','Cache-Control':'no-store'});res.end('Authorization was not granted.');rejectCallback(Error('Authorization was not granted.'));return;}
      res.writeHead(200,{'Content-Type':'text/plain','Cache-Control':'no-store'});res.end('Authorization received. Return to the terminal to check the result.');resolveCallback(url.searchParams.get('code'));
    });
    await new Promise((resolve,reject)=>{listener.once('error',reject);listener.listen(0,'127.0.0.1',resolve);});
    const redirect='http://127.0.0.1:'+listener.address().port+'/oauth2callback';
    const url=new URL(AUTH);
    url.search=new URLSearchParams({client_id:cfg.client_id,redirect_uri:redirect,response_type:'code',scope:SCOPE,access_type:'offline',prompt:'consent',code_challenge:challenge,code_challenge_method:'S256',state,login_hint:EMAIL});
    console.log('Open this Google authorization URL in your desktop browser, select '+EMAIL+', and approve only sending email:\n\n'+url.href+'\n');
    timeout=setTimeout(()=>rejectCallback(Error('Authorization timed out. Run again.')),300000);
    const code=await callback;clearTimeout(timeout);
    const res=await fetch(TOKEN,{method:'POST',redirect:'error',signal:AbortSignal.timeout(15000),headers:{'Content-Type':'application/x-www-form-urlencoded'},body:new URLSearchParams({client_id:cfg.client_id,client_secret:cfg.client_secret,code,code_verifier:verifier,redirect_uri:redirect,grant_type:'authorization_code'})});
    if(!res.ok)throw Error('Google rejected the token exchange. Check the OAuth client and try again.');
    const data=await res.json();
    if(!data.refresh_token||!String(data.scope||'').split(' ').includes(SCOPE))throw Error('Google did not return the expected send-only refresh token. Check the permission and repeat consent.');
    const config={RECOVERY_EMAIL_PROVIDER:'gmail',RECOVERY_EMAIL_FROM:EMAIL,GMAIL_CLIENT_ID:cfg.client_id,GMAIL_CLIENT_SECRET:cfg.client_secret,GMAIL_REFRESH_TOKEN:data.refresh_token,RECOVERY_EMAIL_HOURLY_LIMIT:'15'};
    fs.writeFileSync(out,JSON.stringify(config,null,2)+'\n',{flag:'wx',mode:0o600});
    console.log('SUCCESS: gmail-render-config.json was created in the current directory. Copy its fields into Render Environment or merge them into the existing private server-secrets.json. Do not replace other values. No email was sent.');
  }finally{clearTimeout(timeout);if(listener){listener.close();listener.closeAllConnections?.();}}
}
main().catch(e=>{console.error('Setup failed:',e instanceof SyntaxError?'Invalid JSON.':e.message);process.exitCode=1;});
