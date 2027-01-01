/* Private email recovery. Do not put email addresses or recovery codes in profile data/localStorage. */
(()=>{
'use strict';
const $=id=>document.getElementById(id);
const authSocket=()=>typeof socketChat!=='undefined'?socketChat:null;
const name=()=>localStorage.getItem('psn_username')||'';
const available=()=>authSocket()?.connected===true&&authSocket()?.__psnRecoveryEmailSupported===true;
const validEmail=v=>typeof v==='string'&&v.length<=254&&/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(v);
const validPassword=(v,n)=>v.length>=4&&v.length<=32&&v.toLowerCase()!==n.toLowerCase()&&new TextEncoder().encode(v).length<=72;
const codeOK=v=>/^[a-f0-9]{24}$/i.test(v);
let busy=false, generation=0, mode='',owner='',done=false, closeTimer=0;
const dialog=()=>$('psn-recovery-dialog');
const val=id=>$(id).value.trim();
const reply=(msg,error=false)=>{$('recovery-dialog-status').textContent=msg||'';$('recovery-dialog-status').classList.toggle('is-error',error);};
const rpc=(client,event,payload,ms=15000)=>new Promise((resolve,reject)=>{
  if(!client?.connected)return reject(Error('Connection unavailable'));
  client.timeout(ms).emit(event,payload,(err,result)=>err?reject(Error('Request timed out')):resolve(result||{}));
});
window.syncPsnRecoveryEmailAvailability=()=>{
  const b=$('btn-recovery-email');if(b){b.disabled=!available();b.title=available()?'':'Email recovery is not configured on the connected server.';}
};
function update(){
  const isReset=mode==='reset',isEnroll=mode==='enroll';
  const email=val('recovery-email-address'),id=val('recovery-online-id'),newPass=val('recovery-new-password'),confirm=val('recovery-confirm-password');
  $('recovery-send').disabled=busy||done||!validEmail(email)||(isReset?!id:!val('recovery-current-password'));
  $('recovery-verify').disabled=busy||done||!codeOK(val('recovery-code'))||(isReset&&(!id||!validEmail(email)||!validPassword(newPass,id)||newPass!==confirm));
  for(const input of dialog().querySelectorAll('input'))input.disabled=busy||done;
  $('recovery-close').disabled=busy;
  $('recovery-x').disabled=busy;
  $('recovery-send').textContent=busy?'PLEASE WAIT…':isEnroll?'SEND CODE':'SEND RESET CODE';
}
function resetFields(){for(const input of dialog().querySelectorAll('input'))input.value='';}
function resetVerified(d){d.classList.remove('is-verified');$('recovery-success').hidden=true;}
function showVerified(){
  const d=dialog();done=true;resetFields();$('psn-recovery-form').scrollTop=0;
  $('recovery-success').hidden=false;d.classList.add('is-verified');
  $('recovery-done').focus({preventScroll:true});
}
function identityCurrent(id){return dialog().open&&generation===id&&(mode!=='enroll'||owner===name());}
function finishClose(immediate=false){
  const d=dialog();generation++;busy=false;mode='';owner='';done=false;
  const closing=generation;
  const hide=()=>{if(generation!==closing||mode)return;if(d.open)d.close();resetFields();reply();resetVerified(d);};
  d.classList.remove('show');clearTimeout(closeTimer);
  if(!d.open||immediate||matchMedia('(prefers-reduced-motion: reduce)').matches)hide();
  else closeTimer=setTimeout(hide,300);
}
function requestClose(){
  if(!mode||busy)return;
  if(typeof playUiBack==='function')playUiBack();
  finishClose();
}
function open(kind,initialId=''){
  if(dialog().open||busy)return false;
  const d=dialog();
  if(d.parentNode!==document.body)document.body.appendChild(d);
  clearTimeout(closeTimer);d.classList.remove('show');
  mode=kind;d.dataset.recoveryMode=kind;owner=kind==='enroll'?name():'';generation++;done=false;resetFields();reply();resetVerified(d);
  $('recovery-dialog-heading').textContent=kind==='enroll'?'Recovery Email':'Reset Password';
  $('recovery-dialog-icon').className=kind==='enroll'?'fas fa-envelope':'fas fa-key';
  $('recovery-email-label').textContent=kind==='enroll'?'Recovery email':'Verified recovery email';
  $('recovery-code-label').textContent=kind==='enroll'?'Verification code':'Recovery code';
  $('recovery-enroll-fields').hidden=kind!=='enroll';
  $('recovery-reset-id').hidden=kind!=='reset';
  $('recovery-new-fields').hidden=kind!=='reset';
  $('recovery-verify').textContent=kind==='enroll'?'VERIFY':'RESET PASSWORD';
  $('recovery-online-id').value=initialId;
  $('recovery-email-summary').textContent='';$('recovery-email-summary').hidden=true;
  d.showModal();update();
  const opening=generation;
  const reveal=()=>{if(d.open&&generation===opening&&mode)d.classList.add('show');};
  if(matchMedia('(prefers-reduced-motion: reduce)').matches)reveal();
  else requestAnimationFrame(()=>requestAnimationFrame(reveal));
  return true;
}
async function loadStatus(){
  const id=generation;busy=true;update();
  try{
    const r=await rpc(authSocket(),'recovery_email_status',{});
    if(!identityCurrent(id))return;
    if(!r.success){reply(r.message||'Could not load recovery email.',true);return;}
    const summary=$('recovery-email-summary');
    summary.textContent=r.verifiedEmail?'Verified email: '+r.verifiedEmail:'No verified recovery email.';
    summary.hidden=false;
    if(r.verifiedEmail)$('recovery-email-label').textContent='New recovery email';
    if(r.pendingEmail){$('recovery-email-address').value=r.pendingEmail;reply(r.verificationCodeActive?'Enter the verification code sent to your email.':'Email saved. Request a verification code to confirm it.');if(r.verificationCodeActive)$('recovery-code').focus();}
  }catch(_){if(identityCurrent(id))reply('Could not connect to the email recovery service.',true);}
  finally{if(generation===id){busy=false;update();}}
}
window.openPsnRecoveryEmail=()=>{
  if(!available()||!name()||window.isProfileLoaded!==true)return;
  if(open('enroll'))void loadStatus();
};
window.openPsnForgotPassword=(source='login')=>{
  if(window.isProfileLoaded===true)return;
  const n=source==='create'?$('new-psn-id')?.value:$('login-psn-username')?.value;
  open('reset',n||'');
};
async function preAuthRpc(event,payload){
  if(window.isProfileLoaded===true)throw Error('Already signed in');
  // Reuse only a known connected pre-auth socket, otherwise open a temporary
  // connection to the same validated endpoint list used for signing in.
  const s=authSocket();
  if(s?.connected){
    let cap;try{cap=await rpc(s,'recovery_email_available',{},3000);}catch(_){}
    if(cap?.success&&cap.available)return rpc(s,event,payload);
    if(cap?.success&&!cap.available)return {success:false,message:'Email recovery is currently unavailable. Contact an administrator.'};
  }
  if(!await loadPsnServerEndpoints())throw Error('Server unavailable');
  const urls=[serverUrls[currentServerIndex],...serverUrls].filter((x,i,a)=>x&&a.indexOf(x)===i).slice(0,2);
  for(const url of urls){
    const client=io(url,{forceNew:true,reconnection:false,timeout:7000,autoConnect:false});let emitted=false;
    try{
      await new Promise((resolve,reject)=>{client.once('connect',resolve);client.once('connect_error',reject);client.connect();});
      let cap;try{cap=await rpc(client,'recovery_email_available',{},3000);}catch(_){continue;}
      if(!cap?.available)continue;
      // Once data has been sent, never retry a potentially committed reset.
      emitted=true;return await rpc(client,event,payload);
    }catch(e){if(emitted)throw e;}
    finally{client.disconnect();}
  }
  return {success:false,message:'Email recovery is currently unavailable. Contact an administrator.'};
}
async function action(send){
  if(!mode||busy||done||$(send?'recovery-send':'recovery-verify').disabled)return;
  if(typeof playUiClick==='function')playUiClick();
  const id=generation,isReset=mode==='reset',account=val('recovery-online-id'),email=val('recovery-email-address');
  const event=isReset?(send?'recovery_email_request':'recovery_email_complete'):(send?'recovery_email_enroll':'recovery_email_verify');
  let payload=isReset?{name:account,email,...(send?{}:{code:val('recovery-code'),newPassword:val('recovery-new-password')})}:send?{email,currentPassword:val('recovery-current-password')}:{code:val('recovery-code')};
  if(!send&&isReset&&(!validPassword(payload.newPassword,account)||payload.newPassword!==val('recovery-confirm-password')))return;
  busy=true;update();reply(send?'Requesting code…':'Checking code…');
  $('recovery-current-password').value='';
  try{
    const r=isReset?await preAuthRpc(event,payload):await rpc(authSocket(),event,payload);
    if(!identityCurrent(id))return;
    reply(r.message||(r.success?'Done.':'Could not complete the request.'),!r.success);
    if(isReset&&!send&&r.uncertain)localStorage.removeItem(account+'_psn_password');
    if(r.success&&!send){
      if(isReset){
        localStorage.removeItem(account+'_psn_password'); // only a matching account on this device
        if($('login-psn-pass'))$('login-psn-pass').value='';
        done=true;resetFields();
      }else{
        showVerified();
      }
    }
  }catch(_){
    if(identityCurrent(id))reply(!send&&isReset?'Could not confirm the reset. Try signing in with the new password before requesting another code.':'Could not connect. Please try again.',true);
  }finally{
    payload=null;
    if(generation===id){if(!send){$('recovery-code').value='';$('recovery-new-password').value='';$('recovery-confirm-password').value='';}busy=false;update();}
  }
}
window.psnRecoverySignupNotice=data=>{
  const show=()=>{
    if(window.isProfileLoaded!==true||!data?.targetName||name()!==data.targetName)return;
    if(data?.pending&&available())window.openPsnRecoveryEmail();
    else if(data?.message&&typeof showToastNotification==='function')showToastNotification('Recovery Email',data.message);
  };
  if(typeof runPsnAfterHomeInteractive==='function')runPsnAfterHomeInteractive(show);
  else show();
};
function bind(){
  const d=dialog();if(!d)return;
  d.addEventListener('input',()=>update());
  d.addEventListener('cancel',e=>{e.preventDefault();requestClose();});
  d.addEventListener('close',()=>{if(mode&&!d.open)finishClose(true);});
  d.addEventListener('pointerdown',e=>{if(e.target===d)requestClose();});
  d.addEventListener('keydown',e=>{if(e.key==='Escape')e.stopPropagation();});
  $('recovery-close').addEventListener('click',requestClose);
  $('recovery-x').addEventListener('click',requestClose);
  $('recovery-done').addEventListener('click',requestClose);
  $('recovery-send').addEventListener('click',()=>void action(true));
  $('recovery-verify').addEventListener('click',()=>void action(false));
  d.addEventListener('submit',e=>e.preventDefault());
}
if(document.readyState==='loading')document.addEventListener('DOMContentLoaded',bind,{once:true});else bind();
})();
