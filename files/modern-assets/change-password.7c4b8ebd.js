/* Account settings: no passwords are persisted by this flow. */
(() => {
'use strict';
const $ = id => document.getElementById(id);
const modal = () => $('modal-change-password');
const inputs = () => ['change-password-current','change-password-new','change-password-confirm'].map($);
let owner='', active=false, busy=false, generation=0, returnFocus=null, closeTimer;
const name = () => localStorage.getItem('psn_username') || '';
const socket = () => typeof socketChat !== 'undefined' ? socketChat : null;
const available=()=>socket()?.connected===true&&socket()?.__psnPasswordChangeSupported===true;
window.syncPsnPasswordChangeAvailability=()=>{const btn=$('btn-change-password');if(btn){btn.disabled=!available();btn.title=available()?'':'Password change is unavailable until the server supports it.';}};
const status = (message='',error=false) => {
  const node=$('change-password-status');
  node.textContent=message;
  node.classList.toggle('is-error',error);
};
const clearFields = () => {
  inputs().forEach(input=>{if(input)input.value='';});
  if($('change-password-username'))$('change-password-username').value='';
};
function validNext(value){
  return value.length>=4 && value.length<=32 && new TextEncoder().encode(value).length<=72 &&
    value===value.trim() && value.toLowerCase()!==owner.toLowerCase();
}
function update(){
  const [current,next,confirm]=inputs().map(el=>el.value.trim());
  const valid=!!current && current!==next && validNext(next) && next===confirm;
  $('change-password-submit').disabled=busy||!valid;
  return valid;
}
function setBusy(value){
  busy=value;
  modal().classList.toggle('is-busy',value);
  inputs().forEach(el=>el.disabled=value);
  modal().querySelectorAll('[data-password-close]').forEach(el=>el.disabled=value);
  $('change-password-submit').textContent=value?'SAVING…':'CONFIRM';
  update();
}
function close(force=false){
  if(!active||(!force&&busy))return false;
  active=false; generation++; owner=''; clearFields(); setBusy(false); status();
  modal().classList.remove('show');
  clearTimeout(closeTimer);
  closeTimer=setTimeout(()=>{if(!active)modal().style.display='none';},300);
  if(!force&&returnFocus?.isConnected)returnFocus.focus();
  returnFocus=null;
  return true;
}
window.closePsnChangePasswordModal=close;
function handleChanged(data={}){
  const target=typeof data.targetName==='string'?data.targetName:'';
  if(!target||target!==name())return;
  close(true);
  // Clear old remembered credentials and terminate the local session immediately.
  window.psnReturnToLoginScreen(target);
  window.showSessionNoticeScreen?.({type:'refresh',icon:'fa-key',title:data.uncertain?'Sign In Again':'Password Changed',
    message:data.uncertain?'The password change could not be confirmed. Sign in again to check.':'Sign in again with your new password.',detail:data.uncertain?'Try the new password first.':'Your active sessions have been signed out.',delay:2300});
}
window.handlePsnPasswordChanged=handleChanged;
function submit(event){
  event.preventDefault();
  if(!active||busy||!update())return;
  const client=socket(), account=owner, session=generation;
  if(!available()||account!==name()||window.isProfileLoaded!==true){
    status('Reconnect to the server before changing your password.',true);return;
  }
  const [currentPassword,newPassword]=inputs().map(el=>el.value.trim());
  setBusy(true);
  clearFields();
  status('Changing your password…');
  let settled=false;
  const finish=(err,response)=>{
    if(settled)return;settled=true;
    if(!active||generation!==session||owner!==account||name()!==account||socket()!==client)return;
    if(!err&&response?.success===true){handleChanged({targetName:account});return;}
    if(err){handleChanged({targetName:account,uncertain:true});return;}
    setBusy(false);
    status(response?.message||'Could not change your password.',true);
    if(typeof playUiError==='function')playUiError();
    inputs()[0].focus();
  };
  try{client.timeout(15000).emit('change_own_password',{currentPassword,newPassword},finish);}
  catch(_){finish(true);}
}
window.openPsnChangePasswordModal=function(){
  if(active)return;
  const client=socket();
  if(!name()||window.isProfileLoaded!==true||!available()){
    if(typeof playUiError==='function')playUiError();
    if(typeof showToastNotification==='function')showToastNotification('Change Password','Sign in and connect to the server first.');
    return;
  }
  const node=modal();
  if(!node)return;
  if(node.parentNode!==document.body)document.body.appendChild(node);
  if(!node.dataset.bound){
    node.dataset.bound='1';
    $('change-password-form').addEventListener('submit',submit);
    inputs().forEach(el=>el.addEventListener('input',()=>{const [current,next,confirm]=inputs().map(field=>field.value.trim());status(confirm&&confirm!==next?'Passwords do not match.':next&&current===next?'Choose a different password.':next&&new TextEncoder().encode(next).length>72?'Choose a password with fewer multibyte characters.':next&&next.toLowerCase()===owner.toLowerCase()?'Password must be different from your Online ID.':'',!!(confirm&&confirm!==next||next&&current===next||next&&new TextEncoder().encode(next).length>72||next&&next.toLowerCase()===owner.toLowerCase()));update();}));
    node.querySelectorAll('[data-password-close]').forEach(el=>el.addEventListener('click',()=>{if(close()&&typeof playUiBack==='function')playUiBack();}));
    node.addEventListener('pointerdown',event=>{if(event.target===node)close();});
    node.addEventListener('keydown',event=>{
      if(event.key==='Escape'){event.preventDefault();event.stopPropagation();close();}
      if(event.key==='Tab'){
        const focusable=[...node.querySelectorAll('button:not(:disabled),input:not(:disabled):not([type=hidden])')];
        if(!focusable.length){event.preventDefault();return;}
        if(event.shiftKey&&document.activeElement===focusable[0]){event.preventDefault();focusable.at(-1).focus();}
        else if(!event.shiftKey&&document.activeElement===focusable.at(-1)){event.preventDefault();focusable[0].focus();}
      }
    });
  }
  returnFocus=document.activeElement;
  owner=name();active=true;generation++;clearTimeout(closeTimer);
  clearFields();$('change-password-username').value=owner;setBusy(false);status();
  node.style.display='flex';
  const token=generation;
  requestAnimationFrame(()=>requestAnimationFrame(()=>{if(active&&token===generation){node.classList.add('show');inputs()[0].focus();}}));
};
})();
