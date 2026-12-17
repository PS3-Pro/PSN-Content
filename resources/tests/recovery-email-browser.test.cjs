'use strict';
const assert=require('node:assert/strict'),fs=require('node:fs'),path=require('node:path'),http=require('node:http');
const {chromium}=require('playwright');
const web=path.resolve(__dirname,'../../files/website'),html=fs.readFileSync(path.join(web,'modern.html'),'utf8');
const asset=(n,e)=>html.match(new RegExp('modern-assets/('+n+'\\.[0-9a-f]{8}\\.'+e+')'))[1];
const read=(n,e)=>fs.readFileSync(path.join(web,'modern-assets',asset(n,e)),'utf8');
const boot=read('boot-and-interface','js'),picker=boot.slice(boot.indexOf('const avatarPickerCache='),boot.indexOf('function initializeUserData()'));
const modeCode=boot.slice(boot.indexOf('let psnLegacyUsernameUnlock = false;'),boot.indexOf('function getPsnOnlineIdDefaultMaxLength()'));
const formParts=html.slice(html.indexOf('<form class="ps5-auth-container" id="psn-create-account-form"'),html.indexOf('</form>',html.indexOf('<form class="ps5-auth-container" id="psn-create-account-form"')));
const subtitle=formParts.match(/<p id="add-user-auth-subtitle"[^]*?<\/p>/)[0];
const emailGroup=formParts.match(/<div class="ps5-form-group" id="new-psn-email-group"[^]*?<\/div>\s*<\/div>/)[0];
const options=formParts.match(/<div class="psn-auth-options"[^]*?<\/div>/)[0];
const dialog=html.slice(html.indexOf('<dialog id="psn-recovery-dialog"'),html.indexOf('</dialog>',html.indexOf('<dialog id="psn-recovery-dialog"'))+9);
const base=['styles-before-case','styles-after-case','styles-polish'].map(n=>read(n,'css')).join('\n');
const css=read('recovery-email','css'),js=read('recovery-email','js');
const png=Buffer.from('iVBORw0KGgoAAAANSUhEUgAAAAQAAAAECAYAAACp8Z5+AAAAFUlEQVR4nGNMaX/4nwEJMDGgAcICALcvAtM2Kbc2AAAAAElFTkSuQmCC','base64');
const fixture=`<!doctype html><meta name="viewport" content="width=device-width,initial-scale=1"><style>${base}\n${css}\nbody{background:#102040;color:white}#name-input-overlay{position:relative;display:block}#name-input-overlay .ps5-auth-container{display:block}#main-avatar-preview{width:100px;height:100px}</style>
<div id="name-input-overlay"><div class="ps5-auth-container">
<button class="ps5-avatar-arrow" id="prev" onclick="prevAvatar()">‹</button><img alt="Selected" id="main-avatar-preview"><button class="ps5-avatar-arrow" id="next" onclick="nextAvatar()">›</button><div id="avatar-indicator"></div>
${subtitle}<input id="new-psn-id" value="Tester">${emailGroup}${options}<button id="btn-create-profile">Confirm</button>
</div></div><button id="btn-recovery-email" onclick="openPsnRecoveryEmail()">Manage</button><input id="login-psn-pass">
${dialog}
<script>const AVAILABLE_AVATARS=Array.from({length:15},(_,i)=>'/a'+i+'.png');let currentAvatarIndex=0,selectedAvatarUrl=AVAILABLE_AVATARS[0];
${picker}
${modeCode}
window.isProfileLoaded=true;localStorage.setItem('psn_username','Tester');window.events=[];
window.socketChat={connected:true,__psnRecoveryEmailSupported:true,timeout(){return this},emit(event,p,ack){events.push(event);const result=event==='recovery_email_status'?{success:true,available:true,verifiedEmail:'',pendingEmail:''}:event==='recovery_email_available'?{success:true,available:true}:{success:true,message:'OK',pending:true};ack(null,result)}};
renderAvatarPicker();
</script><script>${js}</script>`;
const server=http.createServer((req,res)=>{if(req.url==='/'){res.setHeader('Content-Type','text/html');res.end(fixture);}else if(/^\/a[0-9]+\.png$/.test(req.url)){setTimeout(()=>{res.setHeader('Content-Type','image/png');res.setHeader('Cache-Control','public,max-age=600');res.end(png);},100);}else{res.statusCode=404;res.end();}});
(async()=>{let browser;try{
  await new Promise(r=>server.listen(0,'127.0.0.1',r));
  browser=await chromium.launch({headless:true});
  for(const size of [{width:1363,height:936},{width:360,height:760}]){
    const page=await browser.newPage({viewport:size});await page.goto('http://127.0.0.1:'+server.address().port);
    await page.waitForFunction(()=>avatarPickerCache.get('/a1.png')?.ready&&avatarPickerCache.get('/a2.png')?.ready);
    const timing=await page.evaluate(()=>{const start=performance.now();document.getElementById('next').click();const a=document.getElementById('avatar-indicator').textContent;document.getElementById('next').click();const b=document.getElementById('avatar-indicator').textContent;return {a,b,ms:performance.now()-start};});
    assert.deepEqual([timing.a,timing.b],['2 / 15','3 / 15']);assert.ok(timing.ms<100);
    assert.equal(await page.evaluate(()=>avatarPickerMotion.effect.getTiming().duration),320);
    await page.waitForFunction(()=>avatarPickerMotion.playState==='finished');
    assert.equal(await page.locator('#new-psn-email').evaluate(e=>e.required&&!e.checkValidity()),true);
    assert.ok(await page.evaluate(()=>getPsnSignupEmailError('',false)));
    assert.equal(await page.evaluate(()=>getPsnSignupEmailError('fixture@example.test',false)),'');
    const remember=await page.locator('.ps5-remember-toggle').boundingBox(),forgot=await page.locator('.psn-auth-forgot').boundingBox();
    assert.ok(Math.abs(remember.y+remember.height/2-forgot.y-forgot.height/2)<2,'Remember and Forgot must share a row');
    await page.locator('#add-user-auth-mode').click();
    assert.equal(await page.locator('#new-psn-email').evaluate(e=>e.disabled&&!e.required),true);
    assert.equal(await page.locator('#new-psn-email-group').isVisible(),false);
    assert.equal(await page.evaluate(()=>getPsnSignupEmailError('',true)),'');
    await page.locator('#add-user-auth-mode').click();
    assert.equal(await page.locator('#new-psn-email').isVisible(),true);
    assert.equal(await page.locator('#next').evaluate(el=>getComputedStyle(el).backgroundColor),'rgb(255, 255, 255)');
    await page.locator('#btn-recovery-email').click();await page.locator('#psn-recovery-dialog').waitFor({state:'visible'});
    await page.locator('#recovery-email-address').fill('tester@example.test');
    await page.locator('#recovery-current-password').fill('fixture');
    await page.locator('#recovery-send').click();await page.getByText('OK',{exact:true}).waitFor();
    await page.locator('#recovery-code').fill('A'.repeat(24));await page.locator('#recovery-verify').click();
    await page.getByText('Recovery email verified.',{exact:true}).waitFor();
    await page.locator('#recovery-close').click();
    assert.equal(await page.locator('#psn-recovery-dialog').isVisible(),false);
    await page.evaluate(()=>{window.isProfileLoaded=false;localStorage.removeItem('psn_username');localStorage.setItem('Tester_psn_password','fixture');});
    await page.locator('.psn-auth-forgot').click();await page.locator('#psn-recovery-dialog').waitFor({state:'visible'});
    const bounds=await page.locator('#psn-recovery-dialog').boundingBox();assert.ok(bounds.width<=size.width&&bounds.height<=size.height);
    assert.equal(await page.locator('#recovery-online-id').inputValue(),'Tester');
    await page.locator('#recovery-email-address').fill('tester@example.test');
    await page.locator('#recovery-send').click();
    await page.locator('#recovery-code').fill('A'.repeat(24));
    await page.locator('#recovery-new-password').fill('abc');await page.locator('#recovery-confirm-password').fill('abc');
    assert.equal(await page.locator('#recovery-verify').isDisabled(),true);
    await page.locator('#recovery-new-password').fill('abcd');await page.locator('#recovery-confirm-password').fill('abcd');
    await page.locator('#recovery-verify').click();await page.getByText('OK',{exact:true}).waitFor();
    assert.equal(await page.evaluate(()=>localStorage.getItem('Tester_psn_password')),null);
    assert.deepEqual(await page.evaluate(()=>events),['recovery_email_status','recovery_email_enroll','recovery_email_verify','recovery_email_available','recovery_email_request','recovery_email_available','recovery_email_complete']);
    await page.locator('#recovery-close').click();await page.close();
    console.log(size,'warm two consecutive avatar clicks:',timing.ms.toFixed(2),'ms; enrollment and reset UI passed');
  }
}catch(e){console.error(e);process.exitCode=1;}finally{await browser?.close();server.close();}})();
