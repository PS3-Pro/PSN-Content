'use strict';
const assert=require('node:assert/strict'),fs=require('node:fs'),path=require('node:path'),http=require('node:http');
const {chromium}=require(process.env.PSN_TEST_PLAYWRIGHT_MODULE||'playwright');
const root=path.resolve(__dirname,'../..'),web=path.join(root,'files/website');
const html=fs.readFileSync(path.join(web,'modern.html'),'utf8');
const modal=html.slice(html.indexOf('<div id="modal-change-password"'),html.indexOf('<div id="modal-self-delete-account"'));
const asset=(name,ext)=>html.match(new RegExp('modern-assets/('+name+'\\.[0-9a-f]{8}\\.'+ext+')'))[1];
const css=fs.readFileSync(path.join(web,'modern-assets',asset('change-password','css')),'utf8');
const baseCss=['styles-before-case','styles-after-case','styles-polish'].map(name=>fs.readFileSync(path.join(web,'modern-assets',asset(name,'css')),'utf8')).join('\n');
const script=fs.readFileSync(path.join(web,'modern-assets',asset('change-password','js')),'utf8');
const fixture=`<!doctype html><meta name="viewport" content="width=device-width, initial-scale=1"><style>${baseCss}\n${css}</style><button id="open" onclick="openPsnChangePasswordModal()">Change Password</button>${modal}
<script>localStorage.setItem('psn_username','Tester');window.isProfileLoaded=true; window.calls=[];window.nextReply={success:false,message:'Incorrect current password.'};window.socketChat={connected:true,__psnPasswordChangeSupported:true,timeout(){return this},emit(event,payload,done){calls.push({event,keys:Object.keys(payload)});done(null,nextReply)}};window.psnReturnToLoginScreen=()=>{localStorage.removeItem('psn_username');window.signedOut=true};window.showSessionNoticeScreen=()=>{};window.playUiHover=()=>{};</script><script>${script}</script>`;
const server=http.createServer((req,res)=>{if(req.url==='/'){res.setHeader('Content-Type','text/html');res.end(fixture)}else{res.statusCode=404;res.end()}});
(async()=>{let browser;try{
  await new Promise(resolve=>server.listen(0,'127.0.0.1',resolve));
  browser=await chromium.launch({headless:true});
  for(const size of [{width:1363,height:936},{width:360,height:760}]){
    const page=await browser.newPage({viewport:size});
    await page.goto('http://127.0.0.1:'+server.address().port);
    await page.evaluate(()=>{socketChat.__psnPasswordChangeSupported=false});
    await page.locator('#open').click();assert.equal(await page.locator('#modal-change-password').isVisible(),false);
    await page.evaluate(()=>{socketChat.__psnPasswordChangeSupported=true});
    await page.locator('#open').click();await page.locator('#modal-change-password.show').waitFor();
    const submit=page.locator('#change-password-submit');
    assert.equal(await submit.isDisabled(),true);
    await page.locator('#change-password-current').fill('old fixture password');
    await page.locator('#change-password-new').fill('new fixture password!');
    await page.locator('#change-password-confirm').fill('different password');
    assert.equal(await submit.isDisabled(),true);
    await page.locator('#change-password-confirm').fill('new fixture password!');
    assert.equal(await submit.isDisabled(),false);
    const bounds=await page.locator('#modal-change-password .sys-modal-content').boundingBox();
    assert.ok(bounds.width<=size.width&&bounds.height<=size.height);
    await submit.click();await page.getByText('Incorrect current password.').waitFor();
    for(const id of ['current','new','confirm'])assert.equal(await page.locator('#change-password-'+id).inputValue(),'');
    assert.equal(await submit.isDisabled(),true);
    await page.keyboard.press('Escape');await page.locator('#modal-change-password').waitFor({state:'hidden'});
    await page.locator('#open').click();
    await page.locator('#change-password-current').fill('old fixture password');
    await page.locator('#change-password-new').fill('new fixture password!');
    await page.locator('#change-password-confirm').fill('new fixture password!');
    await page.evaluate(()=>{nextReply={success:true}});
    await submit.click();assert.equal(await page.evaluate(()=>window.signedOut),true);
    assert.deepEqual(await page.evaluate(()=>calls.map(x=>x.keys)),[['currentPassword','newPassword'],['currentPassword','newPassword']]);
    assert.equal(await page.evaluate(()=>localStorage.length),0);
    await page.close();
  }
  console.log('OK: desktop/mobile modal, validation, cancellation, error, success, clearing and no credential persistence.');
}catch(e){console.error(e);process.exitCode=1;}finally{await browser?.close();server.close();}})();
