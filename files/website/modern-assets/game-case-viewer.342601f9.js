// A physical sheet has two faces. The cover is the first right-hand
// face, interior spreads pair (2,3), (4,5), etc., and a final even face
// is shown alone on the left. Wide scans can represent a complete spread.
function psnBookletPlan(ratios){
const known=ratios.filter(r=>Number.isFinite(r)&&r>0);
const median=list=>{const sorted=[...list].sort((a,b)=>a-b);return sorted.length?sorted[Math.floor(sorted.length/2)]:.72;};
const portrait=known.filter(r=>r<=1.1);
const typical=!known.length ? .72 :portrait.length?median(portrait):ratios.length>1?median(known)/2:median(known);
const ratio=Math.max(.25,Math.min(2.6,typical||.72)),faces=[];
let back=null;
const blank=()=>({page:0,ratio,blank:true});
for(let i=0;i<ratios.length;i++){
const r=Number.isFinite(ratios[i])&&ratios[i]>0?ratios[i]:ratio,page=i+1;
if(r>1.1&&ratios.length>1){
if(i===0){faces.push({page,half:'right',ratio:r/2});back={page,half:'left',ratio:r/2,backCover:true};continue;}
if(faces.length%2===0)faces.push(blank());
faces.push({page,half:'left',ratio:r/2},{page,half:'right',ratio:r/2});
}else faces.push({page,ratio:r});
}
if(back){if(faces.length%2===0)faces.push(blank());faces.push(back);}
return{faces,ratio};
}
function psnBookletStart(n,total){
const clamped=Math.max(1,Math.min(total||1,Math.trunc(Number(n))||1));
return clamped===1?1:clamped-clamped%2;
}
function psnBookletStep(n,d,total){
return psnBookletStart(d>0?(n===1?2:n+2):(n<=2?1:n-2),total);
}
function psnBookletTurn(n,delta,total){
const step=psnBookletStep(n,delta,total);
if(step!==n||total<2)return {target:step,wrap:false};
return {target:delta>0?1:psnBookletStart(total,total),wrap:true};
}
function psnBookletSides(start,total){
return{left:start===1?0:start,right:start===1?1:start<total?start+1:0};
}
function psnBookletSize(width,height,ratio,total){
const availableW=Math.max(1,width-20),availableH=Math.max(1,height-28);
const h=Math.max(1,Math.floor(Math.min(availableH,availableW/(Math.max(.1,ratio)*(total===1?1:2)))));
return{w:Math.max(1,Math.floor(h*ratio)),h};
}
function psnBookletCrop(view,half,width,height){
const sourceWidth=view.width/(half?2:1);
return{tx:(width-sourceWidth)/2-(half==='right'?sourceWidth:0),ty:(height-view.height)/2};
}
window.__psnCreateGameCaseViewer=function({platformIds,modalCaseEntry,watchCaseButton,hasCaseExterior,caseShapes,expireCase,trimCaseCache}){
return function(){
const root=document.getElementById('game-modal'),cover=root?.querySelector('img.modal-img');
if(!root||!cover||!root.classList.contains('show')||document.getElementById('psn-game-case'))return;
const platform=String(cover.dataset.console||'').toLowerCase().replace(/[^a-z0-9]/g,''),system=psnPdcKnownOriginal(root.dataset.titleId||cover.dataset.titleId)||platformIds[platform];
if(!system||typeof HTMLDialogElement==='undefined')return;
const name=String(root.dataset.gameName||cover.dataset.name||''),token=root.dataset.openHydrationToken;
const entry=modalCaseEntry(root,true);watchCaseButton(root,entry);if(!hasCaseExterior(entry))return;
const dialog=document.createElement('dialog');
dialog.id='psn-game-case';dialog.setAttribute('aria-label','Game case');
dialog.innerHTML=`<div class="sys-modal-content psn-case-panel"><div class="sys-modal-header"><h2><span class="modal-title-main"><i class="fas fa-cube"></i><span>Game case</span></span><span class="modal-title-action-group"><button type="button" class="psn-case-download" aria-label="Download manual (PDF)" title="Download manual (PDF)"><i class="fas fa-download" aria-hidden="true"></i></button></span></h2><button type="button" class="sys-modal-close" aria-label="Close" title="Close"><i class="fas fa-times"></i></button></div><div class="sys-modal-body"><div class="psn-case-stage" tabindex="0" aria-label="Drag to rotate, tap the lid or press Enter to open"><div class="psn-case-arrival"><div class="psn-case-float"><div class="psn-case-sway"><div class="psn-case-position"><div class="psn-case-model"><div class="psn-case-face psn-case-back"><span class="psn-case-fallback">Back artwork unavailable</span></div><div class="psn-case-face psn-case-spine"><span class="psn-case-fallback"></span></div><div class="psn-case-face psn-case-edge"></div><div class="psn-case-face psn-case-top"></div><div class="psn-case-face psn-case-bottom"></div><div class="psn-case-face psn-case-tray"><div class="psn-case-disc-seat"></div><button class="psn-case-disc" type="button" aria-label="Inspect game media" hidden><img alt="Original game media"></button></div><div class="psn-case-lid"><div class="psn-case-face psn-case-front"><span class="psn-case-fallback">Front artwork unavailable</span></div><div class="psn-case-face psn-case-inside"><div class="psn-case-clips"></div><button class="psn-case-book" type="button" aria-label="Read booklet" hidden><canvas aria-label="Manual cover"></canvas></button></div></div></div></div></div></div></div></div><div class="psn-case-reader" hidden><div class="psn-case-paper" tabindex="0" aria-label="Tap left or right to turn pages, double-click or press Enter to zoom"><div class="psn-case-sheet"></div></div></div><div class="psn-case-inspect" hidden><div class="psn-case-media-flight"><div class="psn-case-media-model"><div class="psn-case-media-face psn-case-media-front"></div><div class="psn-case-media-face psn-case-media-back" aria-hidden="true"></div></div></div></div><div class="psn-case-note" role="status"></div><button type="button" class="psn-image-zoom-level psn-case-stage-zoom" aria-label="Reset zoom" title="Reset zoom">100%</button><span class="psn-image-gallery-counter psn-case-page-info" hidden aria-live="polite" aria-atomic="true"></span><button type="button" class="psn-image-zoom-level psn-case-reader-zoom" aria-label="Reset zoom" title="Reset zoom" hidden>100%</button></div></div><div class="psn-case-normal-footer"><div class="psn-case-thumbs psn-case-actions" role="group" aria-label="Game case controls"><button type="button" class="psn-case-action" data-case-action="toggle"><i class="fas fa-box-open" aria-hidden="true"></i><span>Open</span></button><button type="button" class="psn-case-action" data-case-action="front"><i class="far fa-image" aria-hidden="true"></i><span>Front</span></button><button type="button" class="psn-case-action" data-case-action="back"><i class="fas fa-undo" aria-hidden="true"></i><span>Back</span></button><button type="button" class="psn-case-action" data-case-action="spine"><i class="fas fa-book" aria-hidden="true"></i><span>Spine</span></button><button type="button" class="psn-case-action" data-case-action="disc"><i class="fas fa-compact-disc" aria-hidden="true"></i><span>Disc</span></button><button type="button" class="psn-case-action" data-case-action="manual"><i class="fas fa-book-open" aria-hidden="true"></i><span>Manual</span></button><button type="button" class="psn-case-action" data-case-action="reset" aria-label="Reset case position and zoom" title="Reset case position and zoom"><i class="fas fa-sync-alt" aria-hidden="true"></i><span>Reset</span></button></div></div><div class="psn-case-reader-footer" inert><div class="psn-case-thumbs" role="group" aria-label="Manual pages"></div></div><button type="button" class="psn-case-page-arrow psn-case-page-prev" aria-label="Previous page" title="Previous page" disabled><i class="fas fa-chevron-left" aria-hidden="true"></i></button><button type="button" class="psn-case-page-arrow psn-case-page-next" aria-label="Next page" title="Next page" disabled><i class="fas fa-chevron-right" aria-hidden="true"></i></button>`;
window.psnApplyImageViewerCursors(dialog);
const q=selector=>dialog.querySelector(selector),stage=q('.psn-case-stage'),arrival=q('.psn-case-arrival'),sway=q('.psn-case-sway'),model=q('.psn-case-model'),front=q('.psn-case-front'),back=q('.psn-case-back'),spine=q('.psn-case-spine'),disc=q('.psn-case-disc'),book=q('.psn-case-book'),reader=q('.psn-case-reader'),inspect=q('.psn-case-inspect'),note=q('.psn-case-note');
const shape=caseShapes[system];if(!shape)return;
dialog.style.setProperty('--case-ratio',shape[0]);stage.style.setProperty('--case-depth',shape[1]);stage.style.setProperty('--case-shell',shape[2]);
stage.classList.toggle('is-cartridge',[31,62,142].includes(system));stage.classList.toggle('is-umd',system===61);
spine.firstElementChild.textContent=name;
const current=()=>dialog.open&&dialog.isConnected&&!dialog.classList.contains('is-closing')&&root.classList.contains('show')&&root.dataset.openHydrationToken===token;
entry.pins++;entry.startManual();
let yaw=25,pitch=-8,zoom=1,opened=false,drag=null,manualState=entry.manualState,pdf=entry.pdf,pageNumber=1,pageZoom=1,renderTask=null,renderGeneration=0,discUrl='',lastToggle=-Infinity;
const faceState=new WeakMap();
const caseZoomButton=q('.psn-case-stage-zoom');
const caseZoomIndicator=window.psnCreateZoomIndicator(caseZoomButton,stage);
let renderedYaw,renderedPitch,renderedZoom;
const render=()=>{caseZoomIndicator.update(zoom);
if(yaw!==renderedYaw||pitch!==renderedPitch||zoom!==renderedZoom)model.style.transform=`rotateX(${pitch}deg) rotateY(${yaw}deg) scale(${zoom})`;
if(yaw!==renderedYaw)model.style.setProperty('--case-glint-x',`${Math.sin(yaw*Math.PI/180)*48}%`);
if(pitch!==renderedPitch)model.style.setProperty('--case-glint-y',`${pitch*.65}%`);
renderedYaw=yaw;renderedPitch=pitch;renderedZoom=zoom;
};
const normalFooter=q('.psn-case-normal-footer'),caseActions=q('.psn-case-actions'),actionButtons=Array.from(caseActions.querySelectorAll('[data-case-action]'));
const toggleButton=q('[data-case-action="toggle"]'),discButton=q('[data-case-action="disc"]'),manualButton=q('[data-case-action="manual"]');
const toggleLabel=toggleButton.querySelector('span'),toggleIcon=toggleButton.querySelector('i'),discLabel=discButton.querySelector('span');
const setCaseText=(element,value)=>{if(element.textContent!==value)element.textContent=value;};
const setCaseAttribute=(element,key,value)=>{if(element.getAttribute(key)!==value)element.setAttribute(key,value);};
const manualReady=()=>manualState==='ready'&&!!pdf&&!!entry.bookCover;
const canOpenCase=()=>!!discUrl||manualReady();
function setCaseAction(button,state,disabled,hint){
if(button.disabled!==disabled)button.disabled=disabled;button.classList.toggle('is-unavailable',state==='unavailable');button.classList.toggle('is-pending',state==='pending');button.classList.toggle('is-failed',state==='failed');
const busy=String(state==='pending');if(button.getAttribute('aria-busy')!==busy)button.setAttribute('aria-busy',busy);
if(button.title!==hint)button.title=hint;if(button.getAttribute('aria-label')!==hint)button.setAttribute('aria-label',hint);
}
function syncCaseActions(){
const inspecting=!inspect.hidden;
setCaseText(toggleLabel,opened?'Close':'Open');
const toggleIconClass=opened?'fas fa-box':'fas fa-box-open';
if(toggleIcon.className!==toggleIconClass)toggleIcon.className=toggleIconClass;
setCaseAttribute(toggleButton,'aria-pressed',String(opened));
setCaseText(discLabel,inspecting?'Put back':solidMedia?'Media':'Disc');
const ready=manualReady(),canOpen=canOpenCase(),discPending=!discUrl&&!entry.artworkSettled,manualPending=!ready&&['idle','loading'].includes(manualState),pending=discPending||manualPending,discFailed=!discUrl&&!discPending&&(entry.artworkIncomplete||entry.discCandidateFailed);
const mediaLabel=solidMedia?'Media':'Disc';
for(const button of actionButtons)if(button!==discButton&&button!==manualButton&&button!==toggleButton){
const part=button.dataset.caseAction;
if(part==='spine'){
const waiting=!entry.faces.has('spine')&&!entry.artworkSettled;
setCaseAction(button,waiting?'pending':'available',inspecting,waiting?'Checking spine artwork…':'View spine');
}else if(button.disabled!==inspecting)button.disabled=inspecting;
}
setCaseAction(toggleButton,canOpen||opened?'available':pending?'pending':(manualState==='failed'||discFailed)?'failed':'unavailable',inspecting||!opened&&!canOpen,opened?'Close case':canOpen?'Open case':pending?'Checking case contents…':'Case contents unavailable');
setCaseAction(discButton,discUrl?'available':discPending?'pending':discFailed?'failed':'unavailable',!discUrl,inspecting?'Put back':discUrl?(opened?'Inspect '+mediaLabel.toLowerCase():'Open case to inspect '+mediaLabel.toLowerCase()):discPending?'Checking '+mediaLabel.toLowerCase()+'…':discFailed?'Could not load '+mediaLabel.toLowerCase():mediaLabel+' unavailable');
setCaseAction(manualButton,ready?'available':manualPending?'pending':manualState==='failed'?'failed':'unavailable',inspecting||!ready,ready?(opened?'Read manual':'Open case and read manual'):manualPending?'Checking manual…':manualState==='failed'?'Could not load manual':'Manual unavailable');
stage.classList.toggle('can-open-case',canOpen||opened);
setCaseAttribute(stage,'aria-label',canOpen||opened?'Drag to rotate, tap the lid or press Enter to '+(opened?'close':'open'):'Drag to rotate');
}
const status=()=>{syncCaseActions();if(!reader.hidden||!inspect.hidden)return;setCaseText(note,opened?'Tap the case to close · Select '+(discUrl&&manualReady()?'the disc or booklet':discUrl?(solidMedia?'the media':'the disc'):'the booklet'):canOpenCase()?'Drag to rotate · Tap the lid to open':!entry.artworkSettled||['idle','loading'].includes(manualState)?'Drag to rotate · Checking case contents…':'Drag to rotate · Case contents unavailable');};
const sync=()=>{
if(!current())return;
for(const[part,element,label]of[['front',front,'Front cover'],['back',back,'Back cover'],['spine',spine,'Spine'],['disc',disc,'Original game media']]){
const hit=entry.faces.get(part);if(!hit||faceState.get(element)===hit)continue;
if(hit.texture){element.replaceChildren();element.style.backgroundImage=`url("${hit.url}")`;element.style.backgroundSize=hit.texture.size;element.style.backgroundPosition=hit.texture.position;}
else{hit.image.alt=label;hit.image.setAttribute('aria-label',label);hit.image.draggable=false;element.style.backgroundImage='';element.replaceChildren(hit.image);}
faceState.set(element,hit);if(part==='disc'){discUrl=hit.url;disc.hidden=false;}
}
pdf=entry.pdf;manualState=entry.manualState;if(entry.bookCover&&book.firstElementChild!==entry.bookCover){book.replaceChildren(entry.bookCover);book.hidden=false;book.title=entry.manualSource?'Manual · '+entry.manualSource:'Manual';}status();
};
const paper=q('.psn-case-paper'),sheet=q('.psn-case-sheet'),prevPage=q('.psn-case-page-prev'),nextPage=q('.psn-case-page-next');
let pagePanX=0,pagePanY=0;
let displayedPage=0,displayedZoom=1,pageFlip=null,readerObserver=null,readerResize=0,readerSize='',pageBusy=false,resizePending=false,viewTimer=0,closeTimer=0,readerSession=0;
let booklet=null;const bookletTotal=()=>booklet?.faces.length||0;
const caseMotionMedia=matchMedia('(prefers-reduced-motion: reduce)');
const reducedMotion=()=>caseMotionMedia.matches;
// The idle transform layers are CSS-only. Reset the idle delay on actual
// interaction, not on every pointermove or render. Keep their current pose
// while held, so inspecting the media never changes the seat mid-flight.
const motionPointers=new Set();
let motionIdleTimer=0;
function clearCaseMotionIdle(){
clearTimeout(motionIdleTimer);motionIdleTimer=0;stage.classList.remove('is-motion-idle');
}
function scheduleCaseMotionIdle(){
clearCaseMotionIdle();
if(!current()||reducedMotion()||document.hidden||stage.hidden||stage.inert||motionPointers.size)return;
motionIdleTimer=setTimeout(()=>{
motionIdleTimer=0;
if(current()&&!reducedMotion()&&!document.hidden&&!stage.hidden&&!stage.inert&&!motionPointers.size)stage.classList.add('is-motion-idle');
},2500);
}
function holdCaseMotion(e){
if(e.button!==0||stage.inert)return;
motionPointers.add(e.pointerId);stage.classList.add('is-motion-held');clearCaseMotionIdle();
}
function releaseCaseMotion(e){
if(!motionPointers.delete(e.pointerId)||motionPointers.size)return;
stage.classList.remove('is-motion-held');scheduleCaseMotionIdle();
}
function syncCaseMotionVisibility(){
stage.classList.toggle('is-motion-suspended',document.hidden);
if(document.hidden){motionPointers.clear();stage.classList.remove('is-motion-held');clearCaseMotionIdle();}
else scheduleCaseMotionIdle();
}
function resetCaseMotionPointers(){
motionPointers.clear();stage.classList.remove('is-motion-held');scheduleCaseMotionIdle();
}
function onCaseMotionPreferenceChange(){
if(reducedMotion())dialog.classList.remove('is-case-intro');
scheduleCaseMotionIdle();
}
function clearCaseMotion(){
clearCaseMotionIdle();motionPointers.clear();stage.classList.remove('is-motion-held');
document.removeEventListener('pointerup',releaseCaseMotion,true);
document.removeEventListener('pointercancel',releaseCaseMotion,true);
document.removeEventListener('visibilitychange',syncCaseMotionVisibility);
window.removeEventListener('blur',resetCaseMotionPointers);
caseMotionMedia.removeEventListener?.('change',onCaseMotionPreferenceChange);
}

const readerFooter=q('.psn-case-reader-footer'),strip=q('.psn-case-reader-footer .psn-case-thumbs'),zoomButton=q('.psn-case-reader-zoom'),pageInfo=q('.psn-case-page-info');
const pageZoomIndicator=window.psnCreateZoomIndicator(zoomButton,paper);
const pageLabel=n=>n===1?'Cover':booklet?.faces[n-1]?.backCover?'Back cover':booklet?.faces[n-1]?.blank?'Blank page':'Page '+n;
let thumbButtons=[],thumbSelected=null,thumbPaired=null,thumbFocus=null,thumbFrame=0,thumbEpoch=0,thumbTask=null,thumbRunning=false,thumbActive=false;
const thumbCanvases=new Map(),thumbFailed=new Set();
function updatePageArrows(){
const total=bookletTotal(),prevDisabled=total<2,nextDisabled=total<2;
for(const [button,label] of [[prevPage,total>1&&pageNumber===1?'Flip to last page':'Previous page'],[nextPage,total>1&&pageNumber===psnBookletStart(total,total)?'Flip to cover':'Next page']]){
if(button.title!==label){button.title=label;button.setAttribute('aria-label',label);}
}
if(prevPage.disabled!==prevDisabled)prevPage.disabled=prevDisabled;
if(nextPage.disabled!==nextDisabled)nextPage.disabled=nextDisabled;
for(const button of[prevPage,nextPage,zoomButton]){const value=String(button.disabled||pageBusy);if(button.getAttribute('aria-disabled')!==value)button.setAttribute('aria-disabled',value);}
}
let zoomHintTimer=0,zoomHintTarget=null;
function clearZoomHint(){clearTimeout(zoomHintTimer);zoomHintTimer=0;zoomHintTarget?.classList.remove('is-zooming-in','is-zooming-out');zoomHintTarget=null;}
function hintZoom(target,inward){clearZoomHint();zoomHintTarget=target;target.classList.add(inward?'is-zooming-in':'is-zooming-out');zoomHintTimer=setTimeout(clearZoomHint,220);}
function syncPageIndicators(){
const total=bookletTotal(),hasPage=!!sheet.firstElementChild&&!!total;
zoomButton.hidden=pageInfo.hidden=!hasPage;
if(hasPage){const end=displayedPage===1?1:Math.min(displayedPage+1,total);pageInfo.textContent=displayedPage+(end>displayedPage?'–'+end:'')+' / '+total;}
}
function renderPageZoom(instant=false){
const canvas=sheet.firstElementChild;if(!canvas)return;
// A centered axis is already within every nonnegative pan bound.
if(pagePanX){const maxX=Math.max(0,((Number(canvas.dataset.visibleWidth)||canvas.clientWidth)*pageZoom-paper.clientWidth)/2);pagePanX=Math.max(-maxX,Math.min(maxX,pagePanX));}
if(pagePanY){const maxY=Math.max(0,(canvas.clientHeight*pageZoom-paper.clientHeight)/2);pagePanY=Math.max(-maxY,Math.min(maxY,pagePanY));}
canvas.style.transition=instant||reducedMotion()?'none':'transform .18s cubic-bezier(.2,.8,.2,1)';canvas.style.transform=`translate3d(${pagePanX+(Number(canvas.dataset.bookOffset)||0)*pageZoom}px,${pagePanY}px,0) scale(${pageZoom})`;
paper.classList.toggle('is-zoomed',pageZoom>1);displayedZoom=pageZoom;pageZoomIndicator.update(pageZoom);
}
function setPageZoom(next,x=null,y=null,instant=false){
if(pageBusy||viewTimer||!current()||reader.hidden||!sheet.firstElementChild)return;
const value=Math.max(1,Math.min(4,Math.round(next*100)/100));if(value===pageZoom)return;
if(x!==null&&y!==null){const r=paper.getBoundingClientRect(),dx=x-r.left-r.width/2,dy=y-r.top-r.height/2;pagePanX=dx-(dx-pagePanX)*value/pageZoom;pagePanY=dy-(dy-pagePanY)*value/pageZoom;}
pageZoom=value;if(value===1)pagePanX=pagePanY=0;renderPageZoom(instant);
}
function cancelThumbWork(){++thumbEpoch;cancelAnimationFrame(thumbFrame);thumbFrame=0;thumbTask?.cancel();}
function releaseViewCanvas(canvas){if(canvas.width)canvas.width=0;if(canvas.height)canvas.height=0;}
function removeViewCanvas(canvas){canvas.remove();releaseViewCanvas(canvas);}
function releaseViewNode(node){if(node.tagName==='CANVAS')releaseViewCanvas(node);else node.querySelectorAll('canvas').forEach(releaseViewCanvas);}
function replaceViewCanvas(container,canvas=null){
const previous=Array.from(container.children);
if(canvas)container.replaceChildren(canvas);else container.replaceChildren();
for(const old of previous)if(old!==canvas)releaseViewNode(old);
}
function clearThumbs(){strip.replaceChildren();for(const canvas of thumbCanvases.values())releaseViewCanvas(canvas);thumbCanvases.clear();thumbFailed.clear();thumbButtons=[];thumbSelected=null;thumbPaired=null;thumbFocus=null;}
function setupThumbs(){
clearThumbs();thumbActive=true;const fragment=document.createDocumentFragment();
for(let n=1;n<=bookletTotal();n++){const button=document.createElement('button'),label=document.createElement('span');button.type='button';button.className='psn-case-thumb';button.dataset.page=String(n);button.title=pageLabel(n);button.setAttribute('aria-label',pageLabel(n));button.tabIndex=-1;label.className='psn-case-thumb-number';label.textContent=n===1?'Cover':booklet.faces[n-1].backCover?'Back':booklet.faces[n-1].blank?'—':String(n);button.append(label);fragment.append(button);thumbButtons.push(button);}
thumbFocus=document.createElement('span');thumbFocus.className='psn-case-thumb-focus';thumbFocus.setAttribute('aria-hidden','true');fragment.append(thumbFocus);strip.append(fragment);
}
function syncThumbFocus(){
if(!thumbFocus||!thumbSelected)return;
const first=thumbFocus.style.opacity!=='1';
const width=thumbSelected.offsetWidth+'px',height=thumbSelected.offsetHeight+'px';
const transform=`translate3d(${thumbSelected.offsetLeft}px, ${thumbSelected.offsetTop}px, 0px)`;
if(first)thumbFocus.style.transition='none';
if(thumbFocus.style.width!==width)thumbFocus.style.width=width;
if(thumbFocus.style.height!==height)thumbFocus.style.height=height;
if(thumbFocus.style.transform!==transform)thumbFocus.style.transform=transform;
if(first){thumbFocus.style.opacity='1';void thumbFocus.offsetWidth;thumbFocus.style.removeProperty('transition');}
}
function selectThumb(n){
const button=thumbButtons[n-1];if(!button||thumbSelected===button)return;
const focused=thumbSelected===document.activeElement;
if(thumbPaired)thumbPaired.classList.remove('is-paired');thumbPaired=null;
if(thumbSelected){thumbSelected.classList.remove('is-active');thumbSelected.removeAttribute('aria-current');thumbSelected.tabIndex=-1;}
thumbSelected=button;if(n>1&&n<bookletTotal()){thumbPaired=thumbButtons[n];thumbPaired?.classList.add('is-paired');}button.classList.add('is-active');button.setAttribute('aria-current','page');button.tabIndex=0;
if(focused)button.focus({preventScroll:true});
syncThumbFocus();
const bounds=strip.getBoundingClientRect(),b=button.getBoundingClientRect(),tail=thumbPaired?.getBoundingClientRect()||b;
strip.scrollTo({left:strip.scrollLeft+(b.left+tail.right)/2-bounds.left-bounds.width/2,behavior:reducedMotion()?'instant':'smooth'});
}
function thumbWindowBounds(){
const width=strip.clientWidth;
if(!thumbButtons.length||!width)return null;
const first=thumbButtons[0],step=thumbButtons.length>1?thumbButtons[1].offsetLeft-first.offsetLeft:first.offsetWidth;
if(step<=0)return null;
const scroll=strip.scrollLeft,left=Math.max(0,Math.floor(scroll/step)-2)+1,right=Math.min(thumbButtons.length-1,Math.ceil((scroll+width)/step)+2)+1;
return{left,right};
}
function thumbWindowContains(bounds,n){
return !!bounds&&n>=bounds.left&&n<=bounds.right;
}
function nearestMissingThumb(bounds){
if(!bounds)return 0;
let nearest=0,distance=Infinity;
for(let n=bounds.left;n<=bounds.right;n++){
if(thumbCanvases.has(n)||thumbFailed.has(n))continue;
const nextDistance=Math.abs(n-pageNumber);
if(nextDistance<distance){nearest=n;distance=nextDistance;}
}
return nearest;
}
function scheduleThumbs(){if(!thumbActive||thumbRunning||thumbFrame||pageBusy||reader.hidden||!current())return;thumbFrame=requestAnimationFrame(()=>{thumbFrame=0;renderThumbs();});}
async function renderThumbs(){
if(thumbRunning||!thumbActive||pageBusy||reader.hidden||!current())return;
thumbRunning=true;const epoch=thumbEpoch,active=()=>thumbActive&&epoch===thumbEpoch&&!pageBusy&&!reader.hidden&&current();
try{
while(active()){
const nearby=thumbWindowBounds(),selected=thumbSelected?Number(thumbSelected.dataset.page):0;
for(const[n,canvas]of thumbCanvases){if(n!==selected&&n!==Number(thumbPaired?.dataset.page)&&!thumbWindowContains(nearby,n)){removeViewCanvas(canvas);thumbCanvases.delete(n);}}
const n=nearestMissingThumb(nearby);if(!n)break;
let canvas=null,task=null;
try{
const face=booklet.faces[n-1],ratio=face.ratio||booklet.ratio;
const height=86, width=Math.max(1,Math.round(height*ratio));
canvas=await renderBookletFace(face,width,height,Math.min(2,window.devicePixelRatio||1),active,(t,previous)=>{if(t){thumbTask=t;task=t;}else if(thumbTask===previous)thumbTask=null;},172);
if(!canvas||!active())break;
canvas.setAttribute('aria-hidden','true');
if(active()&&thumbWindowContains(thumbWindowBounds(),n)){thumbButtons[n-1].prepend(canvas);thumbCanvases.set(n,canvas);canvas=null;}
}catch(_){if(active())thumbFailed.add(n);}
finally{if(thumbTask===task)thumbTask=null;if(canvas)releaseViewCanvas(canvas);}
}
}finally{thumbRunning=false;if(thumbActive&&epoch!==thumbEpoch)scheduleThumbs();}
}
strip.addEventListener('scroll',scheduleThumbs,{passive:true});
strip.addEventListener('wheel',e=>{if(Math.abs(e.deltaY)<=Math.abs(e.deltaX)||strip.scrollWidth<=strip.clientWidth||e.ctrlKey)return;const old=strip.scrollLeft;strip.scrollLeft+=e.deltaY;if(strip.scrollLeft!==old)e.preventDefault();},{passive:false});
strip.addEventListener('click',e=>{const button=e.target.closest('.psn-case-thumb');if(button)goPage(Number(button.dataset.page));});
strip.addEventListener('pointerover',e=>{const button=e.target.closest('.psn-case-thumb');if(button&&!button.contains(e.relatedTarget)&&typeof playUiHover==='function')playUiHover();});
async function ensureBooklet(active){
if(booklet)return booklet;
if(entry.bookletPlan?.pdf===pdf){booklet=entry.bookletPlan.plan;setupThumbs();return booklet;}
const source=pdf,ratios=new Array(source.numPages),batch=6;
for(let i=0;i<ratios.length;i+=batch){
if(!active())return null;
const values=await Promise.all(Array.from({length:Math.min(batch,ratios.length-i)},(_,j)=>source.getPage(i+j+1).then(page=>{const v=page.getViewport({scale:1});return v.width/v.height;}).catch(()=>null)));
if(!active())return null;
values.forEach((v,j)=>{ratios[i+j]=v;});
}
const plan=psnBookletPlan(ratios);
if(!active()||source!==pdf)return null;
entry.bookletPlan={pdf:source,plan};booklet=plan;setupThumbs();return booklet;
}
// Render directly into a face-sized canvas; a wide scan is cropped via the
// PDF viewport transform rather than allocating and duplicating the full scan.
async function renderBookletFace(face,width,height,quality,active,setTask,limit=1800){
const factor=Math.min(quality,limit/Math.max(width,height)),canvas=document.createElement('canvas');
canvas.width=Math.max(1,Math.round(width*factor));canvas.height=Math.max(1,Math.round(height*factor));
const ctx=canvas.getContext('2d');let done=false,task=null,clipped=false;
try{
if(!ctx)throw Error('Canvas unavailable');
ctx.fillStyle='#fff';ctx.fillRect(0,0,canvas.width,canvas.height);
if(!face.blank){
const source=pdf,page=await source.getPage(face.page);if(!active()||source!==pdf)return null;
const v=page.getViewport({scale:1}),faceWidth=v.width/(face.half?2:1);
const scale=Math.min(canvas.width/faceWidth,canvas.height/v.height),view=page.getViewport({scale});
const crop=psnBookletCrop(view,face.half,canvas.width,canvas.height);
if(face.half){const w=view.width/2;ctx.save();clipped=true;ctx.beginPath();ctx.rect((canvas.width-w)/2,(canvas.height-view.height)/2,w,view.height);ctx.clip();}
task=page.render({canvasContext:ctx,viewport:view,transform:[1,0,0,1,crop.tx,crop.ty]});setTask(task);
await task.promise;if(!active()||source!==pdf)return null;
}
if(!active())return null;
done=true;return canvas;
}finally{if(clipped)ctx.restore();if(task)setTask(null,task);if(!done)releaseViewCanvas(canvas);}
}
function newBookletFace(side,canvas){
const face=document.createElement('div');
face.className='psn-case-leaf-face psn-case-book-'+side;
face.append(canvas);return face;
}
function newBookletSpread(start,size,total){
const node=document.createElement('div'),{left,right}=psnBookletSides(start,total);
node.className='psn-case-book-spread';node.style.width=(size.w*2)+'px';node.style.height=size.h+'px';
node.dataset.bookOffset=String(!left?-size.w/2:!right?size.w/2:0);
node.dataset.visibleWidth=String((left&&right?2:1)*size.w);node.dataset.page=String(start);
node.style.transform=`translate3d(${node.dataset.bookOffset}px,0,0)`;
return node;
}
// Keep an opaque page underneath while the preview or a non-adjacent
// spread fades away. Only one outgoing layer can own canvases at a time.
let pageBlend=null;
function clearPageBlend(){
if(!pageBlend)return;
const {node,animation}=pageBlend;
pageBlend=null;
animation.cancel();node.remove();releaseViewNode(node);
}
function blendBookletPage(old,next,ms){
if(!old||reducedMotion()||typeof old.animate!=='function')return false;
old.setAttribute('aria-hidden','true');
old.style.pointerEvents='none';old.style.zIndex='2';
sheet.prepend(next);
try{
const animation=old.animate([{opacity:1},{opacity:0}],{duration:ms,easing:'ease-out',fill:'forwards'});
const blend={node:old,animation};pageBlend=blend;
const settle=()=>{if(pageBlend===blend)clearPageBlend();};
animation.finished.then(settle,settle);
return true;
}catch(_){old.remove();releaseViewNode(old);return true;}
}
function stopPageFlip(){
if(!pageFlip)return;
const flip=pageFlip;pageFlip=null;flip.commit();
}
function stopReaderWork(){++readerSession;downloadManual.disabled=true;clearZoomHint();pageZoomIndicator.hide();pagePoints.clear();pageTouch=pagePinch=lastPageTap=null;paper.classList.remove('is-dragging');thumbActive=false;cancelThumbWork();++renderGeneration;renderTask?.cancel();renderTask=null;clearPageBlend();stopPageFlip();pageBusy=false;resizePending=false;readerObserver?.disconnect();readerObserver=null;cancelAnimationFrame(readerResize);readerResize=0;readerSize='';updatePageArrows();}
function finishPage(gen){if(gen!==renderGeneration)return;syncPageIndicators();pageBusy=false;updatePageArrows();if(resizePending&&!reader.hidden&&current()){resizePending=false;showPage();}else scheduleThumbs();}
function turnBookletLeaf(old,next,direction,gen){
if(!old?.classList.contains('psn-case-book-spread')||old.style.width!==next.style.width||old.style.height!==next.style.height)return false;
const from=direction>0?'right':'left',to=direction>0?'left':'right';
const front=old.querySelector(':scope > .psn-case-book-'+from),back=next.querySelector(':scope > .psn-case-book-'+to);
const stationary=old.querySelector(':scope > .psn-case-book-'+to);
if(!front||!back)return false;
// Animate both faces about the same spine. The arriving canvas keeps
// its final parent, clip, shadow and compositing layer through settlement.
const timing={duration:760,easing:'cubic-bezier(.38,.08,.23,1)',fill:'both'};
const flat='translateZ(0) rotateY(0deg)',angle=direction>0?180:-180;
const fromOffset=Number(old.dataset.bookOffset)||0,toOffset=Number(next.dataset.bookOffset)||0;
let outgoing,animation,shift,committed=false;
const commit=()=>{
if(committed)return;committed=true;
outgoing?.cancel();shift?.cancel();animation?.cancel();
for(const node of [front,stationary])if(node){node.remove();releaseViewNode(node);}
back.classList.remove('is-turning');
next.classList.remove('is-opening','is-closing');
};
try{
if(stationary){
stationary.setAttribute('aria-hidden','true');stationary.style.zIndex='1';
stationary.classList.add('is-covered');next.append(stationary);
}
front.setAttribute('aria-hidden','true');front.style.zIndex='3';next.append(front);
back.style.zIndex='2';
front.classList.add('is-turning');back.classList.add('is-turning');
if(fromOffset)next.classList.add('is-opening');
if(toOffset)next.classList.add('is-closing');
replaceViewCanvas(sheet,next);
if(fromOffset!==toOffset)shift=next.animate([{transform:old.style.transform},{transform:next.style.transform}],timing);
outgoing=front.animate([{transform:flat},{transform:`translateZ(0) rotateY(${-angle}deg)`}],timing);
animation=back.animate([{transform:`translateZ(0) rotateY(${angle}deg)`},{transform:flat}],timing);
const flip={animation,shift,commit};pageFlip=flip;
const settle=()=>{if(pageFlip===flip){pageFlip=null;commit();finishPage(gen);}};
animation.finished.then(settle,settle);
return true;
}catch(_){commit();finishPage(gen);return true;}
}
// Only the first and last visible faces use full-size PDF renders.
// Copy nearby thumbnails before strip virtualization recycles them.
function riffleBooklet(old,next,direction,gen,total){
const leaves=Math.floor(total/2),count=Math.min(5,leaves);
if(count<2)return turnBookletLeaf(old,next,direction,gen);
if(!old.classList.contains('psn-case-book-spread')||old.style.width!==next.style.width||old.style.height!==next.style.height)return false;
const from=direction>0?'right':'left',to=direction>0?'left':'right';
const face=(node,side)=>node.querySelector(':scope > .psn-case-book-'+side);
const front=face(old,from),back=face(next,to),under=face(old,to);
if(!front||!back)return false;
const duration=1000,turn=440,gap=(duration-turn)/(count-1),angle=direction*180;
const animations=[],timers=[],temporary=[],previews=[];
for(const [n,canvas] of thumbCanvases)if(n>1&&n<total&&canvas.width)previews.push([n,canvas]);
previews.sort((a,b)=>direction*(a[0]-b[0]));
function sample(side,k){
const bitmap=document.createElement('canvas');
const src=previews[Math.round(k*(previews.length-1)/(2*count-1))]?.[1];
bitmap.width=src?.width||2;bitmap.height=src?.height||2;
const ctx=bitmap.getContext('2d');
if(src)ctx.drawImage(src,0,0);
else{ctx.fillStyle=k%2?'#f7f4ec':'#edeae3';ctx.fillRect(0,0,2,2);}
const layer=newBookletFace(side,bitmap);
attach(layer);return layer;
}
function attach(layer){
temporary.push(layer);layer.setAttribute('aria-hidden','true');next.append(layer);
}
function move(layer,frames,options){
const a=layer.animate(frames,{fill:'both',...options});animations.push(a);return a;
}
let committed=false;
function commit(){
if(committed)return;committed=true;
for(const t of timers)clearTimeout(t);
for(const a of animations)a.cancel();
for(const layer of temporary){layer.remove();releaseViewNode(layer);}
back.classList.remove('is-riffling');
back.style.removeProperty('--riffle-delay');back.style.zIndex='2';
next.classList.remove('is-opening','is-closing');
}
try{
if(under){attach(under);under.style.zIndex='0';}
attach(front);
if(under)next.classList.add('is-closing');
if(face(next,from)!==front)next.classList.add('is-opening');
replaceViewCanvas(sheet,next);
move(next,[{transform:old.style.transform},{transform:next.style.transform}],{duration,easing:'cubic-bezier(.33,0,.22,1)'});
let animation;
for(let i=0;i<count;i++){
const a=i===0?front:sample(from,i*2),b=i===count-1?back:sample(to,i*2+1);
const delay=gap*i,options={delay,duration:turn,easing:'cubic-bezier(.36,.08,.24,1)'};
a.style.zIndex=String(count-i);b.style.zIndex=String(i+1);
for(const layer of [a,b]){
layer.style.setProperty('--riffle-delay',delay+'ms');layer.classList.add('is-riffling');
}
const rotate=deg=>({transform:'translateZ(0) rotateY('+deg+'deg)'});
move(a,[rotate(0),rotate(-angle)],options);
animation=move(b,[rotate(angle),rotate(0)],options);
if(i>0)timers.push(setTimeout(()=>{
if(pageFlip?.commit===commit&&gen===renderGeneration&&!reader.hidden&&current()&&!document.hidden)physicalCaseCue('page_turn');
},delay));
}
// Fade stacked shadows only after the final sheet nearly covers them.
for(const layer of temporary)if(layer!==front)move(layer,[{opacity:1},{opacity:0}],{delay:duration-90,duration:85});
const flip={animation,commit};pageFlip=flip;
const settle=()=>{if(pageFlip===flip){pageFlip=null;commit();finishPage(gen);}};
animation.finished.then(settle,settle);
return true;
}catch(_){commit();finishPage(gen);return true;}
}
async function showPage(direction=0,wrap=false){
if(!pdf||reader.hidden||!current()||pageBusy)return;
clearPageBlend();pageBusy=true;cancelThumbWork();
const gen=++renderGeneration,requestedPage=pageNumber,requestedZoom=pageZoom;
updatePageArrows();
const active=()=>current()&&!reader.hidden&&gen===renderGeneration;
let spread=null;
try{
const plan=await ensureBooklet(active);if(!plan||!active())return;
const total=plan.faces.length,start=psnBookletStart(requestedPage,total),sides=psnBookletSides(start,total);
const size=psnBookletSize(paper.clientWidth,paper.clientHeight,plan.ratio,total);
spread=newBookletSpread(start,size,total);
const quality=Math.max(2,Math.min(3,window.devicePixelRatio||1));
for(const side of ['left','right']){
const n=sides[side];if(!n)continue;
const f=plan.faces[n-1],canvas=await renderBookletFace(f,size.w,size.h,quality,active,(t,previous)=>{if(t)renderTask=t;else if(renderTask===previous)renderTask=null;});
if(!canvas||!active()){if(canvas)releaseViewCanvas(canvas);return;}
canvas.setAttribute('aria-label','Manual '+pageLabel(n));spread.append(newBookletFace(side,canvas));
}
if(!active())return;
const old=sheet.firstElementChild,adjacent=displayedPage>0&&psnBookletStep(displayedPage,direction,total)===start;
pageNumber=start;
const animate=!!direction&&(adjacent||wrap)&&old&&displayedPage!==start&&displayedZoom===1&&requestedZoom===1&&!reducedMotion()&&!resizePending&&typeof old.animate==='function';
const pageChanged=!!direction&&displayedPage>0&&displayedPage!==start;
displayedPage=start;displayedZoom=requestedZoom;
if(pageChanged)physicalCaseCue('page_turn');
if(!animate||!(wrap?riffleBooklet(old,spread,direction,gen,total):turnBookletLeaf(old,spread,direction,gen))){
const preview=old?.tagName==='CANVAS';
if(resizePending||(!direction&&!preview)||!blendBookletPage(old,spread,preview?150:220))replaceViewCanvas(sheet,spread);
renderPageZoom(true);
finishPage(gen);
}else{paper.classList.remove('is-zoomed');pageZoomIndicator.update(pageZoom,false);}
selectThumb(start);note.classList.remove('is-reader-error');note.textContent='Tap edges to turn · Double-click or Enter to zoom · Esc to return';
}catch(_){if(active()){renderTask=null;stopPageFlip();pageNumber=displayedPage||1;pageZoom=displayedZoom;note.classList.add('is-reader-error');note.textContent='Could not render this page.';finishPage(gen);}}
finally{if(spread&&spread.parentNode!==sheet)releaseViewNode(spread);}
}
function observeReader(){
if(typeof ResizeObserver!=='function')return;
readerSize=paper.clientWidth+'x'+paper.clientHeight;
readerObserver=new ResizeObserver(()=>{if(reader.hidden||!current())return;const size=paper.clientWidth+'x'+paper.clientHeight;if(size===readerSize)return;readerSize=size;syncThumbFocus();scheduleThumbs();if(pageBusy){resizePending=true;return;}cancelAnimationFrame(readerResize);readerResize=requestAnimationFrame(()=>{readerResize=0;if(pageBusy)resizePending=true;else showPage();});});readerObserver.observe(paper);
}
const caseToggleInterval=700;
function physicalCaseCue(cue,haptic){
if(typeof playPsnCasePhysicalSound==='function')playPsnCasePhysicalSound(cue,haptic);
}
function openCase(value,inspectMedia=false){
if(!current()||viewTimer||value===opened||value&&!canOpenCase()||(!inspectMedia&&performance.now()-lastToggle<caseToggleInterval))return false;
lastToggle=performance.now();opened=value;stage.classList.toggle('is-open',value);q('.psn-case-inside').inert=!value;q('.psn-case-tray').inert=!value;
yaw=value?0:25;pitch=value?-4:-8;zoom=1;caseZoomIndicator.update(1,false);render();scheduleCaseMotionIdle();status();physicalCaseCue(value?'case_open':'case_close','medium');return true;
}
caseActions.addEventListener('click',e=>{
const button=e.target.closest('[data-case-action]');if(!button||button.disabled||!current()||viewTimer||!reader.hidden)return;
const action=button.dataset.caseAction;
if(action==='disc'){if(inspect.hidden)showDisc();else returnDisc();return;}
if(action==='manual'){showBook();return;}
if(!inspect.hidden)return;
const wasOpened=opened;
if(action==='toggle'){if(!openCase(!opened))return;}
else if(action==='reset'){
if(opened){if(!openCase(false))return;}
else{yaw+=((25-yaw+180)%360+360)%360-180;pitch=-8;zoom=1;render();}
}
else{
if(opened&&!openCase(false))return;
const angle=action==='back'?180:action==='spine'?90:0;
yaw+=((angle-yaw+180)%360+360)%360-180;pitch=0;render();
}
stage.focus({preventScroll:true});scheduleCaseMotionIdle();if(wasOpened===opened&&typeof playUiClick==='function')playUiClick();
});
caseActions.addEventListener('pointerover',e=>{const button=e.target.closest('[data-case-action]');if(button&&!button.disabled&&!button.contains(e.relatedTarget)&&typeof playUiHover==='function')playUiHover();});
function enterView(element){element.classList.remove('psn-case-view-leave');element.classList.add('psn-case-view-enter');}
function viewCase(){
if(viewTimer||!current()||(!reader.hidden&&dialog.classList.contains('is-closing')))return;
if(!inspect.hidden){returnDisc();return;}
const leaving=!reader.hidden?reader:!inspect.hidden?inspect:null;if(!leaving)return;
stopReaderWork();reader.inert=true;readerFooter.inert=true;leaving.classList.remove('psn-case-view-enter');leaving.classList.add('psn-case-view-leave');
const finish=()=>{viewTimer=0;if(!current())return;reader.hidden=true;reader.inert=false;inspect.hidden=true;leaving.classList.remove('psn-case-view-leave');dialog.classList.remove('is-reading');normalFooter.inert=false;note.classList.remove('is-reader-error');stage.hidden=false;enterView(stage);replaceViewCanvas(sheet);clearThumbs();displayedPage=0;stage.focus({preventScroll:true});scheduleCaseMotionIdle();status();};
physicalCaseCue('book_close','light');if(reducedMotion())finish();else viewTimer=setTimeout(finish,300);
}
function goPage(n,wrap=false){if(!pdf||reader.hidden||pageBusy||viewTimer||!current())return;const next=psnBookletStart(n,bookletTotal());if(bookletTotal()&&next!==pageNumber){const direction=Math.sign(next-pageNumber);pageNumber=next;pageZoom=1;pageZoomIndicator.update(1,false);pagePanX=pagePanY=0;lastPageTap=null;showPage(direction,wrap);}}
function turnPage(delta){const total=bookletTotal();if(total>1){const {target,wrap}=psnBookletTurn(pageNumber,delta,total);goPage(target,wrap);}}
function zoomPage(x=null,y=null){setPageZoom(pageZoom>1?1:2,x,y);}
function requestClose(){
if(!dialog.open||dialog.classList.contains('is-closing'))return;
dialog.classList.add('is-closing');dialog.classList.remove('is-visible');clearCaseMotionIdle();caseZoomIndicator.hide();stopReaderWork();cancelBookFlight();discFlight?.cancel();clearTimeout(viewTimer);viewTimer=0;
if(typeof playUiBack==='function')playUiBack();
if(reducedMotion())dialog.close();else closeTimer=setTimeout(()=>dialog.close(),300);
}
function closeCurrentView(){
if(!current())return;
if(bookOpening||bookFlight){
const wasFlying=!!bookFlight;
if(bookOpening)clearTimeout(viewTimer);
cancelBookFlight();viewTimer=0;reader.hidden=true;reader.inert=false;readerFooter.inert=true;replaceViewCanvas(sheet);displayedPage=0;downloadManual.disabled=false;
dialog.classList.remove('is-reading');stage.hidden=false;stage.inert=false;normalFooter.inert=false;stage.focus({preventScroll:true});scheduleCaseMotionIdle();status();
if(wasFlying)physicalCaseCue('book_close','light');else if(typeof playUiBack==='function')playUiBack();return;
}
if(!reader.hidden||!inspect.hidden)viewCase();else requestClose();
}
dialog.__psnRequestClose=closeCurrentView;
dialog.addEventListener('cancel',e=>{e.preventDefault();closeCurrentView();});
dialog.addEventListener('close',()=>{clearCaseMotion();caseZoomIndicator.hide();cancelBookFlight();discFlight?.cancel();discFlight=null;clearTimeout(viewTimer);clearTimeout(closeTimer);window.removeEventListener('keydown',caseKeys,true);stopReaderWork();replaceViewCanvas(sheet);clearThumbs();replaceViewCanvas(mediaFront);entry.listeners.delete(sync);entry.pins=Math.max(0,entry.pins-1);if(!entry.pins)entry.cancelManual();dialog.remove();expireCase(entry.key,entry);trimCaseCache();},{once:true});
q('.sys-modal-close').addEventListener('click',e=>{e.stopPropagation();closeCurrentView();});
const downloadManual=q('.psn-case-download');
downloadManual.addEventListener('mouseenter',()=>{if(!downloadManual.disabled&&typeof playUiHover==='function')playUiHover();});
downloadManual.addEventListener('click',async e=>{
e.stopPropagation();
if(!current()||reader.hidden||viewTimer||!pdf||downloadManual.disabled)return;
const session=readerSession,documentPdf=pdf;
const active=()=>current()&&readerSession===session&&pdf===documentPdf&&!reader.hidden;
downloadManual.disabled=true;
if(typeof playUiClick==='function')playUiClick();
let url='',link;
try{
const bytes=await documentPdf.getData();
if(!active()||viewTimer)return;
const filename=(name.replace(/[\x00-\x1f\x7f<>:"/\\|?*]/g,' ').replace(/\s+/g,' ').trim().slice(0,120).replace(/[. ]+$/,'')||'Game')+' - Manual.pdf';
url=URL.createObjectURL(new Blob([bytes],{type:'application/pdf'}));
link=document.createElement('a');link.href=url;link.download=filename;link.hidden=true;dialog.append(link);link.click();
}catch(_){if(active()){note.classList.add('is-reader-error');note.textContent='Could not download the manual. Please try again.';}}
finally{link?.remove();if(url)setTimeout(()=>URL.revokeObjectURL(url),1200);if(active())downloadManual.disabled=false;}
});
dialog.addEventListener('click',event=>{
if(event.target===dialog)closeCurrentView();
else if(event.target.closest('.sys-modal-header')||event.target===note){if(bookOpening||bookFlight)closeCurrentView();else if(!reader.hidden||!inspect.hidden)viewCase();}
});
let bookFlight=null,bookOpening=false;
function cancelBookFlight(){
bookOpening=false;
const flight=bookFlight;bookFlight=null;
if(flight){flight.motion?.cancel();flight.fade?.cancel();}
dialog.classList.remove('is-book-flight');stage.classList.remove('is-book-flight');
}
function showBook(){
if(!current()||viewTimer||!manualReady()||!inspect.hidden||!reader.hidden)return;
if(!opened&&!openCase(true,true))return;
const remaining=reducedMotion()?0:Math.max(0,caseToggleInterval-(performance.now()-lastToggle));
if(remaining>0){
bookOpening=true;stage.inert=true;normalFooter.inert=true;
viewTimer=setTimeout(()=>{viewTimer=0;bookOpening=false;if(!current())return;stage.inert=false;normalFooter.inert=false;showBookFromOpenCase();},remaining);
return;
}
showBookFromOpenCase();
}
function showBookFromOpenCase(){
if(!current()||viewTimer||!opened||!manualReady()||!reader.hidden||!inspect.hidden)return;
clearZoomHint();caseZoomIndicator.hide();stage.classList.remove('psn-case-view-enter');
stage.inert=true;clearCaseMotionIdle();
const seat=book.getBoundingClientRect(),source=entry.bookPreview||entry.bookCover;
const preview=document.createElement('canvas'),firstSize=entry.bookPageSize||source,wideCover=pdf.numPages>1&&firstSize.width/firstSize.height>1.1;
preview.width=Math.max(1,Math.floor(source.width/(wideCover?2:1)));preview.height=source.height;
try{preview.getContext('2d').drawImage(source,wideCover?source.width/2:0,0,source.width/(wideCover?2:1),source.height,0,0,preview.width,preview.height);}catch(_){preview.width=preview.height=0;}
preview.setAttribute('aria-label','Manual page 1');
++readerSession;booklet=null;pageNumber=1;pageZoom=1;displayedPage=1;displayedZoom=1;pagePanX=pagePanY=0;
paper.classList.remove('is-zoomed');zoomButton.hidden=pageInfo.hidden=true;pageZoomIndicator.update(1,false);updatePageArrows();
dialog.classList.add('is-reading');normalFooter.inert=true;readerFooter.inert=true;stage.inert=true;reader.inert=true;
downloadManual.disabled=true;reader.hidden=false;reader.classList.remove('psn-case-view-enter','psn-case-view-leave');note.classList.remove('is-reader-error');note.textContent='Loading booklet…';
const fitPreview=()=>{const size=psnBookletSize(paper.clientWidth,paper.clientHeight,firstSize.width/firstSize.height/(wideCover?2:1),pdf.numPages);preview.style.width=size.w+'px';preview.style.height=size.h+'px';};
fitPreview();if(preview.width&&preview.height)replaceViewCanvas(sheet,preview);else{replaceViewCanvas(sheet);displayedPage=0;}
const target=preview.getBoundingClientRect();
const finish=()=>{
if(!current())return;
stage.hidden=true;dialog.classList.remove('is-case-intro');stage.inert=false;cancelBookFlight();viewTimer=0;reader.inert=false;readerFooter.inert=false;downloadManual.disabled=false;
fitPreview();updatePageArrows();observeReader();showPage();paper.focus({preventScroll:true});
};
physicalCaseCue('book_open','soft');
if(reducedMotion()||!seat.width||!target.width||typeof preview.animate!=='function'||!preview.width){finish();return;}
dialog.classList.add('is-book-flight');stage.classList.add('is-book-flight');
const dx=seat.left+seat.width/2-target.left-target.width/2,dy=seat.top+seat.height/2-target.top-target.height/2;
const sx=seat.width/target.width,sy=seat.height/target.height;
const pose=`translate3d(${dx}px,${dy}px,0) scale(${sx},${sy})`;
const lift=`translate3d(${dx*.84}px,${dy*.84-12}px,0) scale(${sx*1.10},${sy*1.10}) rotate(-3deg)`;
const timing={duration:620,easing:'cubic-bezier(.22,.75,.25,1)',fill:'both'};
const flight={motion:null,fade:null};bookFlight=flight;viewTimer=-1;
try{
flight.motion=preview.animate([{transform:pose,boxShadow:'2px 3px 4px #0006'},{transform:lift,offset:.25},{transform:'none',boxShadow:'0 4px 14px rgba(0,0,0,.29)'}],timing);
flight.fade=stage.animate([{opacity:1},{opacity:1,offset:.18},{opacity:0}],timing);
const settle=()=>{if(bookFlight===flight)finish();};
flight.motion.finished.then(settle,settle);
}catch(_){if(bookFlight===flight)finish();}
}
const mediaFlight=q('.psn-case-media-flight'),mediaModel=q('.psn-case-media-model'),mediaFront=q('.psn-case-media-front'),solidMedia=[31,62,142,61].includes(system);
let discFlight=null,discYaw=0,discPitch=0,discDrag=null,discSkipClick=false;
inspect.classList.toggle('is-solid-media',solidMedia);
function renderDisc(){mediaModel.style.transform=`rotateX(${discPitch}deg) rotateY(${discYaw}deg)`;mediaModel.style.setProperty('--disc-glint',`${Math.sin(discYaw*Math.PI/180)*65}%`);mediaModel.style.setProperty('--disc-hue',`${discYaw+discPitch}deg`);}
function flyDisc(seat,mode,finish){
const target=mediaFlight.getBoundingClientRect(),dx=seat.left+seat.width/2-target.left-target.width/2,dy=seat.top+seat.height/2-target.top-target.height/2;
if(reducedMotion()||typeof mediaFlight.animate!=='function'||!target.width||!seat.width){finish();return;}
const modelTransform=getComputedStyle(model).transform,swayTransform=getComputedStyle(sway).transform;
const basePose=modelTransform==='none'?new DOMMatrixReadOnly():new DOMMatrixReadOnly(modelTransform);
// The sway is an outer rotation; include it when the disc leaves/returns
// so the flight follows the physical tray rather than the unanimated model.
const swayPose=swayTransform==='none'?basePose:new DOMMatrixReadOnly(swayTransform).multiply(basePose);
const arrivalTransform=getComputedStyle(arrival).transform;
const tray=arrivalTransform==='none'?swayPose:new DOMMatrixReadOnly(arrivalTransform).multiply(swayPose);
const size=Math.hypot(tray.m11,tray.m12,tray.m13)||1;
const pose=new DOMMatrix([tray.m11/size,tray.m12/size,tray.m13/size,0,tray.m21/size,tray.m22/size,tray.m23/size,0,tray.m31/size,tray.m32/size,tray.m33/size,0,0,0,0,1]);
const projectedX=Math.max(.1,Math.hypot(pose.m11,pose.m21)),projectedY=Math.max(.1,Math.hypot(pose.m12,pose.m22));
const seatScale=Math.max(.1,solidMedia?Math.min(seat.width/(target.width*projectedX),seat.height/(target.height*projectedY)):(seat.width/(target.width*projectedX)+seat.height/(target.height*projectedY))/2);
const seatTransform=`translate3d(${dx}px,${dy}px,0) scale(${seatScale}) rotateZ(0deg)`;
const centerTransform='translate3d(0,0,0) scale(1) rotateZ(0deg)';
const returning=mode==='back',spin=solidMedia?0:360;
const frames=returning
?[{transform:centerTransform},{transform:`translate3d(${dx}px,${dy}px,0) scale(${seatScale}) rotateZ(${-spin}deg)`}]
:[{transform:seatTransform},{transform:`translate3d(0,0,0) scale(1) rotateZ(${spin}deg)`}];
const timing={duration:returning?540:650,easing:'cubic-bezier(.22,.75,.25,1)',fill:'both'};
const orientation=returning?getComputedStyle(mediaModel).transform:pose.toString();
let poseAnimation=null,animation=null;
try{
poseAnimation=mediaModel.animate([{transform:orientation},{transform:returning?pose.toString():'matrix3d(1,0,0,0,0,1,0,0,0,0,1,0,0,0,0,1)'}],timing);
animation=mediaFlight.animate(frames,timing);discFlight=animation;viewTimer=-1;
const settle=()=>{if(discFlight===animation){discFlight=null;viewTimer=0;if(current())finish();}};
animation.finished.then(settle,settle).finally(()=>{poseAnimation.cancel();animation.cancel();});
}catch(_){poseAnimation?.cancel();animation?.cancel();discFlight=null;viewTimer=0;if(current())finish();}
}
function showDisc(){
if(!current()||viewTimer||!discUrl||!inspect.hidden||!reader.hidden)return;
if(!opened&&!openCase(true,true))return;
const remaining=reducedMotion()?0:Math.max(0,caseToggleInterval-(performance.now()-lastToggle));
if(remaining>0){
stage.inert=true;
viewTimer=setTimeout(()=>{viewTimer=0;stage.inert=false;showDiscFromOpenCase();},remaining);
return;
}
showDiscFromOpenCase();
}
function showDiscFromOpenCase(){
if(!current()||viewTimer||!opened||!discUrl||!inspect.hidden||!reader.hidden)return;
const source=entry.faces.get('disc')?.image;if(!source)return;
const canvas=document.createElement('canvas');canvas.width=source.naturalWidth||source.width;canvas.height=source.naturalHeight||source.height;
try{canvas.getContext('2d').drawImage(source,0,0,canvas.width,canvas.height);}catch(_){return;}
stage.inert=true;clearCaseMotionIdle();
const seat=disc.getBoundingClientRect();
canvas.setAttribute('aria-label','Original game media');replaceViewCanvas(mediaFront,canvas);
discYaw=0;discPitch=0;renderDisc();caseZoomIndicator.hide();stage.classList.remove('psn-case-view-enter');stage.classList.add('is-inspecting');stage.inert=true;inspect.hidden=false;syncCaseActions();inspect.focus({preventScroll:true});
note.textContent=solidMedia?'Tap to put it back':'Drag to rotate the disc · Tap to put it back';physicalCaseCue('media_out','soft');flyDisc(seat,'out',()=>{});
}
function returnDisc(){
if(!current()||viewTimer||inspect.hidden)return;
const finish=()=>{discYaw=0;discPitch=0;renderDisc();inspect.hidden=true;replaceViewCanvas(mediaFront);stage.classList.remove('is-inspecting');stage.inert=false;stage.focus({preventScroll:true});scheduleCaseMotionIdle();status();};
physicalCaseCue('media_in','light');flyDisc(disc.getBoundingClientRect(),'back',finish);
}
book.addEventListener('click',showBook);disc.addEventListener('click',showDisc);
inspect.tabIndex=0;inspect.setAttribute('aria-label','Inspect media. Drag or use arrow keys to rotate. Enter to return.');
inspect.addEventListener('pointerdown',e=>{if(!e.isPrimary||e.button!==0)return;discSkipClick=false;if(solidMedia||viewTimer)return;discDrag={id:e.pointerId,x:e.clientX,y:e.clientY,sx:e.clientX,sy:e.clientY,moved:false};});
inspect.addEventListener('pointermove',e=>{if(discDrag?.id!==e.pointerId)return;if(!discDrag.moved&&Math.hypot(e.clientX-discDrag.sx,e.clientY-discDrag.sy)<5)return;if(!discDrag.moved){discDrag.moved=true;inspect.classList.add('is-dragging');inspect.setPointerCapture(e.pointerId);}discYaw=(discYaw+(e.clientX-discDrag.x)*.8)%360;discPitch=Math.max(-55,Math.min(55,discPitch-(e.clientY-discDrag.y)*.6));discDrag.x=e.clientX;discDrag.y=e.clientY;renderDisc();});
function stopDiscDrag(){if(discDrag?.moved)discSkipClick=true;discDrag=null;inspect.classList.remove('is-dragging');}
inspect.addEventListener('pointerup',stopDiscDrag);inspect.addEventListener('pointercancel',stopDiscDrag);inspect.addEventListener('lostpointercapture',e=>{if(e.target===inspect&&discDrag?.id===e.pointerId)stopDiscDrag();});
inspect.addEventListener('click',()=>{if(discSkipClick){discSkipClick=false;return;}viewCase();});
inspect.addEventListener('keydown',e=>{if(e.key==='Enter'||e.key===' '){e.preventDefault();if(!e.repeat)viewCase();}});
prevPage.addEventListener('click',()=>turnPage(-1));nextPage.addEventListener('click',()=>turnPage(1));for(const button of[prevPage,nextPage])button.addEventListener('mouseenter',()=>{if(!button.disabled&&!pageBusy&&typeof playUiArrow==='function')playUiArrow();});zoomButton.addEventListener('click',e=>{e.stopPropagation();if(pageZoom<=1.001||pageBusy||viewTimer)return;setPageZoom(1);if(typeof playUiClick==='function')playUiClick();});caseZoomButton.addEventListener('click',e=>{e.stopPropagation();if(!current()||viewTimer||stage.hidden||Math.abs(zoom-1)<=.001)return;zoom=1;render();scheduleCaseMotionIdle();if(typeof playUiClick==='function')playUiClick();});caseZoomButton.addEventListener('mouseenter',()=>{if(typeof playUiHover==='function')playUiHover();});zoomButton.addEventListener('mouseenter',()=>{if(!pageBusy&&typeof playUiHover==='function')playUiHover();});
let pageTouch=null,skipPageClick=false,pagePinch=null,lastPageTap=null;
const pagePoints=new Map();
paper.addEventListener('pointerdown',e=>{
if(e.target.closest('.psn-image-zoom-level')||e.button!==0||pageBusy||viewTimer)return;
if(!pagePoints.size)skipPageClick=false;
pagePoints.set(e.pointerId,{x:e.clientX,y:e.clientY});
if(pagePoints.size===2){const[a,b]=pagePoints.values(),r=paper.getBoundingClientRect(),x=(a.x+b.x)/2-r.left-r.width/2,y=(a.y+b.y)/2-r.top-r.height/2;pagePinch={distance:Math.max(1,Math.hypot(a.x-b.x,a.y-b.y)),zoom:pageZoom,x:(x-pagePanX)/pageZoom,y:(y-pagePanY)/pageZoom};pageTouch=null;skipPageClick=true;paper.classList.add('is-dragging');}
else if(pagePoints.size===1)pageTouch={id:e.pointerId,x:e.clientX,y:e.clientY,panX:pagePanX,panY:pagePanY,moved:false};
try{paper.setPointerCapture(e.pointerId);}catch(_){}
});
paper.addEventListener('pointermove',e=>{
if(!pagePoints.has(e.pointerId)||pageBusy||viewTimer)return;
pagePoints.set(e.pointerId,{x:e.clientX,y:e.clientY});
if(pagePinch&&pagePoints.size===2){const[a,b]=pagePoints.values(),r=paper.getBoundingClientRect();pageZoom=Math.max(1,Math.min(4,Math.round(pagePinch.zoom*Math.hypot(a.x-b.x,a.y-b.y)/pagePinch.distance*100)/100));pagePanX=(a.x+b.x)/2-r.left-r.width/2-pagePinch.x*pageZoom;pagePanY=(a.y+b.y)/2-r.top-r.height/2-pagePinch.y*pageZoom;renderPageZoom(true);return;}
if(pageTouch?.id!==e.pointerId)return;const dx=e.clientX-pageTouch.x,dy=e.clientY-pageTouch.y;if(Math.hypot(dx,dy)>5)pageTouch.moved=true;
if(pageZoom>1&&pageTouch.moved){skipPageClick=true;paper.classList.add('is-dragging');pagePanX=pageTouch.panX+dx;pagePanY=pageTouch.panY+dy;renderPageZoom(true);}
});
function endPagePointer(e,cancel=false){
if(!pagePoints.delete(e.pointerId))return;
if(pagePinch){if(!pagePoints.size){pagePinch=null;paper.classList.remove('is-dragging');}return;}
const touch=pageTouch;pageTouch=null;paper.classList.remove('is-dragging');if(!touch||cancel){skipPageClick=true;return;}
const dx=e.clientX-touch.x,dy=e.clientY-touch.y;
if(touch.moved||Math.hypot(dx,dy)>12){skipPageClick=true;if(pageZoom===1&&Math.abs(dx)>45&&Math.abs(dx)>Math.abs(dy))turnPage(dx<0?1:-1);return;}
if(e.pointerType==='touch'){const now=performance.now();if(lastPageTap&&now-lastPageTap.time<320&&Math.hypot(e.clientX-lastPageTap.x,e.clientY-lastPageTap.y)<28){lastPageTap=null;skipPageClick=true;zoomPage(e.clientX,e.clientY);}else lastPageTap={time:now,x:e.clientX,y:e.clientY};}
}
paper.addEventListener('pointerup',e=>endPagePointer(e));paper.addEventListener('pointercancel',e=>endPagePointer(e,true));paper.addEventListener('lostpointercapture',e=>{if(e.target===paper)endPagePointer(e,true);});
paper.addEventListener('click',e=>{if(e.target.closest('.psn-image-zoom-level')||skipPageClick||pageZoom>1)return;const r=paper.getBoundingClientRect(),x=(e.clientX-r.left)/r.width;if(x<.32)turnPage(-1);else if(x>.68)turnPage(1);});
paper.addEventListener('dblclick',e=>{if(e.pointerType==='touch'||e.sourceCapabilities?.firesTouchEvents||e.target.closest('.psn-image-zoom-level'))return;const r=paper.getBoundingClientRect(),x=(e.clientX-r.left)/r.width;if(pageZoom>1||(x>=.32&&x<=.68))zoomPage(e.clientX,e.clientY);});
paper.addEventListener('wheel',e=>{e.preventDefault();if(pageBusy||viewTimer)return;hintZoom(paper,e.deltaY<0);setPageZoom(pageZoom+(e.deltaY<0?.25:-.25),e.clientX,e.clientY);},{passive:false});
const touchPoints=new Map();let pinch=null,skipCaseClick=false;
stage.addEventListener('pointerdown',e=>{if(e.target.closest('.psn-image-zoom-level'))return;if(e.isPrimary&&!touchPoints.size)skipCaseClick=false;if(e.pointerType==='touch'){touchPoints.set(e.pointerId,{x:e.clientX,y:e.clientY});if(touchPoints.size===2){const[a,b]=touchPoints.values();pinch={distance:Math.max(1,Math.hypot(a.x-b.x,a.y-b.y)),zoom};drag=null;skipCaseClick=true;stage.classList.remove('is-dragging');}if(pinch)return;}if(!e.isPrimary||e.button!==0)return;drag={id:e.pointerId,x:e.clientX,y:e.clientY,startX:e.clientX,startY:e.clientY,target:e.target,moved:false};});
stage.addEventListener('pointermove',e=>{if(touchPoints.has(e.pointerId)){touchPoints.set(e.pointerId,{x:e.clientX,y:e.clientY});if(pinch&&touchPoints.size===2){const[a,b]=touchPoints.values();zoom=Math.max(.65,Math.min(opened?1.15:1.55,pinch.zoom*Math.hypot(a.x-b.x,a.y-b.y)/pinch.distance));render();return;}}if(drag?.id!==e.pointerId)return;if(!drag.moved&&Math.hypot(e.clientX-drag.startX,e.clientY-drag.startY)<5)return;if(!drag.moved){drag.moved=true;skipCaseClick=true;stage.classList.add('is-dragging');stage.setPointerCapture(e.pointerId);}yaw=(yaw+(e.clientX-drag.x)*.65)%360;if(opened)yaw=Math.max(-48,Math.min(48,yaw));pitch=Math.max(-45,Math.min(45,pitch-(e.clientY-drag.y)*.45));drag.x=e.clientX;drag.y=e.clientY;render();});
stage.addEventListener('pointerup',e=>{touchPoints.delete(e.pointerId);if(pinch){if(!touchPoints.size)pinch=null;return;}if(drag?.id!==e.pointerId)return;const state=drag;drag=null;stage.classList.remove('is-dragging');if(state.moved||state.target.closest('button'))return;if(state.target.closest(opened?'.psn-case-inside,.psn-case-tray':'.psn-case-front'))openCase(!opened);});
const cancelDrag=e=>{touchPoints.delete(e.pointerId);if(!touchPoints.size)pinch=null;if(drag?.id===e.pointerId){drag=null;skipCaseClick=true;stage.classList.remove('is-dragging');}};stage.addEventListener('pointercancel',cancelDrag);stage.addEventListener('lostpointercapture',e=>{if(e.target===stage)cancelDrag(e);});
stage.addEventListener('click',e=>{if(skipCaseClick&&e.detail>0){e.preventDefault();e.stopImmediatePropagation();}},true);
stage.addEventListener('wheel',e=>{e.preventDefault();if(viewTimer)return;hintZoom(stage,e.deltaY<0);zoom=Math.max(.65,Math.min(opened?1.15:1.55,zoom-e.deltaY*.001));render();scheduleCaseMotionIdle();},{passive:false});
function caseKeys(e){
if(!dialog.open||e.isComposing||e.ctrlKey||e.metaKey||e.altKey)return;
const consume=()=>{e.preventDefault();e.stopImmediatePropagation();};
if(e.key==='Escape'){consume();if(e.repeat||dialog.classList.contains('is-closing'))return;closeCurrentView();return;}
if(dialog.classList.contains('is-closing')){if(['Enter',' ','ArrowLeft','ArrowRight','ArrowUp','ArrowDown'].includes(e.key))consume();return;}
if(viewTimer&&inspect.hidden&&['Enter',' ','ArrowLeft','ArrowRight','ArrowUp','ArrowDown','PageUp','PageDown','Home','End','+','=','-','0'].includes(e.key)&&!e.target.closest?.('.sys-modal-close')){consume();return;}
if(!inspect.hidden&&['ArrowLeft','ArrowRight','ArrowUp','ArrowDown'].includes(e.key)){consume();if(!solidMedia&&!viewTimer){if(e.key==='ArrowLeft')discYaw-=25;if(e.key==='ArrowRight')discYaw+=25;if(e.key==='ArrowUp')discPitch=Math.max(-55,discPitch-15);if(e.key==='ArrowDown')discPitch=Math.min(55,discPitch+15);renderDisc();}return;}
if(!reader.hidden&&['ArrowLeft','ArrowRight','PageUp','PageDown','Home','End'].includes(e.key)){consume();if(!e.repeat){if(e.key==='Home')goPage(1);else if(e.key==='End')goPage(bookletTotal()||1);else turnPage(['ArrowLeft','PageUp'].includes(e.key)?-1:1);}return;}
if(!reader.hidden&&['Enter',' '].includes(e.key)&&!e.target.closest?.('button')){consume();if(!e.repeat)zoomPage();return;}
if(['+','=','-','0'].includes(e.key)&&!e.target.closest?.('input,textarea')&&inspect.hidden){consume();if(!reader.hidden)setPageZoom(e.key==='0'?1:pageZoom+(e.key==='-'?-.25:.25));else{zoom=e.key==='0'?1:Math.max(.65,Math.min(opened?1.15:1.55,zoom+(e.key==='-'?-.1:.1)));render();scheduleCaseMotionIdle();}return;}
if(e.target!==stage)return;
if(e.key==='Enter'||e.key===' '){consume();if(!e.repeat)openCase(!opened);return;}
if(!['ArrowLeft','ArrowRight','ArrowUp','ArrowDown'].includes(e.key))return;consume();if(e.key==='ArrowLeft')yaw-=15;if(e.key==='ArrowRight')yaw+=15;if(opened)yaw=Math.max(-48,Math.min(48,yaw));if(e.key==='ArrowUp')pitch=Math.max(-45,pitch-10);if(e.key==='ArrowDown')pitch=Math.min(45,pitch+10);render();scheduleCaseMotionIdle();
}
dialog.addEventListener('keydown',e=>e.stopPropagation());
document.body.append(dialog);dialog.showModal();window.addEventListener('keydown',caseKeys,true);q('.psn-case-inside').inert=true;q('.psn-case-tray').inert=true;entry.listeners.add(sync);sync();render();stage.focus({preventScroll:true});
// Arrival has its own 3D parent so a drag, zoom or hinge movement cannot
// cancel the entrance transform and jump the case forward.
arrival.addEventListener('animationend',e=>{if(e.target===arrival&&e.animationName==='psnCaseIntro')dialog.classList.remove('is-case-intro');});
stage.addEventListener('pointerdown',holdCaseMotion,{capture:true,passive:true});
stage.addEventListener('lostpointercapture',releaseCaseMotion,{passive:true});
document.addEventListener('pointerup',releaseCaseMotion,{capture:true,passive:true});
document.addEventListener('pointercancel',releaseCaseMotion,{capture:true,passive:true});
document.addEventListener('visibilitychange',syncCaseMotionVisibility);
window.addEventListener('blur',resetCaseMotionPointers);
caseMotionMedia.addEventListener?.('change',onCaseMotionPreferenceChange);
if(!reducedMotion())dialog.classList.add('is-case-intro');
void q('.psn-case-panel').offsetWidth;dialog.classList.add('is-visible');syncCaseMotionVisibility();
const viewerSession=capturePsnAccountSession();
requestAnimationFrame(()=>{
if(current() && dialog.open && !dialog.classList.contains('is-closing') && isPsnAccountSessionCurrent(viewerSession))window.checkTrophyProgress?.('case_3d',1);
});
if(typeof warmPsnCasePhysicalSounds==='function')warmPsnCasePhysicalSounds();
physicalCaseCue('case_pull','soft');
};
};
