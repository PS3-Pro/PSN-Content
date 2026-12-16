'use strict';
const fs=require('node:fs'),vm=require('node:vm'),assert=require('node:assert/strict'),path=require('node:path');
const html=fs.readFileSync(path.resolve(__dirname,'../../files/website/modern.html'),'utf8');
const section=(start,end)=>{const a=html.indexOf(start),b=html.indexOf(end,a);assert.ok(a>=0&&b>a,start);return html.slice(a,b);};
const context={window:{innerWidth:1363,innerHeight:936,matchMedia:()=>({matches:false}),getComputedStyle:e=>({display:'block',visibility:'visible',opacity:'1',pointerEvents:'auto',direction:'ltr',...(e?.styleMock||{})})},document:{activeElement:null},KB_NAV_EXCLUDED_SELECTOR:'.excluded',getComputedStyle:()=>({borderRadius:'8px',outlineOffset:'-3px',outlineColor:'blue',outlineWidth:'2px',outlineStyle:'solid'})};
vm.createContext(context);
vm.runInContext(section('function getKeyboardHorizontalScroll(', 'function getVisibleLoginBoot(')+section('function getDefaultKeyboardTarget(', 'function pulseKeyboardPress(')+section('function readKeyboardRingState(', 'function readMovingKeyboardRing('),context);
const {getKeyboardHorizontalViewport,keyboardRectFitsHorizontalViewport,keyboardRectCanEnterHorizontalViewport,keyboardHorizontalRevealDelta,keyboardHorizontalScrollDestination,getKeyboardPendingScreenshot,findKeyboardTargetInDirection,getDefaultKeyboardTarget,isElementVisibleForKeyboard,revealKeyboardTarget,readKeyboardRingState}=context;
const rect=(left,top,width,height)=>({left,top,width,height,right:left+width,bottom:top+height});
function fixture(){
const modal={getBoundingClientRect:()=>rect(272,144,820,649)};
let reads=0,scrollTopWrites=0,local=[],native=[],left=0;
const row={clientWidth:573,getBoundingClientRect(){reads++;return rect(498,568,573,113);},contains(e){return e.row===row;},scrollTo(o){local.push(o);},get scrollLeft(){return left;},set scrollLeft(v){left=v;},set scrollTop(v){scrollTopWrites++;}};
function node(name,bounds,inside=false,button=false,modalParent=modal){
const n={name,row:inside?row:null,isConnected:true,getBoundingClientRect:()=>bounds,matches:s=>button&&s==='button:not([disabled])',closest(s){if(s==='.horizontal-scroll')return this.row;if(s==='.sys-modal-content,.modal-content')return modalParent;return null;},querySelector:()=>null,hasAttribute:()=>false,contains:()=>false,scrollIntoView(o){native.push({node:name,opts:o});}};
if(inside){n.parentElement={row,parentElement:row,scrollIntoView(o){native.push({node:name+'-tile',opts:o});}};}return n;
}
const tiles=Array.from({length:7},(_,i)=>node('shot'+(i+1),rect(501+i*186,569,174,111),true));
const arrow=node('arrow',rect(1050,606,36,36),false,true);
const footer=node('footer',rect(685,716,386,25),false,true);
const header=node('header',rect(1000,180,35,20),false,true);
const map=nodes=>new Map(nodes.map(n=>[n,n.getBoundingClientRect()]));
return {row,tiles,arrow,footer,header,node,map,local,native,reads:()=>reads,scrollTopWrites:()=>scrollTopWrites};
}
function test(name,run){run();console.log('PASS '+name);}
test('actual Persona 5 boundaries: 3 full screenshots, clipped fourth and offscreen fifth',()=>{
const f=fixture(),b=getKeyboardHorizontalViewport(f.row);
assert.equal(keyboardRectFitsHorizontalViewport(f.tiles[2].getBoundingClientRect(),b),true);
assert.equal(keyboardRectCanEnterHorizontalViewport(f.tiles[3].getBoundingClientRect(),b),false);
assert.equal(keyboardRectCanEnterHorizontalViewport(f.tiles[4].getBoundingClientRect(),b),false);
assert.equal(keyboardRectCanEnterHorizontalViewport(rect(450,569,680,111),b),true);
});
test('Up from footer / Down from header cannot select clipped screenshot',()=>{
const f=fixture(),nodes=[...f.tiles,f.footer,f.header,f.arrow];
assert.ok(f.tiles.slice(0,3).includes(findKeyboardTargetInDirection(f.footer,nodes,'up',f.map(nodes))));
const tile=findKeyboardTargetInDirection(f.header,[...f.tiles],'down',f.map(f.tiles));
assert.ok(f.tiles.slice(0,3).includes(tile));
});
test('Right continues in carousel instead of selecting the overlay arrow',()=>{
const f=fixture(),nodes=[...f.tiles,f.arrow,f.footer];
assert.equal(findKeyboardTargetInDirection(f.tiles[2],nodes,'right',f.map(nodes)),f.tiles[3]);
assert.equal(findKeyboardTargetInDirection(f.tiles[3],nodes,'right',f.map(nodes)),f.tiles[4]);
assert.equal(findKeyboardTargetInDirection(f.tiles[4],nodes,'left',f.map(nodes)),f.tiles[3]);
});
test('default focus ignores offscreen screenshots, including old native focus',()=>{
const f=fixture();context.document.activeElement=f.tiles[4];
assert.equal(getDefaultKeyboardTarget([f.tiles[4],f.tiles[1]]),f.tiles[1]);
context.document.activeElement=null;
assert.equal(getDefaultKeyboardTarget([f.tiles[4]]),null);
});
test('left-of-viewport tiles remain selectable only for intentional same-row navigation',()=>{
const f=fixture(),off=f.node('left-off',rect(-200,569,174,111),true);
assert.equal(isElementVisibleForKeyboard(off),false);
assert.equal(isElementVisibleForKeyboard(off,null,f.row),true);
assert.equal(isElementVisibleForKeyboard(off,null,{contains:()=>false}),false);
});
test('offscreen selection requests horizontal scrolling only; no scrollTop reset',()=>{
const f=fixture(),target=f.tiles[3];assert.equal(revealKeyboardTarget(target,f.row),true);
assert.equal(f.local.length,1);assert.equal(f.local[0].left,162);assert.equal(f.local[0].behavior,'auto');
assert.equal(f.native.length,0);assert.equal(f.scrollTopWrites(),0);
f.row.scrollLeft=186;const left=f.node('left',rect(315,569,174,111),true);
assert.equal(revealKeyboardTarget(left,f.row),true);assert.equal(f.local.at(-1).left,3);
});
test('visible tile or regular button keeps the native nearest scroll path',()=>{
const f=fixture();assert.equal(revealKeyboardTarget(f.tiles[1],f.row),false);
assert.equal(revealKeyboardTarget(f.footer,null),false);
assert.equal(f.local.length,0);assert.deepEqual(f.native.map(o=>o.node),['shot2','footer']);assert.equal(f.scrollTopWrites(),0);
});
test('vertical clipping and reduced motion preserve the correct scroll path',()=>{
const f=fixture(),off=f.node('out-of-modal-vertically',rect(1060,820,174,111),true);
assert.equal(revealKeyboardTarget(off,f.row),true);assert.equal(f.local.length,0);assert.equal(f.native[0].node,'out-of-modal-vertically-tile');
context.window.matchMedia=()=>({matches:true});revealKeyboardTarget(f.tiles[3],f.row);assert.equal(f.local[0].behavior,'instant');context.window.matchMedia=()=>({matches:false});
});
test('traveler never copies a clipped screenshot or an element outside modal content',()=>{
const f=fixture();assert.notEqual(readKeyboardRingState(f.tiles[2]),null);
assert.equal(readKeyboardRingState(f.tiles[3]),null);assert.equal(readKeyboardRingState(f.tiles[4],true),null);
const outside=f.node('outside',rect(1100,230,50,20));assert.equal(readKeyboardRingState(outside,true),null);
assert.notEqual(readKeyboardRingState(f.footer,true),null);
});
test('scrollport geometry is cached during candidate selection',()=>{
const f=fixture(),nodes=[...f.tiles,f.footer];const map=f.map(nodes);findKeyboardTargetInDirection(f.footer,nodes,'up',map);assert.ok(f.reads()<=1);
});

test('Gallery: 44px nearest-edge request chooses the next valid 191px start snap',()=>{
const row={scrollLeft:0,clientWidth:708,scrollWidth:1710,styleMock:{scrollSnapType:'x mandatory',scrollPaddingLeft:'3px'},getBoundingClientRect:()=>rect(245,364,708,113),children:Array.from({length:9},(_,i)=>({getBoundingClientRect:()=>rect(248+i*191,364,176,113)}))};
const target=rect(821,364,176,113),bounds=getKeyboardHorizontalViewport(row);
assert.equal(keyboardHorizontalRevealDelta(target,bounds),44);
assert.equal(keyboardHorizontalScrollDestination(row,target,bounds,44,1),191);
});
test('snap destination clamps to gallery end and handles leftward return',()=>{
const row={scrollLeft:0,clientWidth:573,scrollWidth:1298,styleMock:{scrollSnapType:'x mandatory',scrollPaddingLeft:'3px'},getBoundingClientRect:()=>rect(498,568,573,113)};
row.children=Array.from({length:7},(_,i)=>({getBoundingClientRect:()=>rect(501+i*186-row.scrollLeft,568,176,113)}));
const b=getKeyboardHorizontalViewport(row),last=rect(1618,569,174,111);
assert.equal(keyboardHorizontalScrollDestination(row,last,b,721,1),725);
row.scrollLeft=186;const first=rect(316,569,174,111);
assert.equal(keyboardHorizontalScrollDestination(row,first,b,-182,1),0);
});
test('snap ignores virtual spacers and does not affect non-snapping rows',()=>{
const row={scrollLeft:0,clientWidth:708,scrollWidth:1710,styleMock:{scrollSnapType:'none',scrollPaddingLeft:'3px'},getBoundingClientRect:()=>rect(245,364,708,113),children:[{matches:()=>true,getBoundingClientRect(){throw Error('spacer measured');}}]};
const b=getKeyboardHorizontalViewport(row),target=rect(821,364,176,113);
assert.equal(keyboardHorizontalScrollDestination(row,target,b,44,1),44);
row.styleMock.scrollSnapType='x mandatory';row.children.push({getBoundingClientRect:()=>rect(439,364,176,113)});
assert.equal(keyboardHorizontalScrollDestination(row,target,b,44,1),191);
});
test('a lazy screenshot tile is revealed without activating a hidden target',()=>{
const f=fixture(),current=f.tiles[2],pending=f.tiles[3],tile=pending.parentElement;
current.matches=s=>s==='.screenshot-item';
current.parentElement.nextElementSibling=tile;tile.querySelector=()=>pending;
pending.styleMock={opacity:'0',pointerEvents:'none'};
assert.equal(getKeyboardPendingScreenshot(current,f.row,'right'),tile);
assert.equal(findKeyboardTargetInDirection(current,[current,f.arrow],'right',f.map([current,f.arrow])),null);
pending.styleMock={};assert.equal(getKeyboardPendingScreenshot(current,f.row,'right'),null);
});
