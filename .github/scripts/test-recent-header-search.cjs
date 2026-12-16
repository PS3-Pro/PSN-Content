const assert=require('node:assert/strict'),vm=require('node:vm'),fs=require('node:fs'),path=require('node:path');
const root=path.resolve(__dirname,'../../files/website'),html=fs.readFileSync(path.join(root,'modern.html'),'utf8');
const name=html.match(/modern-assets\/catalog-and-home\.[a-f0-9]+\.js/)[0];
const file=fs.readFileSync(path.join(root,name),'utf8');
const start=file.indexOf('// Local, profile-scoped header search history.');
const end=file.indexOf("document.getElementById('ps3-ip').addEventListener",start);
assert(start>=0&&end>start);
const docs={};let scope='games',clicks=0,searches=0;
class El{
 constructor(tag='div'){this.tag=tag;this.children=[];this.dataset={};this.events={};this.value='';this.hidden=false;this.style={getPropertyValue:()=>'',setProperty:()=>{}};this.classList={contains:()=>true};}
 addEventListener(type,handler){(this.events[type]??=[]).push(handler);}
 emit(type,e={}){for(const f of this.events[type]||[])f(e);}
 append(...children){for(const child of children){child.parentElement=this;this.children.push(child);}}
 replaceChildren(fragment){this.children=[];this.append(...fragment.children);}
 setAttribute(){}
 contains(el){return el===this||this.children.some(x=>x.contains(el));}
 querySelector(sel){for(const e of this.children){if(sel==='.'+e.className)return e;const found=e.querySelector(sel);if(found)return found;}return null;}
 closest(sel){if(sel==='button'&&this.tag==='button'||sel==='.'+this.className)return this;return this.parentElement?.closest(sel)||null;}
 get nextElementSibling(){const a=this.parentElement?.children||[];return a[a.indexOf(this)+1];}
 get previousElementSibling(){const a=this.parentElement?.children||[];return a[a.indexOf(this)-1];}
 remove(){const p=this.parentElement;if(p)p.children.splice(p.children.indexOf(this),1);this.parentElement=null;}
 focus(){document.activeElement=this;}
 blur(){document.activeElement=null;}
 dispatchEvent(e){if(e.type==='input')searches++;this.emit(e.type,e);}
 getBoundingClientRect(){return {width:200,left:0};}
}
const bar=new El(),input=new El('input'),panel=new El(),clear=new El('button'),rows=new El();
clear.className='psn-recent-search-clear';rows.className='psn-recent-search-rows';bar.append(input,panel);panel.append(clear,rows);panel.hidden=true;
const document={activeElement:input,body:new El(),getElementById:id=>id==='search-input'?input:id==='psn-recent-searches'?panel:null,createElement:tag=>new El(tag),createDocumentFragment:()=>new El()};
const k='psn_recent_searches_v1:tester:games',other='psn_recent_searches_v1:tester:friends';
const storage={'psn_username':'Tester',[k]:JSON.stringify(['Alpha','Beta','Gamma']),[other]:JSON.stringify(['Other'])};
const localStorage={getItem:k=>storage[k]??null,setItem:(k,v)=>storage[k]=v,removeItem:k=>delete storage[k]};
const window={getStoreSearchFilterScope:()=>scope,addEventListener(){}};
vm.runInNewContext(file.slice(start,end),{document,window,localStorage,getCurrentPsnViewElement:()=>({id:'view-browse'}),requestAnimationFrame:()=>1,playUiClick:()=>clicks++,Event:class {constructor(type){this.type=type;}}});
input.emit('focus');assert(!panel.hidden);assert.equal(rows.children.length,3);
const rm=rows.children[1].children[1];assert.equal(rm.dataset.removeTerm,'Beta');
panel.emit('click',{target:rm.children[0]});assert.deepEqual(JSON.parse(storage[k]),['Alpha','Gamma']);assert.equal(rows.children.length,2);assert(!panel.hidden);assert.equal(input.value,'');assert.equal(searches,0);assert.equal(document.activeElement,input);
const first=rows.children[0].children[1],last=rows.children[1].children[1];first.focus();panel.emit('click',{target:first});assert.equal(document.activeElement,last);assert.deepEqual(JSON.parse(storage[k]),['Gamma']);
panel.emit('click',{target:last});assert.equal(storage[k],undefined);assert(panel.hidden);assert.equal(document.activeElement,input);assert.equal(searches,0);
console.log('PASS individual history deletion, keyboard focus, no accidental search, hide last row');
storage[k]=JSON.stringify(['Alpha','Beta']);input.emit('focus');scope='friends';panel.emit('click',{target:rows.children[0].children[1]});assert.deepEqual(JSON.parse(storage[k]),['Alpha','Beta']);assert.deepEqual(JSON.parse(storage[other]),['Other']);assert(panel.hidden);
scope='games';input.focus();input.emit('focus');panel.emit('click',{target:rows.children[1].children[0]});assert.equal(input.value,'Beta');assert.equal(searches,1);assert.deepEqual(JSON.parse(storage[k]),['Beta','Alpha']);
console.log('PASS scope isolation and existing click-to-search behavior');
