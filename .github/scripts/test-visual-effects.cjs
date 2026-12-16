const assert=require('node:assert/strict'),vm=require('node:vm'),fs=require('node:fs'),path=require('node:path');
const root=path.resolve(__dirname,'../../files/website');
const html=fs.readFileSync(path.join(root,'modern.html'),'utf8');
const file=html.match(/modern-assets\/ui-base\.[a-f0-9]+\.js/)[0];
const source=fs.readFileSync(path.join(root,file),'utf8').split('/* Optional visual effects. No work while idle. */')[1];
assert(source);
class Element{
constructor(){const classes=new Set();this.classList={add:n=>classes.add(n),remove:n=>classes.delete(n),contains:n=>classes.has(n),toggle:(n,b)=>b?classes.add(n):classes.delete(n)};this.children=[];this.events={};this.complete=false;this.naturalWidth=0;this.transformWrites=0;this.style=new Proxy({}, {set:(o,k,v)=>{if(k==="transform")this.transformWrites++;o[k]=v;return true;}});this.attrs={};}
addEventListener(n,f){this.events[n]=f;}setAttribute(n,v){this.attrs[n]=String(v);}removeAttribute(n){delete this[n];}
appendChild(e){this.children.push(e);}append(...els){this.children.push(...els);}
remove(){this.removed=true;}animate(k,o){this.keyframes=k;this.options=o;return {cancel:()=>{this.cancelled=true;}};}
}
const host=new Element();host.children=[new Element(),new Element()];
const toggle=new Element(),setting=new Element(),status=new Element(),rootEl=new Element();
const nodes={'psn-trailer-ambient':host,'mouse-trail-toggle':toggle,'mouse-trail-setting':setting,'mouse-trail-status':status};
const events=new Map(),docEvents={},body=new Element(),frames=new Map(),timers=new Map();
let seq=0,now=0,storage={};
const pointer={matches:true,addEventListener(n,f){this.change=f;}},reduced={matches:false,addEventListener(n,f){this.change=f;}};
const document={hidden:false,documentElement:rootEl,body,getElementById:n=>nodes[n],createElement:()=>new Element(),createElementNS:()=>new Element(),createDocumentFragment:()=>new Element(),addEventListener:(n,f)=>docEvents[n]=f};
const window={matchMedia:true,addEventListener:(n,f)=>events.set(n,f),removeEventListener:(n,f)=>{if(events.get(n)===f)events.delete(n);}};
vm.runInNewContext(source,{window,document,Element,performance:{now:()=>now},matchMedia:q=>q.includes('reduced')?reduced:pointer,localStorage:{getItem:k=>storage[k],setItem:(k,v)=>{storage[k]=v;}},requestAnimationFrame:f=>{frames.set(++seq,f);return seq;},cancelAnimationFrame:id=>frames.delete(id),setTimeout:(f,ms)=>{timers.set(++seq,{f,at:now+ms});return seq;},clearTimeout:id=>timers.delete(id)});
const ambient=window.psnTrailerAmbient;
ambient.set('dQw4w9WgXcQ');assert.equal(host.children[0].src,'https://i.ytimg.com/vi/dQw4w9WgXcQ/mqdefault.jpg');
host.children[0].onload();assert(host.children[0].classList.contains('is-current'));
ambient.set('abcdefghijk');assert(!host.children[1].classList.contains('is-current'));
host.children[1].onload();assert(host.children[1].classList.contains('is-current'));assert(!host.children[0].classList.contains('is-current'));
ambient.set('12345678901');const stale=host.children[0].onload;ambient.hide();stale();assert(!host.classList.contains('is-active'));assert(!host.children[0].classList.contains('is-current'));
ambient.reset();assert(host.children.every(i=>!i.src));ambient.set('not-a-valid-id');assert(host.children.every(i=>!i.src));ambient.set('abcdefghijk');host.children[0].onerror();assert(host.classList.contains('is-active'));assert(!host.children[0].classList.contains('is-current'));ambient.reset();rootEl.classList.add('psn-blur-off');ambient.set('abcdefghijk');assert(host.children.every(i=>!i.src));
console.log('PASS trailer thumbnail crossfade, stale load cancellation and blur-off no request');
assert(toggle.checked);assert(events.has('pointermove'));assert.equal(body.children.length,0);
function tick(time){now=time;for(const [id,t] of [...timers])if(t.at<=now){timers.delete(id);t.f();}const next=[...frames.values()];frames.clear();next.forEach(f=>f(now));}
function move(x,y,t){now=t;events.get('pointermove')({pointerType:'mouse',clientX:x,clientY:y});tick(t);}
move(5,10,0);move(15,10,8);assert.equal(body.children.length,1);
const sprite=body.children[0];assert.equal(sprite.className,'psn-mouse-trail-comet');assert.equal(sprite.children.length,0);
const startWrites=sprite.transformWrites;
for(let i=0;i<120;i++){
  move(16+i*3,12+Math.sin(i/4)*12,16+i*8.333);
  assert.equal(frames.size,0,'no recurring animation frames');
  assert(timers.size<=1,'at most one idle timer');
}
const writes=sprite.transformWrites-startWrites;
assert(writes>0&&writes<=30,'at most 30 transform updates for 120 pointer events per second');
assert.equal(body.children.length,1);
assert(!sprite.style.transform.includes('NaN'));assert.equal(sprite.style.opacity,'.76');
const transform=sprite.style.transform;
tick(now+100);assert.equal(sprite.style.opacity,'0');assert.equal(sprite.style.transform,transform);
assert.equal(frames.size,0);assert.equal(timers.size,0);
move(555,12,now+200);move(567,14,now+40);assert.equal(sprite.style.opacity,'.76');
events.get('blur')();assert.equal(sprite.style.opacity,'0');assert.equal(timers.size,0);
toggle.checked=false;toggle.events.change();assert.equal(storage.psn_mouse_trail,'0');assert(!events.has('pointermove'));assert(sprite.removed);
toggle.checked=true;toggle.events.change();assert(events.has('pointermove'));reduced.matches=true;reduced.change();assert(toggle.disabled&&!events.has('pointermove'));
reduced.matches=false;reduced.change();assert(events.has('pointermove'));document.hidden=true;docEvents.visibilitychange();assert(!events.has('pointermove'));
const css=fs.readFileSync(path.join(root,html.match(/modern-assets\/styles-before-case\.[a-f0-9]+\.css/)[0]),'utf8');
const comet=css.match(/\.psn-mouse-trail-comet\{([^}]+)\}/)[1];
assert(!/filter:|box-shadow:|mask-image:/.test(comet));
assert(comet.includes('var(--ps-blue,')&&comet.includes('will-change:transform,opacity'));
assert(css.includes('.psn-trailer-ambient img.is-current{opacity:.62;}'));
assert(css.includes('saturate(1.35) brightness(.62)'));
console.log('PASS single static comet, '+writes+' transform writes / 120 synthetic moves, zero idle frames, CSS bounds, disable, reduced motion and visibility');
