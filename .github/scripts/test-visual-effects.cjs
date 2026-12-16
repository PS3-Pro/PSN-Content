const assert=require('node:assert/strict'),vm=require('node:vm'),fs=require('node:fs'),path=require('node:path');
const root=path.resolve(__dirname,'../../files/website');
const html=fs.readFileSync(path.join(root,'modern.html'),'utf8');
const file=html.match(/modern-assets\/ui-base\.[a-f0-9]+\.js/)[0];
const source=fs.readFileSync(path.join(root,file),'utf8').split('/* Optional visual effects. No work while idle. */')[1];
assert(source);
class Element{
constructor(){const classes=new Set();this.classList={add:n=>classes.add(n),remove:n=>classes.delete(n),contains:n=>classes.has(n),toggle:(n,b)=>b?classes.add(n):classes.delete(n)};this.children=[];this.events={};this.complete=false;this.naturalWidth=0;this.style={};this.attrs={};}
addEventListener(n,f){this.events[n]=f;}setAttribute(n,v){this.attrs[n]=String(v);}removeAttribute(n){delete this[n];}
appendChild(e){this.children.push(e);}append(...els){this.children.push(...els);}
remove(){this.removed=true;}animate(k,o){this.keyframes=k;this.options=o;return {cancel:()=>{this.cancelled=true;}};}
}
const host=new Element();host.children=[new Element(),new Element()];
const toggle=new Element(),setting=new Element(),status=new Element(),rootEl=new Element();
const nodes={'psn-trailer-ambient':host,'mouse-trail-toggle':toggle,'mouse-trail-setting':setting,'mouse-trail-status':status};
const events=new Map(),docEvents={},body=new Element(),frames=new Map();
let seq=0,now=0,storage={};
const pointer={matches:true,addEventListener(n,f){this.change=f;}},reduced={matches:false,addEventListener(n,f){this.change=f;}};
const document={hidden:false,documentElement:rootEl,body,getElementById:n=>nodes[n],createElement:()=>new Element(),createElementNS:()=>new Element(),createDocumentFragment:()=>new Element(),addEventListener:(n,f)=>docEvents[n]=f};
const window={matchMedia:true,addEventListener:(n,f)=>events.set(n,f),removeEventListener:(n,f)=>{if(events.get(n)===f)events.delete(n);}};
vm.runInNewContext(source,{window,document,Element,performance:{now:()=>now},matchMedia:q=>q.includes('reduced')?reduced:pointer,localStorage:{getItem:k=>storage[k],setItem:(k,v)=>{storage[k]=v;}},requestAnimationFrame:f=>{frames.set(++seq,f);return seq;},cancelAnimationFrame:id=>frames.delete(id)});
const ambient=window.psnTrailerAmbient;
ambient.set('dQw4w9WgXcQ');assert.equal(host.children[0].src,'https://i.ytimg.com/vi/dQw4w9WgXcQ/mqdefault.jpg');
host.children[0].onload();assert(host.children[0].classList.contains('is-current'));
ambient.set('abcdefghijk');assert(!host.children[1].classList.contains('is-current'));
host.children[1].onload();assert(host.children[1].classList.contains('is-current'));assert(!host.children[0].classList.contains('is-current'));
ambient.set('12345678901');const stale=host.children[0].onload;ambient.hide();stale();assert(!host.classList.contains('is-active'));assert(!host.children[0].classList.contains('is-current'));
ambient.reset();assert(host.children.every(i=>!i.src));ambient.set('not-a-valid-id');assert(host.children.every(i=>!i.src));ambient.set('abcdefghijk');host.children[0].onerror();assert(host.classList.contains('is-active'));assert(!host.children[0].classList.contains('is-current'));ambient.reset();rootEl.classList.add('psn-blur-off');ambient.set('abcdefghijk');assert(host.children.every(i=>!i.src));
console.log('PASS trailer thumbnail crossfade, stale load cancellation and blur-off no request');
assert(toggle.checked);assert(events.has('pointermove'));assert.equal(body.children.length,0);
function tick(time){now=time;const next=[...frames.values()];frames.clear();next.forEach(f=>f(now));}
function move(x,y,t){now=t;events.get('pointermove')({pointerType:'mouse',clientX:x,clientY:y});tick(t);}
move(5,10,0);move(15,10,16);assert.equal(body.children.length,1);
const svg=body.children[0],core=svg.children[2];assert.equal(svg.attrs.viewBox,'0 0 224 224');assert(core.attrs.d.includes(' Q'));
for(let i=0;i<35;i++)move(i*4+16,12+Math.sin(i/4)*12,32+i*16);
assert.equal(body.children.length,1);assert.equal(frames.size,1);assert(!core.attrs.d.includes('NaN'));
const geometry=core.attrs.d;
tick(now+60);assert.equal(core.attrs.d,geometry,'stationary fade does not rebuild path');assert.equal(frames.size,1);
tick(now+200);assert.equal(frames.size,0);assert.equal(svg.style.display,'none');
toggle.checked=false;toggle.events.change();assert.equal(storage.psn_mouse_trail,'0');assert(!events.has('pointermove'));assert(svg.removed);
toggle.checked=true;toggle.events.change();assert(events.has('pointermove'));reduced.matches=true;reduced.change();assert(toggle.disabled&&!events.has('pointermove'));
reduced.matches=false;reduced.change();assert(events.has('pointermove'));document.hidden=true;docEvents.visibilitychange();assert(!events.has('pointermove'));
console.log('PASS smooth bounded SVG ribbon, opacity-only idle fade, disable, reduced motion and visibility');
