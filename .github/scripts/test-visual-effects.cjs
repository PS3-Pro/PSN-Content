const assert=require('node:assert/strict'),vm=require('node:vm'),fs=require('node:fs'),path=require('node:path');
const root=path.resolve(__dirname,'../../files/website');
const html=fs.readFileSync(path.join(root,'modern.html'),'utf8');
const file=html.match(/modern-assets\/ui-base\.[a-f0-9]+\.js/)[0];
const source=fs.readFileSync(path.join(root,file),'utf8').split('/* Optional visual effects. No work while idle. */')[1];
assert(source);
class Element{
constructor(){const classes=new Set();this.classList={add:n=>classes.add(n),remove:n=>classes.delete(n),contains:n=>classes.has(n)};this.complete=false;this.naturalWidth=0;this.children=[];}
removeAttribute(n){delete this[n];}
}
const host=new Element();host.children=[new Element(),new Element()];
const rootEl=new Element();
const document={documentElement:rootEl,getElementById:n=>n==='psn-trailer-ambient'?host:null};
const window={};
vm.runInNewContext(source,{window,document});
const ambient=window.psnTrailerAmbient;
ambient.set('dQw4w9WgXcQ');assert.equal(host.children[0].src,'https://i.ytimg.com/vi/dQw4w9WgXcQ/mqdefault.jpg');
host.children[0].onload();assert(host.children[0].classList.contains('is-current'));
ambient.set('abcdefghijk');assert(!host.children[1].classList.contains('is-current'));
host.children[1].onload();assert(host.children[1].classList.contains('is-current'));assert(!host.children[0].classList.contains('is-current'));
ambient.set('12345678901');const stale=host.children[0].onload;ambient.hide();stale();assert(!host.classList.contains('is-active'));assert(!host.children[0].classList.contains('is-current'));
ambient.reset();assert(host.children.every(i=>!i.src));ambient.set('not-a-valid-id');assert(host.children.every(i=>!i.src));ambient.set('abcdefghijk');host.children[0].onerror();assert(host.classList.contains('is-active'));assert(!host.children[0].classList.contains('is-current'));ambient.reset();rootEl.classList.add('psn-blur-off');ambient.set('abcdefghijk');assert(host.children.every(i=>!i.src));
console.log('PASS trailer thumbnail crossfade, stale load cancellation and blur-off no request');
const css=fs.readFileSync(path.join(root,html.match(/modern-assets\/styles-before-case\.[a-f0-9]+\.css/)[0]),'utf8');
const halo=css.match(/\.psn-trailer-ambient\{([^}]+)\}/)[1];
assert(halo.includes('inset:0'));
assert(halo.includes('mask-image:radial-gradient(')&&halo.includes('rgba(0,0,0,.55) 100%'));
assert(!/background(?:-color|-image)?:/.test(halo),'no opaque full-overlay fill');
assert(!css.includes('.psn-trailer-ambient::after'),'no opaque vignette layer');
assert(css.includes('.psn-trailer-ambient img.is-current{opacity:var(--psn-trailer-ambient-strength,.46);}'));
assert(css.includes('.psn-trailer-ambient img.is-current{opacity:var(--psn-trailer-ambient-strength,.38);}'));
assert(!/mouse-trail|psn_mouse_trail|Mouse Trail/.test(html+source+css),'trail removed from active markup, JS and CSS');
console.log('PASS broad transparent ambience, bounded desktop/mobile opacity, no mouse trail code/settings');
