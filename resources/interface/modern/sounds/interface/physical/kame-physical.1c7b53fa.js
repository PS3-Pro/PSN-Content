/* Physical effects from Kame/iBox — atzski/Kame, commit 4f6d78c287d24ec9b81c7e511943ac341b4439ad.
 * Source: src/services/glass.ts and src/services/sound.ts. MIT license, see LICENSE-Kame.txt.
 * Only the ten physical sound effects are included; original timing, frequencies,
 * envelopes, room and echo. Adaptation: lifecycle, naming and site-volume bridge.
 */
(()=>{
"use strict";



const pitch = 1;
const n = (semis        )         => 293.66 * 2 ** (semis / 12) * pitch;
// D4=0 E4=2 F#4=4 A4=7 B4=9 D5=12 E5=14 F#5=16 A5=19 B5=21 D6=24 E6=26 F#6=28 A6=31 B6=33 D7=36

/** Enveloppe sans claquement : 0 → crête en a, puis extinction exponentielle en d. */
function env(p            , t        , peak        , a        , d        )       {
  p.setValueAtTime(0, t);
  p.linearRampToValueAtTime(peak, t + a);
  p.exponentialRampToValueAtTime(0.0001, t + a + d);
  p.linearRampToValueAtTime(0, t + a + d + 0.01);
}
function panner(c     , out           , pan        )            {
  if (!pan || typeof c.createStereoPanner !== "function") return out;
  const p = c.createStereoPanner();
  p.pan.value = pan;
  p.connect(out);
  return p;
}


function tone(c     , out           , { f, t, type = "sine", peak = 0.3, a = 0.005, d = 0.15, from = 1, glide = 0.03, pan = 0, partials = [[1, 1, 1]] }          )       {
  const dest = panner(c, out, pan);
  for (const [ratio, rel, dr] of partials) {
    const fr = f * ratio;
    if (fr > 12000) continue;
    const o = c.createOscillator();
    o.type = type;
    o.frequency.setValueAtTime(fr * from, t);
    if (from !== 1) o.frequency.exponentialRampToValueAtTime(fr, t + glide);
    const g = c.createGain();
    g.gain.value = 0;
    env(g.gain, t, peak * rel, a, d * dr);
    o.connect(g).connect(dest);
    o.start(t);
    o.stop(t + a + d * dr + 0.05);
  }
}

/** Le bruit filtré ne garde qu'une bande étroite : +12 dB pour que les souffles s'entendent à ~10 dB sous le verre. */
const AIR_GAIN = 4;
const noises = new WeakMap                  ();
function whiteNoise(c     )              {
  let b = noises.get(c);
  if (!b) {
    b = c.createBuffer(1, Math.floor(c.sampleRate * 2), c.sampleRate);
    const x = b.getChannelData(0);
    for (let i = 0; i < x.length; i++) x[i] = Math.random() * 2 - 1;
    noises.set(c, b);
  }
  return b;
}

/** Souffle filtré qui balaie (ouvertures, glissements, papier, déclics). */
function air(c     , out           , { t, dur = 0.2, f0 = 500, f1 = 3000, q = 1.2, peak = 0.06, a = null, type = "bandpass", pan = 0 }         )       {
  const s = c.createBufferSource();
  s.buffer = whiteNoise(c);
  s.loop = true;
  const fl = c.createBiquadFilter();
  fl.type = type;
  fl.Q.value = q;
  fl.frequency.setValueAtTime(f0, t);
  fl.frequency.exponentialRampToValueAtTime(f1, t + dur);
  const g = c.createGain();
  g.gain.value = 0;
  env(g.gain, t, peak * AIR_GAIN, a ?? dur * 0.4, dur * 0.6);
  s.connect(fl).connect(g).connect(panner(c, out, pan));
  s.start(t, Math.random() * Math.max(0, 1.9 - dur));
  s.stop(t + dur + 0.05);
}


const GLASS           = [[1, 1, 1], [2.0, 0.1, 0.45], [2.76, 0.05, 0.3], [1.002, 0.35, 1]];
const gl = (c     , o           , f        , t        , p = 0.16, d = 0.4, a = 0.012, pan = 0) => tone(c, o, { f, t, peak: p, a, d, partials: GLASS, pan });
const bub = (c     , o           , f        , t        , p = 0.12, up = true, d = 0.14, pan = 0) => tone(c, o, { f, t, peak: p, a: 0.006, d, from: up ? 0.72 : 1.35, glide: 0.05, pan, partials: [[1, 1, 1], [2, 0.08, 0.4]] });
function lowpass(c     , o           , cut        )            {
  const lp = c.createBiquadFilter();
  lp.type = "lowpass";
  lp.frequency.value = cut;
  lp.connect(o);
  return lp;
}
const thud = (c     , o           , t        , p = 0.16, f = n(-17)) => tone(c, lowpass(c, o, 520), { f, t, peak: p, a: 0.004, d: 0.12, from: 1.6, glide: 0.05 });
const tick = (c     , o           , t        , p = 0.02, f = 5200) => air(c, o, { t, dur: 0.025, f0: f, f1: f * 0.8, q: 1.4, peak: p, a: 0.002 });
const paper = (c     , o           , t        , p = 0.06, dur = 0.09) => air(c, o, { t, dur, f0: 1600, f1: 950, q: 0.7, peak: p, a: dur * 0.25 });
const slide = (c     , o           , t        , f0        , f1        , dur = 0.28, p = 0.03) => air(c, o, { t, dur, f0, f1, q: 0.6, peak: p, a: dur * 0.5 });
const GLASS_VOICES = {
  caseOpen: ["moyen", (c, o, t) => { bub(c, o, n(14), t, 0.1, true, 0.08); air(c, o, { t: t + 0.02, dur: 0.2, f0: 600, f1: 2400, q: 0.8, peak: 0.028 }); gl(c, o, n(26), t + 0.1, 0.1, 0.4); }],
  caseClose: ["moyen", (c, o, t) => { air(c, o, { t, dur: 0.18, f0: 2200, f1: 500, q: 0.8, peak: 0.03 }); thud(c, o, t + 0.15, 0.15); gl(c, o, n(12), t + 0.15, 0.06, 0.2); }],
  trayOpen: ["moyen", (c, o, t) => { slide(c, o, t, 300, 1400, 0.3, 0.06); gl(c, o, n(19), t + 0.27, 0.08, 0.25); thud(c, o, t + 0.27, 0.08, n(-12)); }],
  trayClose: ["moyen", (c, o, t) => { slide(c, o, t, 1400, 300, 0.28, 0.06); thud(c, o, t + 0.26, 0.15); }],
  mediaOut: ["moyen", (c, o, t) => { tick(c, o, t); air(c, o, { t: t + 0.02, dur: 0.18, f0: 800, f1: 2600, q: 0.9, peak: 0.025 }); tone(c, o, { f: n(21), t: t + 0.1, peak: 0.11, a: 0.01, d: 0.35, from: 0.9, glide: 0.08, partials: GLASS }); }],
  mediaIn: ["moyen", (c, o, t) => { air(c, o, { t, dur: 0.16, f0: 2000, f1: 700, q: 0.9, peak: 0.025 }); tick(c, o, t + 0.15, 0.025); gl(c, o, n(14), t + 0.16, 0.08, 0.06, 0.004); gl(c, o, n(12), t + 0.21, 0.09, 0.2, 0.004); }],
  pull: ["leger", (c, o, t) => { slide(c, o, t, 600, 1500, 0.14, 0.05); }],
  page: ["leger", (c, o, t) => { paper(c, o, t); }],
  bookOpen: ["moyen", (c, o, t) => { tick(c, o, t); paper(c, o, t + 0.03, 0.05, 0.14); gl(c, o, n(21), t + 0.1, 0.1, 0.45); }],
  bookClose: ["moyen", (c, o, t) => { paper(c, o, t, 0.05, 0.12); thud(c, o, t + 0.11, 0.15); gl(c, o, n(9), t + 0.11, 0.05, 0.2); }],
};
const roomImpulses = new WeakMap                  ();
function roomImpulse(c     )              {
  const existing = roomImpulses.get(c); if(existing)return existing;
  const len = Math.floor(c.sampleRate * 1.9);
  const ir = c.createBuffer(2, len, c.sampleRate);
  for (let ch = 0; ch < 2; ch++) {
    const x = ir.getChannelData(ch);
    let lp = 0;
    for (let i = 0; i < len; i++) {
      const t = i / c.sampleRate;
      lp += (Math.random() * 2 - 1 - lp) * 0.22;
      x[i] = lp * Math.min(1, t / 0.01) * Math.exp((-6.9 * t) / 1.9);
    }
  }
  roomImpulses.set(c,ir); return ir;
}
const ROOM                              = { leger: 0.2, moyen: 0.3, plein: 0.3, ample: 0.3 };
const ECHO                              = { leger: 0.07, moyen: 0.18, plein: 0.32, ample: 0.38 };

const spaces = new WeakMap            ();
function space(c     )        {
  let s = spaces.get(c);
  if (s) return s;
  const ir = roomImpulse(c);
  const nodes = [];
  const hall = c.createConvolver();
  nodes.push(hall);
  hall.normalize = true;
  hall.buffer = ir;
  hall.connect(c.destination);
  const echo = c.createBiquadFilter();
  nodes.push(echo);
  echo.type = "highpass";
  echo.frequency.value = 400;
  const L = c.createDelay(1), R = c.createDelay(1);
  nodes.push(L,R);
  L.delayTime.value = 0.19;
  R.delayTime.value = 0.29;
  echo.connect(L);
  for (const [d, pan, next] of [[L, -0.6, R], [R, 0.6, L]]         ) {
    const lp = c.createBiquadFilter();
    lp.type = "lowpass";
    lp.frequency.value = 2800;
    const fb = c.createGain();
    nodes.push(lp,fb);
    fb.gain.value = 0.38;
    d.connect(lp);
    lp.connect(fb).connect(next);
    const dest = panner(c, c.destination, pan);
    if(dest !== c.destination)nodes.push(dest);
    lp.connect(dest);
  }
  spaces.set(c, (s = { hall, echo, nodes, inputs: [], timer: 0 }));
  return s;
}

function glassOutput(c     , level        , cue          )            {
  const weight = GLASS_VOICES[cue][0];
  const state = space(c);
  const { hall, echo } = state;
  const input = c.createGain();
  input.gain.value = level;
  input.connect(c.destination);
  const room = c.createGain();
  room.gain.value = ROOM[weight];
  input.connect(room).connect(hall);
  const send = c.createGain();
  send.gain.value = ECHO[weight];
  input.connect(send).connect(echo);
  state.inputs.push({end:c.currentTime + 1, nodes:[input,room,send]});
  return input;
}


const CUES=Object.freeze({case_open:'caseOpen',case_close:'caseClose',tray_open:'trayOpen',tray_close:'trayClose',media_out:'mediaOut',media_in:'mediaIn',case_pull:'pull',page_turn:'page',book_open:'bookOpen',book_close:'bookClose'});
const GLASS_LEVEL=0.9*0.36;
// At the site's 100%, match iBox/Kame's default soundVolume (0.6).
const DEFAULT_KAME_VOLUME=0.6;
function disconnect(nodes){ for(const node of nodes){try{node.disconnect();}catch(_){}} }
function prune(c,state){
  const keep=[];
  for(const input of state.inputs){if(input.end<=c.currentTime)disconnect(input.nodes);else keep.push(input);}
  state.inputs=keep;
}
function dispose(c,state){
  if(spaces.get(c)!==state)return;
  for(const input of state.inputs)disconnect(input.nodes);
  disconnect(state.nodes);spaces.delete(c);
}
function prepare(c){if(!c)return false;whiteNoise(c);roomImpulse(c);return true;}
function play(c,key,volume=1){
  if(!c||c.state!=='running'||!Object.prototype.hasOwnProperty.call(CUES,key)||!(volume>0))return false;
  // No pitch changes, stretched samples, peak normalization, or compressors.
  // Original Kame's own physical cues play at the original default level.
  const cue=CUES[key],state=space(c);
  prune(c,state);
  const out=glassOutput(c,Math.min(1,volume)*DEFAULT_KAME_VOLUME*GLASS_LEVEL,cue);
  GLASS_VOICES[cue][1](c,out,c.currentTime+0.005);
  clearTimeout(state.timer);
  state.timer=setTimeout(()=>dispose(c,state),4500);
  return true;
}
window.__psnKamePhysicalSounds=Object.freeze({prepare,play});

})();
