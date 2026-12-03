'use strict';
// uitleg-i18n.js v1.0.0 (ewb 1.14.0, Johan 03-12-2026) — vertaallaag voor de HTML-uitlegvideo's (eerst «Energie-Compas»).
//   De scènes worden in het Nederlands opgebouwd; daarna vervangt deze laag elke tekst-«run» (tekst + inline-tags b/em/br/strong,
//   begrensd door andere tags) en de gesproken tekst via een woordenboek NL → FR/EN. Getallen in de sleutel worden {#};
//   in de vertaling vult {#} (volgorde) of {#n} (n-de getal) ze terug in de notatie van de taal (FR 39 675 / 3,9 · EN 39,675 / 3.9).
//   Ontbrekende sleutels blijven Nederlands en komen in de lijst «ontbrekend» (log + test), zodat niets stil vergeten wordt.

const INLINE = new Set(['b', 'em', 'br', 'strong']);
const RE_N = /\d+(?:[.,]\d+)*/g;
const norm = s => String(s).replace(/\s+/g, ' ').trim().replace(RE_N, '{#}');
const getallen = s => String(s).match(RE_N) || [];
function getal(x, lang) {   // NL-notatie: punt = duizendtal, komma = decimaal
  if (lang === 'en') return x.replace(/[.,]/g, c => (c === '.' ? ',' : '.'));
  if (lang === 'fr') return x.replace(/\./g, ' ');
  return x;
}
function vul(tpl, nums, lang) {
  let i = 0;
  return String(tpl).replace(/\{#(\d*)\}/g, (m, n) => { const v = n ? nums[+n - 1] : nums[i++]; return v == null ? '' : getal(v, lang); });
}
function vertaalTekst(t, lang, W, mis) {
  if (t == null || !lang || lang === 'nl') return t;
  const k = norm(t); if (!k) return t;
  const v = W[k];
  if (v == null) { mis && mis.add(k); return t; }
  const lead = /^\s*/.exec(t)[0], trail = /\s*$/.exec(t)[0];
  return lead + vul(v, getallen(t), lang) + trail;
}
// Splits de body-HTML in runs; skip <style>/<svg>/<script>/<head>.
function runs(html, fn) {
  const out = []; const re = /<(\/?)([a-zA-Z0-9!]+)\b[^>]*>|([^<]+)/g; let m, skip = 0, cur = null;
  const sluit = () => { if (cur) { out.push(fn(cur)); cur = null; } };
  const SKIP = new Set(['style', 'svg', 'script', 'head', 'title']);
  while ((m = re.exec(html))) {
    if (m[3] != null) { if (skip) { out.push(m[3]); continue; } (cur || (cur = [])).push(m[0]); continue; }
    const tag = m[2].toLowerCase(), dicht = m[1] === '/';
    if (tag[0] === '!') { sluit(); out.push(m[0]); continue; }   // <!doctype>
    if (SKIP.has(tag)) { sluit(); if (!/\/>$/.test(m[0])) skip += dicht ? -1 : 1; if (skip < 0) skip = 0; out.push(m[0]); continue; }
    if (!skip && INLINE.has(tag) && cur) { cur.push(m[0]); continue; }
    if (!skip && INLINE.has(tag) && !cur && !dicht && tag !== 'br') { cur = [m[0]]; continue; }
    sluit(); out.push(m[0]);
  }
  sluit(); return out.join('');
}
function isTekst(run) { return /[A-Za-zÀ-ÿ]{2,}/.test(run.replace(/<[^>]+>/g, ' ').replace(/&[a-z]+;/g, ' ')); }
function vertaalHtml(html, lang, W, mis) {
  if (!lang || lang === 'nl') return html;
  return runs(html, delen => { const r = delen.join(''); return isTekst(r) ? vertaalTekst(r, lang, W, mis) : r; });
}
function sleutels(html) { const k = []; runs(html, delen => { const r = delen.join(''); if (isTekst(r)) k.push(norm(r)); return r; }); return k; }
function vertaalScenes(L, lang, W) {
  if (!lang || lang === 'nl') return { L, ontbrekend: [] };
  const mis = new Set();
  const L2 = L.map(x => Object.assign({}, x, { titel: vertaalTekst(x.titel, lang, W, mis), tekst: vertaalTekst(x.tekst, lang, W, mis), html: vertaalHtml(x.html, lang, W, mis) }));
  return { L: L2, ontbrekend: [...mis] };
}
module.exports = { norm, vertaalTekst, vertaalHtml, vertaalScenes, sleutels, getal };
