'use strict';
// ─── LEAD GENERATOR — LANDBOUWBEDRIJVEN VLAANDEREN (module leadgen-landbouw.js) ─────────────────────────────────────────
// v2.2.0 (17-12): opslag in delen per postcodegroep (het ene bestand van ± 20 MB werd niet bewaard → na een herstart was alles weg).
// v2.1.0 (17-12): geocode in rondes (tijdelijke fouten), luchtfoto 4 × 4 tegels + duidelijkere vraag, «onzeker» uit v2.0 één keer opnieuw.
// v2.0.0 (Johan 17-12-2026): vaste, PERMANENT bewaarde laag «🚜 Landbouwbedrijven» op basis van de KBO OPEN DATA.
//   Basis = het kleine extract «landbouw_vlaanderen_kbo_<datum>.csv» (vestigingen met hoofdactiviteit NACE 01 in Vlaanderen,
//   gemaakt uit de KBO-zip op de Mac van Johan; de zip zelf komt nooit op de server). Opladen via de gemeentekaart (enkel managers).
//   Per adres (meerdere ondernemingen op één adres = één plek) doet een achtergrondtaak, één keer en daarna enkel voor nieuwe adressen:
//     1. adres → coördinaat (Geolocation-API Digitaal Vlaanderen, gratis);
//     2. per kaarttegel (0,1° × 0,07°): OpenStreetMap-erven (landuse=farmyard) + transformatoren, en de landbouwgebruikspercelen
//        (ALV, AGPA_<vorig jaar>: hectare binnen 400 m, dominant bedrijfstype binnen 250 m, serres) — gratis;
//     3. PV op het dak: orthofoto Digitaal Vlaanderen (zoom 19, 3×3 tegels ± 145 m) beoordeeld door Claude (vision) → ja/nee/onzeker.
//   Geen Google in bulk (Google-gegevens mogen niet permanent bewaard worden); telefoon via Google gebeurt pas als een verkoper
//   de plek opent («Wie zit hier?» in de gemeentekaart). Telefoon/e-mail/web uit de KBO zelf staan er wel in.
//   Gemeenten die bekeken worden krijgen voorrang. Tussenstand wordt elke 3 min bewaard; na een herstart loopt de taak vanzelf verder.
//
// Endpoints (Bearer = Supabase-sessie):
//   GET  /api/leadgen/landbouw?bbox=minLng,minLat,maxLng,maxLat   (toegang Lead Generator) → { ok, stand, bedrijven }
//   POST /api/leadgen/landbouw/kbo  { csv, bron }                  (manager) → extract opladen/bijwerken, taak start
//   POST /api/leadgen/landbouw/taak { actie:'start'|'stop' }       (manager)
//   GET  /api/leadgen/landbouw/export[?bbox=]                       (manager) → CSV voor Excel (incl. MS/LS-schatting + dichtste Fluvius-cabine)
//   MS/LS: dichtste cabine uit data/cabines.json (Fluvius-capaciteitskaart) ≤ 60 m, of een OSM-transformator ≤ 40 m — SCHATTING.
// Opslag: bucket leadgen/landbouw/index.json + pc_<2 cijfers>.json (v2.2.0; vroeger vlaanderen.json). ENV: LEADGEN_LANDBOUW=0 (module uit), LEADGEN_LANDBOUW_AUTO=0 (niet vanzelf
//   hervatten), LEADGEN_LANDBOUW_PV_MAAND (max. luchtfoto-beoordelingen per maand, standaard 40000), LEADGEN_PV_MODEL (standaard claude-haiku-5-5).
const VERSIE = '2.2.0';
const APP_ID = 'gemeenteplan';
const PAD = 'leadgen/landbouw/vlaanderen.json';
const GEO_URL = 'https://geo.api.vlaanderen.be/geolocation/v4/Location';
const AGPA = 'https://geoservices.landbouwvlaanderen.be/AGPA/ogc/features/v1';
const OVERPASS = ['https://overpass-api.de/api/interpreter', 'https://overpass.kumi.systems/api/interpreter'];
const WMTS = (z, x, y) => `https://geo.api.vlaanderen.be/OMWRGBMRVL/wmts?SERVICE=WMTS&REQUEST=GetTile&VERSION=1.0.0&LAYER=omwrgbmrvl&STYLE=&TILEMATRIXSET=GoogleMapsVL&TILEMATRIX=${z}&TILEROW=${y}&TILECOL=${x}&FORMAT=image/png`;
const TX = 0.1, TY = 0.07;   // kaarttegel voor OSM + percelen
const DIENST = /^01(6[1-4]|70)/;   // loonwerk / diensten / jacht
const MS_M = 60;   // Fluvius-cabine binnen 60 m van het adres/erf → waarschijnlijk MS (schatting: klantcabines staan niet op de netkaart)
const fs = require('fs'), path = require('path');
let CAB = null;   // data/cabines.json (Fluvius-capaciteitskaart), rooster 0,01°
function cabines() {
  if (CAB) return CAB; CAB = {};
  try { for (const c of JSON.parse(fs.readFileSync(path.join(__dirname, 'data', 'cabines.json'), 'utf8'))) { if (!isFinite(c.lat) || !isFinite(c.lon)) continue;
    const k = Math.floor(c.lat * 100) + ':' + Math.floor(c.lon * 100); (CAB[k] = CAB[k] || []).push(c); } } catch (e) { console.warn('[leadgen-landbouw] cabines.json:', e.message); }
  return CAB;
}

module.exports = function mountLeadgenLandbouw(app, deps) {
  const { resolveUser, heeftAppToegang, isManager } = deps;
  const doFetch = deps.fetch || ((u, o) => fetch(u, o));
  const uit = () => process.env.LEADGEN_LANDBOUW === '0';
  const pvMax = () => { const v = parseInt(process.env.LEADGEN_LANDBOUW_PV_MAAND, 10); return isFinite(v) && v >= 0 ? v : 40000; };
  let DATA = null, geladen = null, vuil = false, laatsteSave = 0;
  const TAAK = { loopt: false, stop: false, fase: '', fout: null, sinds: null };
  const TF = {};     // mislukte pogingen per kaartvak
  const PRIO = [];   // recent bekeken bbox'en → die tegels eerst
  const PVTEL = { maand: '', n: 0 };
  const sleep = ms => new Promise(r => setTimeout(r, ms));
  const r6 = x => Math.round(x * 1e6) / 1e6;
  function afstand(aLat, aLon, bLat, bLon) { const R = 6371000, t = Math.PI / 180, dLa = (bLat - aLat) * t, dLo = (bLon - aLon) * t;
    const h = Math.sin(dLa / 2) ** 2 + Math.cos(aLat * t) * Math.cos(bLat * t) * Math.sin(dLo / 2) ** 2; return 2 * R * Math.asin(Math.sqrt(h)); }
  const metTimeout = (p, ms) => { let t; return Promise.race([p, new Promise((_, ko) => { t = setTimeout(() => ko(new Error('timeout')), ms); })]).finally(() => clearTimeout(t)); };
  async function haalJson(u, o, ms) { const r = await metTimeout(doFetch(u, o), ms || 20000); if (!r.ok) throw new Error('HTTP ' + r.status); return r.json(); }
  const tegelVan = (lat, lng) => Math.floor(lng / TX) + ':' + Math.floor(lat / TY);
  const norm = s => String(s || '').toLowerCase().normalize('NFD').replace(/[\u0300-\u036f]/g, '').replace(/[^a-z0-9]+/g, ' ').trim();

  // v2.2.0: OPSLAG IN DELEN — één bestand van ± 20 MB werd niet bewaard (opslaglimiet); nu een index + één bestand per postcodegroep
  //   (eerste 2 cijfers, ± 45 delen van ± 0,5 MB). Enkel gewijzigde delen worden opnieuw geschreven (md5). Een fout bij het bewaren
  //   komt in stand.fout en het opladen van een KBO-extract meldt het.
  const IDX = 'leadgen/landbouw/index.json', DEEL = d => 'leadgen/landbouw/pc_' + d + '.json';
  const md5 = t => require('crypto').createHash('md5').update(t).digest('hex');
  const deelVan = p => (String(p.pc || p.k || '').replace(/\D/g, '').slice(0, 2) || 'xx');
  const HASH = {}; let opslagFout = null;
  async function laad() {
    if (DATA) return DATA; if (geladen) return geladen;
    geladen = (async () => {
      try { const I = JSON.parse(await deps.download(IDX, true)), pl = {};
        for (const d of (I.delen || [])) { const t = await deps.download(DEEL(d), true); HASH[d] = md5(t); Object.assign(pl, JSON.parse(t)); }
        delete I.delen; DATA = Object.assign(I, { plekken: pl });
      } catch (e) { DATA = null; try { DATA = JSON.parse(await deps.download(PAD, true)); } catch (e2) { DATA = null; } }   // oude vorm (v2.0/2.1)
      if (DATA && !DATA.tegels) DATA.tegels = {}; geladen = null; return DATA; })();
    return geladen;
  }
  async function bewaar(dwing) {
    if (!DATA || (!vuil && !dwing)) return true; if (!dwing && Date.now() - laatsteSave < 180000) return true;
    vuil = false; laatsteSave = Date.now(); DATA.bewaard = Date.now();
    const per = {}; for (const p of Object.values(DATA.plekken)) { const d = deelVan(p); (per[d] = per[d] || {})[p.k] = p; }
    let fout = null;
    for (const d of Object.keys(per)) { const t = JSON.stringify(per[d]), h = md5(t); if (HASH[d] === h) continue;
      try { await deps.upload(Buffer.from(t, 'utf8').toString('base64'), 'application/json', DEEL(d)); HASH[d] = h; } catch (e) { fout = e; } }
    const { plekken, ...kop } = DATA; const ti = JSON.stringify(Object.assign({}, kop, { delen: Object.keys(per).sort(), aantal: Object.keys(plekken).length })), hi = md5(ti);
    if (HASH._idx !== hi) { try { await deps.upload(Buffer.from(ti, 'utf8').toString('base64'), 'application/json', IDX); HASH._idx = hi; } catch (e) { fout = e; } }
    if (fout) { vuil = true; opslagFout = 'opslag: ' + fout.message; console.warn('[leadgen-landbouw] bewaren:', fout.message); return false; }
    opslagFout = null; return true;
  }
  async function gebruiker(req, res, mgr) {
    if (uit()) { res.status(503).json({ ok: false, error: 'uitgeschakeld' }); return null; }
    const u = await resolveUser(req); if (!u) { res.status(401).json({ ok: false, error: 'niet_ingelogd' }); return null; }
    if (mgr) { if (!isManager(u)) { res.status(403).json({ ok: false, error: 'enkel_manager' }); return null; } return u; }
    if (!isManager(u) && heeftAppToegang && !(await heeftAppToegang(u, APP_ID))) { res.status(403).json({ ok: false, error: 'geen_toegang' }); return null; }
    return u;
  }

  // ── CSV-extract (; gescheiden, met aanhalingstekens) → plekken per adres
  function csvRijen(t) {
    const rijen = []; let r = [], v = '', q = false;
    for (let i = 0; i < t.length; i++) { const c = t[i];
      if (q) { if (c === '"') { if (t[i + 1] === '"') { v += '"'; i++; } else q = false; } else v += c; continue; }
      if (c === '"') q = true; else if (c === ';') { r.push(v); v = ''; } else if (c === '\n') { r.push(v.replace(/\r$/, '')); rijen.push(r); r = []; v = ''; } else v += c; }
    if (v || r.length) { r.push(v); rijen.push(r); }
    return rijen;
  }
  function plekkenUitCsv(t) {
    const R = csvRijen(t); const kop = R.shift() || []; const ix = n => kop.indexOf(n);
    const nodig = ['vestiging', 'onderneming', 'nace', 'straat', 'nr', 'postcode', 'gemeente']; if (nodig.some(n => ix(n) < 0)) throw new Error('kolommen ontbreken: ' + nodig.filter(n => ix(n) < 0).join(', '));
    const P = {};
    for (const x of R) { if (x.length < kop.length - 2) continue; const g = n => (x[ix(n)] || '').trim();
      const pc = g('postcode'), st = g('straat'), nr = g('nr'); if (!pc || !st) continue;
      const k = pc + '|' + norm(st) + '|' + norm(nr);
      const p = P[k] || (P[k] = { k, adres: `${st} ${nr}${g('bus') ? ' bus ' + g('bus') : ''}, ${pc} ${g('gemeente')}`.replace(/\s+,/, ','), straat: st, nr, pc, gem: g('gemeente'), b: [] });
      p.b.push({ v: g('vestiging'), e: g('onderneming'), s: g('soort') === 'eenmanszaak' ? 'E' : 'V', n: g('naam_vestiging') || g('naam_onderneming'), no: g('naam_onderneming'),
        nace: g('nace'), o: g('nace_omschrijving'), tel: g('tel') || null, mail: g('email') || null, web: g('web') || null, start: g('start') || null }); }
    for (const p of Object.values(P)) p.dienst = p.b.every(b => DIENST.test(b.nace));
    return P;
  }

  // ── 1. geocode
  async function geocode(p) {
    try { const j = await haalJson(`${GEO_URL}?q=${encodeURIComponent(p.straat + ' ' + p.nr + ', ' + p.pc)}&c=1`, {}, 12000);
      const L = (j.LocationResult || [])[0];
      if (L && String(L.Zipcode || '') === p.pc && L.Location) { p.lat = r6(L.Location.Lat_WGS84); p.lng = r6(L.Location.Lon_WGS84); p.geo = norm(L.Housenumber) === norm(p.nr) ? 'adres' : 'straat'; p.gemeente = L.Municipality || p.gem; }
      else p.geo = 'nee';
    } catch (e) { p.geo_fout = (p.geo_fout || 0) + 1; if (p.geo_fout >= 3) p.geo = 'nee'; }
  }
  // ── 2. tegel: OSM + percelen
  async function overpass(bb) {
    const b = `${bb[1]},${bb[0]},${bb[3]},${bb[2]}`;
    const q = `[out:json][timeout:60];(way["landuse"="farmyard"](${b});relation["landuse"="farmyard"](${b});node["power"~"^(transformer|substation)$"](${b});way["power"~"^(transformer|substation)$"](${b}););out center tags;`;
    for (const u of OVERPASS) { try { const j = await haalJson(u, { method: 'POST', headers: { 'Content-Type': 'application/x-www-form-urlencoded', 'User-Agent': 'Energie-Compas/1.0 (leadgen)' }, body: 'data=' + encodeURIComponent(q) }, 75000);
      const erven = [], cab = []; for (const e of (j.elements || [])) { const c = e.center || (e.lat != null ? { lat: e.lat, lon: e.lon } : null); if (!c) continue; ((e.tags || {}).landuse === 'farmyard' ? erven : cab).push({ lat: c.lat, lng: c.lon }); }
      return { erven, cab }; } catch (e) { console.warn('[leadgen-landbouw] overpass', u, e.message); await sleep(3000); } }
    return null;
  }
  let AGPA_COL = null;
  async function percelen(bb) {
    if (!AGPA_COL) { const j = await haalJson(AGPA + '/collections?f=json', {}, 15000); const jaren = (j.collections || []).map(c => c.id).filter(id => /^AGPA_\d{4}$/.test(id)).sort();
      AGPA_COL = jaren.filter(id => +id.slice(5) < new Date().getFullYear()).pop() || jaren.pop(); }
    const uit = []; let url = `${AGPA}/collections/${AGPA_COL}/items?f=json&limit=1000&bbox=${bb.join(',')}`, n = 0;
    while (url && n++ < 30) { const j = await haalJson(url, {}, 40000);
      for (const f of (j.features || [])) { const p = f.properties || {}, g = f.geometry; const ring = g && (g.type === 'Polygon' ? g.coordinates[0] : g.type === 'MultiPolygon' ? g.coordinates[0][0] : null); if (!ring) continue;
        let sx = 0, sy = 0; for (const c of ring) { sx += c[0]; sy += c[1]; }
        uit.push({ lng: sx / ring.length, lat: sy / ring.length, ha: +p.area_ha || 0, topo: p.holding_farmtopology_title || null, glas: /serre|glas/i.test((p.maincropgroup_title || '') + ' ' + (p.maincrop_title || '') + ' ' + (p.holding_farmtopology_title || '')) }); }
      const nx = (j.links || []).find(l => l.rel === 'next'); url = nx ? nx.href : null; }
    return uit;
  }
  async function doeTegel(tk, plekken) {
    const [ix, iy] = tk.split(':').map(Number), m = 0.006;
    const bb = [r6(ix * TX - m), r6(iy * TY - m), r6((ix + 1) * TX + m), r6((iy + 1) * TY + m)];
    const O = await overpass(bb); if (!O) throw new Error('OpenStreetMap onbereikbaar');
    const P = await percelen(bb);
    for (const p of plekken) {
      p.erf = O.erven.some(e => afstand(p.lat, p.lng, e.lat, e.lng) <= 150);
      p.osm_cabine = O.cab.some(c => afstand(p.lat, p.lng, c.lat, c.lng) <= 40);
      let ha = 0, glas = false; const topo = {};
      for (const q of P) { if (Math.abs(q.lat - p.lat) > 0.004 || Math.abs(q.lng - p.lng) > 0.006) continue; const d = afstand(p.lat, p.lng, q.lat, q.lng); if (d > 400) continue;
        ha += q.ha; if (q.glas) glas = true; if (d <= 250 && q.topo) topo[q.topo] = (topo[q.topo] || 0) + q.ha; }
      p.ha = Math.round(ha * 10) / 10; p.type = Object.keys(topo).sort((a, b) => topo[b] - topo[a])[0] || null; p.glas = glas;
    }
  }
  // ── 3. PV op de luchtfoto
  function tegelZ(lat, lng, z) { const n = 2 ** z, la = lat * Math.PI / 180; return { x: (lng + 180) / 360 * n, y: (1 - Math.log(Math.tan(la) + 1 / Math.cos(la)) / Math.PI) / 2 * n }; }
  // v2.0.0: Haiku 5.5 (± 10× goedkoper dan 4.5); weigert de API het model, dan terugval op Haiku 4.5. ENV LEADGEN_PV_MODEL overschrijft.
  const PV_MODEL = 'claude-haiku-5-5', PV_TERUG = 'claude-haiku-4-5-20251001';
  const pvModel = eerste => process.env.LEADGEN_PV_MODEL || (PVTEL.terug && !eerste ? PV_TERUG : PV_MODEL);
  async function pvFoto(p) {
    const k = process.env.ANTHROPIC_API_KEY; if (!k) return { pv: 'onbekend', opm: 'geen AI-sleutel' };
    const nu = new Date().toISOString().slice(0, 7); if (PVTEL.maand !== nu) { PVTEL.maand = nu; PVTEL.n = 0; }
    if (PVTEL.n >= pvMax()) return null;   // maandlimiet: later opnieuw
    const z = 19, t = tegelZ(p.lat, p.lng, z), x0 = Math.round(t.x) - 2, y0 = Math.round(t.y) - 2, beelden = [];   // v2.1.0: 4 × 4 tegels (± 190 m) — het adrespunt ligt vaak aan de straat, de stallen erachter
    for (let dy = 0; dy < 4; dy++) for (let dx = 0; dx < 4; dx++) {
      try { const r = await metTimeout(doFetch(WMTS(z, x0 + dx, y0 + dy)), 15000); if (!r.ok) throw new Error('HTTP ' + r.status);
        beelden.push({ type: 'image', source: { type: 'base64', media_type: (r.headers.get('content-type') || 'image/png').split(';')[0], data: Buffer.from(await r.arrayBuffer()).toString('base64') } }); }
      catch (e) { return { pv: 'onbekend', opm: 'luchtfoto niet geladen' }; } }
    const vraag = 'Dit zijn 16 luchtfototegels (4 rijen van 4, van links naar rechts en van boven naar onder; samen een scherpe luchtfoto van ± 190 × 190 m, ± 0,2 m per pixel) rond het adres van een landbouwbedrijf in Vlaanderen. ' +
      'Het adrespunt ligt in het midden, vaak aan de straat; de stallen, loodsen of serres van het bedrijf kunnen er ook achter of naast liggen. ' +
      'Liggen er zonnepanelen (PV) op de daken van die bedrijfsgebouwen of woning, of op de grond ernaast? Zonnepanelen zijn donkerblauwe/zwarte rechthoekige vlakken met een regelmatig raster van panelen, vaak in rijen over een dakhelft. ' +
      'Antwoord «ja» zodra je op minstens één dak van het bedrijf een duidelijk paneelraster ziet (ook als een ander dak er geen heeft); «nee» als de daken goed zichtbaar zijn en er geen panelen op liggen; «onzeker» enkel als je het echt niet kan zien (wolken, schaduw, gebouwen buiten beeld). ' +
      'Antwoord ENKEL met JSON: {"pv":"ja"|"nee"|"onzeker","m2":<geschatte oppervlakte panelen in m², 0 als geen>,"stallen":<true als er grote stallen/loodsen/serres staan>,"opm":"<max 12 woorden>"}';
    try { PVTEL.n++;
      const r = await metTimeout(doFetch('https://api.anthropic.com/v1/messages', { method: 'POST', headers: { 'x-api-key': k, 'anthropic-version': '2023-06-01', 'content-type': 'application/json' },
        body: JSON.stringify({ model: pvModel(), max_tokens: 1024, messages: [{ role: 'user', content: beelden.concat([{ type: 'text', text: vraag }]) }] }) }), 60000);
      if (r.status === 429 || r.status >= 500) return null;   // later opnieuw
      if (!r.ok) { const fb = await r.text().catch(() => '');
        if ((r.status === 400 || r.status === 404) && /model/i.test(fb) && !PVTEL.terug) { PVTEL.terug = true; console.warn('[leadgen-landbouw] model', pvModel(true), 'geweigerd → terugval', PV_TERUG); return null; }
        return { pv: 'onbekend', opm: 'AI: HTTP ' + r.status }; }
      const j = await r.json(), tx = ((j.content || []).find(c => c.type === 'text') || {}).text || '', m = tx.match(/\{[\s\S]*\}/); const o = m ? JSON.parse(m[0]) : {};
      const pv = ['ja', 'nee', 'onzeker'].includes(o.pv) ? o.pv : 'onzeker', m2 = Math.max(0, Math.round(+o.m2 || 0));
      return { pv, m2: pv === 'ja' ? m2 : 0, kwp: pv === 'ja' && m2 > 0 ? Math.round(m2 * 0.2) : null, stallen: o.stallen === true, opm: String(o.opm || '').slice(0, 120), model: j.model || pvModel(), v: 2, ts: Date.now() };
    } catch (e) { return null; }
  }
  // v2.1.0: PV opnieuw bekijken als het eerste oordeel «onzeker» was (9 tegels, voorzichtige vraag) — één keer, met 16 tegels en een duidelijkere vraag
  const pvTeDoen = p => !p.dienst && (!p.pv || (p.pv.pv === 'onzeker' && (p.pv.v || 1) < 2));
  async function parallel(items, n, fn) { let i = 0; await Promise.all(Array.from({ length: n }, async () => { while (i < items.length && !TAAK.stop) { const x = items[i++]; try { await fn(x); } catch (e) {} } })); }

  // ── de achtergrondtaak
  function volgendeTegel(open) {
    const nu = Date.now();
    for (let i = PRIO.length - 1; i >= 0; i--) { const b = PRIO[i]; if (nu - b.ts > 3600e3) continue;
      const hit = open.find(tk => { const [ix, iy] = tk.split(':').map(Number); return (ix + 1) * TX >= b.bb[0] && ix * TX <= b.bb[2] && (iy + 1) * TY >= b.bb[1] && iy * TY <= b.bb[3]; });
      if (hit) return hit; }
    return open[0];
  }
  async function taak() {
    if (TAAK.loopt) return; TAAK.loopt = true; TAAK.stop = false; TAAK.fout = null; TAAK.sinds = Date.now();
    try {
      await laad(); if (!DATA) { TAAK.fase = 'geen gegevens'; return; }
      const alle = () => Object.values(DATA.plekken);
      // 1. geocode
      // v2.1.0: meerdere rondes — adressen met een tijdelijke fout (time-out, drukte) komen terug tot 3 pogingen (daarna «nee»)
      for (let ronde = 0; ronde < 4 && !TAAK.stop; ronde++) {
        let te = alle().filter(p => !p.geo); if (!te.length) break; if (ronde) await sleep(30000);
        while (te.length && !TAAK.stop) { const blok = te.splice(0, 60); TAAK.fase = 'adressen op de kaart (' + (alle().filter(p => p.geo).length) + '/' + alle().length + (ronde ? ', ronde ' + (ronde + 1) : '') + ')';
          await parallel(blok, ronde ? 2 : 4, geocode); vuil = true; await bewaar(); } }
      // 2+3. per tegel: OSM + percelen, dan PV
      while (!TAAK.stop) {
        const perT = {}; for (const p of alle()) if (p.lat && (!DATA.tegels[p.t = tegelVan(p.lat, p.lng)] || pvTeDoen(p))) (perT[p.t] = perT[p.t] || []).push(p);
        const open = Object.keys(perT).sort(); if (!open.length) break;
        const tk = volgendeTegel(open), plek = perT[tk];
        TAAK.fase = 'percelen, erven en PV (' + Object.keys(DATA.tegels).length + ' kaartvakken klaar, ' + open.length + ' te gaan)';
        if (!DATA.tegels[tk] || plek.some(p => p.ha == null)) { try { await doeTegel(tk, plek.filter(p => p.ha == null || !DATA.tegels[tk])); DATA.tegels[tk] = Date.now(); vuil = true; TF[tk] = 0; }
          catch (e) { TAAK.fout = tk + ': ' + e.message; TF[tk] = (TF[tk] || 0) + 1;
            if (TF[tk] >= 3) { DATA.tegels[tk] = -1; plek.forEach(p => { if (p.ha == null) { p.ha = 0; p.perc_fout = true; } }); vuil = true; } else { await sleep(30000); continue; } } }
        let uitgesteld = 0;
        await parallel(plek.filter(pvTeDoen), 3, async p => { const r = await pvFoto(p); if (r) { p.pv = r; vuil = true; } else uitgesteld++; });
        if (uitgesteld) { await bewaar(true); TAAK.fase = 'gepauzeerd (AI-limiet of drukte)'; if (PVTEL.n >= pvMax()) break; await sleep(60000); }
        await bewaar(); await sleep(1000);
      }
      if (!TAAK.stop) TAAK.fase = 'klaar';
    } catch (e) { TAAK.fout = e.message; console.error('[leadgen-landbouw] taak:', e.message); }
    finally { await bewaar(true); TAAK.loopt = false; if (TAAK.opnieuw) setTimeout(() => { TAAK.opnieuw = false; taak(); }, 1000); }
  }
  function stand() {
    if (!DATA) return { status: 'geen' };
    const P = Object.values(DATA.plekken), g = P.filter(p => p.lat);
    return { status: TAAK.loopt || TAAK.opnieuw ? 'bezig' : 'klaar', fase: TAAK.fase || null, fout: opslagFout || TAAK.fout, bron: DATA.bron, kbo_datum: DATA.kbo_datum || null, geimporteerd: DATA.ts,
      plekken: P.length, op_kaart: g.length, geen_adres: P.filter(p => p.geo === 'nee').length, percelen_klaar: g.filter(p => p.ha != null).length, pv_klaar: P.filter(p => p.pv).length, pv_te_doen: g.filter(pvTeDoen).length, pv_onzeker: P.filter(p => p.pv && p.pv.pv === 'onzeker').length };
  }
  function dichtsteCabine(p) {
    const C = cabines(), la = Math.floor(p.lat * 100), lo = Math.floor(p.lng * 100); let best = null;
    for (let i = -1; i <= 1; i++) for (let j = -1; j <= 1; j++) for (const c of (C[(la + i) + ':' + (lo + j)] || [])) { const d = afstand(p.lat, p.lng, c.lat, c.lon); if (!best || d < best.m) best = { n: c.naam, m: Math.round(d), kva: c.rest_kva_afname != null ? c.rest_kva_afname : null }; }
    return best && best.m <= 1500 ? best : null;
  }
  function msVan(p) { const c = dichtsteCabine(p); const ms = !!((c && c.m <= MS_M) || p.osm_cabine); return { ms, cabine: c, reden: c && c.m <= MS_M ? 'cabine' : (p.osm_cabine ? 'osm' : 'geen') }; }
  const uitvoer = p => ({ ...msVan(p), k: p.k, adres: p.adres, gemeente: p.gemeente || p.gem, lat: p.lat, lng: p.lng, geo: p.geo, b: p.b, dienst: p.dienst, erf: p.erf, osm_cabine: p.osm_cabine, ha: p.ha, type: p.type, glas: p.glas, pv_foto: p.pv || null });

  app.get('/api/leadgen/landbouw', async (req, res) => {
    try { const u = await gebruiker(req, res); if (!u) return; res.set('Cache-Control', 'no-store');
      await laad(); if (!DATA) return res.json({ ok: true, stand: { status: 'geen' }, bedrijven: [], manager: !!isManager(u) });
      const bb = String(req.query.bbox || '').split(',').map(Number);
      if (bb.length !== 4 || !bb.every(isFinite) || bb[2] - bb[0] > 1 || bb[3] - bb[1] > 0.7) return res.status(400).json({ ok: false, error: 'bbox ontbreekt of te groot' });
      PRIO.push({ bb, ts: Date.now() }); if (PRIO.length > 20) PRIO.shift();
      const L = Object.values(DATA.plekken).filter(p => p.lat && p.lng >= bb[0] && p.lng <= bb[2] && p.lat >= bb[1] && p.lat <= bb[3]).map(uitvoer);
      res.json({ ok: true, stand: stand(), bedrijven: L, manager: !!isManager(u) });
    } catch (e) { res.status(500).json({ ok: false, error: e.message }); }
  });
  app.post('/api/leadgen/landbouw/kbo', async (req, res) => {
    try { const u = await gebruiker(req, res, true); if (!u) return;
      const b = req.body || {}, t = String(b.csv || ''); if (t.length < 100) return res.status(400).json({ ok: false, error: 'leeg bestand' });
      const N = plekkenUitCsv(t), n = Object.keys(N).length; if (n < 50) return res.status(400).json({ ok: false, error: 'te weinig adressen (' + n + ')' });
      await laad(); const oud = (DATA && DATA.plekken) || {}; let nieuw = 0, behouden = 0;
      for (const k of Object.keys(N)) { const o = oud[k]; if (o) { behouden++; for (const f of ['lat', 'lng', 'geo', 'gemeente', 'erf', 'osm_cabine', 'ha', 'type', 'glas', 'pv']) if (o[f] !== undefined) N[k][f] = o[f]; } else nieuw++; }
      const weg = Object.keys(oud).filter(k => !N[k]).length;
      const m = String(b.bron || '').match(/(\d{4}-\d{2}-\d{2})/);
      DATA = { versie: VERSIE, bron: String(b.bron || 'kbo').slice(0, 120), kbo_datum: m ? m[1] : null, ts: Date.now(), door: u.email || null, tegels: (DATA && DATA.tegels) || {}, plekken: N };
      vuil = true; const bewaard = await bewaar(true);
      if (TAAK.loopt) { TAAK.stop = true; TAAK.opnieuw = true; } else setImmediate(taak);
      console.log('[leadgen-landbouw] KBO-extract', DATA.bron, n, 'adressen; nieuw', nieuw, 'weg', weg);
      res.json({ ok: true, adressen: n, nieuw, behouden, weg, bewaard, opslag_fout: bewaard ? null : opslagFout });
    } catch (e) { res.status(500).json({ ok: false, error: e.message }); }
  });
  app.post('/api/leadgen/landbouw/taak', async (req, res) => {
    try { const u = await gebruiker(req, res, true); if (!u) return;
      const a = (req.body || {}).actie; if (a === 'stop') { TAAK.stop = true; TAAK.opnieuw = false; } else if (a === 'start') setImmediate(taak);
      res.json({ ok: true, stand: stand() });
    } catch (e) { res.status(500).json({ ok: false, error: e.message }); }
  });
  // export (manager): CSV voor Excel — heel Vlaanderen of een bbox
  app.get('/api/leadgen/landbouw/export', async (req, res) => {
    try { const u = await gebruiker(req, res, true); if (!u) return; await laad(); if (!DATA) return res.status(404).json({ ok: false, error: 'nog geen gegevens' });
      const bb = String(req.query.bbox || '').split(',').map(Number), metBb = bb.length === 4 && bb.every(isFinite);
      const q = v => { const s = v == null ? '' : String(v); return /[;"\n]/.test(s) ? '"' + s.replace(/"/g, '""') + '"' : s; };
      const kop = ['adres', 'gemeente', 'lat', 'lng', 'namen', 'soort', 'ondernemingen', 'nace', 'activiteit', 'tel', 'email', 'web', 'loonwerk_dienst', 'erf_osm', 'ha_binnen_400m', 'type_bedrijf', 'serres',
        'net_schatting', 'reden', 'dichtste_cabine', 'cabine_m', 'cabine_rest_kva', 'pv_luchtfoto', 'pv_m2', 'pv_kwp', 'stallen', 'pv_opmerking', 'kbo_datum'];
      const lijn = [kop.join(';')];
      for (const p of Object.values(DATA.plekken)) { if (metBb && !(p.lat && p.lng >= bb[0] && p.lng <= bb[2] && p.lat >= bb[1] && p.lat <= bb[3])) continue;
        const M = p.lat ? msVan(p) : { ms: null, cabine: null, reden: '' }, f = p.pv || {}, eerste = k => (p.b.find(b => b[k]) || {})[k] || '';
        lijn.push([p.adres, p.gemeente || p.gem, p.lat || '', p.lng || '', [...new Set(p.b.map(b => b.n).filter(Boolean))].join(' | '), [...new Set(p.b.map(b => b.s === 'E' ? 'eenmanszaak' : 'vennootschap'))].join('/'),
          [...new Set(p.b.map(b => b.e))].join(' '), p.b[0].nace, p.b[0].o, eerste('tel'), eerste('mail'), eerste('web'), p.dienst ? 'ja' : 'nee', p.erf == null ? '' : (p.erf ? 'ja' : 'nee'),
          p.ha == null ? '' : String(p.ha).replace('.', ','), p.type || '', p.glas ? 'ja' : '', M.ms == null ? '' : (M.ms ? 'MS' : 'LS'), M.reden, M.cabine ? M.cabine.n : '', M.cabine ? M.cabine.m : '', M.cabine && M.cabine.kva != null ? M.cabine.kva : '',
          f.pv || '', f.m2 || '', f.kwp || '', f.stallen ? 'ja' : '', f.opm || '', DATA.kbo_datum || ''].map(q).join(';')); }
      res.set('Content-Type', 'text/csv; charset=utf-8'); res.set('Content-Disposition', `attachment; filename="landbouw_vlaanderen_${DATA.kbo_datum || 'kbo'}${metBb ? '_selectie' : ''}.csv"`);
      res.send('\ufeff' + lijn.join('\r\n'));
    } catch (e) { res.status(500).json({ ok: false, error: e.message }); }
  });
  // na een herstart vanzelf verder
  if (!uit() && process.env.LEADGEN_LANDBOUW_AUTO !== '0') setTimeout(async () => { try { await laad(); const s = stand(); if (DATA && (s.op_kaart + s.geen_adres < s.plekken || s.pv_te_doen > 0 || s.percelen_klaar < s.op_kaart)) taak(); } catch (e) {} }, 90000).unref();
  console.log('[leadgen-landbouw] v' + VERSIE + ' geladen');
};
