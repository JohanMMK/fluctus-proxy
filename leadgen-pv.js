'use strict';
// ─── LEAD GENERATOR — BESTAANDE PV (GSC) per adres (module leadgen-pv.js) ─────────────────────────────────────────────
// v1.0.0 (Johan 08-12-2026): laag «☀️ Bestaande PV (GSC)» op de gemeentekaart. Bron: VREG-lijst groenestroomcertificaten
//   (technologie zonne-energie) verrijkt met KBO (GSC_PV_verrijkt.xlsx → pv_gsc_kaart.json). Eén punt per adres van de
//   eigenaar (maatschappelijke zetel uit de KBO, NIET noodzakelijk de plek van de installatie: van de installatie is enkel
//   de postcode gekend). Per adres: bedrijven, per bedrijf de installaties [kWp, datum indienstname of jaar, postcode
//   installatie] + telefoon/mail/contact/website als die gekend zijn.
//
// Privacy: de data bevat telefoon en mail → staat NIET in git (fluctus-web is publiek) maar in de bucket
//   (leadgen/pv_gsc.json + leadgen/pv_geo.json) en wordt enkel geleverd aan ingelogde gebruikers met toegang tot de
//   Lead Generator (app «gemeenteplan»), per gemeente (bbox), nooit de hele lijst in één keer.
//
// Endpoints (Bearer = Supabase-sessie):
//   GET  /api/leadgen/pv?bbox=minLng,minLat,maxLng,maxLat  → { ok, adressen:[{id,lat,lng,a,pc,g,b:[…],kwp,n}], geocode:{klaar,totaal} }
//   POST /api/leadgen/pv/import   (manager) body { adressen:[…], bron?, gemaakt? } → vervangt de dataset, start het geocoderen
//   GET  /api/leadgen/pv/status   (manager) → aantallen + voortgang geocoderen
//
// Geocoderen: Geolocation-API van Digitaal Vlaanderen (geo.api.vlaanderen.be/geolocation/v4/Location, gratis, zonder sleutel),
//   in de achtergrond, LEADGEN_PV_GEO_PER_S per seconde (standaard 4), resultaat bewaard per adres-sleutel (straat|postcode)
//   zodat een nieuwe import enkel nieuwe adressen opzoekt. Niet gevonden = 0 (niet op de kaart, wel geteld in de status).
//   LEADGEN_PV=0 zet de module uit.

const VERSIE = '1.2.1';
// v1.2.1: derde terugval = enkel de straat + postcode (punt op de straat, veld «benaderend»); eerder niet gevonden adressen
//   (null) worden één keer opnieuw geprobeerd (marker pv_geo «_v» < 2).
// v1.2.0 (Johan 08-12-2026): geocoderen met terugval op het kale huisnummer (zonder «/B», «bus 3», «.1», «A») — 1/3 werd
//   anders niet gevonden; eerder als «niet gevonden» (0) bewaarde adressen worden één keer opnieuw geprobeerd.
// v1.1.0 (Johan 08-12-2026): geen installaties < 10 kWp (LEADGEN_PV_MIN_KWP) en geen adressen met meer dan 5 installaties
//   (LEADGEN_PV_MAX_SYS; telt alle installaties op het adres) → investeerders/beheerders van daken van derden vallen weg.
const APP_ID = 'gemeenteplan';
const DATA_PAD = 'leadgen/pv_gsc.json';
const GEO_PAD = 'leadgen/pv_geo.json';
const MAX_BBOX_GRAAD = 0.6;          // ± 45 km: ruim genoeg voor de grootste gemeente, te klein om de hele lijst te trekken
const GEO_URL = 'https://geo.api.vlaanderen.be/geolocation/v4/Location';

module.exports = function mountLeadgenPv(app, deps) {
  const { resolveUser, heeftAppToegang, isManager } = deps;
  const doFetch = deps.fetch || ((u, o) => fetch(u, o));
  const uit = () => process.env.LEADGEN_PV === '0';
  const perSec = () => Math.max(1, Math.min(20, parseInt(process.env.LEADGEN_PV_GEO_PER_S || '4', 10) || 4));

  const S = { data: null, geo: {}, geladen: false, laden: null, schrijf: Promise.resolve(), job: null, fouten: 0, laatsteFout: null };

  const sleutel = (a) => String(a.a || '').toLowerCase().replace(/\s+/g, ' ').trim() + '|' + String(a.pc || '').trim();

  async function laden() {
    if (S.geladen || !deps.download) return;
    if (!S.laden) S.laden = (async () => {
      try { const j = JSON.parse(await deps.download(DATA_PAD)); if (j && Array.isArray(j.adressen)) S.data = j; } catch (e) {}
      try { const g = JSON.parse(await deps.download(GEO_PAD)); if (g && typeof g === 'object') S.geo = g; } catch (e) {}
      S.geladen = true;
      if (S.data) startGeocode();
    })();
    await S.laden;
  }
  function bewaar(pad, obj) {
    if (!deps.upload) return Promise.resolve();
    S.schrijf = S.schrijf.then(() => deps.upload(Buffer.from(JSON.stringify(obj), 'utf8').toString('base64'), 'application/json', pad))
      .catch(e => console.warn('[leadgen-pv] bewaren ' + pad + ':', e.message));
    return S.schrijf;
  }

  // ── geocoderen ──
  async function zoek(q) {
    const r = await doFetch(`${GEO_URL}?q=${encodeURIComponent(q)}&c=1`, { headers: { Accept: 'application/json' } });
    if (!r.ok) throw new Error('HTTP ' + r.status);
    const j = await r.json();
    const loc = j && Array.isArray(j.LocationResult) && j.LocationResult[0] && j.LocationResult[0].Location;
    const lat = loc && +loc.Lat_WGS84, lng = loc && +loc.Lon_WGS84;
    if (!isFinite(lat) || !isFinite(lng) || !lat || !lng) return null;
    return [Math.round(lat * 1e6) / 1e6, Math.round(lng * 1e6) / 1e6];
  }
  // v1.2.0: «53/B», «3 bus 3», «14.1», «12A», «7 box 2» vindt de API niet → terugval op het kale huisnummer.
  function kaal(straat) {
    return String(straat || '')
      .replace(/\s+(bus|box|bte|boite|boîte)\s*[\w.-]+\s*$/i, '')
      .replace(/^(.*?\d+)\s*[\/.\-]\s*[\w]+\s*$/, '$1')
      .replace(/^(.*?\d+)\s*[a-z]{1,2}\s*$/i, '$1')
      .replace(/\s+/g, ' ').trim();
  }
  async function geocodeEen(a) {
    const pcg = `${a.pc} ${a.g || ''}`.trim();
    let g = await zoek(`${a.a}, ${pcg}`);
    if (g) return g;
    const k = kaal(a.a);
    if (k && k !== a.a) { g = await zoek(`${k}, ${pcg}`); if (g) return g; }
    // v1.2.1: laatste terugval = de straat zelf (zonder huisnummer) → punt op de straat, gemarkeerd als benaderend ([lat, lng, 1])
    const straat = String(k || a.a).replace(/\s+\d.*$/, '').trim();
    if (straat && straat !== a.a) { g = await zoek(`${straat}, ${pcg}`); if (g) return [g[0], g[1], 1]; }
    return null;   // definitief niet gevonden (0 = oud «niet gevonden» van v1.0/1.1 → wordt één keer opnieuw geprobeerd)
  }
  function startGeocode() {
    if (S.job || !S.data || uit()) return;
    S.job = (async () => {
      const herprobeer = (S.geo._v || 0) < 2;   // v1.2.1: null van 1.2.0 nog eens met de straat-terugval
      S.geo._v = 2;
      const todo = S.data.adressen.filter(a => { const v = S.geo[sleutel(a)]; return v === undefined || v === 0 || (herprobeer && v === null); });
      if (!todo.length) return;
      console.log(`[leadgen-pv] geocoderen: ${todo.length} adressen`);
      const wacht = 1000 / perSec();
      let sindsBewaren = 0;
      for (const a of todo) {
        const t0 = Date.now();
        try { S.geo[sleutel(a)] = await geocodeEen(a); }
        catch (e) { S.fouten++; S.laatsteFout = e.message; if (S.fouten % 50 === 0) await new Promise(r => setTimeout(r, 30000)); continue; }
        if (++sindsBewaren >= 250) { sindsBewaren = 0; await bewaar(GEO_PAD, S.geo); }
        const rest = wacht - (Date.now() - t0); if (rest > 0) await new Promise(r => setTimeout(r, rest));
      }
      await bewaar(GEO_PAD, S.geo);
      console.log('[leadgen-pv] geocoderen klaar');
    })().catch(e => console.warn('[leadgen-pv] geocode-job:', e.message)).finally(() => { S.job = null; });
  }
  function voortgang() {
    const tot = S.data ? S.data.adressen.length : 0;
    let klaar = 0, gevonden = 0;
    if (S.data) for (const a of S.data.adressen) { const g = S.geo[sleutel(a)]; if (g !== undefined) { klaar++; if (g) gevonden++; } }
    return { totaal: tot, klaar, gevonden, niet_gevonden: klaar - gevonden, bezig: !!S.job, fouten: S.fouten, laatste_fout: S.laatsteFout };
  }

  // ── toegang ──
  async function vraagGebruiker(req, res) {
    if (uit()) { res.status(503).json({ ok: false, error: 'uit', melding: 'De PV-laag staat uit.' }); return null; }
    const u = await resolveUser(req);
    if (!u) { res.status(401).json({ ok: false, error: 'niet_ingelogd' }); return null; }
    if (!(await heeftAppToegang(u, APP_ID))) { res.status(403).json({ ok: false, error: 'geen_toegang' }); return null; }
    return u;
  }

  app.get('/api/leadgen/pv', async (req, res) => {
    try {
      const u = await vraagGebruiker(req, res); if (!u) return;
      await laden();
      if (!S.data) return res.json({ ok: true, adressen: [], leeg: true, geocode: voortgang() });
      const bb = String(req.query.bbox || '').split(',').map(Number);
      if (bb.length !== 4 || bb.some(x => !isFinite(x)) || bb[2] <= bb[0] || bb[3] <= bb[1])
        return res.status(400).json({ ok: false, error: 'bbox', melding: 'bbox=minLng,minLat,maxLng,maxLat' });
      if (bb[2] - bb[0] > MAX_BBOX_GRAAD || bb[3] - bb[1] > MAX_BBOX_GRAAD)
        return res.status(400).json({ ok: false, error: 'bbox_te_groot', melding: 'Vraag de PV-data per gemeente op.' });
      // v1.1.0: geen installaties < MIN_KWP; adressen met meer dan MAX_SYS installaties (alle, ook < MIN_KWP) weg = investeerders/beheerders, geen eigen dak
      const MIN_KWP = Math.max(0, +(process.env.LEADGEN_PV_MIN_KWP || 10));
      const MAX_SYS = Math.max(1, parseInt(process.env.LEADGEN_PV_MAX_SYS || '5', 10) || 5);
      const uitv = []; let wegVeel = 0;
      for (const a of S.data.adressen) {
        const g = S.geo[sleutel(a)]; if (!g) continue;
        if (g[1] < bb[0] || g[1] > bb[2] || g[0] < bb[1] || g[0] > bb[3]) continue;
        let nAlle = 0;
        for (const b of a.b || []) nAlle += (b.i || []).length;
        if (nAlle > MAX_SYS) { wegVeel++; continue; }
        let kwp = 0, n = 0;
        const bs = (a.b || []).map(b => Object.assign({}, b, { i: (b.i || []).filter(i => (+i[0] || 0) >= MIN_KWP) })).filter(b => b.i.length);
        if (!bs.length) continue;
        for (const b of bs) for (const i of b.i) { n++; kwp += (+i[0] || 0); }
        uitv.push(Object.assign({}, a, { b: bs, lat: g[0], lng: g[1], kwp: Math.round(kwp * 10) / 10, n }, g[2] ? { benaderend: 1 } : {}));
      }
      if (deps.log) { try { deps.log(u, 'leadgen_pv_laag', { bbox: bb, adressen: uitv.length }); } catch (e) {} }
      res.json({ ok: true, adressen: uitv, filter: { min_kwp: MIN_KWP, max_systemen: MAX_SYS, weg_te_veel_systemen: wegVeel }, bron: S.data.bron || null, gemaakt: S.data.gemaakt || null, geocode: voortgang() });
    } catch (e) { console.warn('[leadgen-pv] get:', e.message); res.status(502).json({ ok: false, error: 'fout', melding: 'Kon de PV-data niet laden.' }); }
  });

  app.post('/api/leadgen/pv/import', async (req, res) => {
    try {
      const u = await vraagGebruiker(req, res); if (!u) return;
      if (!isManager(u)) return res.status(403).json({ ok: false, error: 'enkel_manager' });
      const b = req.body || {};
      if (!Array.isArray(b.adressen) || !b.adressen.length) return res.status(400).json({ ok: false, error: 'adressen', melding: 'Verwacht { adressen:[…] } (pv_gsc_kaart.json).' });
      const txt = (v, n) => (v == null ? undefined : String(v).trim().slice(0, n) || undefined);
      const adressen = b.adressen.slice(0, 50000).map((a, k) => ({
        id: +a.id || k + 1, a: txt(a.a, 160) || '', pc: txt(a.pc, 8) || '', g: txt(a.g, 80) || '',
        b: (Array.isArray(a.b) ? a.b : []).slice(0, 500).map(x => {
          const o = { n: txt(x.n, 160) || '—', kbo: txt(x.kbo, 16) };
          for (const [f, m] of [['tel', 40], ['mail', 120], ['contact', 120], ['web', 200]]) { const v = txt(x[f], m); if (v) o[f] = v; }
          o.i = (Array.isArray(x.i) ? x.i : []).slice(0, 2000).map(i => [isFinite(+i[0]) ? +i[0] : null, txt(i[1], 10) || null, txt(i[2], 8) || null]);
          return o;
        })
      })).filter(a => a.a && a.pc);
      await laden();
      S.data = { bron: txt(b.bron, 200) || 'VREG GSC-lijst + KBO', gemaakt: txt(b.gemaakt, 10) || new Date().toISOString().slice(0, 10), import_door: u.id, import_op: new Date().toISOString(), adressen };
      await bewaar(DATA_PAD, S.data);
      startGeocode();
      res.json({ ok: true, adressen: adressen.length, geocode: voortgang() });
    } catch (e) { console.warn('[leadgen-pv] import:', e.message); res.status(500).json({ ok: false, error: 'fout', melding: e.message }); }
  });

  app.get('/api/leadgen/pv/status', async (req, res) => {
    try {
      const u = await vraagGebruiker(req, res); if (!u) return;
      if (!isManager(u)) return res.status(403).json({ ok: false, error: 'enkel_manager' });
      await laden();
      res.json({ ok: true, versie: VERSIE, data: S.data ? { adressen: S.data.adressen.length, bron: S.data.bron, gemaakt: S.data.gemaakt, import_op: S.data.import_op } : null, geocode: voortgang() });
    } catch (e) { res.status(500).json({ ok: false, error: e.message }); }
  });

  if (!deps.geenTimers) setTimeout(() => { laden().catch(() => {}); }, 20 * 1000);   // na opstart: geocoderen hervatten
  app.locals.leadgenPv = { versie: VERSIE, voortgang };
};
module.exports.VERSIE = VERSIE;
