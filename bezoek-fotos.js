// ============================================================================
// bezoek-fotos.js — FOTO'S IN HET ENERGIE-BEZOEK (v1.0.0, 2026-12-12, Johan)
// ----------------------------------------------------------------------------
// Tab «📷 Foto's» in de bezoek-app: per label (meterkast, cabine, kenplaat transfo …) foto's nemen; ze komen bij het dossier
// in de cloud (Supabase Storage, privaat) en in rec.fotos. Het kenplaatje van de transfo wordt meteen gelezen (Claude vision):
// vermogen, spanningen, schakelgroep en vooral de kortsluitspanning uk (%) = impedantie → rec.transfo_kenplaat (voor de EME-bestelling).
//
//   POST /api/bezoek/foto        { project_id, label, data (base64 jpeg), lat?, lng?, net? }  → { foto, kenplaat? }
//   GET  /api/bezoek/fotos?project_id=…                                                       → { fotos: [… url (10 min)], kenplaat }
//   POST /api/bezoek/foto/weg    { project_id, id }                                           → uit de lijst (het bestand blijft in de opslag)
//   POST /api/bezoek/foto/lees   { project_id, id }                                           → kenplaat opnieuw lezen
// ============================================================================
'use strict';
const VERSIE = '1.0.0';
const LABELS = { gevel: 1, meterkast: 1, hoofdbord: 1, hoofdschakelaar: 1, voetpadkast: 1, cabine_buiten: 1, cabine_binnen: 1, transfo: 1, transfo_kenplaat: 1,
  meetcel: 1, ls_bord: 1, dak: 1, parking: 1, trace: 1, pv_bestaand: 1, batterij_plaats: 1, overig: 1 };
const MAX_FOTOS = 400, MAX_BYTES = 6 * 1024 * 1024;

module.exports = function (app, deps) {
  const lim = new Map();
  const teVeel = (uid, n, ms) => { const nu = Date.now(), h = (lim.get(uid) || []).filter(x => nu - x < ms); if (h.length >= n) return true; h.push(nu); lim.set(uid, h); return false; };
  const fout = (res, e, wat) => { if (!e.status) console.warn('[bezoek-fotos] ' + wat + ':', e.message); res.status(e.status || 500).json({ ok: false, error: e.message }); };
  const metUrl = async (f) => { let url = null; try { url = await deps.signedUrl(f.pad, 600); } catch (e) {} return Object.assign({}, f, { url }); };

  // ---- kenplaatje van de transfo lezen (Claude vision)
  async function leesKenplaat(base64) {
    const key = deps.apiKey && deps.apiKey(); if (!key) return { leesbaar: false, opmerking: 'lezen niet beschikbaar (geen API-sleutel)' };
    let model = process.env.KENPLAAT_MODEL || process.env.FACTUUR_MODEL || 'claude-sonnet-5-5';
    const vraag = 'Dit is een foto van het kenplaatje (typeplaat) van een transformator in een middenspanningscabine. Lees de gegevens en geef ENKEL een JSON-object terug met deze sleutels ' +
      '(null als iets niet leesbaar of niet aanwezig is, niets verzinnen): merk, type, serienummer, bouwjaar (getal), vermogen_kva (getal), primaire_spanning_v (getal of tekst, bv. "10500" of "10500/15000"), ' +
      'secundaire_spanning_v (getal, meestal 400 of 410), schakelgroep (bv. "Dyn11"), kortsluitspanning_pct (getal, de uk of Ucc of Zk in %, ook "impedantie" genoemd), koeling (bv. "ONAN"), ' +
      'frequentie_hz (getal), norm (tekst), leesbaar (true/false: is de plaat scherp en volledig), ontbreekt (lijst van velden die je niet kon lezen), opmerking (korte tekst in het Nederlands, bv. reflectie, onscherp, plaat half in beeld).';
    const vraagAan = async (m) => {
      const ctl = new AbortController(), t = setTimeout(() => ctl.abort(), 90000);
      try {
        const r = await fetch('https://api.anthropic.com/v1/messages', { method: 'POST', signal: ctl.signal,
          headers: { 'x-api-key': key, 'anthropic-version': '2023-06-01', 'content-type': 'application/json' },
          body: JSON.stringify({ model: m, max_tokens: 1500, messages: [{ role: 'user', content: [{ type: 'image', source: { type: 'base64', media_type: 'image/jpeg', data: base64 } }, { type: 'text', text: vraag }] }] }) });
        if (!r.ok) throw new Error('Anthropic HTTP ' + r.status + ': ' + (await r.text().catch(() => '')).slice(0, 200));
        const j = await r.json(); return (j.content || []).filter(b => b && b.type === 'text').map(b => b.text || '').join('');
      } finally { clearTimeout(t); } };
    let tekst;
    try { tekst = await vraagAan(model); }
    catch (e) { if (/HTTP 404/.test(e.message) && deps.kiesModel){ const m2 = await deps.kiesModel(key, model); if (!m2) throw e; model = m2; tekst = await vraagAan(model); } else throw e; }
    const m = String(tekst || '').match(/\{[\s\S]*\}/); if (!m) return { leesbaar: false, opmerking: 'geen gegevens gevonden op de foto' };
    let o; try { o = JSON.parse(m[0]); } catch (e) { return { leesbaar: false, opmerking: 'antwoord niet leesbaar' }; }
    const getal = (x) => { if (x == null || x === '') return null; const v = parseFloat(String(x).replace(',', '.').replace(/[^\d.]/g, '')); return isFinite(v) ? v : null; };
    const uit = { merk: o.merk || null, type: o.type || null, serienummer: o.serienummer || null, bouwjaar: getal(o.bouwjaar), vermogen_kva: getal(o.vermogen_kva),
      primaire_spanning_v: o.primaire_spanning_v != null ? String(o.primaire_spanning_v) : null, secundaire_spanning_v: getal(o.secundaire_spanning_v), schakelgroep: o.schakelgroep || null,
      kortsluitspanning_pct: getal(o.kortsluitspanning_pct), koeling: o.koeling || null, frequentie_hz: getal(o.frequentie_hz), norm: o.norm || null,
      leesbaar: o.leesbaar !== false, ontbreekt: Array.isArray(o.ontbreekt) ? o.ontbreekt.slice(0, 12) : [], opmerking: o.opmerking ? String(o.opmerking).slice(0, 300) : null, model };
    if (uit.kortsluitspanning_pct != null && !(uit.kortsluitspanning_pct >= 1 && uit.kortsluitspanning_pct <= 20)) { uit.opmerking = ((uit.opmerking || '') + ' · uk ' + uit.kortsluitspanning_pct + ' % lijkt onwaarschijnlijk — controleer').trim(); uit.kortsluitspanning_pct = null; }
    // kortsluitstroom aan de LS-kant (benadering, oneindig net): Ik3 ≈ S / (√3 · U · uk)
    if (uit.vermogen_kva && uit.kortsluitspanning_pct){ const u = uit.secundaire_spanning_v || 400; uit.ik3_ka = Math.round(uit.vermogen_kva * 1000 / (Math.sqrt(3) * u * uit.kortsluitspanning_pct / 100) / 100) / 10; }
    return uit;
  }

  app.post('/api/bezoek/foto', async (req, res) => {
    try {
      const u = await deps.resolveUser(req); if (!u) return res.status(401).json({ ok: false, error: 'niet ingelogd' });
      if (teVeel(String(u.id || u.email || ''), 120, 600000)) return res.status(429).json({ ok: false, error: 'Even geduld — te veel foto’s op korte tijd.' });
      const b = req.body || {}, label = LABELS[b.label] ? b.label : 'overig', data = String(b.data || '').replace(/^data:image\/\w+;base64,/, '');
      if (!data || data.length < 1000) throw Object.assign(new Error('Geen foto ontvangen.'), { status: 400 });
      if (data.length * 0.75 > MAX_BYTES) throw Object.assign(new Error('Foto te groot.'), { status: 413 });
      const { token, rec } = await deps.bzRec(u, b.project_id);
      const ts = Date.now(), id = ts.toString(36) + Math.random().toString(36).slice(2, 6), pad = `bezoek_fotos/${token}/${ts}_${label}.jpg`;
      await deps.upload(data, 'image/jpeg', pad);
      const n = (x, lo, hi) => { const v = +x; return isFinite(v) && v >= lo && v <= hi ? Math.round(v * 1e6) / 1e6 : null; };
      const f = { id, pad, label, ts, door: String(u.email || '').toLowerCase() || null, lat: n(b.lat, 49, 52), lng: n(b.lng, 2, 7), bytes: Math.round(data.length * 0.75), net: b.net === 'MS' ? 'MS' : (b.net === 'LS' ? 'LS' : null) };
      rec.fotos = (Array.isArray(rec.fotos) ? rec.fotos : []).concat([f]).slice(-MAX_FOTOS);
      let kp = null;
      if (label === 'transfo_kenplaat') {
        try { kp = await leesKenplaat(data); } catch (e) { console.warn('[bezoek-fotos] kenplaat lezen:', e.message); kp = { leesbaar: false, opmerking: 'lezen mislukt: ' + e.message.slice(0, 120) }; }
        kp.foto_id = id; kp.ts = Date.now();
        // de beste lezing blijft staan: een nieuwe, leesbare lezing vervangt; een onleesbare vervangt geen leesbare
        if (!rec.transfo_kenplaat || kp.leesbaar || !rec.transfo_kenplaat.leesbaar) rec.transfo_kenplaat = kp;
      }
      deps.leadOpslaan(token, rec);
      console.log(`[bezoek-fotos] ${b.project_id} ${label} ${Math.round(f.bytes / 1024)} kB` + (kp ? ` · kenplaat uk ${kp.kortsluitspanning_pct} % · ${kp.vermogen_kva} kVA` : ''));
      res.json({ ok: true, versie: VERSIE, foto: await metUrl(f), kenplaat: kp ? rec.transfo_kenplaat : undefined });
    } catch (e) { fout(res, e, 'foto'); }
  });

  app.get('/api/bezoek/fotos', async (req, res) => {
    try {
      const u = await deps.resolveUser(req); if (!u) return res.status(401).json({ ok: false, error: 'niet ingelogd' });
      const { rec } = await deps.bzRec(u, req.query.project_id);
      const L = Array.isArray(rec.fotos) ? rec.fotos.filter(f => !f.weg) : [];
      res.set('Cache-Control', 'no-store');
      res.json({ ok: true, versie: VERSIE, fotos: await Promise.all(L.map(metUrl)), kenplaat: rec.transfo_kenplaat || null });
    } catch (e) { fout(res, e, 'fotos'); }
  });

  app.post('/api/bezoek/foto/weg', async (req, res) => {
    try {
      const u = await deps.resolveUser(req); if (!u) return res.status(401).json({ ok: false, error: 'niet ingelogd' });
      const b = req.body || {}, { token, rec } = await deps.bzRec(u, b.project_id);
      const f = (rec.fotos || []).find(x => x.id === b.id); if (!f) throw Object.assign(new Error('Foto niet gevonden.'), { status: 404 });
      f.weg = Date.now(); if (rec.transfo_kenplaat && rec.transfo_kenplaat.foto_id === f.id) rec.transfo_kenplaat = null;
      deps.leadOpslaan(token, rec); res.json({ ok: true });
    } catch (e) { fout(res, e, 'foto/weg'); }
  });

  app.post('/api/bezoek/foto/lees', async (req, res) => {
    try {
      const u = await deps.resolveUser(req); if (!u) return res.status(401).json({ ok: false, error: 'niet ingelogd' });
      if (teVeel('lees' + String(u.id || ''), 10, 600000)) return res.status(429).json({ ok: false, error: 'Even geduld.' });
      const b = req.body || {}, { token, rec } = await deps.bzRec(u, b.project_id);
      const f = (rec.fotos || []).find(x => x.id === b.id && !x.weg); if (!f) throw Object.assign(new Error('Foto niet gevonden.'), { status: 404 });
      const bin = await deps.downloadBin(f.pad); const kp = await leesKenplaat(bin.toString('base64')); kp.foto_id = f.id; kp.ts = Date.now();
      rec.transfo_kenplaat = kp; deps.leadOpslaan(token, rec); res.json({ ok: true, kenplaat: kp });
    } catch (e) { fout(res, e, 'foto/lees'); }
  });
  console.log('[bezoek-fotos] v' + VERSIE + ' gemount');
};
