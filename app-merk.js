'use strict';
// ============================================================================
// app-merk.js — EIGEN NAAM EN LOGO VOOR DE ZONNESCAN-APP (v1.0.0, 30-11-2026, Johan)
// Elke gebruiker (adviseur, energie- of autoverkoper) geeft de app zijn eigen naam, logo en kleur. Hij krijgt een eigen
// installatielink www.energie-compas.eu/app/<code>; fluctus-web serveert daar de app met een manifest + icoon op zijn naam,
// zodat «Zet op beginscherm» zijn eigen app oplevert. Alles achter de schermen blijft het Energie-Compas-platform: de leads
// en dossiers komen bij ons binnen, met de gebruiker als aanbrenger.
//
// GET  /api/app/merk            (Bearer) → { merk | null }            eigen instelling
// POST /api/app/merk            (Bearer) { naam, kort?, kleur, logo_b64 (PNG 512×512) } → { merk, link }
// GET  /api/app/merk/:code      (publiek) → { naam, kort, kleur, logo:true|false }   (voor de webserver/manifest)
// GET  /api/app/logo/:code.png  (publiek) → PNG
// Opslag (privé-bucket): app-merk/<code>.json (met logo base64) · app-merk/index.json { user_id: code }
// ============================================================================
const VERSIE = '1.1.0';   // 1.1.0 (12-12): terugval op de partner-app (contract-merk met icoon + app_code, deps.partnerApp)

module.exports = function mountAppMerk(app, deps) {
  const { resolveUser, download, upload } = deps;
  const C = new Map();   // code → { t, v }
  let IDX = null;
  const veiligeCode = c => /^[a-z0-9]{5,12}$/.test(String(c || ''));
  async function idx() { if (IDX) return IDX; try { IDX = JSON.parse(await download('app-merk/index.json', true)) || {}; } catch (e) { IDX = {}; } return IDX; }
  async function lees(code) {
    if (!veiligeCode(code)) return null;
    const h = C.get(code); if (h && Date.now() - h.t < 300000) return h.v;
    let v = null; try { v = JSON.parse(await download(`app-merk/${code}.json`, true)); } catch (e) { v = null; }
    if (!v && typeof deps.partnerApp === 'function') { try { v = await deps.partnerApp(code); } catch (e) { v = null; } }
    C.set(code, { t: Date.now(), v }); return v;
  }
  const publiek = m => m ? { code: m.code, naam: m.naam, kort: m.kort, kleur: m.kleur, logo: !!m.logo_b64, ts: m.ts, partner: !!m.partner } : null;
  const link = code => `https://www.energie-compas.eu/app/${code}`;

  app.get('/api/app/merk', async (req, res) => {
    try {
      const u = await resolveUser(req); if (!u) return res.status(401).json({ ok: false, error: 'niet_ingelogd' });
      const code = (await idx())[u.id]; const m = code ? await lees(code) : null;
      res.json({ ok: true, versie: VERSIE, merk: publiek(m), link: m ? link(m.code) : null });
    } catch (e) { res.status(500).json({ ok: false, error: e.message }); }
  });

  app.post('/api/app/merk', async (req, res) => {
    try {
      const u = await resolveUser(req); if (!u) return res.status(401).json({ ok: false, error: 'niet_ingelogd' });
      const b = req.body || {};
      const naam = String(b.naam || '').replace(/[<>"]/g, '').trim().slice(0, 40);
      if (naam.length < 2) return res.status(400).json({ ok: false, error: 'naam', melding: 'Geef de app een naam (minstens 2 tekens).' });
      const kort = (String(b.kort || '').replace(/[<>"]/g, '').trim() || naam).slice(0, 14);
      const kleur = /^#[0-9a-fA-F]{6}$/.test(String(b.kleur || '')) ? String(b.kleur) : '#1F3864';
      const I = await idx(); let code = I[u.id];
      const oud = code ? await lees(code) : null;
      if (!code) { do { code = require('crypto').randomBytes(5).toString('base64').replace(/[^a-z0-9]/gi, '').toLowerCase().slice(0, 6); } while (!veiligeCode(code) || Object.values(I).includes(code)); }
      let logo = oud ? oud.logo_b64 : null;
      if (b.logo_b64 === null) logo = null;
      else if (b.logo_b64) {
        const s = String(b.logo_b64).replace(/^data:image\/png;base64,/, '');
        const buf = Buffer.from(s, 'base64');
        if (buf.length < 100 || buf.length > 600000 || buf.slice(1, 4).toString() !== 'PNG') return res.status(400).json({ ok: false, error: 'logo', melding: 'Het logo moet een PNG van max. 600 KB zijn.' });
        logo = buf.toString('base64');
      }
      const m = { code, user_id: u.id, email: String(u.email || '').toLowerCase() || null, naam, kort, kleur, logo_b64: logo, ts: new Date().toISOString() };
      await upload(Buffer.from(JSON.stringify(m)).toString('base64'), 'application/json', `app-merk/${code}.json`);
      if (I[u.id] !== code) { I[u.id] = code; await upload(Buffer.from(JSON.stringify(I)).toString('base64'), 'application/json', 'app-merk/index.json'); }
      C.set(code, { t: Date.now(), v: m });
      res.json({ ok: true, versie: VERSIE, merk: publiek(m), link: link(code) });
    } catch (e) { console.warn('[app-merk]', e.message); res.status(500).json({ ok: false, error: e.message }); }
  });

  app.get('/api/app/merk/:code', async (req, res) => {
    try {
      const m = await lees(String(req.params.code || '').toLowerCase());
      if (!m) return res.status(404).json({ ok: false, error: 'onbekend' });
      res.set('cache-control', 'public, max-age=300'); res.set('access-control-allow-origin', '*');
      res.json({ ok: true, merk: publiek(m) });
    } catch (e) { res.status(500).json({ ok: false, error: e.message }); }
  });

  app.get('/api/app/logo/:bestand', async (req, res) => {
    try {
      const code = String(req.params.bestand || '').toLowerCase().replace(/\.png$/, '');
      const m = await lees(code);
      if (!m || !m.logo_b64) return res.status(404).end();
      res.set('content-type', 'image/png'); res.set('cache-control', 'public, max-age=3600'); res.set('access-control-allow-origin', '*');
      res.send(Buffer.from(m.logo_b64, 'base64'));
    } catch (e) { res.status(500).end(); }
  });

  console.log(`[app-merk] v${VERSIE} gemount — GET/POST /api/app/merk`);
};
