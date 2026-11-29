'use strict';
// ─── BETAALKAART + MAANDAFREKENING via Mollie (module betaal-mollie.js) ────────────────────────────────────────────
// v1.0.0 (Johan 29-11): de adviseur registreert zelf een betaalkaart (creditcard of Bancontact → SEPA-mandaat) op de
//   beveiligde Mollie-pagina — wij zien nooit kaartgegevens. Elke maand rekenen we zijn verbruik af (zonnestudies boven het
//   gratis tegoed, € 1 excl. btw per studie) met een terugkerende betaling op dat mandaat.
//
// Stroom:
//   1. POST /api/betaal/registreer {bedrijf, btw, adres, email, akkoord} → Mollie-klant (cst_…) + EERSTE betaling van
//      € 0,01 (MOLLIE_EERSTE_BEDRAG) met sequenceType 'first' → de adviseur betaalt op Mollie → mandaat (mdt_…).
//   2. POST /api/mollie/webhook (Mollie, form id=tr_…) → we halen de betaling ZELF op bij Mollie (geen vertrouwen in de
//      body) → mandaat + kaartlabel (bv. «Visa ****1234») bewaard.
//   3. Maandafrekening (manager): GET /api/betaal/overzicht?maand=JJJJ-MM (voorbeeld) · POST /api/betaal/afrekenen
//      {maand, uitvoeren:true} → per adviseur met mandaat: openstaande betalende studies (alles t/m die maand, minus wat al
//      afgerekend is) × prijs; onder ZONNESTUDIE_MIN_AFREKENING (€ 5 excl.) schuift het door naar de volgende maand.
//      Btw: Belgisch of geen btw-nummer → 21 %; btw-nummer van een ander EU-land → 0 % (btw verlegd).
//      Mail naar de adviseur (template «zonnestudie_afrekening», eerst ter review) + overzicht naar de beheerder.
//      BETAAL_AUTO=1 → automatisch vanaf de 2e van de maand voor de vorige maand (standaard UIT: eerst manueel nakijken).
//   4. POST /api/betaal/verwijder → mandaat intrekken bij Mollie (geen nieuwe betalende studies meer).
// Opslag (Supabase Storage, privé bucket): betaal/klanten.json · betaal/afrekening/<JJJJ-MM>.json
// ENV: MOLLIE_API_KEY (test_… of live_…, zet Johan in Railway) · MOLLIE_METHODES (creditcard,bancontact) ·
//   MOLLIE_EERSTE_BEDRAG (0.01) · ZONNESTUDIE_PRIJS (1.00 excl. btw) · ZONNESTUDIE_MIN_AFREKENING (5) · BETAAL_AUTO
// Handelaar: Fluctus.net CVSO (Mollie-account van Johan), merknaam Energie-Compas.

const VERSIE = '1.0.0';
const API = 'https://api.mollie.com/v2';
const KLANTEN = 'betaal/klanten.json';
const PUBLIEK = process.env.BETAAL_TERUG_URL || 'https://www.energie-compas.eu/apps/zonnestudie.html';
const WEBHOOK = (process.env.PUBLIC_API_BASE || 'https://lucid-amazement-production.up.railway.app') + '/api/mollie/webhook';

module.exports = function mountBetaal(app, deps) {
  const { resolveUser, isManager, download, upload } = deps;
  const doFetch = deps.fetch || ((u, o) => fetch(u, o));
  const key = () => process.env.MOLLIE_API_KEY || '';
  const prijs = () => { const v = parseFloat(process.env.ZONNESTUDIE_PRIJS); return v > 0 ? v : 1; };
  const minAfr = () => { const v = parseFloat(process.env.ZONNESTUDIE_MIN_AFREKENING); return v >= 0 ? v : 5; };
  const eerste = () => { const v = parseFloat(process.env.MOLLIE_EERSTE_BEDRAG); return (v > 0 ? v : 0.01).toFixed(2); };
  const methodes = () => String(process.env.MOLLIE_METHODES || 'creditcard,bancontact').split(',').map(x => x.trim()).filter(Boolean);
  const eur = x => (Math.round(x * 100) / 100).toFixed(2);
  const eurNl = x => eur(x).replace('.', ',');
  const esc = s => String(s == null ? '' : s).replace(/[&<>"]/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]));
  const log = (...a) => console.log('[betaal]', ...a);

  async function mollie(pad, opt) {
    const k = key(); if (!k) throw new Error('MOLLIE_API_KEY ontbreekt');
    const r = await doFetch(API + pad, { method: (opt && opt.method) || 'GET', headers: { Authorization: 'Bearer ' + k, 'content-type': 'application/json' },
      body: opt && opt.body ? JSON.stringify(opt.body) : undefined });
    if (r.status === 204) return {};
    const j = await r.json().catch(() => ({}));
    if (!r.ok) { const e = new Error(`mollie ${pad} HTTP ${r.status}: ${j.detail || j.title || ''}`); e.status = r.status; e.mollie = j; throw e; }
    return j;
  }

  // ── opslag
  let K = null, kTs = 0, schrijf = Promise.resolve();
  async function klanten(vers) {
    if (K && !vers && Date.now() - kTs < 30000) return K;
    try { K = JSON.parse(await download(KLANTEN, true)); } catch (e) { K = K || { klanten: {} }; }
    if (!K.klanten) K.klanten = {}; kTs = Date.now(); return K;
  }
  function bewaar() {
    schrijf = schrijf.then(() => upload(Buffer.from(JSON.stringify(Object.assign({}, K, { bijgewerkt: new Date().toISOString() })), 'utf8').toString('base64'), 'application/json', KLANTEN))
      .catch(e => log('bewaren faalde:', e.message));
    return schrijf;
  }
  async function afrLaden(maand) { try { return JSON.parse(await download(`betaal/afrekening/${maand}.json`, true)); } catch (e) { return { maand, regels: {} }; } }
  async function afrBewaar(A) { await upload(Buffer.from(JSON.stringify(A), 'utf8').toString('base64'), 'application/json', `betaal/afrekening/${A.maand}.json`); }

  function kaartVan(k) {
    const m = k && k.mandaat;
    return m && (m.status === 'valid' || m.status === 'pending') ? { actief: true, label: m.label || m.methode || 'betaalkaart', methode: m.methode, sinds: m.sinds } : { actief: false };
  }
  function btwRegel(btw) {
    const b = String(btw || '').toUpperCase().replace(/[^A-Z0-9]/g, '');
    if (/^[A-Z]{2}/.test(b) && b.slice(0, 2) !== 'BE') return { pct: 0, tekst: 'btw verlegd (art. 196 Btw-richtlijn)' };
    return { pct: 21, tekst: 'btw 21 %' };
  }
  async function gebruiker(req) {
    const u = await resolveUser(req);
    return u ? { u, mgr: isManager(u) } : null;
  }

  // ── voor andere modules (zonnestudie): heeft deze adviseur een actieve kaart?
  app.locals = app.locals || {};
  app.locals.betaal = {
    actief: async (uid) => { try { const D = await klanten(); return kaartVan(D.klanten[uid]).actief; } catch (e) { return false; } },
    kaart: async (uid) => { try { const D = await klanten(); return kaartVan(D.klanten[uid]); } catch (e) { return { actief: false }; } },
    aan: () => !!key(), prijs,
  };

  app.get('/api/betaal/status', async (req, res) => {
    const g = await gebruiker(req); if (!g) return res.status(401).json({ ok: false, error: 'niet_ingelogd' });
    const D = await klanten(); const k = D.klanten[g.u.id] || null;
    res.json({ ok: true, versie: VERSIE, mollie: !!key(), test: key().startsWith('test_'), prijs: prijs(), min_afrekening: minAfr(),
      kaart: kaartVan(k), facturatie: k && k.facturatie || null, bezig: !!(k && k.eerste && k.eerste.status === 'open'),
      laatste_betaling: k && k.laatste_betaling || null });
  });

  app.post('/api/betaal/registreer', async (req, res) => {
    try {
      const g = await gebruiker(req); if (!g) return res.status(401).json({ ok: false, error: 'niet_ingelogd' });
      if (!key()) return res.status(503).json({ ok: false, error: 'niet_actief', melding: 'Betalen met kaart is binnenkort beschikbaar.' });
      const b = req.body || {};
      if (!b.akkoord) return res.status(400).json({ ok: false, error: 'akkoord', melding: 'Vink het akkoord aan.' });
      const fac = { bedrijf: String(b.bedrijf || '').trim().slice(0, 120), btw: String(b.btw || '').trim().slice(0, 30), adres: String(b.adres || '').trim().slice(0, 240),
                    email: String(b.email || g.u.email || '').trim().slice(0, 160) };
      if (!fac.bedrijf || !fac.adres || !/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(fac.email)) return res.status(400).json({ ok: false, error: 'gegevens', melding: 'Vul bedrijf, adres en een geldig factuur-e-mailadres in.' });
      const D = await klanten(true); const k = D.klanten[g.u.id] = Object.assign(D.klanten[g.u.id] || {}, { email: g.u.email || null, facturatie: fac, akkoord_ts: new Date().toISOString(), akkoord_prijs: prijs() });
      if (!k.customer) { const c = await mollie('/customers', { method: 'POST', body: { name: fac.bedrijf, email: fac.email, locale: 'nl_BE', metadata: { user_id: g.u.id } } }); k.customer = c.id; }
      const body = { amount: { currency: 'EUR', value: eerste() }, customerId: k.customer, sequenceType: 'first',
        description: 'Energie-Compas — registratie betaalkaart zonnestudie', redirectUrl: PUBLIEK + '?betaal=terug', webhookUrl: WEBHOOK, locale: 'nl_BE',
        metadata: { user_id: g.u.id, soort: 'registratie' } };
      let p;
      try { p = await mollie('/payments', { method: 'POST', body: Object.assign({ method: methodes() }, body) }); }
      catch (e) { if (e.status === 422) { log('methodes geweigerd, opnieuw met creditcard:', e.message); p = await mollie('/payments', { method: 'POST', body: Object.assign({ method: 'creditcard' }, body) }); } else throw e; }
      k.eerste = { id: p.id, status: p.status, ts: new Date().toISOString() };
      await bewaar();
      res.json({ ok: true, checkout: p._links && p._links.checkout && p._links.checkout.href });
    } catch (e) { log('registreer:', e.message); res.status(502).json({ ok: false, error: 'mollie_fout', melding: 'Mollie gaf een fout. Probeer later opnieuw.' }); }
  });

  app.post('/api/betaal/verwijder', async (req, res) => {
    try {
      const g = await gebruiker(req); if (!g) return res.status(401).json({ ok: false, error: 'niet_ingelogd' });
      const D = await klanten(true); const k = D.klanten[g.u.id];
      if (k && k.customer && k.mandaat && k.mandaat.id) { try { await mollie(`/customers/${k.customer}/mandates/${k.mandaat.id}`, { method: 'DELETE' }); } catch (e) { log('mandaat intrekken:', e.message); } k.mandaat.status = 'ingetrokken'; k.mandaat.ingetrokken = new Date().toISOString(); await bewaar(); }
      res.json({ ok: true, melding: 'Betaalkaart verwijderd. Openstaand verbruik wordt nog afgerekend volgens de afspraak.' });
    } catch (e) { res.status(502).json({ ok: false, error: 'fout', melding: e.message }); }
  });

  // Mollie-webhook: body = id=tr_… (form). We vertrouwen enkel wat Mollie zelf teruggeeft.
  app.post('/api/mollie/webhook', require('express').urlencoded({ extended: false }), async (req, res) => {
    const id = String((req.body && req.body.id) || '');
    res.status(200).end();   // Mollie verwacht snel 200
    if (!/^tr_[A-Za-z0-9]+$/.test(id) || !key()) return;
    try {
      const p = await mollie('/payments/' + id);
      const uid = p.metadata && p.metadata.user_id; if (!uid) return;
      const D = await klanten(true); const k = D.klanten[uid] = D.klanten[uid] || {};
      if (p.sequenceType === 'first') {
        k.eerste = Object.assign(k.eerste || {}, { id: p.id, status: p.status });
        if (p.status === 'paid' && p.mandateId && p.customerId) {
          const m = await mollie(`/customers/${p.customerId}/mandates/${p.mandateId}`);
          const d = m.details || {};
          const label = m.method === 'creditcard' ? `${d.cardLabel || 'Kaart'} ****${String(d.cardNumber || '').slice(-4)}`
                      : m.method === 'directdebit' ? `Domiciliëring ${String(d.consumerAccount || '').replace(/^(.{4}).*(.{4})$/, '$1 •••• $2')}` : m.method;
          k.mandaat = { id: m.id, status: m.status, methode: m.method, label, sinds: new Date().toISOString() };
          log(`mandaat ${m.status} voor ${uid}: ${label}`);
        }
      } else if (p.sequenceType === 'recurring') {
        k.laatste_betaling = { id: p.id, status: p.status, bedrag: p.amount && p.amount.value, maand: p.metadata && p.metadata.maand, ts: new Date().toISOString() };
        const maand = p.metadata && p.metadata.maand;
        if (maand) { const A = await afrLaden(maand); if (A.regels[uid]) { A.regels[uid].status = p.status; await afrBewaar(A); } }
        if (['failed', 'expired', 'canceled'].includes(p.status) && typeof deps.mailBeheer === 'function')
          await deps.mailBeheer(`Zonnestudie: betaling mislukt (${k.email || uid})`, `Betaling ${p.id} van € ${p.amount && p.amount.value} (${maand}) staat op ${p.status}.`, `<p>Betaling <b>${esc(p.id)}</b> van € ${esc(p.amount && p.amount.value)} (${esc(maand)}) voor <b>${esc(k.email || uid)}</b> staat op <b>${esc(p.status)}</b>.</p>`).catch(() => {});
      }
      await bewaar();
    } catch (e) { log('webhook:', e.message); }
  });

  // ── maandafrekening
  function maandGrens(maand) { // eerste dag van de volgende maand, Brussel
    const [j, m] = maand.split('-').map(Number); const n = m === 12 ? `${j + 1}-01` : `${j}-${String(m + 1).padStart(2, '0')}`;
    return new Date(n + '-01T00:00:00+01:00').toISOString();
  }
  async function voorstel(maand) {
    const zs = app.locals.zonnestudie;
    if (!zs || !zs.betalendTot) throw new Error('zonnestudie-module niet geladen');
    const tot = await zs.betalendTot(maandGrens(maand));   // {uid: aantal betalende studies ooit t/m die maand}
    const D = await klanten(true), A = await afrLaden(maand);
    const regels = [];
    const ids = new Set([...Object.keys(tot), ...Object.keys(D.klanten)]);
    for (const uid of ids) {
      const k = D.klanten[uid] || {}, n = tot[uid] || 0, open = Math.max(0, n - (k.afgerekend_aantal || 0));
      if (!open && !A.regels[uid]) continue;
      const btw = btwRegel(k.facturatie && k.facturatie.btw), excl = open * prijs(), btwB = excl * btw.pct / 100;
      regels.push({ uid, email: k.email || null, bedrijf: k.facturatie && k.facturatie.bedrijf || null, open, excl: +eur(excl), btw_pct: btw.pct, btw: +eur(btwB), incl: +eur(excl + btwB),
        kaart: kaartVan(k), al: A.regels[uid] || null,
        actie: A.regels[uid] ? 'al_afgerekend' : !kaartVan(k).actief ? 'geen_kaart' : excl < minAfr() ? 'doorschuiven' : 'afrekenen' });
    }
    return { maand, prijs: prijs(), min: minAfr(), regels };
  }
  app.get('/api/betaal/overzicht', async (req, res) => {
    const g = await gebruiker(req); if (!g || !g.mgr) return res.status(403).json({ ok: false, error: 'alleen voor managers' });
    try { res.json(Object.assign({ ok: true, versie: VERSIE, mollie: !!key(), test: key().startsWith('test_') }, await voorstel(String(req.query.maand || vorigeMaand())))); }
    catch (e) { res.status(500).json({ ok: false, error: e.message }); }
  });
  function vorigeMaand() { const s = new Date().toLocaleString('sv-SE', { timeZone: 'Europe/Brussels' }); let [j, m] = s.slice(0, 7).split('-').map(Number); m--; if (!m) { m = 12; j--; } return `${j}-${String(m).padStart(2, '0')}`; }
  let bezig = false;
  async function afrekenen(maand, door) {
    if (bezig) throw new Error('afrekening al bezig'); bezig = true;
    try {
      const V = await voorstel(maand), A = await afrLaden(maand), D = await klanten(true), uit = [];
      let nr = Object.keys(A.regels).length;
      for (const r of V.regels) {
        if (r.actie !== 'afrekenen') { uit.push(Object.assign({}, r, { resultaat: r.actie })); continue; }
        const k = D.klanten[r.uid]; nr++;
        const ref = `ZS-${maand}-${String(nr).padStart(3, '0')}`;
        try {
          const p = await mollie('/payments', { method: 'POST', body: { amount: { currency: 'EUR', value: eur(r.incl) }, customerId: k.customer, mandateId: k.mandaat.id, sequenceType: 'recurring',
            description: `Energie-Compas zonnestudies ${maand} (${r.open} × € ${eur(prijs())}) ${ref}`, webhookUrl: WEBHOOK, metadata: { user_id: r.uid, maand, ref, aantal: r.open } } });
          k.afgerekend_aantal = (k.afgerekend_aantal || 0) + r.open;
          k.laatste_betaling = { id: p.id, status: p.status, bedrag: eur(r.incl), maand, ts: new Date().toISOString() };
          A.regels[r.uid] = { ref, aantal: r.open, excl: r.excl, btw_pct: r.btw_pct, btw: r.btw, incl: r.incl, betaling: p.id, status: p.status, ts: new Date().toISOString(), door };
          uit.push(Object.assign({}, r, { resultaat: 'aangemaakt', ref, betaling: p.id }));
          if (typeof deps.mail === 'function' && k.facturatie && k.facturatie.email) {
            const bt = btwRegel(k.facturatie.btw);
            const html = `<div style="font-family:Arial,sans-serif;color:#1F3864;max-width:560px"><p>Beste,</p><p>Hierbij de afrekening van uw zonnestudies in <b>${esc(maand)}</b> (referentie ${esc(ref)}).</p>
<table style="border-collapse:collapse;font-size:14px"><tr><td style="padding:4px 12px 4px 0">Zonnestudies boven het gratis tegoed</td><td style="text-align:right">${r.open} × € ${eurNl(prijs())}</td></tr>
<tr><td style="padding:4px 12px 4px 0">Totaal excl. btw</td><td style="text-align:right">€ ${eurNl(r.excl)}</td></tr><tr><td style="padding:4px 12px 4px 0">${esc(bt.tekst)}</td><td style="text-align:right">€ ${eurNl(r.btw)}</td></tr>
<tr><td style="padding:4px 12px 4px 0"><b>Totaal</b></td><td style="text-align:right"><b>€ ${eurNl(r.incl)}</b></td></tr></table>
<p>Het bedrag wordt afgeschreven van uw ${esc(k.mandaat.label || 'betaalkaart')}.</p><p>Facturatiegegevens: ${esc(k.facturatie.bedrijf)}${k.facturatie.btw ? ', ' + esc(k.facturatie.btw) : ''}, ${esc(k.facturatie.adres)}.</p>
<p>Met vriendelijke groeten,<br>Energie-Compas — Fluctus.net CVSO</p></div>`;
            await deps.mail(k.facturatie.email, `Afrekening zonnestudies ${maand} — € ${eurNl(r.incl)}`, html.replace(/<[^>]+>/g, ''), html, 'zonnestudie_afrekening').catch(e => log('mail adviseur:', e.message));
          }
        } catch (e) { nr--; uit.push(Object.assign({}, r, { resultaat: 'fout', fout: e.message })); log('afrekenen', r.uid, e.message); }
      }
      A.gemaakt = new Date().toISOString(); await afrBewaar(A); await bewaar();
      if (typeof deps.mailBeheer === 'function' && uit.some(r => r.resultaat === 'aangemaakt' || r.resultaat === 'fout')) {
        const csv = ['ref;email;bedrijf;btw_nummer;aantal;excl;btw_pct;btw;incl;resultaat;betaling'].concat(uit.map(r => [r.ref || '', r.email || '', r.bedrijf || '', (D.klanten[r.uid] && D.klanten[r.uid].facturatie && D.klanten[r.uid].facturatie.btw) || '', r.open, r.excl, r.btw_pct, r.btw, r.incl, r.resultaat, r.betaling || ''].join(';'))).join('\n');
        await deps.mailBeheer(`Zonnestudie: afrekening ${maand}${key().startsWith('test_') ? ' (TEST)' : ''}`, csv,
          `<p>Afrekening zonnestudies <b>${esc(maand)}</b>${key().startsWith('test_') ? ' (Mollie TESTMODUS)' : ''}:</p><pre style="font-size:12px">${esc(csv)}</pre><p>Voor de boekhouding: één regel per adviseur, bedragen in €.</p>`).catch(() => {});
      }
      return { maand, regels: uit };
    } finally { bezig = false; }
  }
  app.post('/api/betaal/afrekenen', async (req, res) => {
    const g = await gebruiker(req); if (!g || !g.mgr) return res.status(403).json({ ok: false, error: 'alleen voor managers' });
    if (!key()) return res.status(503).json({ ok: false, error: 'MOLLIE_API_KEY ontbreekt' });
    const b = req.body || {}, maand = /^\d{4}-\d{2}$/.test(String(b.maand || '')) ? b.maand : vorigeMaand();
    try {
      if (!b.uitvoeren) return res.json(Object.assign({ ok: true, voorbeeld: true }, await voorstel(maand)));
      res.json(Object.assign({ ok: true }, await afrekenen(maand, g.u.email || g.u.id)));
    } catch (e) { res.status(500).json({ ok: false, error: e.message }); }
  });
  // automatisch (optioneel): vanaf de 2e van de maand, één keer, voor de vorige maand
  if (!deps.geenTimers) {
    const tm = setInterval(async () => {
      if (String(process.env.BETAAL_AUTO || '0') !== '1' || !key()) return;
      const dag = +new Date().toLocaleString('sv-SE', { timeZone: 'Europe/Brussels' }).slice(8, 10); if (dag < 2) return;
      const m = vorigeMaand(); const A = await afrLaden(m); if (A.gemaakt) return;
      try { await afrekenen(m, 'automatisch'); log('automatische afrekening', m, 'klaar'); } catch (e) { log('auto:', e.message); }
    }, 3 * 3600 * 1000); if (tm.unref) tm.unref();
  }
  console.log(`[betaal] v${VERSIE} gemount — Mollie ${key() ? (key().startsWith('test_') ? 'TEST' : 'LIVE') : 'uit (MOLLIE_API_KEY ontbreekt)'}`);
  return { VERSIE };
};
