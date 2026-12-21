'use strict';
// ─── ORES-MANDAAT (Wallonië) — module ores-mandaat.js ──────────────────────────────────────────────────────────────────────
// v1.1.0 (Johan 20-12): pagina 1 = het ORIGINELE ORES-formulier (10/2026), ingevuld waar gepast (pdf-lib), handtekening in het blauw bij
//   «Signature»; geen vermelding «signature électronique» in de PDF (het bewijs blijft in het dossier: L.getekend.audit). Pagina 2 = mandaat.
// v1.0.0 (Johan 20-12-2026): kwartierdata van een Waalse aansluiting via het ORES-formulier «Demande d'accès aux données» + mandaat
//   van de klant, DIGITAAL GETEKEND (route 1 uit het belplan):
//   1. Compas › 🔧 Dossier › Meetprofiel: «✍️ ORES-mandaat laten tekenen» — formulier en mandaat vooraf ingevuld uit factuur en dossier
//      (klant, ondernemingsnummer, ondertekenaar, EAN, meternummer, adres); voorbeeld-PDF; link per mail naar de klant
//      (ECS-dossier: vanuit dossiers@ecs-power.be; andere installateur: dossier-mailbox met zijn naam; voorbeelddossier: enkel johan@fluctus.net).
//   2. De klant opent /apps/mandaat.html?m=<code>, controleert de gegevens, tekent met vinger of muis (handtekening in het BLAUW) en vinkt akkoord aan.
//   3. De server maakt de PDF (formulier + mandaat + bewijs van ondertekening) en mailt die naar info-tiers@ores.be, klant in kopie,
//      bcc johan@fluctus.net (ECS). Zolang ENV ORES_LIVE niet '1' is: TESTMODUS — de mail gaat enkel naar johan@fluctus.net.
//   4. Opvolging +10 d «Kwam de data van ORES binnen?»; vinkje «Gegevens ontvangen» in Compas.
// Endpoints:
//   GET  /api/ek/ores-mandaat?token=           (adviseur/manager)  → status, links, voorstel
//   POST /api/ek/ores-mandaat { token, op:'voorbeeld'|'link'|'vink', G, lang, mailen, waarde }
//   GET  /api/ores-mandaat/:code                (publiek)          → gegevens om te tekenen
//   POST /api/ores-mandaat/:code/teken          (publiek)          → getekende PDF, mail naar ORES
// Opslag: rec.ores_mandaat = { links:[…], ontvangen:{ts,door}|null } op het dossier (lead).
const VERSIE = '1.2.0';
const ORES_AAN = 'info-tiers@ores.be';
const TEST_AAN = 'johan@fluctus.net';
const ECS = { naam: 'ECS-POWER', bv: 'Eurocontractor bv', bce: '0787.148.169', adres: 'Oudstrijderslaan 61 A, 8860 Lendelede', contact: 'Jan De Poorter', functie: 'Administrateur délégué', mail: 'dossiers@ecs-power.be', tel: '+32 (0)51 66 03 99' };

module.exports = function mountOresMandaat(app, d) {
  const { leadLezen, leadOpslaan, actieGebruiker, actieWie, isManager, lbNoteer, lbOpvolg, lbOpvolgAf, lbVandaag, instVanLead, pdfRender, graph, WEB_BASE, mailLog } = d;
  const crypto = require('crypto');
  const live = () => process.env.ORES_LIVE === '1';
  const SLEUTEL = () => crypto.createHash('sha256').update('ores-mandaat|' + String(process.env.AKKOORD_SECRET || process.env.SUPABASE_SERVICE_ROLE_KEY || 'fluctus')).digest();
  function codeVan(token, id) { const iv = crypto.randomBytes(12), ci = crypto.createCipheriv('aes-256-gcm', SLEUTEL(), iv);
    const enc = Buffer.concat([ci.update(JSON.stringify({ t: token, i: id }), 'utf8'), ci.final()]); return Buffer.concat([iv, ci.getAuthTag(), enc]).toString('base64url'); }
  function open(code) { try { const b = Buffer.from(String(code || ''), 'base64url'); if (b.length < 30) return null;
    const de = crypto.createDecipheriv('aes-256-gcm', SLEUTEL(), b.subarray(0, 12)); de.setAuthTag(b.subarray(12, 28));
    const j = JSON.parse(Buffer.concat([de.update(b.subarray(28)), de.final()]).toString('utf8')); return (j && j.t && j.i) ? j : null; } catch (e) { return null; } }
  const esc = x => String(x == null ? '' : x).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' })[c]);
  const masker = m => { const [a, dm] = String(m || '').split('@'); return dm ? a.slice(0, 2) + '•••@' + dm : ''; };
  const ip = req => String((req.headers['x-forwarded-for'] || '').split(',')[0] || req.ip || '').trim().slice(0, 60);
  const okMail = m => /^[^\s@]+@[^\s@]+\.[^\s@]{2,}$/.test(String(m || ''));
  const kboFmt = x => { let s = String(x || '').replace(/\D/g, ''); if (s.length === 9) s = '0' + s; return s.length === 10 ? s.slice(0, 4) + '.' + s.slice(4, 7) + '.' + s.slice(7) : String(x || '').trim(); };
  const eanFmt = x => String(x || '').replace(/\D/g, '');
  const hash = (G, id) => crypto.createHash('sha256').update(JSON.stringify(G) + '|' + id).digest('hex');
  const status = L => !L ? 'onbekend' : (L.status === 'getekend' ? 'getekend' : (L.status === 'vervangen' ? 'vervangen' : (Date.now() > +L.vervalt ? 'verlopen' : 'open')));
  function zoek(code) { const k = open(code); if (!k) return {}; const rec = leadLezen(k.t); if (!rec) return {}; const M = rec.ores_mandaat || {};
    const L = (Array.isArray(M.links) ? M.links : []).find(x => x && x.id === k.i); return { token: k.t, rec, L }; }
  // gegevens schoonmaken (alles wat in formulier en mandaat komt)
  function schoon(g) { g = g || {}; const s = (k, n) => String(g[k] == null ? '' : g[k]).replace(/\s+/g, ' ').trim().slice(0, n || 120);
    return { klant: s('klant'), kbo: kboFmt(s('kbo', 30)), naam: s('naam', 100), functie: s('functie', 80), mail: s('mail', 120).toLowerCase(), tel: s('tel', 40),
      ean: eanFmt(g.ean).slice(0, 18), ean_inj: eanFmt(g.ean_inj).slice(0, 18), meter: s('meter', 40), straat: s('straat'), nr: s('nr', 20), bus: s('bus', 20), pc: s('pc', 8).replace(/\D/g, ''), gemeente: s('gemeente', 80),
      vermogen: s('vermogen', 40), lang: g.lang === 'nl' ? 'nl' : 'fr' }; }
  // v1.2.0: aansluiting met aparte injectie-EAN → tweede ORES-formulier, één mandaat voor beide EAN's
  const twee = G => /^\d{18}$/.test(G.ean_inj || '') && G.ean_inj !== G.ean;
  const eanTekst = G => twee(G) ? `${G.ean} (prélèvement) et EAN ${G.ean_inj} (injection)` : G.ean;
  const eanTekstNl = G => twee(G) ? `${G.ean} (afname) en EAN ${G.ean_inj} (injectie)` : G.ean;
  function fout(G) {
    if (!G.klant) return 'naam van de klant ontbreekt'; if (!G.naam) return 'naam van de ondertekenaar ontbreekt';
    if (!okMail(G.mail)) return 'geldig e-mailadres van de klant nodig (daar gaat de link naartoe)';
    if (!/^\d{18}$/.test(G.ean)) return 'EAN (18 cijfers) ontbreekt of is fout';
    if (G.ean_inj && !/^\d{18}$/.test(G.ean_inj)) return 'EAN injectie moet 18 cijfers hebben (of leeg laten)';
    if (!G.straat || !G.pc || !G.gemeente) return 'adres van de aansluiting is onvolledig';
    return null; }
  // ── PDF: formulier «Demande d'accès aux données» + mandaat + bewijs (Frans, de taal van ORES)
  function html(G, I, S) {
    const A = I.ecs ? ECS : { naam: I.naam, bv: '', bce: '', adres: '', contact: I.naam, functie: '', mail: I.mail_dossier || '', tel: '' };
    const adres = `${G.straat} ${G.nr}${G.bus ? ' bte ' + G.bus : ''}, ${G.pc} ${G.gemeente}`;
    const vak = (l, w) => `<tr><th>${l}</th><td>${w ? esc(w) : '<span class="leeg">—</span>'}</td></tr>`;
    const ja = x => `<span class="cb">${x ? '☒' : '☐'}</span>`;
    const dag = S ? S.datum : new Date().toLocaleDateString('fr-BE', { timeZone: 'Europe/Brussels' });
    const hand = S ? `<img class="hdt" src="${S.png}">` : '<div class="hdt leegh"></div>';
    return `<!doctype html><html lang="fr"><head><meta charset="utf-8"><style>
@page{size:A4;margin:16mm 16mm 18mm}body{font-family:Arial,Helvetica,sans-serif;font-size:9.6pt;color:#1d2733;line-height:1.4}
h1{font-size:15pt;color:#08425F;margin:0 0 1mm}h2{font-size:10.6pt;color:#08425F;margin:5mm 0 1.5mm;border-bottom:1px solid #08425F;padding-bottom:.8mm;text-transform:uppercase;letter-spacing:.04em}
.kop{display:flex;justify-content:space-between;align-items:flex-start;margin-bottom:3mm}.kop .r{text-align:right;font-size:8pt;color:#5b6b7b}
table.f{width:100%;border-collapse:collapse}table.f th{width:42%;text-align:left;font-weight:normal;color:#5b6b7b;padding:1.2mm 2mm;border-bottom:1px solid #e3e8ee;vertical-align:top}
table.f td{padding:1.2mm 2mm;border-bottom:1px solid #e3e8ee;font-weight:bold}.leeg{color:#b9c2cc;font-weight:normal}
.cb{font-size:11pt;margin-right:1.5mm}.lst div{margin:.8mm 0}.noot{font-size:8pt;color:#5b6b7b;margin-top:3mm}
.page{page-break-after:always}.mand p{margin:0 0 2.4mm;text-align:justify}
.teken{display:flex;gap:8mm;margin-top:5mm}.teken>div{flex:1;border:1px solid #cfd8e0;border-radius:2mm;padding:2.5mm 3mm;min-height:34mm}
.teken .l{font-size:8pt;color:#5b6b7b}.hdt{height:24mm;max-width:100%;display:block;margin-top:1mm}.leegh{color:#b9c2cc;font-size:8pt;padding-top:8mm}
.bewijs{margin-top:6mm;border:1px solid #cfd8e0;border-radius:2mm;padding:3mm;font-size:8pt;color:#3d4a57}.bewijs b{color:#08425F}
</style></head><body>
<div class="mand"><div class="kop"><div><h1>Mandat client — accès aux données de comptage</h1><div style="font-size:8.6pt;color:#5b6b7b">Annexe à la «Demande d'accès aux données» (ORES)</div></div><div class="r">EAN ${esc(G.ean)}${twee(G) ? '<br>EAN ' + esc(G.ean_inj) : ''}</div></div>
<p>Le/la soussigné(e) <b>${esc(G.naam)}</b>${G.functie ? ', ' + esc(G.functie) : ''}, agissant au nom de <b>${esc(G.klant)}</b>${G.kbo ? ' (BCE ' + esc(G.kbo) + ')' : ''}, ${twee(G) ? 'titulaire des points d\'accès' : 'titulaire du point d\'accès'} <b>EAN ${esc(eanTekst(G))}</b>${G.meter ? ' (compteur ' + esc(G.meter) + ')' : ''}, situé ${esc(adres)},</p>
<p>donne mandat à <b>${esc(A.naam)}</b>${A.bv ? ' (' + esc(A.bv) + (A.bce ? ', BCE ' + esc(A.bce) : '') + ')' : ''} pour demander et recevoir auprès d'ORES les données de comptage de ${twee(G) ? 'ces points d\'accès' : 'ce point d\'accès'} : les courbes de charge quart-horaires (prélèvement et injection), l'historique de consommation et d'index, et les caractéristiques techniques du raccordement et des installations de production et de stockage.</p>
<p>Ces données sont utilisées uniquement pour étudier et dimensionner une installation de stockage par batterie et/ou photovoltaïque, et ne sont pas communiquées à des tiers. Le mandat est valable trois ans à compter de sa signature. Il peut être révoqué à tout moment par simple e-mail à ${esc(A.mail)}.</p>
<div class="teken"><div><div class="l">Fait le</div><b>${esc(dag)}</b><div class="l" style="margin-top:3mm">Nom et fonction</div><b>${esc(G.naam)}${G.functie ? ', ' + esc(G.functie) : ''}</b></div>
<div><div class="l">Signature du client</div>${hand}</div></div>
</div></body></html>`;
  }
  // v1.1.0: pagina 1 = het ORIGINELE ORES-formulier (data/ores-demande-acces-10-2026.pdf), ingevuld op de juiste plaatsen; pagina 2 = mandaat.
  const FORM_PAD = require('path').join(__dirname, 'data', 'ores-demande-acces-10-2026.pdf');
  const WIN = s => String(s == null ? '' : s).replace(/[\u2010-\u2015]/g, '-').replace(/[\u2018\u2019]/g, "'").replace(/[\u201C\u201D«»]/g, '"').replace(/[^\x20-\x7E\xA0-\xFF]/g, '');
  async function formulier(G, I, S, eanArg, label) {
    const { PDFDocument, StandardFonts, rgb } = require('pdf-lib');
    const doc = await PDFDocument.load(require('fs').readFileSync(FORM_PAD)), pg = doc.getPages()[0], H = pg.getHeight();
    const font = await doc.embedFont(StandardFonts.Helvetica), inkt = rgb(0.08, 0.13, 0.24);
    const A = I.ecs ? ECS : { naam: I.naam, bce: '', contact: I.naam, mail: I.mail_dossier || '' };
    // y in het formulier = vanaf boven (pdftotext); basislijn net boven de stippellijn
    const tekst = (t, x, yOnder, max, size) => { t = WIN(t); if (!t) return; size = size || 9; let w = font.widthOfTextAtSize(t, size); while (max && w > max && size > 6) { size -= 0.5; w = font.widthOfTextAtSize(t, size); }
      pg.drawText(t, { x, y: H - yOnder + 1.6, size, font, color: inkt }); };
    const hokjes = (t, x0, n, stap, yOnder) => { const c = WIN(t).replace(/\s+/g, '').slice(0, n).split(''); c.forEach((ch, i) => { const w = font.widthOfTextAtSize(ch, 9); pg.drawText(ch, { x: x0 + i * stap + (stap - w) / 2, y: H - yOnder + 1.6, size: 9, font, color: inkt }); }); };
    const kruis = (x0, yMidden) => { const z = 5.2, cx = x0 + 7.25, cy = H - yMidden; pg.drawLine({ start: { x: cx - z, y: cy - z }, end: { x: cx + z, y: cy + z }, thickness: 1.2, color: inkt }); pg.drawLine({ start: { x: cx - z, y: cy + z }, end: { x: cx + z, y: cy - z }, thickness: 1.2, color: inkt }); };
    // demandeur
    tekst(A.naam + (A.bv ? ' (' + A.bv + ')' : ''), 72, 174.7, 480); tekst(A.bce, 61, 192.8, 490);
    tekst(A.contact + (A.functie ? ', ' + A.functie : '') + (A.tel ? ' - ' + A.tel : ''), 158, 218.1, 395); tekst(A.mail, 97, 235.9, 455);
    // client
    tekst(G.klant + (G.kbo ? ' - BCE ' + G.kbo : '') + (G.naam && G.naam !== G.klant ? ' - ' + G.naam + (G.functie ? ', ' + G.functie : '') : ''), 98, 293.8, 455);
    const ean = String(eanArg || G.ean || ''); if (label) tekst(label, 85 + 18 * 14.17 + 6, 315.5, 120, 8); hokjes(ean.startsWith('54144') ? ean.slice(5) : ean, ean.startsWith('54144') ? 85 + 5 * 14.17 : 85, ean.startsWith('54144') ? 13 : 18, 14.17, 315.5);
    tekst(G.meter, 121, 339.8, 432); tekst(G.mail, 97, 357.9, 456);
    // adresse concernée
    tekst(G.straat, 59, 405.3, 270); hokjes(G.nr, 351.5, 4, 14.13, 405.3); hokjes(G.bus, 497.5, 4, 14.13, 405.3);
    hokjes(G.pc, 90.5, 4, 14.13, 424.6); tekst(G.gemeente, 207, 424.6, 348);
    // demande: alle elektriciteit + productie en opslag; gas leeg
    for (const y of [490.3, 509.7, 529.0, 548.5]) kruis(40.5, y);
    for (const y of [490.7, 510.1, 529.4]) { kruis(213.7, y); kruis(386.9, y); }
    for (const x of [40.5, 213.7, 386.9]) kruis(x, 597.0);
    // datum + handtekening (in het blauw, zoals getekend)
    const dag = S ? S.datum : new Date().toLocaleDateString('fr-BE', { timeZone: 'Europe/Brussels' }).replace(/\//g, '/');
    if (S) { tekst(dag, 62, 740.7, 150);
      const png = await doc.embedPng(Buffer.from(String(S.png).split(',')[1], 'base64')), hMax = 40, wMax = 200; let w = png.width, h = png.height; const sc = Math.min(wMax / w, hMax / h); w *= sc; h *= sc;
      pg.drawImage(png, { x: 352, y: H - 741 + 1, width: w, height: h }); }
    return doc;
  }
  async function pdfVan(G, I, S) {
    const { PDFDocument } = require('pdf-lib');
    const doc = await formulier(G, I, S, G.ean, twee(G) ? '(prélèvement)' : '');
    if (twee(G)) { const d2 = await formulier(G, I, S, G.ean_inj, '(injection)'); const [p2] = await doc.copyPages(d2, [0]); doc.insertPage(1, p2); }
    const mand = await PDFDocument.load(await pdfRender('html', html(G, I, S)));
    for (const p of await doc.copyPages(mand, mand.getPageIndices())) doc.addPage(p);
    doc.setTitle("Demande d'accès aux données - EAN " + (G.ean || '') + (twee(G) ? ' + ' + G.ean_inj : '')); doc.setProducer(I.ecs ? 'ECS-POWER' : (I.naam || ''));
    return Buffer.from(await doc.save());
  }
  async function instInfo(rec) { const I = await instVanLead(rec); I.mail_dossier = I.ecs ? ECS.mail : (graph.dossierMailbox ? graph.dossierMailbox() : ''); return I; }
  // mail versturen volgens installateur (ECS-mailbox of dossier-mailbox); voorbeelddossier → testadres
  async function stuur(I, aan, onderwerp, body, opts) {
    opts = opts || {};
    if (I.ecs && !I.voorbeeld) return graph.ecsSendMail(aan, onderwerp, body, Object.assign({ taal: opts.taal || 'fr' }, opts));
    return graph.sendMailDossier(aan, onderwerp, body, Object.assign({ from_naam: I.naam }, opts));
  }
  function uit(rec, token) { const M = rec.ores_mandaat || {};
    return { versie: VERSIE, live: live(), ontvangen: M.ontvangen || null, links: (Array.isArray(M.links) ? M.links : []).map(L => ({ id: L.id, ts: L.ts, door: L.door, mail: masker(L.mail), status: status(L), geopend: L.geopend || null,
      gemaild: L.gemaild || null, getekend: L.getekend ? { ts: L.getekend.ts, naam: L.getekend.naam } : null, ores: L.ores || null, ean: L.G && L.G.ean, url: status(L) === 'open' ? WEB_BASE + '/apps/mandaat.html?m=' + codeVan(token, L.id) : null })).reverse() }; }

  app.get('/api/ek/ores-mandaat', async (req, res) => {
    try { const token = String(req.query.token || '').trim(), rec = token && leadLezen(token); if (!rec) return res.status(404).json({ ok: false, error: 'dossier niet gevonden' });
      const g = await actieGebruiker(req, rec); if (g.fout) return res.status(g.fout).json({ ok: false, error: 'geen toegang' });
      const I = await instInfo(rec); res.set('Cache-Control', 'no-store'); res.json(Object.assign({ ok: true, ecs: !!I.ecs, voorbeeld: !!I.voorbeeld, installateur: I.naam }, uit(rec, token)));
    } catch (e) { res.status(500).json({ ok: false, error: e.message }); }
  });
  app.post('/api/ek/ores-mandaat', async (req, res) => {
    try { const b = req.body || {}, token = String(b.token || '').trim(), rec = token && leadLezen(token); if (!rec) return res.status(404).json({ ok: false, error: 'dossier niet gevonden' });
      const g = await actieGebruiker(req, rec); if (g.fout) return res.status(g.fout).json({ ok: false, error: 'geen toegang' });
      const u = g.u, wie = { naam: actieWie(u) || null, mail: u.email || null, bron: 'ores' }, op = String(b.op || ''), I = await instInfo(rec);
      const M = rec.ores_mandaat = rec.ores_mandaat || {}; M.links = Array.isArray(M.links) ? M.links : [];
      if (op === 'vink') { if (b.waarde === false) { M.ontvangen = null; lbNoteer(rec, '↺ «ORES-gegevens ontvangen» uitgevinkt', wie); }
        else { M.ontvangen = { ts: Date.now(), door: wie.naam }; lbNoteer(rec, '📥 ORES-gegevens ontvangen', wie); try { lbOpvolgAf(rec, 'ores-mandaat', 'voldaan: gegevens ontvangen', wie); } catch (e) {} }
        leadOpslaan(token, rec); return res.json(Object.assign({ ok: true }, uit(rec, token))); }
      const G = schoon(Object.assign({}, b.G || {}, { lang: b.lang }));
      if (op === 'voorbeeld') { const pdf = await pdfVan(G, I, null); return res.json({ ok: true, pdf_b64: pdf.toString('base64'), pdf_naam: 'ORES-demande-mandat-' + (G.ean || 'voorbeeld') + '.pdf' }); }
      if (op !== 'link') return res.status(400).json({ ok: false, error: 'op = voorbeeld | link | vink' });
      const f = fout(G); if (f) return res.status(400).json({ ok: false, error: f });
      const nu = Date.now(), id = crypto.randomBytes(9).toString('base64url');
      M.links.forEach(x => { if (status(x) === 'open') Object.assign(x, { status: 'vervangen', vervangen_ts: nu }); });
      const L = { id, ts: nu, door: wie.naam, door_mail: wie.mail, G, mail: G.mail, vervalt: nu + 30 * 864e5, status: 'open', hash: hash(G, id) };
      M.links.push(L); M.links = M.links.slice(-6);
      const url = WEB_BASE + '/apps/mandaat.html?m=' + codeVan(token, id);
      let gemaild = null;
      if (b.mailen) {
        const nl = G.lang === 'nl', aan = I.voorbeeld ? [TEST_AAN] : [G.mail];
        const sj = nl ? 'Uw akkoord voor toegang tot uw verbruiksgegevens (ORES)' : 'Votre accord pour l\'accès à vos données de consommation (ORES)';
        const t = nl
          ? `<p>Geachte ${esc(G.naam)},</p><p>Voor de studie van uw batterij- en zonne-installatie hebben we het verbruik per kwartier van uw aansluiting nodig (EAN ${esc(eanTekstNl(G))}, ${esc(G.straat)} ${esc(G.nr)}, ${esc(G.pc)} ${esc(G.gemeente)}). In Wallonië vragen we die op bij ORES, met uw akkoord.</p><p>${twee(G) ? 'De twee formulieren (afname en injectie) en het mandaat staan klaar' : 'Het formulier en het mandaat staan klaar'}, ingevuld met de gegevens van uw factuur. Controleer ze en teken digitaal, met uw vinger of de muis:</p><p><a href="${url}" style="display:inline-block;background:#08425F;color:#fff;padding:11px 20px;border-radius:22px;text-decoration:none;font-weight:bold">Gegevens controleren en tekenen</a></p><p>Na het tekenen sturen wij het naar ORES, met u in kopie. Het mandaat geldt drie jaar en u kunt het altijd intrekken met een mail aan ${esc(I.mail_dossier || ECS.mail)}. De link blijft 30 dagen geldig.</p>`
          : `<p>Bonjour ${esc(G.naam)},</p><p>Pour l'étude de votre installation de batterie et de panneaux solaires, nous avons besoin de la consommation quart-horaire de votre raccordement (EAN ${esc(eanTekst(G))}, ${esc(G.straat)} ${esc(G.nr)}, ${esc(G.pc)} ${esc(G.gemeente)}). En Wallonie, nous la demandons à ORES, avec votre accord.</p><p>${twee(G) ? 'Les deux formulaires (prélèvement et injection) et le mandat sont prêts' : 'Le formulaire et le mandat sont prêts'}, complétés avec les données de votre facture. Vérifiez-les et signez électroniquement, avec le doigt ou la souris :</p><p><a href="${url}" style="display:inline-block;background:#08425F;color:#fff;padding:11px 20px;border-radius:22px;text-decoration:none;font-weight:bold">Vérifier et signer</a></p><p>Après signature, nous l'envoyons à ORES, avec vous en copie. Le mandat est valable trois ans et vous pouvez le révoquer à tout moment par e-mail à ${esc(I.mail_dossier || ECS.mail)}. Le lien reste valable 30 jours.</p>`;
        const body = `<div style="font-family:Helvetica,Arial,sans-serif;font-size:14px;line-height:1.55;color:#26323F">${t}</div>`;
        try { const r = await stuur(I, aan, sj, body, { taal: nl ? 'nl' : 'fr', bcc: I.ecs && !I.voorbeeld ? [TEST_AAN] : undefined });
          gemaild = { ts: Date.now(), aan: aan[0], van: (r && r.van) || null }; L.gemaild = gemaild;
          try { mailLog(rec, { richting: 'uit', van: (r && r.van) || '', aan, onderwerp: sj, tekst: (nl ? 'Link ORES-mandaat' : 'Lien mandat ORES'), mailbox: (r && r.van) || '', bron: 'ores-mandaat', door: wie.naam }); } catch (e) {} }
        catch (e) { console.error('[ores-mandaat] mail klant', e.message); return res.status(502).json({ ok: false, error: 'link gemaakt maar de mail kon niet vertrekken: ' + e.message, url }); }
      }
      lbNoteer(rec, `✍️ ORES-mandaat klaargezet voor EAN ${eanTekstNl(G)}${gemaild ? ' — link gemaild naar ' + masker(gemaild.aan) : ' — link gekopieerd'}`, wie);
      try { lbOpvolg(rec, { tekst: '✍️ Heeft de klant het ORES-mandaat getekend?', voor: { email: wie.mail, naam: wie.naam }, datum: lbVandaag(3), bron: 'ores-mandaat' }, wie); } catch (e) {}
      leadOpslaan(token, rec);
      res.json(Object.assign({ ok: true, url, gemaild }, uit(rec, token)));
    } catch (e) { console.error('[ores-mandaat]', e.message); res.status(500).json({ ok: false, error: e.message }); }
  });
  // ── publiek: de klant tekent
  app.get('/api/ores-mandaat/:code', async (req, res) => {
    const { token, rec, L } = zoek(req.params.code); if (!rec || !L) return res.status(404).json({ ok: false, error: 'link niet gevonden' });
    const st = status(L); if (st === 'open' && !L.geopend) { L.geopend = Date.now(); try { leadOpslaan(token, rec); } catch (e) {} }
    const I = await instInfo(rec);
    res.json({ ok: true, status: st, lang: L.G.lang || 'fr', G: st === 'open' ? L.G : { klant: L.G.klant, ean: L.G.ean, ean_inj: L.G.ean_inj || '' }, aanvrager: I.ecs ? { naam: ECS.naam, bv: ECS.bv, mail: ECS.mail, ecs: true } : { naam: I.naam, mail: I.mail_dossier, ecs: false },
      getekend: L.getekend ? { ts: L.getekend.ts, naam: L.getekend.naam } : null, vervalt: L.vervalt });
  });
  app.post('/api/ores-mandaat/:code/voorbeeld', async (req, res) => {
    const { rec, L } = zoek(req.params.code); if (!rec || !L) return res.status(404).json({ ok: false, error: 'link niet gevonden' });
    if (status(L) !== 'open') return res.status(409).json({ ok: false, error: 'status ' + status(L) });
    try { const pdf = await pdfVan(L.G, await instInfo(rec), null); res.json({ ok: true, pdf_b64: pdf.toString('base64') }); } catch (e) { res.status(500).json({ ok: false, error: e.message }); }
  });
  app.post('/api/ores-mandaat/:code/teken', async (req, res) => {
    const { token, rec, L } = zoek(req.params.code); if (!rec || !L) return res.status(404).json({ ok: false, error: 'link niet gevonden' });
    if (status(L) !== 'open') return res.status(409).json({ ok: false, error: 'status ' + status(L) });
    try {
      const b = req.body || {}, nu = Date.now(), I = await instInfo(rec);
      const naam = String(b.naam || '').replace(/\s+/g, ' ').trim().slice(0, 100) || L.G.naam, functie = String(b.functie || '').replace(/\s+/g, ' ').trim().slice(0, 80);
      const png = String(b.handtekening || '');
      if (!b.akkoord) return res.status(400).json({ ok: false, error: 'akkoord ontbreekt' });
      if (!/^data:image\/png;base64,[A-Za-z0-9+/=]+$/.test(png) || png.length > 400000 || png.length < 400) return res.status(400).json({ ok: false, error: 'handtekening ontbreekt' });
      if (hash(L.G, L.id) !== L.hash) return res.status(409).json({ ok: false, error: 'gegevens gewijzigd' });
      const tz = { timeZone: 'Europe/Brussels' };
      const G = Object.assign({}, L.G, { naam, functie: functie || L.G.functie });
      const audit = { ts: nu, tijd: new Date(nu).toLocaleString('fr-BE', tz), ip: ip(req), ua: String(req.headers['user-agent'] || '').slice(0, 200), mail: L.mail, link_ts: L.ts, link_tijd: new Date(L.ts).toLocaleString('fr-BE', tz), hash: L.hash };
      const S = { datum: new Date(nu).toLocaleDateString('fr-BE', tz), png, audit };
      const pdf = await pdfVan(G, I, S), pdfNaam = 'ORES-demande-mandat-EAN' + G.ean + '-signe.pdf';
      L.status = 'getekend'; L.getekend = { ts: nu, naam, functie: G.functie, audit }; L.handtekening = png;
      // naar ORES (of in testmodus enkel naar johan@fluctus.net)
      const test = !live() || !!I.voorbeeld, aan = test ? [TEST_AAN] : [ORES_AAN], cc = test ? undefined : [L.mail];
      const sj = (test ? '[TEST — niet naar ORES] ' : '') + `Demande d'accès aux données — EAN ${G.ean}${twee(G) ? ' + ' + G.ean_inj : ''} — ${G.klant}`;
      const body = `<div style="font-family:Helvetica,Arial,sans-serif;font-size:14px;line-height:1.55;color:#26323F">${test ? '<p style="color:#B3261E"><b>TEST</b> — deze mail ging niet naar ORES (ENV ORES_LIVE staat niet op 1 of het is een voorbeelddossier). Live gaat ze naar ' + ORES_AAN + ', klant in kopie (' + esc(L.mail) + ').</p>' : ''}<p>Madame, Monsieur,</p><p>Veuillez trouver ci-joint ${twee(G) ? 'les deux formulaires «Demande d\'accès aux données» (EAN de prélèvement et EAN d\'injection)' : 'le formulaire «Demande d\'accès aux données»'} et le mandat signé par notre client <b>${esc(G.klant)}</b>${G.kbo ? ' (BCE ' + esc(G.kbo) + ')' : ''}, pour ${twee(G) ? 'les points d\'accès' : 'le point d\'accès'} <b>EAN ${esc(eanTekst(G))}</b>${G.meter ? ', compteur ' + esc(G.meter) : ''}, ${esc(G.straat)} ${esc(G.nr)}, ${esc(G.pc)} ${esc(G.gemeente)}.</p><p>Nous souhaitons recevoir la courbe de charge quart-horaire (prélèvement et injection) des 12 derniers mois au moins, jusqu'à trois ans si disponible, ainsi que l'historique d'index et les caractéristiques du raccordement. Merci de nous les transmettre à ${esc(I.mail_dossier || ECS.mail)}, de préférence au format CSV ou Excel.</p><p>Le client est en copie de ce message.</p><p>Avec nos remerciements,</p></div>`;
      let O = null;
      try { const r = await stuur(I, aan, sj, body, { taal: 'fr', cc, bcc: I.ecs && !test ? [TEST_AAN] : undefined, bijlagen: [{ name: pdfNaam, contentType: 'application/pdf', contentBytes: pdf.toString('base64') }] });
        O = { ts: Date.now(), aan: aan[0], cc: cc ? cc[0] : null, test, van: (r && r.van) || null, onderwerp: sj }; L.ores = O;
        try { mailLog(rec, { richting: 'uit', van: (r && r.van) || '', aan, cc, onderwerp: sj, tekst: 'Formulaire + mandat ORES signé', bijlagen: [pdfNaam], mailbox: (r && r.van) || '', bron: 'ores-mandaat', door: 'systeem' }); } catch (e) {} }
      catch (e) { console.error('[ores-mandaat] mail ORES', e.message); L.ores = { fout: e.message, ts: Date.now() }; }
      const wie = { naam: 'systeem', bron: 'ores' };
      lbNoteer(rec, `✅ ORES-mandaat getekend door ${naam} (EAN ${eanTekstNl(G)})` + (O ? (O.test ? ' — TEST: PDF naar ' + TEST_AAN : ' — verstuurd naar ORES, klant in kopie') : ' — ⚠ mail naar ORES mislukt'), wie);
      try { lbOpvolgAf(rec, 'ores-mandaat', 'voldaan: getekend', wie); } catch (e) {}
      try { lbOpvolg(rec, { tekst: O ? '📥 Kwam de data van ORES binnen? (aangevraagd ' + lbVandaag(0) + ')' : '⚠ ORES-mandaat getekend maar niet verstuurd — PDF manueel naar ' + ORES_AAN, voor: { email: L.door_mail, naam: L.door }, datum: lbVandaag(O ? 10 : 0), bron: 'ores-data' }, wie); } catch (e) {}
      leadOpslaan(token, rec);
      console.log('[ores-mandaat] getekend', rec.kamino_project_id || '-', G.ean, naam, audit.ip, O ? (O.test ? 'TEST' : 'ORES') : 'FOUT');
      res.json({ ok: true, pdf_b64: pdf.toString('base64'), pdf_naam: pdfNaam, verstuurd: !!O });
    } catch (e) { console.error('[ores-mandaat/teken]', e.message); res.status(500).json({ ok: false, error: e.message }); }
  });
  console.log('[ores-mandaat] v' + VERSIE + ' geladen' + (live() ? ' (LIVE)' : ' (testmodus: mails naar ' + TEST_AAN + ')'));
};
