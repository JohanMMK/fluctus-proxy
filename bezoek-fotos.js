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
//   v1.1.0 (15-12, Johan): label «nota» — foto van een HANDGESCHREVEN NOTA wordt gelezen (Claude vision) als bezoekverslag:
//     rec.bezoek_notas[] { foto_id, ts, door, transcriptie, verslag[], acties[], gegevens[], onzeker[] }; het verslag komt als regel in het
//     logboek, elke actie als opvolging (rec.acties.opvolg, bron «nota-<foto>-<n>») voor wie de foto nam. Opnieuw lezen / foto weg = acties mee vervangen / weg.
//   v1.2.0 (15-12, Johan): acties ook voor ANDEREN — de nota-lezer krijgt de collega's (zelfde bedrijf) mee en koppelt de naam op de nota
//     aan een persoon (voor_email); anders naammatch op voor-/achternaam; geen (eenduidige) match = voor wie de foto nam, met de naam in de tekst.
//     POST /api/bezoek/nota/actie { project_id, foto_id, nr, voor_email? | weg:true } → actie toewijzen aan een collega of schrappen.
//   v1.3.0 (21-12, Johan): label «visitekaartje» — foto van een visitekaartje wordt gelezen (Claude vision) → rec.visitekaartjes[]
//     { foto_id, ts, door, voornaam, naam, functie, gsm, tel, mail, bedrijf, adres, postcode, gemeente, btw, web, onzeker[] }.
//     De app toont een voorstel; de gebruiker kiest wat naar «Bedrijf & contact» gaat (niets wordt hier automatisch overschreven).
//     POST /api/bezoek/foto/lees { project_id, id, als:'visitekaartje' } leest ook een foto onder «Overig» als visitekaartje (label wordt visitekaartje).
// ============================================================================
'use strict';
const VERSIE = '1.3.0';
const LABELS = { gevel: 1, meterkast: 1, hoofdbord: 1, hoofdschakelaar: 1, voetpadkast: 1, cabine_buiten: 1, cabine_binnen: 1, transfo: 1, transfo_kenplaat: 1,
  meetcel: 1, ls_bord: 1, dak: 1, parking: 1, trace: 1, pv_bestaand: 1, batterij_plaats: 1, overig: 1, nota: 1, visitekaartje: 1 };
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

  // ---- v1.1.0: handgeschreven nota lezen (Claude vision) → bezoekverslag + acties
  async function vraagBeeld(base64, vraag, maxTok) {
    const key = deps.apiKey && deps.apiKey(); if (!key) throw new Error('lezen niet beschikbaar (geen API-sleutel)');
    let model = process.env.NOTA_MODEL || process.env.KENPLAAT_MODEL || process.env.FACTUUR_MODEL || 'claude-sonnet-5-5';
    const roep = async (m) => {
      const ctl = new AbortController(), t = setTimeout(() => ctl.abort(), 120000);
      try {
        const r = await fetch('https://api.anthropic.com/v1/messages', { method: 'POST', signal: ctl.signal,
          headers: { 'x-api-key': key, 'anthropic-version': '2023-06-01', 'content-type': 'application/json' },
          body: JSON.stringify({ model: m, max_tokens: maxTok || 3000, messages: [{ role: 'user', content: [{ type: 'image', source: { type: 'base64', media_type: 'image/jpeg', data: base64 } }, { type: 'text', text: vraag }] }] }) });
        if (!r.ok) throw new Error('Anthropic HTTP ' + r.status + ': ' + (await r.text().catch(() => '')).slice(0, 200));
        const j = await r.json(); return (j.content || []).filter(b => b && b.type === 'text').map(b => b.text || '').join('');
      } finally { clearTimeout(t); } };
    let tekst;
    try { tekst = await roep(model); }
    catch (e) { if (/HTTP 404/.test(e.message) && deps.kiesModel) { const m2 = await deps.kiesModel(key, model); if (!m2) throw e; model = m2; tekst = await roep(model); } else throw e; }
    return { tekst, model };
  }
  async function leesNota(base64, ctx, personen) {
    const vandaag = new Date().toLocaleDateString('sv-SE', { timeZone: 'Europe/Brussels' });
    const vraag = 'Dit is een foto van een HANDGESCHREVEN nota, genomen tijdens een bezoek bij een klant (energieproject: zonnepanelen, batterij, laadpalen, aansluiting LS/MS, cabine, teller/EAN, verbruik, offerte). ' +
      (ctx ? 'Dossier: ' + ctx + '. ' : '') + 'Vandaag is ' + vandaag + '. De nota kan in het Nederlands, Frans of Engels zijn, met afkortingen. ' +
      ((personen && personen.length) ? 'Collega\'s die een actie kunnen krijgen (naam <e-mail>): ' + personen.slice(0, 80).map(p => p.naam + ' <' + p.email + '>').join('; ') + '. ' : '') +
      'Lees ze zorgvuldig en geef ENKEL een JSON-object terug met deze sleutels: ' +
      'leesbaar (true/false), ' +
      'transcriptie (de tekst zoals geschreven, regel per regel; een woord dat je niet kunt lezen schrijf je als [?] — niets verzinnen), ' +
      'verslag (lijst van korte zinnen in het Nederlands: wat er besproken of vastgesteld is, zakelijk geformuleerd), ' +
      'acties (lijst van objecten {tekst, wie, voor_email, datum}: enkel wat er effectief nog moet gebeuren volgens de nota; tekst = korte opdracht in het Nederlands die begint met een werkwoord; ' +
      'wie = naam of rol als die op de nota staat, anders null; voor_email = het e-mailadres uit de lijst collega\'s als «wie» duidelijk die collega is (ook bij enkel een voornaam of initialen die maar bij één collega passen), anders null; datum = JJJJ-MM-DD als er een datum of termijn staat (reken «volgende week», «tegen vrijdag» om vanaf vandaag), anders null), ' +
      'gegevens (lijst van objecten {veld, waarde} met harde gegevens van de nota: vermogens in kWp/kVA/kW, verbruik in kWh/MWh, EAN, aantallen, bedragen, namen en telefoonnummers van contactpersonen), ' +
      'onzeker (lijst van korte opmerkingen over wat twijfelachtig gelezen is). ' +
      'Schrijf het verslag en de acties niet ruimer dan wat er op de nota staat.';
    const { tekst, model } = await vraagBeeld(base64, vraag, 4000);
    const m = String(tekst || '').match(/\{[\s\S]*\}/); if (!m) return { leesbaar: false, verslag: [], acties: [], gegevens: [], onzeker: ['geen tekst gevonden op de foto'], transcriptie: '', model };
    let o; try { o = JSON.parse(m[0]); } catch (e) { return { leesbaar: false, verslag: [], acties: [], gegevens: [], onzeker: ['antwoord niet leesbaar'], transcriptie: '', model }; }
    const str = (x, n) => String(x == null ? '' : x).replace(/\s+/g, ' ').trim().slice(0, n);
    const datum = x => (/^\d{4}-\d{2}-\d{2}$/.test(String(x || '')) ? String(x) : null);
    return {
      leesbaar: o.leesbaar !== false,
      transcriptie: String(o.transcriptie == null ? '' : (Array.isArray(o.transcriptie) ? o.transcriptie.join('\n') : o.transcriptie)).slice(0, 6000),
      verslag: (Array.isArray(o.verslag) ? o.verslag : (o.verslag ? [o.verslag] : [])).map(x => str(x, 400)).filter(Boolean).slice(0, 30),
      acties: (Array.isArray(o.acties) ? o.acties : []).map(a => (a && typeof a === 'object') ? { tekst: str(a.tekst, 300), wie: a.wie ? str(a.wie, 80) : null, voor_email: a.voor_email ? str(a.voor_email, 120).toLowerCase() : null, datum: datum(a.datum) } : { tekst: str(a, 300), wie: null, voor_email: null, datum: null }).filter(a => a.tekst).slice(0, 20),
      gegevens: (Array.isArray(o.gegevens) ? o.gegevens : []).map(g => g && typeof g === 'object' ? { veld: str(g.veld, 80), waarde: str(g.waarde, 200) } : null).filter(g => g && g.veld && g.waarde).slice(0, 40),
      onzeker: (Array.isArray(o.onzeker) ? o.onzeker : (o.onzeker ? [o.onzeker] : [])).map(x => str(x, 200)).filter(Boolean).slice(0, 12),
      model };
  }
  // verslag + acties van één nota-foto in het dossier zetten (vervangt een vorige lezing van dezelfde foto)
  // ---- v1.3.0: visitekaartje lezen (Claude vision) → contactgegevens
  async function leesKaart(base64) {
    const vraag = 'Dit is een foto van een VISITEKAARTJE (zakelijk kaartje) van een klant of contactpersoon, in België. Lees het zorgvuldig en geef ENKEL een JSON-object terug met deze sleutels: ' +
      'leesbaar (true/false), voornaam, naam (familienaam), functie, gsm (mobiel nummer, begint in België meestal met 04), tel (vast nummer van het bedrijf), mail (persoonlijk e-mailadres; een algemeen adres zoals info@ zet je in mail_algemeen), mail_algemeen, ' +
      'bedrijf (bedrijfsnaam), adres (straat en huisnummer), postcode, gemeente, btw (ondernemingsnummer zoals op de kaart), web (website), onzeker (lijst van korte opmerkingen over twijfelachtig gelezen tekens). ' +
      'Gebruik null voor wat niet op de kaart staat. Niets verzinnen of aanvullen; schrijf telefoonnummers en adressen zoals ze op de kaart staan.';
    const { tekst, model } = await vraagBeeld(base64, vraag, 1200);
    const m = String(tekst || '').match(/\{[\s\S]*\}/); if (!m) return { leesbaar: false, onzeker: ['geen tekst gevonden op de foto'], model };
    let o; try { o = JSON.parse(m[0]); } catch (e) { return { leesbaar: false, onzeker: ['antwoord niet leesbaar'], model }; }
    const s = (v, n) => (v == null || v === '') ? null : String(v).replace(/\s+/g, ' ').trim().slice(0, n || 120) || null;
    const mail = v => { const x = s(v, 120); return x && /^[^@\s]+@[^@\s]+\.[a-z]{2,}$/i.test(x) ? x.toLowerCase() : null; };
    const btw = (() => { const d = String(o.btw || '').replace(/\D/g, ''); return d.length === 9 ? '0' + d : (d.length === 10 ? d : null); })();
    return { leesbaar: o.leesbaar !== false, voornaam: s(o.voornaam, 60), naam: s(o.naam, 80), functie: s(o.functie, 80), gsm: s(o.gsm, 40), tel: s(o.tel, 40),
      mail: mail(o.mail), mail_algemeen: mail(o.mail_algemeen), bedrijf: s(o.bedrijf, 160), adres: s(o.adres, 160), postcode: s(o.postcode, 10), gemeente: s(o.gemeente, 80),
      btw, web: s(o.web, 200), onzeker: Array.isArray(o.onzeker) ? o.onzeker.slice(0, 8).map(x => String(x).slice(0, 160)) : [], model };
  }
  function kaartInDossier(rec, f, k, u) {
    const K = Object.assign({ foto_id: f.id, ts: Date.now(), door: String(u.email || '').toLowerCase() || null }, k);
    rec.visitekaartjes = (Array.isArray(rec.visitekaartjes) ? rec.visitekaartjes : []).filter(x => x && x.foto_id !== f.id).concat([K]).slice(-20);
    return K;
  }

  function voorVan(a, personen, ik) {
    const P = Array.isArray(personen) ? personen : [];
    if (a.voor_email) { const p = P.find(x => x.email === a.voor_email); if (p) return { email: p.email, naam: p.naam, via: 'nota' }; }
    const w = String(a.wie || '').toLowerCase().normalize('NFD').replace(/[\u0300-\u036f]/g, '').replace(/[^a-z ]/g, ' ').trim(); if (!w) return ik;
    const norm = t => String(t || '').toLowerCase().normalize('NFD').replace(/[\u0300-\u036f]/g, '').replace(/[^a-z ]/g, ' ').split(/\s+/).filter(Boolean);
    const woorden = w.split(/\s+/).filter(x => x.length >= 3);
    const hits = P.filter(p => { const nm = norm(p.naam).concat(norm(String(p.email).split('@')[0].replace(/[._-]/g, ' '))); return woorden.length && woorden.every(x => nm.includes(x)); });
    return hits.length === 1 ? { email: hits[0].email, naam: hits[0].naam, via: 'naam' } : ik;
  }
  function notaInDossier(rec, f, n, u, herlees, personen) {
    const wie = { naam: (deps.actieWie && deps.actieWie(u)) || String(u.email || '') || 'bezoek', mail: String(u.email || '').toLowerCase() || null, bron: 'bezoek-nota' };
    const pre = 'nota-' + f.id + '-';
    const A = rec.acties = (rec.acties && typeof rec.acties === 'object') ? rec.acties : {};
    if (Array.isArray(A.opvolg)) A.opvolg = A.opvolg.filter(x => !(x && String(x.bron || '').startsWith(pre)));
    const item = Object.assign({ foto_id: f.id, ts: Date.now(), door: wie.mail, door_naam: wie.naam }, n);
    rec.bezoek_notas = (Array.isArray(rec.bezoek_notas) ? rec.bezoek_notas : []).filter(x => x && x.foto_id !== f.id).concat([item]).slice(-100);
    if (n.verslag.length && deps.lbNoteer) deps.lbNoteer(rec, '📝 Bezoekverslag (nota' + (herlees ? ', opnieuw gelezen' : '') + '): ' + n.verslag.join(' · '), wie);
    if (deps.lbOpvolg) {
      const ik = wie.mail ? { email: wie.mail, naam: wie.naam, via: 'fotograaf' } : null, dflt = deps.lbVandaag ? deps.lbVandaag(3) : null;
      n.acties.forEach((a, i) => { const v = voorVan(a, personen, ik); a.voor = v; a.nr = i + 1;
        const naamInTekst = a.wie && !(v && v.via !== 'fotograaf');   // naam enkel in de tekst als ze niet aan een collega gekoppeld is
        deps.lbOpvolg(rec, { tekst: '📝 ' + a.tekst + (naamInTekst ? ' (' + a.wie + ')' : ''), voor: v ? { email: v.email, naam: v.naam } : null, datum: a.datum || dflt, bron: pre + (i + 1) }, wie); });
    }
    return item;
  }
  function notaWeg(rec, fotoId) {
    const pre = 'nota-' + fotoId + '-', A = rec.acties;
    if (A && Array.isArray(A.opvolg)) A.opvolg = A.opvolg.filter(x => !(x && String(x.bron || '').startsWith(pre)));
    if (Array.isArray(rec.bezoek_notas)) rec.bezoek_notas = rec.bezoek_notas.filter(x => x && x.foto_id !== fotoId);
  }
  const ctxVan = rec => String((rec && (rec.bedrijf || rec.naam || (rec.klant && rec.klant.naam))) || '').slice(0, 80);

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
      let nota = null;
      if (label === 'nota') {
        try { const P = deps.personen ? await deps.personen(u) : []; nota = notaInDossier(rec, f, await leesNota(data, ctxVan(rec), P), u, false, P); }
        catch (e) { console.warn('[bezoek-fotos] nota lezen:', e.message); nota = { foto_id: f.id, leesbaar: false, verslag: [], acties: [], gegevens: [], onzeker: ['lezen mislukt: ' + e.message.slice(0, 120)], fout: true }; }
      }
      let kaart = null;
      if (label === 'visitekaartje') {   // v1.3.0
        try { kaart = kaartInDossier(rec, f, await leesKaart(data), u); }
        catch (e) { console.warn('[bezoek-fotos] visitekaartje lezen:', e.message); kaart = { foto_id: f.id, leesbaar: false, onzeker: ['lezen mislukt: ' + e.message.slice(0, 120)], fout: true }; }
      }
      deps.leadOpslaan(token, rec);
      console.log(`[bezoek-fotos] ${b.project_id} ${label} ${Math.round(f.bytes / 1024)} kB` + (kp ? ` · kenplaat uk ${kp.kortsluitspanning_pct} % · ${kp.vermogen_kva} kVA` : '') + (nota ? ` · nota ${nota.verslag.length} punten, ${nota.acties.length} acties` : ''));
      res.json({ ok: true, versie: VERSIE, foto: await metUrl(f), kenplaat: kp ? rec.transfo_kenplaat : undefined, nota: nota || undefined, kaart: kaart || undefined });
    } catch (e) { fout(res, e, 'foto'); }
  });

  app.get('/api/bezoek/fotos', async (req, res) => {
    try {
      const u = await deps.resolveUser(req); if (!u) return res.status(401).json({ ok: false, error: 'niet ingelogd' });
      const { rec } = await deps.bzRec(u, req.query.project_id);
      const L = Array.isArray(rec.fotos) ? rec.fotos.filter(f => !f.weg) : [];
      res.set('Cache-Control', 'no-store');
      res.json({ ok: true, versie: VERSIE, fotos: await Promise.all(L.map(metUrl)), kenplaat: rec.transfo_kenplaat || null, notas: Array.isArray(rec.bezoek_notas) ? rec.bezoek_notas : [], kaarten: Array.isArray(rec.visitekaartjes) ? rec.visitekaartjes : [],
        personen: (L.some(f => f.label === 'nota') && deps.personen) ? (await deps.personen(u)).map(p => ({ email: p.email, naam: p.naam })) : [] });
    } catch (e) { fout(res, e, 'fotos'); }
  });

  app.post('/api/bezoek/foto/weg', async (req, res) => {
    try {
      const u = await deps.resolveUser(req); if (!u) return res.status(401).json({ ok: false, error: 'niet ingelogd' });
      const b = req.body || {}, { token, rec } = await deps.bzRec(u, b.project_id);
      const f = (rec.fotos || []).find(x => x.id === b.id); if (!f) throw Object.assign(new Error('Foto niet gevonden.'), { status: 404 });
      f.weg = Date.now(); if (rec.transfo_kenplaat && rec.transfo_kenplaat.foto_id === f.id) rec.transfo_kenplaat = null;
      if (Array.isArray(rec.visitekaartjes)) rec.visitekaartjes = rec.visitekaartjes.filter(x => x && x.foto_id !== f.id);   // v1.3.0
      if (f.label === 'nota') notaWeg(rec, f.id);   // v1.1.0: acties van die nota mee weg (het logboekregeltje blijft als historiek)
      deps.leadOpslaan(token, rec); res.json({ ok: true });
    } catch (e) { fout(res, e, 'foto/weg'); }
  });

  app.post('/api/bezoek/foto/lees', async (req, res) => {
    try {
      const u = await deps.resolveUser(req); if (!u) return res.status(401).json({ ok: false, error: 'niet ingelogd' });
      if (teVeel('lees' + String(u.id || ''), 10, 600000)) return res.status(429).json({ ok: false, error: 'Even geduld.' });
      const b = req.body || {}, { token, rec } = await deps.bzRec(u, b.project_id);
      const f = (rec.fotos || []).find(x => x.id === b.id && !x.weg); if (!f) throw Object.assign(new Error('Foto niet gevonden.'), { status: 404 });
      const bin = await deps.downloadBin(f.pad);
      if (b.als === 'visitekaartje' || f.label === 'visitekaartje') {   // v1.3.0: ook een foto onder «Overig»
        if (f.label !== 'visitekaartje' && f.label !== 'overig') throw Object.assign(new Error('Enkel een foto onder «Overig» kan als visitekaartje gelezen worden.'), { status: 400 });
        f.label = 'visitekaartje'; const kaart = kaartInDossier(rec, f, await leesKaart(bin.toString('base64')), u); deps.leadOpslaan(token, rec); return res.json({ ok: true, kaart, foto: await metUrl(f) }); }
      if (f.label === 'nota') { const P = deps.personen ? await deps.personen(u) : []; const nota = notaInDossier(rec, f, await leesNota(bin.toString('base64'), ctxVan(rec), P), u, true, P); deps.leadOpslaan(token, rec); return res.json({ ok: true, nota }); }   // v1.1.0
      const kp = await leesKenplaat(bin.toString('base64')); kp.foto_id = f.id; kp.ts = Date.now();
      rec.transfo_kenplaat = kp; deps.leadOpslaan(token, rec); res.json({ ok: true, kenplaat: kp });
    } catch (e) { fout(res, e, 'foto/lees'); }
  });
  // v1.2.0: één actie van een nota toewijzen aan een collega of schrappen
  app.post('/api/bezoek/nota/actie', async (req, res) => {
    try {
      const u = await deps.resolveUser(req); if (!u) return res.status(401).json({ ok: false, error: 'niet ingelogd' });
      const b = req.body || {}, { token, rec } = await deps.bzRec(u, b.project_id);
      const n = (rec.bezoek_notas || []).find(x => x && x.foto_id === b.foto_id); const nr = +b.nr;
      const a = n && (n.acties || []).find(x => x && x.nr === nr); if (!a) throw Object.assign(new Error('Actie niet gevonden.'), { status: 404 });
      const bron = 'nota-' + n.foto_id + '-' + nr, A = rec.acties = (rec.acties && typeof rec.acties === 'object') ? rec.acties : {}; A.opvolg = Array.isArray(A.opvolg) ? A.opvolg : [];
      const o = A.opvolg.find(x => x && x.bron === bron);
      const wie = { naam: (deps.actieWie && deps.actieWie(u)) || String(u.email || ''), mail: String(u.email || '').toLowerCase() || null, bron: 'bezoek-nota' };
      if (b.weg) {
        A.opvolg = A.opvolg.filter(x => x !== o); a.weg = Date.now();
        if (deps.lbNoteer) deps.lbNoteer(rec, '📝 Actie uit nota geschrapt: ' + a.tekst, wie);
      } else {
        const em = String(b.voor_email || '').trim().toLowerCase(), P = deps.personen ? await deps.personen(u) : [];
        const p = P.find(x => x.email === em); if (!p) throw Object.assign(new Error('Die persoon kan van u geen actie krijgen (enkel collega\'s van hetzelfde bedrijf).'), { status: 403 });
        a.voor = { email: p.email, naam: p.naam, via: 'manueel' };
        if (o) { if (!o.voor || o.voor.email !== p.email) delete o.gezien; o.voor = { email: p.email, naam: p.naam }; if (a.wie && o.tekst.endsWith(' (' + a.wie + ')')) o.tekst = o.tekst.slice(0, -(a.wie.length + 3)); }
        else if (deps.lbOpvolg && !a.weg) deps.lbOpvolg(rec, { tekst: '📝 ' + a.tekst, voor: { email: p.email, naam: p.naam }, datum: a.datum || (deps.lbVandaag ? deps.lbVandaag(3) : null), bron }, wie);
      }
      deps.leadOpslaan(token, rec); res.json({ ok: true, nota: n });
    } catch (e) { fout(res, e, 'nota/actie'); }
  });
  console.log('[bezoek-fotos] v' + VERSIE + ' gemount');
};
