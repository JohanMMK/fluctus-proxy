'use strict';
// ─── ZONNESTUDIE (module solar-studie.js) ─────────────────────────────────────────────────────────────────────────
// v1.5.0 (Johan 30-11): ZONNESCAN-APP + LADEN ZONDER FACTUUR — POST /api/solar/laden (module laadscan.js): wagenpark ×
//   jaar 1–4, dag/nacht per type → kost zonder sturing, met sturing (spot) en met sturing + PV, % km van PV, % PV naar het net,
//   minimale aansluiting (loadfactor 30 %, logistiek 70 %). Tarief via de postcode (deps.laadTarief), voertuigen uit de EK-config.
//   naar-compas neemt ook het wagenpark en de laadresultaten mee.
// v1.19.0 (Johan 02-12): DRIETALIG + BOEKHOUDER — naar-compas neemt lang (nl|fr|en) mee naar het dossier, mail_bk (e-mail boekhouder)
//   komt op het dossier (rec.mail_boekhouder) en met {doel:'afrekening', verstuur:true} mailt de server de vraag zelf naar de boekhouder.
// v1.15.0 (Johan 30-11): ENERGIE-BEZOEK — POST /api/solar/bezoek (projectnummer bij de locatie), POST /api/solar/bezoek/staat
//   (scan-staat bij het project), GET /api/solar/projecten?q= (lijst voor de app), GET /api/solar/project/:pid (één project openen).
//   naar-compas {doel:'afrekening', project_id} gebruikt het bezoekproject.
// v1.14.0 (Johan 30-11): naar-compas met doel:'afrekening' → EK-dossier(s) + mailconcept naar de boekhouder (deps.afrekening): onderwerp
//   «Afrekeningsfacturen voor analyse — FLX-…», cc dossier@; de inbound koppelt het antwoord met de facturen aan het dossier.
// v1.13.0 (Johan 30-11): naar-compas met doel:'beterladen' → laadproject in Betere Lader (deps.naarBeterLader): wagens Y1–Y4,
//   zon + legplan, adviseur = eigenaar. De klant laadt in Betere Lader zijn afrekening op (jaarverbruik + toegangsvermogen).
// v1.12.0 (Johan 30-11): kaartbeeld tot 1 km: straal ≤ 175 m 0,5 m + maand/uur · ≤ 350 m 0,5 m jaarlagen · ≤ 500 m 1 m jaarlagen
//   (Google: straal ≤ pixel × 1000; boven 175 m geen maand-/uurlagen). Kost = 1 dakbeeld per scan, ongeacht de grootte.
// v1.11.0 (Johan 30-11): GROTE SITES — kaartbeeld tot 600 m: straal 175–300 m → view IMAGERY_AND_ANNUAL_FLUX_LAYERS (Google laat boven
//   175 m geen maand-/uurlagen toe; de app valt terug op jaarinstraling × maandaandeel, zonder uurschaduw), pixel 0,5 m.
// v1.10.0 (Johan 30-11): studie met zicht {s,w,n,e} (het kaartbeeld dat de adviseur vastlegde) → het dakbeeld dekt dat hele beeld:
//   midden = midden van het beeld, straal = halve breedte/hoogte + 5 m (20–175 m; boven 175 m geen maand-/uurlagen bij Google), pixel 0,5 m
//   boven 60 m. lagen.centrum gaat mee voor de overlay.
// v1.9.0 (Johan 30-11): legplan.beeldset (grijs dakbeeld JPEG + panelen in pixels + helling/richting + kWh/kWp per maand per paneel)
//   → EC-tab Legplan (dag laten lopen) en het rapport (middag januari / juli).
// v1.8.0 (Johan 30-11): naar-compas neemt het LEGPLAN mee (kWp, MWh, curve kWp→MWh, per dakvlak, panelen-geometrie) → server
//   bewaart het bij het dossier als PV-resultaat van de analyse (pv_legplan).
// v1.7.0 (Johan 30-11): SITE MET MEERDERE GEBOUWEN (boerderij, loodsen): studie met buren:true haalt het dakbeeld ruimer op
//   (straal = gebouw + 35 m, max 100 m) zodat de daken ernaast in het masker zitten; POST /api/solar/gebouwen { punten } geeft per
//   punt het dichtste Google-gebouw (buildingInsights, 30 dagen cache, ontdubbeld op naam). De app legt per gebouw een legplan en
//   telt de gebouwen die aan staan op tot één dak. Geen extra studie op de teller; enkel extra dakopzoekingen (Essentials).
// v1.6.0 (Johan 30-11): naar-compas met project_id = BESTAAND EK-dossier aanvullen (deps.koppelCompas); GET /api/solar/dossiers?q=
//   (zoeken op naam, enkel dossiers die de gebruiker mag openen); POST /api/solar/ec-teaser = indicatieve EK-analyse (deps.ecTeaser):
//   €/MWh nu / met zon + batterij en €/100 km nu / best case, zonder onbalans. De aannames blijven op de server.
// v1.4.0 (Johan 30-11): ZONNESCAN (smartphone, /apps/zonnescan.html):
//   - dataLayers view FULL_LAYERS (zelfde SKU Data Layers): extra tokens lagen.maand (monthlyFlux, 12 banden, 0,5 m) en
//     lagen.schaduw[12] (hourlyShade per maand, 24 banden × bitmasker per dag, 1 m) → instraling per uur en per maand.
//   - GET /api/solar/waarde-kwartier → waarde per MWh geïnjecteerd per KWARTIER × kalenderdag (96 × 365), drie varianten:
//     zonder sturing · sturing spot (afschakelen bij negatieve prijs) · sturing spot + onbalans (passieve respons).
//     Compact: Int16 base64 + schaal. Gecachet zolang de marktdata dezelfde is.
//   - POST /api/solar/naar-compas → nieuw Energie-Compas-dossier (adviseur = aanvrager) met de zonnescan (max. kWp op het
//     dak → pv_dak_kwp in EK, locatie, adres) — overdracht zoals de Betere Lader. deps.naarCompas (server.js).
// v1.3.0 (Johan 29-11): wie zijn gratis tegoed op heeft en geen betaalkaart heeft, krijgt NIETS meer (ook geen cijfers):
//   429 {error:'tegoed_op', kaart_nodig:true} vóór elke Google-opzoeking (ook niet uit de cache).
// v1.2.0 (Johan 29-11): TARIEF — 25 welkomststudies (eenmalig) + 5 gratis per maand per adviseur (met dakbeeld). Daarna
//   enkel voor wie een betaalkaart registreerde (module betaal-mollie.js): € 1 excl. btw per studie, maandelijks afgerekend.
//   Zonder kaart na het gratis tegoed: enkel de cijfers, geen dakbeeld, met de melding dat het gratis tegoed op is.
//   Elke betaalde opzoeking krijgt details.tarief = welkom | gratis | betalend | cijfers (cache = gratis, geen tarief).
//   ZONNESTUDIE_WELKOM (25) · ZONNESTUDIE_GRATIS_MAAND (5) · ZONNESTUDIE_TARIEF=0 = alles gratis (terugrol).
//   app.locals.zonnestudie.betalendTot(totIso) → {user_id: aantal betalende studies vóór die datum} (voor de afrekening).
// v1.1.0 (Johan 29-11): QUOTUM PER ADVISEUR — 5 nieuwe studies per dag (ZONNESTUDIE_DAG); daarna «➕ 5 extra vandaag»
//   (POST /api/solar/extra, onbeperkt herhaalbaar) zolang de adviseur deze maand onder 50 studies én 50 dakbeelden blijft
//   (ZONNESTUDIE_MAAND_ADVISEUR / ZONNESTUDIE_LAGEN_ADVISEUR). Aan 50 → «✉️ Meer aanvragen» (POST /api/solar/meer):
//   mail naar de beheerder met een link om extra studies voor deze maand toe te kennen (POST /api/solar/quotum, manager).
//   Telt enkel NIEUWE (betaalde) opzoekingen; een plek die al in de cache zit is gratis en telt niet. Managers onbeperkt.
//   GET /api/solar/teller → stand voor de pagina. Alles in app_activity_log (zonnestudie, _extra, _meer, _quotum).
// v1.0.0 (Johan 29-11): adviseur kiest een plek (eigen locatie, kaart of luchtfoto) → inschatting PV op het dichtste dak
//   met Google Solar API + waardering bij 100 % injectie, zonder en met sturing (spot + onbalans).
//
// POST /api/solar/studie { lat, lng, naam?, gemeente?, slug?, site_id?, bron? }   (Bearer = Supabase-sessie, toegang Lead Generator)
//   → { ok, gebouw:{…}, panelen:[[lat,lng,staand,seg,kwhDc],…], configs:[[n,kwhDc],…], segmenten:[…],
//       lagen:{ rgb, mask, flux, datum, kwaliteit } | null (tokens voor GET /api/solar/tif/:tok),
//       waarde:{ per_mwh:{ zonder, curtail, sturing }, heatmaps per MWh (24×365) }, teller }
// GET  /api/solar/tif/:tok  (Bearer) → GeoTIFF-bytes (sleutel blijft op de server)
// GET  /api/solar/status    (manager) → tellers + limieten
//
// Google:
//   - buildingInsights:findClosest (SKU Building Insights, Essentials: 10.000 gratis/maand, daarna $10/1.000).
//     Geheugen-cache 30 dagen per plek (± 10 m). NOT_FOUND = gratis.
//   - dataLayers:get, view IMAGERY_AND_ANNUAL_FLUX_LAYERS (SKU Data Layers, Enterprise: 1.000 gratis/maand, daarna
//     $75/1.000). De GeoTIFF-links verlopen na ± 1 u → cache 50 min. Downloads via de server (sleutel nooit in de browser).
// Waardering: zelfde motor als de injectie-optimalisatie (SolarActive) — _analyseerInjectieOptimalisatie met de
//   marktdata (spot day-ahead + onbalans per kwartier, typische zonnecurve). Lineair in het volume → één keer per MWh
//   berekend en gecachet; de pagina schaalt mee met het gekozen aantal panelen.
//   zonder sturing = alles injecteren aan spot − afslag · met sturing = afschakelen bij negatieve injectieprijs +
//   nomineren/bijsturen op de onbalans (passieve respons, imbalance settlement).
//
// ENV: GOOGLE_PLACES_KEY (terugval GOOGLE_MAPS_KEY) · ZONNESTUDIE_DAG (per adviseur per dag, nieuwe plekken, standaard 5;
//   managers onbeperkt) · ZONNESTUDIE_EXTRA (5 per klik) · ZONNESTUDIE_MAAND_ADVISEUR / ZONNESTUDIE_LAGEN_ADVISEUR (50) · ZONNESTUDIE_LAGEN_MAAND (dataLayers per maand, standaard 900) · ZONNESTUDIE_INZICHT_MAAND
//   (buildingInsights per maand, standaard 5.000) · ZONNESTUDIE=0 zet de functie uit · ZONNESTUDIE_AC (DC→AC, 0,85).

const VERSIE = '1.25.1';   // 1.25.1 (29-12): beeldset.rest bewaren · 1.25.0 (29-12): legplan — daktype per dakvlak (dakvlakken[].daktype/acro/omtrek) en lijnen-sleutels paneel|ow/h|daktype (Bezoek 3.48.0, plaatsingsmodel ECS) · 1.24.1 (27-12): legplan.lijnen (per volle lijn de aantallen per paneeltype en daktype) · 1.24.0 (27-12): legplan.types (per paneeltype) + dakvlakken[].paneel/paneel_naam + paneel.k (Bezoek 3.46.0, paneel per dakvlak) ·   // 1.23.0 (12-12): legplan.maand (maandverdeling Google Solar) + beeldset.geo (hoeken van het beeld) ·   // 1.22.0 (02-12): POST /api/solar/ean-foto (EAN inlezen met een foto) ·   // 1.21.0 (02-12): afrekening via het Bezoek op vier manieren (route boekhouder|klant|foto|ean) + POST /api/solar/afrekening-bestanden ·   // 1.20.0 (02-12): batterij + ec-teaser krijgen piek_kva en cabine_kva (Flex in het Bezoek) · 1.19.0 (02-12): naar-compas krijgt lang (nl|fr|en), mail_bk (e-mail boekhouder) en verstuur (afrekening: de server mailt de boekhouder zelf) · 1.18.0 (01-12): POST /api/solar/studie {cijfers:true} = enkel max. kWp uit buildingInsights, geen beeldlagen (dakscan-knop in Energie-Compas) · 1.17.0 (01-12): ec-teaser + naar-compas krijgen net (LS/MS) en cabine mee
// was 1.16.0;   // 1.16.0 (01-12): POST /api/solar/batterij (deps.batterij) + GET /api/solar/cabines (deps.cabines) — Energie-Bezoek batterij en MS-cabines
const APP_ID = 'gemeenteplan';
const DAG30 = 30 * 24 * 3600 * 1000;
const LAGEN_TTL = 50 * 60 * 1000;

module.exports = function mountZonnestudie(app, deps) {
  const { sbRest, isManager, resolveUser } = deps;
  const doFetch = deps.fetch || ((u, o) => fetch(u, o));
  const markt = deps.markt || (() => null);
  const injectie = deps.injectie;

  const key = () => process.env.GOOGLE_PLACES_KEY || process.env.GOOGLE_MAPS_KEY || '';
  const num = (n, d) => { const v = parseInt(process.env[n], 10); return isFinite(v) && v >= 0 ? v : d; };
  const dagMax = () => num('ZONNESTUDIE_DAG', 5);
  const extraStap = () => num('ZONNESTUDIE_EXTRA', 5);
  const maandAdv = () => num('ZONNESTUDIE_MAAND_ADVISEUR', 50);
  const lagenAdv = () => num('ZONNESTUDIE_LAGEN_ADVISEUR', 50);
  const welkomMax = () => num('ZONNESTUDIE_WELKOM', 25);
  const gratisMaand = () => num('ZONNESTUDIE_GRATIS_MAAND', 5);
  const tariefAan = () => String(process.env.ZONNESTUDIE_TARIEF || '1') !== '0';
  const lagenMax = () => num('ZONNESTUDIE_LAGEN_MAAND', 900);
  const inzichtMax = () => num('ZONNESTUDIE_INZICHT_MAAND', 5000);
  const uit = () => String(process.env.ZONNESTUDIE || '1') === '0';
  const AC = () => { const v = parseFloat(process.env.ZONNESTUDIE_AC); return v > 0.5 && v <= 1 ? v : 0.85; };

  const BI = new Map(), DL = new Map(), TOK = new Map();
  const TEL = { lagen: 0, inzicht: 0, dag: {}, extra: {}, mStud: {}, mLagen: {}, quotum: {}, welkom: {}, gratis: {}, betalend: {}, maandKey: '', dagKey: '', geladen: false, laden: null };
  function nuBrussel() { const s = new Date().toLocaleString('sv-SE', { timeZone: 'Europe/Brussels' }); return { dag: s.slice(0, 10), maand: s.slice(0, 7) }; }
  async function tellersLaden() {
    const n = nuBrussel();
    if (TEL.maandKey !== n.maand) { TEL.maandKey = n.maand; TEL.geladen = false; }
    if (TEL.dagKey !== n.dag) { TEL.dagKey = n.dag; TEL.dag = {}; TEL.extra = {}; TEL.geladen = false; }
    if (TEL.geladen) return;
    if (!TEL.laden) TEL.laden = (async () => {
      let lagen = 0, inzicht = 0; const dag = {}, extra = {}, mStud = {}, mLagen = {}, quotum = {}, welkom = {}, gratis = {}, betalend = {};
      try { // welkomststudies: over alle maanden heen
        const w = await sbRest(`app_activity_log?app_id=eq.${APP_ID}&actie=eq.zonnestudie&details->>tarief=eq.welkom&select=user_id&limit=50000`) || [];
        for (const r of w) welkom[r.user_id] = (welkom[r.user_id] || 0) + 1;
      } catch (e) { console.warn('[zonnestudie] welkom laden faalde:', e.message); }
      try {
        const van = new Date(n.maand + '-01T00:00:00+01:00').toISOString();
        const rijen = await sbRest(`app_activity_log?app_id=eq.${APP_ID}&actie=in.(zonnestudie,zonnestudie_extra,zonnestudie_quotum)&ts=gte.${encodeURIComponent(van)}&select=user_id,ts,actie,details&limit=20000`) || [];
        for (const r of rijen) {
          const d = r.details || {}, uid = r.user_id;
          const rd = new Date(r.ts).toLocaleString('sv-SE', { timeZone: 'Europe/Brussels' }).slice(0, 10);
          if (r.actie === 'zonnestudie_extra') { if (rd === n.dag) extra[uid] = (extra[uid] || 0) + 1; continue; }
          if (r.actie === 'zonnestudie_quotum') { if (d.voor) quotum[d.voor] = (quotum[d.voor] || 0) + (+d.extra || 0); continue; }
          if (d.lagen_betaald) { lagen++; mLagen[uid] = (mLagen[uid] || 0) + 1; }
          if (d.inzicht_betaald) inzicht++;
          if (d.lagen_betaald || d.inzicht_betaald) { mStud[uid] = (mStud[uid] || 0) + 1; if (rd === n.dag) dag[uid] = (dag[uid] || 0) + 1; }
          if (d.tarief === 'gratis') gratis[uid] = (gratis[uid] || 0) + 1;
          if (d.tarief === 'betalend') betalend[uid] = (betalend[uid] || 0) + 1;
        }
      } catch (e) { console.warn('[zonnestudie] tellers laden faalde:', e.message); }
      TEL.lagen = lagen; TEL.inzicht = inzicht; TEL.dag = dag; TEL.extra = extra; TEL.mStud = mStud; TEL.mLagen = mLagen; TEL.quotum = quotum; TEL.welkom = welkom; TEL.gratis = gratis; TEL.betalend = betalend; TEL.geladen = true;
    })().finally(() => { TEL.laden = null; });
    await TEL.laden;
  }
  // stand van één adviseur
  function stand(u, mgr) {
    const id = u.id, q = TEL.quotum[id] || 0;
    const t = { dag: TEL.dag[id] || 0, dag_max: dagMax() + extraStap() * (TEL.extra[id] || 0), extra_vandaag: TEL.extra[id] || 0,
                maand: TEL.mStud[id] || 0, maand_max: maandAdv() + q, dakbeelden: TEL.mLagen[id] || 0, dakbeelden_max: lagenAdv() + q, manager: !!mgr };
    t.maand_vol = !mgr && ((t.maand_max && t.maand >= t.maand_max) || (t.dakbeelden_max && t.dakbeelden >= t.dakbeelden_max));
    t.dag_vol = !mgr && t.dag_max > 0 && t.dag >= t.dag_max;
    t.kan_extra = t.dag_vol && !t.maand_vol;
    t.tarief_aan = tariefAan() && !mgr;
    t.welkom_rest = Math.max(0, welkomMax() - (TEL.welkom[id] || 0)); t.welkom_max = welkomMax();
    t.gratis_rest = Math.max(0, gratisMaand() - (TEL.gratis[id] || 0)); t.gratis_maand = gratisMaand();
    t.betalend_maand = TEL.betalend[id] || 0;
    if (mgr) { t.dag_max = null; t.maand_max = null; t.dakbeelden_max = null; }
    return t;
  }
  async function tariefVoor(u, mgr) {
    if (mgr || !tariefAan()) return mgr ? 'manager' : 'gratis';
    if ((TEL.welkom[u.id] || 0) < welkomMax()) return 'welkom';
    if ((TEL.gratis[u.id] || 0) < gratisMaand()) return 'gratis';
    const bt = app.locals && app.locals.betaal;
    if (bt && await bt.actief(u.id)) return 'betalend';
    return 'cijfers';
  }
  function kaartMelding() {
    const bt = app.locals && app.locals.betaal, p = bt && bt.prijs ? bt.prijs() : 1;
    return `Uw gratis zonnestudies zijn op (${welkomMax()} welkom + ${gratisMaand()} per maand). ` +
      (bt && bt.aan() ? `Registreer een betaalkaart om verder te gaan: € ${p.toFixed(2).replace('.', ',')} excl. btw per studie, maandelijks afgerekend.` : 'Betalen met kaart is binnenkort beschikbaar; vraag intussen meer studies aan uw manager.');
  }
  function weiger(u, mgr) {
    const t = stand(u, mgr);
    if (t.maand_vol) return { status: 429, body: { ok: false, error: 'maandlimiet_adviseur', kan_meer_vragen: true, teller: t,
      melding: `U zit aan ${t.maand_max} zonnestudies of dakbeelden deze maand. Meer nodig? Vraag het aan — we nemen contact met u op.` } };
    if (t.dag_vol) return { status: 429, body: { ok: false, error: 'daglimiet', kan_extra: true, teller: t,
      melding: `U deed vandaag al ${t.dag} nieuwe zonnestudies. Nog ${extraStap()} extra nodig vandaag? Eén klik.` } };
    return null;
  }
  function cGet(m, k, ttl) { const h = m.get(k); if (!h) return null; if (Date.now() - h.t > ttl) { m.delete(k); return null; } return h.v; }
  function cSet(m, k, v, max) { if (m.size >= (max || 3000)) m.delete(m.keys().next().value); m.set(k, { t: Date.now(), v }); }
  function afstand(aLat, aLon, bLat, bLon) {
    const R = 6371000, t = Math.PI / 180, dLa = (bLat - aLat) * t, dLo = (bLon - aLon) * t;
    const h = Math.sin(dLa / 2) ** 2 + Math.cos(aLat * t) * Math.cos(bLat * t) * Math.sin(dLo / 2) ** 2;
    return Math.round(2 * R * Math.asin(Math.sqrt(h)));
  }
  const r5 = x => Math.round(x * 1e6) / 1e6;

  // ── buildingInsights (dichtste gebouw) → compacte vorm voor de pagina
  async function gebouwOphalen(k, lat, lng) {
    for (const q of ['HIGH', 'MEDIUM', 'LOW']) {
      const u = `https://solar.googleapis.com/v1/buildingInsights:findClosest?location.latitude=${lat}&location.longitude=${lng}&requiredQuality=${q}&key=${k}`;
      const r = await doFetch(u);
      if (r.status === 404) continue;
      if (!r.ok) throw new Error(`buildingInsights HTTP ${r.status}: ${(await r.text()).slice(0, 200)}`);
      const j = await r.json();
      const sp = j.solarPotential || {};
      const panelen = (sp.solarPanels || []).map(p => [r5(p.center.latitude), r5(p.center.longitude), p.orientation === 'PORTRAIT' ? 1 : 0, p.segmentIndex || 0, Math.round((+p.yearlyEnergyDcKwh || 0) * 10) / 10]);
      const cf = (sp.solarPanelConfigs || []).map(c => [+c.panelsCount || 0, Math.round(+c.yearlyEnergyDcKwh || 0)]);
      const segmenten = (sp.roofSegmentStats || []).map(s => ({ azimut: Math.round(+s.azimuthDegrees || 0), helling: Math.round(+s.pitchDegrees || 0),
        m2: Math.round((s.stats && +s.stats.areaMeters2) || 0), lat: s.center ? r5(s.center.latitude) : null, lng: s.center ? r5(s.center.longitude) : null }));
      const c = j.center || {}, d = j.imageryDate || {}, bb = j.boundingBox || {};
      return {
        gevonden: panelen.length > 0, betaald: true, kwaliteit: j.imageryQuality || q, naam: j.name || null,
        centrum: c.latitude != null ? [r5(c.latitude), r5(c.longitude)] : null,
        kader: bb.sw ? [[r5(bb.sw.latitude), r5(bb.sw.longitude)], [r5(bb.ne.latitude), r5(bb.ne.longitude)]] : null,
        afstand_m: c.latitude != null ? afstand(lat, lng, c.latitude, c.longitude) : null,
        beeld: d.year ? `${d.year}-${String(d.month || 1).padStart(2, '0')}` : null,
        paneel_w: +sp.panelCapacityWatts || 400, paneel_h_m: +sp.panelHeightMeters || 1.879, paneel_b_m: +sp.panelWidthMeters || 1.045,
        paneel_levensduur: +sp.panelLifetimeYears || 20,
        dak_m2: sp.wholeRoofStats ? Math.round(+sp.wholeRoofStats.areaMeters2 || 0) : null,
        zonuren_max: sp.maxSunshineHoursPerYear != null ? Math.round(+sp.maxSunshineHoursPerYear) : null,
        panelen, configs: cf, segmenten,
      };
    }
    return { gevonden: false, betaald: false };
  }

  // ── dataLayers (luchtfoto, dakmasker, jaarlijkse instraling) → tokens voor de proxy
  async function lagenOphalen(k, g, buren, zicht) {
    let c = g.centrum; if (!c) return null;
    let rad = 40;
    if (g.kader) { const [[sLa, sLo], [nLa, nLo]] = g.kader; rad = afstand(sLa, sLo, nLa, nLo) / 2 + (buren ? 35 : 8); }   // v1.7.0: buren → ruimer
    if (zicht) { const radG = rad, cg = c; c = [r5((zicht.s + zicht.n) / 2), r5((zicht.w + zicht.e) / 2)];   // v1.10.0: het kaartbeeld, en minstens het gebouw + 35 m
      rad = Math.max(Math.max(afstand(zicht.s, c[1], zicht.n, c[1]), afstand(c[0], zicht.w, c[0], zicht.e)) / 2 + 5, afstand(c[0], c[1], cg[0], cg[1]) + radG); }
    rad = Math.max(20, Math.min(zicht ? 500 : 100, Math.round(rad)));
    const pix = rad > 350 ? 1.0 : (rad > 60 ? 0.5 : 0.25), view = rad > 175 ? 'IMAGERY_AND_ANNUAL_FLUX_LAYERS' : 'FULL_LAYERS';   // v1.12.0
    for (const q of ['HIGH', 'MEDIUM', 'LOW']) {
      const u = `https://solar.googleapis.com/v1/dataLayers:get?location.latitude=${c[0]}&location.longitude=${c[1]}&radiusMeters=${rad}&view=${view}&requiredQuality=${q}&pixelSizeMeters=${pix}&key=${k}`;
      const r = await doFetch(u);
      if (r.status === 404) continue;
      if (!r.ok) throw new Error(`dataLayers HTTP ${r.status}: ${(await r.text()).slice(0, 200)}`);
      const j = await r.json();
      const d = j.imageryDate || {};
      const tok = url => { if (!url) return null; const t = require('crypto').randomBytes(12).toString('hex'); TOK.set(t, { url, t: Date.now() }); return t; };
      return { rgb: tok(j.rgbUrl), mask: tok(j.maskUrl), flux: tok(j.annualFluxUrl), straal_m: rad, pixel_m: pix, centrum: c,
               maand: tok(j.monthlyFluxUrl), schaduw: Array.isArray(j.hourlyShadeUrls) && j.hourlyShadeUrls.length === 12 ? j.hourlyShadeUrls.map(tok) : null,   // v1.4.0
               datum: d.year ? `${d.year}-${String(d.month || 1).padStart(2, '0')}` : null, kwaliteit: j.imageryQuality || q, betaald: true };
    }
    return null;
  }

  // ── waardering per MWh geïnjecteerd (zelfde motor als SolarActive), gecachet zolang de marktdata dezelfde is
  let WAARDE = null;
  function waardePerMwh() {
    const M = markt();
    if (!M || !Array.isArray(M.spot_q) || !M.spot_q.length || typeof injectie !== 'function') return null;
    const sleutel = `${M.van}|${M.tot}|${M.spot_q.length}`;
    if (WAARDE && WAARDE.sleutel === sleutel) return WAARDE.v;
    const REF = 100; // MWh — lineair, daarna per MWh
    const a = injectie(M, { pv_kwp: REF * 1000 / 900, injectie_mwh_jaar: REF, afname_mwh_jaar: 0 });
    const o = a.opbrengst_jaar || {}, h = a.heatmaps || {};
    const per = x => Math.round((x || 0) / REF * 100) / 100;
    const N = (h.uren || 24) * (h.dagen || 365);
    const zonder = new Array(N), met = new Array(N);
    for (let i = 0; i < N; i++) {
      const b = (h.netto_injectie_eur || [])[i] || 0;
      zonder[i] = Math.round(b / REF * 1e4) / 1e4;
      met[i] = Math.round((b + ((h.bespaard_curtail_eur || [])[i] || 0) + ((h.verdiend_onbalans_eur || [])[i] || 0)) / REF * 1e4) / 1e4;
    }
    // productie-heatmap (kWh per MWh/jaar) uit dezelfde zonnecurve (2025-kalender, kwartieren)
    const sn = (M.solar_norm && M.solar_norm.length === 35040) ? M.solar_norm : null;
    const prod = new Array(N).fill(0);
    if (sn) {
      let s = 0; for (let i = 0; i < 35040; i++) s += +sn[i] || 0;
      for (let i = 0; i < 35040; i++) { const dag = Math.floor(i / 96), uur = Math.floor((i % 96) / 4); if (dag < 365) prod[uur * 365 + dag] += (+sn[i] || 0) / (s || 1) * 1000; }
      for (let i = 0; i < N; i++) prod[i] = Math.round(prod[i] * 1000) / 1000;
    }
    const v = {
      per_mwh: { zonder: per(o.vandaag_spot_eur), curtail: per(o.met_curtail_eur), sturing: per(o.met_curtail_onbalans_eur) },
      afslag_eur_mwh: a.payback ? a.payback.injectie_afslag_eur_mwh : null,
      periode: a.periode ? { van: a.periode.van, tot: a.periode.tot } : null,
      heatmaps: { uren: h.uren || 24, dagen: h.dagen || 365, productie_kwh: prod, zonder_eur: zonder, sturing_eur: met },
    };
    WAARDE = { sleutel, v };
    return v;
  }

  async function gebruiker(req) {
    const lg = app.locals && app.locals.leadgen;
    if (lg && lg.gebruiker) return lg.gebruiker(req);
    const u = await resolveUser(req);
    return u ? { u, mgr: isManager(u) } : { status: 401, error: 'niet_ingelogd' };
  }
  const esc = s => String(s == null ? '' : s).replace(/[&<>"]/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]));
  async function logRijActie(u, actie, details) {
    const lg = app.locals && app.locals.leadgen;
    try {
      if (lg && lg.log) return await lg.log(u, details, null, actie);
      await sbRest('app_activity_log', { method: 'POST', headers: { Prefer: 'return=minimal' }, body: { user_id: u.id, app_id: APP_ID, actie, details } });
    } catch (e) { console.warn('[zonnestudie] log faalde:', e.message); }
  }
  async function logRij(u, details, naam) {
    const lg = app.locals && app.locals.leadgen;
    try {
      if (lg && lg.log) return await lg.log(u, details, naam, 'zonnestudie');
      await sbRest('app_activity_log', { method: 'POST', headers: { Prefer: 'return=minimal' }, body: { user_id: u.id, app_id: APP_ID, actie: 'zonnestudie', klant_naam: naam || null, details } });
    } catch (e) { console.warn('[zonnestudie] log faalde:', e.message); }
  }

  app.post('/api/solar/studie', async (req, res) => {
    try {
      const g0 = await gebruiker(req);
      if (!g0.u) return res.status(g0.status || 401).json({ ok: false, error: g0.error || 'niet_ingelogd' });
      const u = g0.u, mgr = g0.mgr;
      if (uit()) return res.status(503).json({ ok: false, error: 'uitgeschakeld', melding: 'De zonnestudie staat tijdelijk uit.' });
      const k = key(); if (!k) return res.status(503).json({ ok: false, error: 'geen_key', melding: 'Google-sleutel ontbreekt op de server.' });
      const b = req.body || {};
      const lat = +b.lat, lng = +b.lng;
      if (!isFinite(lat) || !isFinite(lng) || lat < 49.4 || lat > 51.6 || lng < 2.4 || lng > 6.5) return res.status(400).json({ ok: false, error: 'coordinaten_buiten_belgie', melding: 'Kies een plek in België.' });
      await tellersLaden();
      const biKey = `${lat.toFixed(4)},${lng.toFixed(4)}`;
      let gb = cGet(BI, biKey, DAG30), biCache = !!gb, biBetaald = false, tarief = null, kaartNodig = false;
      const nee = () => weiger(u, mgr);
      if (!mgr && tariefAan() && (await tariefVoor(u, mgr)) === 'cijfers')
        return res.status(429).json({ ok: false, versie: VERSIE, error: 'tegoed_op', kaart_nodig: true, melding: kaartMelding(), teller: stand(u, mgr) });
      if (!gb) {
        const w0 = nee(); if (w0) return res.status(w0.status).json(Object.assign({ versie: VERSIE }, w0.body));
        if (inzichtMax() && TEL.inzicht >= inzichtMax()) return res.status(429).json({ ok: false, error: 'maandlimiet', melding: `Maandlimiet van ${inzichtMax()} dakopzoekingen bereikt (ZONNESTUDIE_INZICHT_MAAND).` });
        tarief = await tariefVoor(u, mgr);
        try { gb = await gebouwOphalen(k, lat, lng); } catch (e) { console.warn('[zonnestudie] gebouw:', e.message); return res.status(502).json({ ok: false, error: 'google_fout', melding: 'Google gaf een fout bij het dak. Probeer later opnieuw.' }); }
        biBetaald = !!gb.betaald; if (biBetaald) TEL.inzicht++;
        cSet(BI, biKey, gb);
      }
      if (!gb.gevonden) {
        await logRij(u, { lat: r5(lat), lng: r5(lng), gevonden: false, inzicht_betaald: biBetaald, cache: biCache, bron: b.bron || 'kaart' }, b.naam || b.gemeente);
        return res.json({ ok: true, versie: VERSIE, gevonden: false, melding: 'Google heeft voor deze plek geen dakgegevens. Klik op een ander gebouw.' });
      }
      // lagen (luchtfoto + instraling)
      let lagen = null, lagenBetaald = false, lagenMelding = null;
      const buren = !!b.buren;
      let zicht = null; try { const z0 = b.zicht; if (z0 && [z0.s, z0.w, z0.n, z0.e].every(v => isFinite(+v))) { const zz = { s: +z0.s, w: +z0.w, n: +z0.n, e: +z0.e };
        if (zz.n > zz.s && zz.e > zz.w && zz.n - zz.s < 0.02 && zz.e - zz.w < 0.03 && lat >= zz.s && lat <= zz.n && lng >= zz.w && lng <= zz.e) zicht = zz; } } catch (e) {}
      const dlKey = (gb.naam || biKey) + (buren ? '|buren' : '') + (zicht ? '|z' + [zicht.s, zicht.w, zicht.n, zicht.e].map(v => v.toFixed(4)).join(',') : '');
      let dlHit = cGet(DL, dlKey, LAGEN_TTL);
      if (dlHit && !Object.prototype.hasOwnProperty.call(dlHit, 'maand') && b.vol) dlHit = null;   // v1.4.0: oude cache zonder maandlagen
      if (b.cijfers) { /* v1.18.0: dakscan vanuit Energie-Compas — enkel buildingInsights (max. kWp), geen beeldlagen */ }
      else if (dlHit) lagen = Object.assign({}, dlHit, { betaald: false, cache: true });
      else if (lagenMax() && TEL.lagen >= lagenMax()) lagenMelding = `Maandlimiet van ${lagenMax()} dakbeelden bereikt — enkel de cijfers.`;
      else if (biCache && nee()) lagenMelding = nee().body.melding + ' (Enkel de cijfers.)';
      else if ((tarief || (tarief = await tariefVoor(u, mgr))) === 'cijfers') { lagenMelding = kaartMelding(); kaartNodig = true; }
      else {
        try { lagen = await lagenOphalen(k, gb, buren, zicht); } catch (e) { console.warn('[zonnestudie] lagen:', e.message); lagenMelding = 'Dakbeeld niet beschikbaar (Google-fout).'; }
        if (lagen) { lagenBetaald = true; TEL.lagen++; cSet(DL, dlKey, lagen, 500); }
        else if (!lagenMelding) lagenMelding = 'Google heeft voor dit dak geen beeldlagen.';
      }
      if (biBetaald || lagenBetaald) { TEL.dag[u.id] = (TEL.dag[u.id] || 0) + 1; TEL.mStud[u.id] = (TEL.mStud[u.id] || 0) + 1; }
      if (lagenBetaald) TEL.mLagen[u.id] = (TEL.mLagen[u.id] || 0) + 1;
      const betaald = biBetaald || lagenBetaald;
      if (betaald && tarief === 'welkom') TEL.welkom[u.id] = (TEL.welkom[u.id] || 0) + 1;
      if (betaald && tarief === 'gratis') TEL.gratis[u.id] = (TEL.gratis[u.id] || 0) + 1;
      if (betaald && tarief === 'betalend') TEL.betalend[u.id] = (TEL.betalend[u.id] || 0) + 1;
      const w = waardePerMwh();
      const maxCfg = gb.configs.length ? gb.configs[gb.configs.length - 1] : [gb.panelen.length, gb.panelen.reduce((a, p) => a + p[4], 0)];
      const kwp = Math.round(maxCfg[0] * gb.paneel_w / 100) / 10, mwh = Math.round(maxCfg[1] * AC() / 100) / 10;
      await logRij(u, { lat: r5(lat), lng: r5(lng), gevonden: true, kwp, mwh, afstand_m: gb.afstand_m,
        inzicht_betaald: biBetaald, lagen_betaald: lagenBetaald, cache: biCache, bron: b.bron || 'kaart', tarief: betaald ? tarief : 'cache',
        site: b.naam ? String(b.naam).slice(0, 200) : null, site_id: b.site_id ? String(b.site_id).slice(0, 80) : null,
        slug: b.slug ? String(b.slug).slice(0, 80) : null, gemeente: b.gemeente ? String(b.gemeente).slice(0, 80) : null }, b.naam || b.gemeente);
      res.json({ ok: true, versie: VERSIE, gevonden: true, ac_factor: AC(),
        gebouw: Object.assign({}, gb, { panelen: undefined, configs: undefined, segmenten: undefined }),
        panelen: gb.panelen, configs: gb.configs, segmenten: gb.segmenten,
        max: { panelen: maxCfg[0], kwp, mwh_jaar: mwh },
        lagen, lagen_melding: lagenMelding, kaart_nodig: kaartNodig, tarief: betaald ? tarief : 'cache', waarde: w,
        teller: Object.assign(stand(u, mgr), { cache: biCache }) });
    } catch (e) { console.warn('[zonnestudie]', e.message); res.status(500).json({ ok: false, error: 'fout', melding: e.message }); }
  });

  // ── v1.4.0: waarde per kwartier × dag (96 × 365) per MWh geïnjecteerd, drie varianten, compact
  let WQ = null;
  function waardeKwartier() {
    const M = markt();
    if (!M || !Array.isArray(M.spot_q) || !M.spot_q.length || typeof injectie !== 'function') return null;
    const sleutel = `${M.van}|${M.tot}|${M.spot_q.length}`;
    if (WQ && WQ.sleutel === sleutel) return WQ.v;
    const REF = 100;
    const a = injectie(M, { pv_kwp: REF * 1000 / 900, injectie_mwh_jaar: REF, afname_mwh_jaar: 0, heatmap_kwartier: true });
    const o = a.opbrengst_jaar || {}, h = a.heatmaps || {}, U = h.uren || 24, D = h.dagen || 365, N = U * D;
    const z = new Float64Array(N), sp = new Float64Array(N), st = new Float64Array(N);
    for (let i = 0; i < N; i++) {
      const b0 = +((h.netto_injectie_eur || [])[i] || 0), c = +((h.bespaard_curtail_eur || [])[i] || 0), on = +((h.verdiend_onbalans_eur || [])[i] || 0);
      z[i] = b0 / REF; sp[i] = (b0 + c) / REF; st[i] = (b0 + c + on) / REF;
    }
    const pak = (arr) => { let mx = 0; for (let i = 0; i < arr.length; i++) { const v = Math.abs(arr[i]); if (v > mx) mx = v; }
      const sch = mx > 0 ? mx / 32000 : 1, q = new Int16Array(arr.length);
      for (let i = 0; i < arr.length; i++) q[i] = Math.round(arr[i] / sch);
      return { schaal: sch, b64: Buffer.from(q.buffer).toString('base64') }; };
    const per = x => Math.round((x || 0) / REF * 100) / 100;
    const v = { uren: U, dagen: D, per_kwartier: U === 96,
      per_mwh: { zonder: per(o.vandaag_spot_eur), curtail: per(o.met_curtail_eur), sturing: per(o.met_curtail_onbalans_eur) },
      afslag_eur_mwh: a.payback ? a.payback.injectie_afslag_eur_mwh : null,
      periode: a.periode ? { van: a.periode.van, tot: a.periode.tot } : (M.van ? { van: M.van, tot: M.tot } : null),
      zonder: pak(z), spot: pak(sp), sturing: pak(st) };
    WQ = { sleutel, v };
    return v;
  }
  app.get('/api/solar/waarde-kwartier', async (req, res) => {
    try {
      const g0 = await gebruiker(req);
      if (!g0.u) return res.status(g0.status || 401).json({ ok: false, error: g0.error || 'niet_ingelogd' });
      const v = waardeKwartier();
      if (!v) return res.status(503).json({ ok: false, error: 'geen_markt', melding: 'Marktdata nog niet geladen op de server.' });
      res.set('cache-control', 'private, max-age=3600');
      res.json(Object.assign({ ok: true, versie: VERSIE }, v));
    } catch (e) { console.warn('[zonnestudie] waarde-kwartier:', e.message); res.status(500).json({ ok: false, error: 'fout', melding: e.message }); }
  });

  // ── v1.5.0: laden zonder factuur (laadscan.js)
  const laadscan = require('./laadscan.js');
  let EVC = null;
  async function evConfig() { if (EVC && Date.now() - EVC.t < 600000) return EVC.v; let v = null; try { v = deps.evConfig ? await deps.evConfig() : null; } catch (e) {} EVC = { t: Date.now(), v }; return v; }
  app.post('/api/solar/laden', async (req, res) => {
    try {
      const g0 = await gebruiker(req);
      if (!g0.u) return res.status(g0.status || 401).json({ ok: false, error: g0.error || 'niet_ingelogd' });
      const M = markt(); if (!M || !Array.isArray(M.spot_q) || !M.spot_q.length) return res.status(503).json({ ok: false, error: 'geen_markt', melding: 'Marktdata nog niet geladen op de server.' });
      const b = req.body || {}, cfg = await evConfig();
      let tarief = null, geschat = false;
      const lt = (sp) => { try { return deps.laadTarief ? deps.laadTarief(String(b.adres || ''), sp) : null; } catch (e) { return null; } };
      tarief = lt('LS'); if (!tarief) { tarief = deps.laadTarief ? (() => { try { return deps.laadTarief('2000', 'LS'); } catch (e) { return null; } })() : null; geschat = true; }
      const ctx = { markt: M, evTypes: cfg && cfg.ev_types, diesel_eur_l: cfg && cfg.diesel_eur_l, tarief, tarief_geschat: geschat, tariefVar: require('./bl-ruimte.js').tariefVar, afslag: 11 };
      let r = laadscan.bereken(b, ctx);
      const maxKva = Math.max(0, ...r.jaren.map(j => +j.aansluiting_kva || 0));
      if (maxKva >= 250) { const tm = lt('MS') || (deps.laadTarief ? deps.laadTarief('2000', 'MS') : null); if (tm) { ctx.tarief = tm; r = laadscan.bereken(b, ctx); } }
      res.json(Object.assign({ ok: true, versie: VERSIE }, r));
    } catch (e) { console.warn('[zonnestudie] laden:', e.message); res.status(500).json({ ok: false, error: 'fout', melding: e.message }); }
  });

  // ── v1.4.0: overdracht naar Energie-Compas (nieuw dossier, adviseur = aanvrager)
  app.post('/api/solar/naar-compas', async (req, res) => {
    try {
      const g0 = await gebruiker(req);
      if (!g0.u) return res.status(g0.status || 401).json({ ok: false, error: g0.error || 'niet_ingelogd' });
      if (typeof deps.naarCompas !== 'function') return res.status(503).json({ ok: false, error: 'niet_beschikbaar', melding: 'Overdracht naar Energie-Compas is niet beschikbaar.' });
      const b = req.body || {}, n = (x, lo, hi) => { if (x == null || x === '') return null; const v = +x; return isFinite(v) ? Math.max(lo, Math.min(hi, v)) : null; };
      const lat = n(b.lat, 49, 52), lng = n(b.lng, 2, 7);
      if (lat == null || lng == null) return res.status(400).json({ ok: false, error: 'coordinaten', melding: 'Geen geldige locatie.' });
      const z = {
        ts: Date.now(), lat: Math.round(lat * 1e6) / 1e6, lng: Math.round(lng * 1e6) / 1e6,
        naam: String(b.naam || '').trim().slice(0, 120), adres: String(b.adres || '').trim().slice(0, 200),
        mail: String(b.mail || '').trim().slice(0, 120), tel: String(b.tel || '').trim().slice(0, 40),
        panelen: Math.round(n(b.panelen, 0, 100000) || 0), kwp: n(b.kwp, 0, 100000), kwp_max: n(b.kwp_max, 0, 100000),
        mwh: n(b.mwh, 0, 1e6), legplan: String(b.legplan || '').slice(0, 300),
        eur: b.eur && typeof b.eur === 'object' ? { zonder: n(b.eur.zonder, -1e8, 1e8), spot: n(b.eur.spot, -1e8, 1e8), sturing: n(b.eur.sturing, -1e8, 1e8) } : null,
        per_mwh: b.per_mwh && typeof b.per_mwh === 'object' ? { zonder: n(b.per_mwh.zonder, -1e4, 1e4), spot: n(b.per_mwh.spot, -1e4, 1e4), sturing: n(b.per_mwh.sturing, -1e4, 1e4) } : null,
        beeld: String(b.beeld || '').slice(0, 20) || null,
        net: (b.net === 'LS' || b.net === 'MS') ? b.net : null, cabine: b.cabine ? String(b.cabine).slice(0, 40) : null,   // v1.17.0
        lang: (b.lang === 'fr' || b.lang === 'en') ? b.lang : 'nl', mail_bk: String(b.mail_bk || '').trim().toLowerCase().slice(0, 120), verstuur: b.verstuur === true,   // v1.19.0
        route: ['boekhouder', 'klant', 'foto', 'ean'].includes(b.route) ? b.route : 'boekhouder', ean: String(b.ean || '').replace(/\D/g, '').slice(0, 18) };   // v1.21.0
      // v1.5.0: wagenpark + laadresultaten (compact)
      try { if (b.vloot && typeof b.vloot === 'object') { const v = {}; ['personenwagen', 'bestelwagen', 'vrachtwagen'].forEach(k => { const a = Array.isArray(b.vloot[k]) ? b.vloot[k] : []; v[k] = [0, 1, 2, 3].map(i => Math.max(0, Math.min(5000, Math.round(+a[i] || 0)))); }); z.vloot = v; }
        if (b.venster && typeof b.venster === 'object') { z.venster = {}; ['personenwagen', 'bestelwagen', 'vrachtwagen'].forEach(k => { z.venster[k] = b.venster[k] === 'dag' ? 'dag' : 'nacht'; }); }
        if (b.laden && Array.isArray(b.laden.jaren)) { const t = JSON.stringify(b.laden); if (t.length < 20000) z.laden = JSON.parse(t); } } catch (e) {}
      try { const L = b.legplan; if (L && typeof L === 'object' && n(L.kwp, 0, 100000) > 0) {   // v1.8.0: legplan
        const r1 = x => Math.round(x * 10) / 10, r6 = x => Math.round(x * 1e6) / 1e6;
        z.legplan = { kwp: r1(n(L.kwp, 0, 100000)), mwh: r1(n(L.mwh, 0, 1e6) || 0), panelen: Math.round(n(L.panelen, 0, 100000) || 0),
          kwp_max: r1(n(L.kwp_max, 0, 100000) || 0), mwh_max: r1(n(L.mwh_max, 0, 1e6) || 0), kwh_kwp: Math.round(n(L.kwh_kwp, 0, 2000) || 0),
          gebouwen: Math.round(n(L.gebouwen, 0, 50) || 1), beeld: String(L.beeld || '').slice(0, 10) || null, tekst: String(L.tekst || '').slice(0, 300),
          paneel: L.paneel && typeof L.paneel === 'object' ? { w: n(L.paneel.w, 100, 1000), h_m: n(L.paneel.h_m, 0.5, 3), b_m: n(L.paneel.b_m, 0.3, 2), k: /^[a-z0-9]{2,16}$/.test(String(L.paneel.k || '')) ? String(L.paneel.k) : undefined } : null,
          lijnen: (Array.isArray(L.lijnen) ? L.lijnen : []).slice(0, 80).map(e => { if (!Array.isArray(e)) return null; const src = (e[2] && typeof e[2] === 'object' && !Array.isArray(e[2])) ? e[2] : {}, o = {};
            Object.keys(src).slice(0, 40).forEach(k => { if (/^[a-z0-9]{2,16}\|(ow|h)(\|(plat_ow|plat_zuid|steeldeck|golfplaat|sandwich|pannen|leien|tegelpannen))?$/.test(k)) { const v = Math.round(n(src[k], 0, 100000) || 0); if (v > 0) o[k] = v; } }); return [r1(n(e[0], 0, 100000) || 0), r1(n(e[1], 0, 1e6) || 0), o]; }).filter(e => e && e[0] > 0),   // v1.24.1: per volle lijn de aantallen per paneeltype|daktype
          types: (Array.isArray(L.types) ? L.types : []).slice(0, 8).map(t => ({ k: /^[a-z0-9]{2,16}$/.test(String((t && t.k) || '')) ? String(t.k) : '', naam: String((t && t.naam) || '').slice(0, 80), wp: Math.round(n(t && t.wp, 100, 1000) || 0), h_m: n(t && t.h_m, 0.5, 3), b_m: n(t && t.b_m, 0.3, 2), n: Math.round(n(t && t.n, 0, 100000) || 0), kwp: r1(n(t && t.kwp, 0, 100000) || 0) })).filter(t => t.wp > 0 && t.n > 0),   // v1.40.0: per paneeltype (Bezoek 3.46.0)
          curve: (Array.isArray(L.curve) ? L.curve : []).slice(0, 120).map(c => [r1(n(c && c[0], 0, 100000) || 0), r1(n(c && c[1], 0, 1e6) || 0)]).filter(c => c[0] > 0),
          dakvlakken: (Array.isArray(L.dakvlakken) ? L.dakvlakken : []).slice(0, 80).map(d => ({ naam: String((d && d.naam) || '').slice(0, 60), type: d && d.type === 'ow' ? 'ow' : 'hellend',
            gebouw: Math.round(n(d && d.gebouw, 0, 50) || 0), azimut: Math.round(n(d && d.azimut, -360, 720) || 0), helling: Math.round(n(d && d.helling, 0, 90) || 0),
            panelen: Math.round(n(d && d.panelen, 0, 100000) || 0), kwp: r1(n(d && d.kwp, 0, 100000) || 0), mwh: r1(n(d && d.mwh, 0, 1e6) || 0), kwh_kwp: Math.round(n(d && d.kwh_kwp, 0, 2000) || 0),
            paneel: /^[a-z0-9]{2,16}$/.test(String((d && d.paneel) || '')) ? String(d.paneel) : '', paneel_naam: String((d && d.paneel_naam) || '').slice(0, 80),
            daktype: /^(plat_ow|plat_zuid|steeldeck|golfplaat|sandwich|pannen|leien|tegelpannen)$/.test(String((d && d.daktype) || '')) ? String(d.daktype) : undefined, acro: d && d.acro ? 1 : 0, omtrek: Math.round(n(d && d.omtrek, 0, 100000) || 0) })) };   // v1.25.0
        if (Array.isArray(L.maand) && L.maand.length === 12) { const mm = L.maand.map(x => Math.max(0, Math.min(1, +x || 0))); if (mm.reduce((a, c) => a + c, 0) > 0.5) z.legplan.maand = mm.map(x => Math.round(x * 10000) / 10000); }   // v1.23.0: maandverdeling (Google Solar)
        const BS = L.beeldset;
        if (BS && typeof BS === 'object' && /^data:image\/jpeg;base64,[A-Za-z0-9+/=]+$/.test(String(BS.beeld || '')) && String(BS.beeld).length < 4e6 && Array.isArray(BS.panelen)) {
          z.legplan.beeldset = { v: 1, w: Math.round(n(BS.w, 1, 5000) || 1), h: Math.round(n(BS.h, 1, 5000) || 1), beeld: String(BS.beeld), lat: n(BS.lat, 49, 52), lon: n(BS.lon, 2, 7),
            m_px: n(BS.m_px, 0.001, 10), kwp: n(BS.kwp, 0, 100000), paneel_w: n(BS.paneel_w, 100, 1000), ac: n(BS.ac, 0.5, 1),
            panelen: BS.panelen.slice(0, 20000).map(q => Array.isArray(q) && q.length >= 23 ? q.slice(0, 23).map((v, i) => i === 10 ? (v === 'O' || v === 'W' ? v : '') : Math.round((+v || 0) * 10) / 10) : null).filter(Boolean) };
          if (Array.isArray(BS.rest) && BS.rest.length) z.legplan.beeldset.rest = BS.rest.slice(0, 20000).map(q => Array.isArray(q) && q.length >= 23 ? q.slice(0, 23).map((v, i) => i === 10 ? (v === 'O' || v === 'W' ? v : '') : Math.round((+v || 0) * 10) / 10) : null).filter(Boolean);   // v1.25.1 (Johan 29-12): ook de panelen ná de schuif bewaren (Bezoek ≥ 3.48.1) — anders toont de offerte van een grotere variant het legplan van de schuif
        }
        try { const GG = BS && BS.geo; if (z.legplan.beeldset && GG && Array.isArray(GG.nw) && Array.isArray(GG.se)) { const nw = [n(GG.nw[0], 49, 52), n(GG.nw[1], 2, 7)], se = [n(GG.se[0], 49, 52), n(GG.se[1], 2, 7)]; if (nw.concat(se).every(x => x != null)) z.legplan.beeldset.geo = { nw, se }; } } catch (eG) {}   // v1.23.0: hoeken van het beeld (palen op het rapportbeeld)
        const G = L.geometrie && Array.isArray(L.geometrie.panelen) ? L.geometrie.panelen.slice(0, 20000) : [];
        if (G.length) z.legplan.geometrie = { panelen: G.map(q => Array.isArray(q) ? [r6(+q[0] || 0), r6(+q[1] || 0), q[2] ? 1 : 0, String(q[3] == null ? '' : q[3]).slice(0, 8),
          Math.round((+q[4] || 0) * 1e4) / 1e4, Math.round((+q[5] || 0) * 1000) / 1000, Math.round((+q[6] || 0) * 1000) / 1000, Math.round((+q[7] || 0) * 10) / 10, String(q[8] || '').slice(0, 2)] : null).filter(Boolean) };
      } } catch (e) { console.warn('[zonnestudie] legplan:', e.message); }
      if (b.doel === 'afrekening') {   // v1.14.0
        if (typeof deps.afrekening !== 'function') return res.status(503).json({ ok: false, error: 'niet_beschikbaar', melding: 'Afrekening opvragen is niet beschikbaar.' });
        const pidA = String(b.project_id || '').trim().toUpperCase().slice(0, 40); if (pidA) z.project_id = pidA;   // v1.15.0: bezoekproject
        let ra; try { ra = await deps.afrekening(g0.u, z); }
        catch (e) { if (e && e.status) return res.status(e.status).json({ ok: false, error: 'afrekening', melding: e.message }); throw e; }
        await logRijActie(g0.u, 'zonnescan_afrekening', { lat: z.lat, lng: z.lng, kwp: z.kwp, project_id: ra && ra.project_id, naam: z.naam || null });
        return res.json(Object.assign({ ok: true, versie: VERSIE }, ra));
      }
      if (b.doel === 'beterladen') {   // v1.13.0
        if (typeof deps.naarBeterLader !== 'function') return res.status(503).json({ ok: false, error: 'niet_beschikbaar', melding: 'Betere Lader is niet beschikbaar.' });
        let rb; try { rb = await deps.naarBeterLader(g0.u, z); }
        catch (e) { if (e && e.status) return res.status(e.status).json({ ok: false, error: 'beterladen', melding: e.message }); throw e; }
        await logRijActie(g0.u, 'zonnescan_naar_beterladen', { lat: z.lat, lng: z.lng, kwp: z.kwp, project_id: rb && rb.project_id, naam: z.naam || null });
        return res.json(Object.assign({ ok: true, versie: VERSIE }, rb));
      }
      const pid = String(b.project_id || '').trim().slice(0, 40);
      if (pid && typeof deps.koppelCompas !== 'function') return res.status(503).json({ ok: false, error: 'niet_beschikbaar', melding: 'Koppelen is niet beschikbaar.' });
      let r;
      try { r = pid ? await deps.koppelCompas(g0.u, z, pid) : await deps.naarCompas(g0.u, z); }
      catch (e) { if (e && e.status) return res.status(e.status).json({ ok: false, error: 'koppelen', melding: e.message }); throw e; }
      await logRijActie(g0.u, pid ? 'zonnescan_koppel_compas' : 'zonnescan_naar_compas', { lat: z.lat, lng: z.lng, kwp: z.kwp, kwp_max: z.kwp_max, mwh: z.mwh, project_id: r && r.project_id, naam: z.naam || null });
      res.json(Object.assign({ ok: true, versie: VERSIE }, r));
    } catch (e) { console.warn('[zonnestudie] naar-compas:', e.message); res.status(500).json({ ok: false, error: 'fout', melding: e.message }); }
  });

  // v1.22.0 (Johan 02-12): EAN inlezen met een foto → deps.eanFoto (enkel EAN's met een kloppend controlecijfer)
  const EANF = new Map();
  app.post('/api/solar/ean-foto', async (req, res) => {
    try {
      const g0 = await gebruiker(req);
      if (!g0.u) return res.status(g0.status || 401).json({ ok: false, error: g0.error || 'niet_ingelogd' });
      if (typeof deps.eanFoto !== 'function') return res.status(503).json({ ok: false, error: 'niet_beschikbaar' });
      const uid = String(g0.u.id || ''), nu = Date.now(), h = (EANF.get(uid) || []).filter(x => nu - x < 600000);
      if (h.length >= 15) return res.status(429).json({ ok: false, error: 'te_veel', melding: 'Even geduld — probeer over enkele minuten opnieuw.' });
      h.push(nu); EANF.set(uid, h);
      const r = await deps.eanFoto(g0.u, req.body || {});
      res.json(Object.assign({ ok: true, versie: VERSIE }, r));
    } catch (e) { console.warn('[zonnestudie] ean-foto:', e.message); res.status((e && e.status) || 500).json({ ok: false, error: 'fout', melding: e.message }); }
  });
  // v1.21.0 (Johan 02-12): foto's/PDF van de factuur opladen in het Bezoek → deps.afrBestanden (zelfde verwerking als een factuur per mail)
  const AFRB = new Map();
  app.post('/api/solar/afrekening-bestanden', async (req, res) => {
    try {
      const g0 = await gebruiker(req);
      if (!g0.u) return res.status(g0.status || 401).json({ ok: false, error: g0.error || 'niet_ingelogd' });
      if (typeof deps.afrBestanden !== 'function') return res.status(503).json({ ok: false, error: 'niet_beschikbaar' });
      const uid = String(g0.u.id || ''), nu = Date.now(), h = (AFRB.get(uid) || []).filter(x => nu - x < 600000);
      if (h.length >= 10) return res.status(429).json({ ok: false, error: 'te_veel', melding: 'Even geduld — probeer over enkele minuten opnieuw.' });
      h.push(nu); AFRB.set(uid, h);
      const r = await deps.afrBestanden(g0.u, req.body || {});
      res.json(Object.assign({ ok: true, versie: VERSIE }, r));
    } catch (e) { console.warn('[zonnestudie] afrekening-bestanden:', e.message); res.status((e && e.status) || 500).json({ ok: false, error: 'fout', melding: e.message }); }
  });
  // v1.15.0: ENERGIE-BEZOEK
  const bzRoute = (methode, pad, fn) => app[methode](pad, async (req, res) => {
    try { const g0 = await gebruiker(req); if (!g0.u) return res.status(g0.status || 401).json({ ok: false, error: g0.error || 'niet_ingelogd' });
      if (typeof deps[fn] !== 'function') return res.status(503).json({ ok: false, error: 'niet_beschikbaar' });
      const arg = methode === 'get' ? (req.params.pid || String(req.query.q || '').slice(0, 120)) : (req.body || {});
      const r = await deps[fn](g0.u, arg);
      res.json(Array.isArray(r) ? { ok: true, versie: VERSIE, projecten: r } : Object.assign({ ok: true, versie: VERSIE }, r));
    } catch (e) { if (e && e.status) return res.status(e.status).json({ ok: false, error: 'bezoek', melding: e.message }); console.warn('[zonnestudie] ' + pad + ':', e.message); res.status(500).json({ ok: false, error: 'fout', melding: e.message }); } });
  bzRoute('post', '/api/solar/bezoek', 'bezoek');
  bzRoute('post', '/api/solar/bezoek/staat', 'bezoekStaat');
  bzRoute('get', '/api/solar/projecten', 'projecten');
  bzRoute('get', '/api/solar/project/:pid', 'project');

  // v1.7.0: gebouwen naast het hoofdgebouw (punten = daken uit het masker, door de app gevonden)
  app.post('/api/solar/gebouwen', async (req, res) => {
    try {
      const g0 = await gebruiker(req);
      if (!g0.u) return res.status(g0.status || 401).json({ ok: false, error: g0.error || 'niet_ingelogd' });
      if (uit()) return res.status(503).json({ ok: false, error: 'uitgeschakeld' });
      const k = key(); if (!k) return res.status(503).json({ ok: false, error: 'geen_key' });
      const b = req.body || {}, uitsluit = new Set((Array.isArray(b.uitsluit) ? b.uitsluit : []).map(x => String(x || '')).filter(Boolean));
      const punten = (Array.isArray(b.punten) ? b.punten : []).slice(0, 16).map(p => [+(p && p[0]), +(p && p[1])])
        .filter(p => isFinite(p[0]) && isFinite(p[1]) && p[0] > 49.4 && p[0] < 51.6 && p[1] > 2.4 && p[1] < 6.5);
      await tellersLaden();
      const uitL = [], gezien = new Set(); let betaald = 0, cache = 0;
      for (const [la, lo] of punten) {
        const bk = `${la.toFixed(4)},${lo.toFixed(4)}`;
        let gb = cGet(BI, bk, DAG30);
        if (gb) cache++;
        else {
          if (inzichtMax() && TEL.inzicht >= inzichtMax()) break;
          try { gb = await gebouwOphalen(k, la, lo); } catch (e) { console.warn('[zonnestudie] gebouwen:', e.message); continue; }
          if (gb.betaald) { TEL.inzicht++; betaald++; }
          cSet(BI, bk, gb);
        }
        if (!gb || !gb.gevonden || !gb.naam || uitsluit.has(gb.naam) || gezien.has(gb.naam)) continue;
        // het punt moet op (of vlak naast) dat gebouw liggen — anders gaf Google een ander gebouw verderop
        if (gb.kader) { const [[sLa, sLo], [nLa, nLo]] = gb.kader, m = 4 / 111320, mo = m / Math.cos(la * Math.PI / 180);
          if (la < sLa - m || la > nLa + m || lo < sLo - mo || lo > nLo + mo) continue; }
        gezien.add(gb.naam);
        const maxCfg = gb.configs.length ? gb.configs[gb.configs.length - 1] : [gb.panelen.length, gb.panelen.reduce((a, p) => a + p[4], 0)];
        uitL.push({ naam: gb.naam, centrum: gb.centrum, kader: gb.kader, dak_m2: gb.dak_m2, beeld: gb.beeld, kwaliteit: gb.kwaliteit,
          panelen: gb.panelen, configs: gb.configs, segmenten: gb.segmenten,
          max: { panelen: maxCfg[0], kwp: Math.round(maxCfg[0] * gb.paneel_w / 100) / 10, mwh_jaar: Math.round(maxCfg[1] * AC() / 100) / 10 } });
      }
      if (betaald) await logRijActie(g0.u, 'zonnestudie_gebouwen', { punten: punten.length, gevonden: uitL.length, inzicht_betaald: betaald, cache });
      res.json({ ok: true, versie: VERSIE, gebouwen: uitL });
    } catch (e) { console.warn('[zonnestudie] gebouwen:', e.message); res.status(500).json({ ok: false, error: 'fout', melding: e.message }); }
  });
  // v1.6.0: dossiers zoeken op naam (koppelen vanuit de zonnescan)
  app.get('/api/solar/dossiers', async (req, res) => {
    try {
      const g0 = await gebruiker(req);
      if (!g0.u) return res.status(g0.status || 401).json({ ok: false, error: g0.error || 'niet_ingelogd' });
      if (typeof deps.dossiers !== 'function') return res.status(503).json({ ok: false, error: 'niet_beschikbaar' });
      const q = String(req.query.q || '').trim().slice(0, 80);
      res.json({ ok: true, versie: VERSIE, dossiers: q.length < 2 ? [] : await deps.dossiers(g0.u, q) });
    } catch (e) { res.status(500).json({ ok: false, error: 'fout', melding: e.message }); }
  });
  // v1.6.0: indicatieve EK-analyse — enkel de kengetallen gaan terug, niet de aannames
  const TEASE = new Map();
  app.post('/api/solar/ec-teaser', async (req, res) => {
    try {
      const g0 = await gebruiker(req);
      if (!g0.u) return res.status(g0.status || 401).json({ ok: false, error: g0.error || 'niet_ingelogd' });
      if (typeof deps.ecTeaser !== 'function') return res.status(503).json({ ok: false, error: 'niet_beschikbaar' });
      const b = req.body || {}, vloot = {}, venster = {};
      ['personenwagen', 'bestelwagen', 'vrachtwagen'].forEach(k => { const a = b.vloot && Array.isArray(b.vloot[k]) ? b.vloot[k] : [];
        vloot[k] = [0, 1, 2, 3].map(i => Math.max(0, Math.min(5000, Math.round(+a[i] || 0)))); venster[k] = b.venster && b.venster[k] === 'dag' ? 'dag' : 'nacht'; });
      const t = { net: b.net === 'LS' ? 'LS' : 'MS', adres: String(b.adres || '').slice(0, 200), kwp_max: Math.max(0, Math.min(100000, +b.kwp_max || 0)), piek_kva: (+b.piek_kva >= 5 && +b.piek_kva <= 10000) ? Math.round(+b.piek_kva) : null, cabine_kva: (+b.cabine_kva >= 5 && +b.cabine_kva <= 20000) ? Math.round(+b.cabine_kva) : null, duur_u: +b.duur_u || null, toeg_marge: +b.toeg_marge || null, opslag: +b.opslag || null, vloot, venster };   // 1.20.0 · 1.20.1 testknoppen
      const uid = String(g0.u.id || ''), nu = Date.now(), h = TEASE.get(uid) || [];   // max. 20 per 10 min per gebruiker
      const recent = h.filter(x => nu - x < 600000); if (recent.length >= 20) return res.status(429).json({ ok: false, error: 'te_veel', melding: 'Even geduld — probeer over enkele minuten opnieuw.' });
      recent.push(nu); TEASE.set(uid, recent);
      const kpi = await deps.ecTeaser(t);
      res.json({ ok: true, versie: VERSIE, kpi });
    } catch (e) { console.warn('[zonnestudie] ec-teaser:', e.message); res.status((e && e.status) || 500).json({ ok: false, error: 'fout', melding: e.message }); }
  });

  // v1.16.0: wat een batterij doet bij een typisch bedrijf (LS/MS) — geen capex; deps.batterij rekent (server 15.510.0)
  const BATT = new Map();
  app.post('/api/solar/batterij', async (req, res) => {
    try {
      const g0 = await gebruiker(req);
      if (!g0.u) return res.status(g0.status || 401).json({ ok: false, error: g0.error || 'niet_ingelogd' });
      if (typeof deps.batterij !== 'function') return res.status(503).json({ ok: false, error: 'niet_beschikbaar' });
      const b = req.body || {}, vloot = {}, venster = {};
      ['personenwagen', 'bestelwagen', 'vrachtwagen'].forEach(k => { const a = b.vloot && Array.isArray(b.vloot[k]) ? b.vloot[k] : [];
        vloot[k] = [0, 1, 2, 3].map(i => Math.max(0, Math.min(5000, Math.round(+a[i] || 0)))); venster[k] = b.venster && b.venster[k] === 'dag' ? 'dag' : 'nacht'; });
      const t = { net: b.net === 'MS' ? 'MS' : 'LS', adres: String(b.adres || '').slice(0, 200), kwp: Math.max(0, Math.min(100000, +b.kwp || 0)), piek_kva: (+b.piek_kva >= 5 && +b.piek_kva <= 10000) ? Math.round(+b.piek_kva) : null, cabine_kva: (+b.cabine_kva >= 5 && +b.cabine_kva <= 20000) ? Math.round(+b.cabine_kva) : null, duur_u: +b.duur_u || null, toeg_marge: +b.toeg_marge || null, opslag: +b.opslag || null, vloot, venster };   // 1.20.0 · 1.20.1 testknoppen
      const uid = String(g0.u.id || ''), nu = Date.now(), h = BATT.get(uid) || [];   // max. 20 per 10 min per gebruiker
      const recent = h.filter(x => nu - x < 600000); if (recent.length >= 20) return res.status(429).json({ ok: false, error: 'te_veel', melding: 'Even geduld — probeer over enkele minuten opnieuw.' });
      recent.push(nu); BATT.set(uid, recent);
      res.json({ ok: true, versie: VERSIE, batterij: await deps.batterij(t) });
    } catch (e) { console.warn('[zonnestudie] batterij:', e.message); res.status((e && e.status) || 500).json({ ok: false, error: 'fout', melding: e.message }); }
  });
  // v1.16.0: MS-cabines in de buurt (≤ 400 m) met restcapaciteit afname/injectie
  app.get('/api/solar/cabines', async (req, res) => {
    try {
      const g0 = await gebruiker(req);
      if (!g0.u) return res.status(g0.status || 401).json({ ok: false, error: g0.error || 'niet_ingelogd' });
      if (typeof deps.cabines !== 'function') return res.status(503).json({ ok: false, error: 'niet_beschikbaar' });
      const lat = +req.query.lat, lng = +req.query.lng;
      if (!isFinite(lat) || !isFinite(lng)) return res.status(400).json({ ok: false, error: 'locatie' });
      res.json({ ok: true, versie: VERSIE, cabines: deps.cabines(lat, lng, 400) });
    } catch (e) { res.status(500).json({ ok: false, error: 'fout', melding: e.message }); }
  });

  app.get('/api/solar/tif/:tok', async (req, res) => {
    try {
      const g0 = await gebruiker(req);
      if (!g0.u) return res.status(g0.status || 401).json({ ok: false, error: g0.error || 'niet_ingelogd' });
      const h = TOK.get(String(req.params.tok || ''));
      if (!h || Date.now() - h.t > LAGEN_TTL) return res.status(410).json({ ok: false, error: 'verlopen', melding: 'Dakbeeld verlopen — bereken opnieuw.' });
      const k = key();
      const r = await doFetch(h.url + (h.url.includes('?') ? '&' : '?') + 'key=' + k);
      if (!r.ok) return res.status(502).json({ ok: false, error: 'google_fout', status: r.status });
      const buf = Buffer.from(await r.arrayBuffer());
      res.set('content-type', 'image/tiff'); res.set('cache-control', 'private, max-age=1800'); res.send(buf);
    } catch (e) { res.status(502).json({ ok: false, error: 'fout', melding: e.message }); }
  });

  app.locals.zonnestudie = {
    betalendTot: async (totIso) => {
      const rijen = await sbRest(`app_activity_log?app_id=eq.${APP_ID}&actie=eq.zonnestudie&details->>tarief=eq.betalend&ts=lt.${encodeURIComponent(totIso)}&select=user_id&limit=100000`) || [];
      const o = {}; for (const r of rijen) o[r.user_id] = (o[r.user_id] || 0) + 1; return o;
    },
  };
  app.get('/api/solar/teller', async (req, res) => {
    const g0 = await gebruiker(req);
    if (!g0.u) return res.status(g0.status || 401).json({ ok: false, error: g0.error || 'niet_ingelogd' });
    await tellersLaden();
    res.json({ ok: true, versie: VERSIE, teller: stand(g0.u, g0.mgr) });
  });
  // +5 extra vandaag (zolang de maand niet vol is)
  app.post('/api/solar/extra', async (req, res) => {
    const g0 = await gebruiker(req);
    if (!g0.u) return res.status(g0.status || 401).json({ ok: false, error: g0.error || 'niet_ingelogd' });
    await tellersLaden();
    const t = stand(g0.u, g0.mgr);
    if (t.maand_vol) return res.status(429).json({ ok: false, error: 'maandlimiet_adviseur', kan_meer_vragen: true, teller: t });
    TEL.extra[g0.u.id] = (TEL.extra[g0.u.id] || 0) + 1;
    await logRijActie(g0.u, 'zonnestudie_extra', { dag: TEL.dagKey, stap: extraStap(), dag_studies: t.dag, maand_studies: t.maand });
    res.json({ ok: true, teller: stand(g0.u, g0.mgr) });
  });
  // aan 50 → meer aanvragen: mail naar de beheerder met een link om extra toe te kennen
  app.post('/api/solar/meer', async (req, res) => {
    const g0 = await gebruiker(req);
    if (!g0.u) return res.status(g0.status || 401).json({ ok: false, error: g0.error || 'niet_ingelogd' });
    await tellersLaden();
    const u = g0.u, t = stand(u, g0.mgr), reden = String((req.body || {}).reden || '').slice(0, 500);
    await logRijActie(u, 'zonnestudie_meer', { maand: TEL.maandKey, maand_studies: t.maand, dakbeelden: t.dakbeelden, reden: reden || null });
    try {
      if (typeof deps.mailBeheer === 'function') {
        const naam = u.naam || u.full_name || u.email || u.id;
        const link = `https://www.energie-compas.eu/apps/zonnestudie.html?quotum=${encodeURIComponent(u.id)}&wie=${encodeURIComponent(u.email || naam)}`;
        await deps.mailBeheer(`Zonnestudie: ${naam} vraagt meer studies`,
          `${naam} zit aan ${t.maand} zonnestudies en ${t.dakbeelden} dakbeelden in ${TEL.maandKey} en vraagt er meer.${reden ? '\nReden: ' + reden : ''}\n\nExtra toekennen: ${link}`,
          `<div style="font-family:Arial,sans-serif;color:#1F3864"><p><b>${esc(naam)}</b> zit aan <b>${t.maand}</b> zonnestudies en <b>${t.dakbeelden}</b> dakbeelden in ${TEL.maandKey} en vraagt er meer.</p>${reden ? `<p>Reden: ${esc(reden)}</p>` : ''}<p>Even bellen? Daarna: <a href="${link}">extra studies toekennen voor deze maand</a>.</p></div>`);
      }
    } catch (e) { console.warn('[zonnestudie] meer-mail:', e.message); }
    res.json({ ok: true, melding: 'Aangevraagd. We nemen contact met u op.' });
  });
  // manager kent extra studies toe voor deze maand
  app.post('/api/solar/quotum', async (req, res) => {
    const g0 = await gebruiker(req);
    if (!g0.u || !g0.mgr) return res.status(403).json({ ok: false, error: 'alleen voor managers' });
    const b = req.body || {}, voor = String(b.user_id || '').slice(0, 64), extra = Math.max(1, Math.min(1000, parseInt(b.extra, 10) || 0));
    if (!/^[0-9a-f-]{20,}$/i.test(voor)) return res.status(400).json({ ok: false, error: 'user_id' });
    await tellersLaden();
    TEL.quotum[voor] = (TEL.quotum[voor] || 0) + extra;
    await logRijActie(g0.u, 'zonnestudie_quotum', { voor, extra, maand: TEL.maandKey, wie: b.wie ? String(b.wie).slice(0, 120) : null });
    res.json({ ok: true, voor, extra, totaal_extra_deze_maand: TEL.quotum[voor], maand: TEL.maandKey });
  });

  app.get('/api/solar/status', async (req, res) => {
    const u = await resolveUser(req);
    if (!isManager(u)) return res.status(403).json({ ok: false, error: 'alleen voor managers' });
    await tellersLaden();
    res.json({ ok: true, versie: VERSIE, key: !!key(), uit: uit(), maand: TEL.maandKey, lagen_deze_maand: TEL.lagen, lagen_max: lagenMax() || null,
      inzicht_deze_maand: TEL.inzicht, inzicht_max: inzichtMax() || null, dag_max: dagMax(), extra_stap: extraStap(), maand_adviseur: maandAdv(), lagen_adviseur: lagenAdv(),
      per_gebruiker_vandaag: TEL.dag, extra_vandaag: TEL.extra, per_gebruiker_maand: TEL.mStud, dakbeelden_maand: TEL.mLagen, quotum_extra: TEL.quotum,
      cache: { gebouwen: BI.size, lagen: DL.size }, waarde: !!waardePerMwh() });
  });

  // tokens opruimen
  const tm = setInterval(() => { const n = Date.now(); for (const [t, h] of TOK) if (n - h.t > LAGEN_TTL) TOK.delete(t); }, 10 * 60 * 1000); if (tm.unref) tm.unref();
  console.log(`[zonnestudie] v${VERSIE} gemount — POST /api/solar/studie`);
  return { VERSIE, waardePerMwh };
};
